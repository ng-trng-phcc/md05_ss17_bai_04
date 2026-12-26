#!/usr/bin/env python3
"""Real NDJSON TCP sink, not Logstash. Pauses BEFORE recv; SQLite bounds RAM."""
import argparse
import json
import pathlib
import signal
import socket
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

p = argparse.ArgumentParser()
p.add_argument('--port', type=int, default=15104)
p.add_argument('--control-port', type=int, default=15114)
p.add_argument('--database', required=True)
p.add_argument('--max-seconds', type=int, default=160)
a = p.parse_args()
lock = threading.Lock()
db = sqlite3.connect(a.database, check_same_thread=False)
db.execute('CREATE TABLE events(run_id TEXT,event_id TEXT,received_at REAL,bytes INTEGER,source_timestamp TEXT,level TEXT,app_name TEXT,env TEXT)')
db.execute('CREATE INDEX event_run ON events(run_id)')
state = dict(started_at=time.time(), bytes=0, lines=0, invalid=0, connections=0,
             pause_until=0.0, slow_until=0.0, delay_ms=0, mode='normal', transitions=[])
stop = threading.Event()


class Control(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        with lock:
            db.commit()
            body = json.dumps(state).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        body = json.loads(self.rfile.read(min(int(self.headers.get('Content-Length', 0)), 1024)))
        mode = body.get('mode', 'normal')
        seconds = min(max(float(body.get('seconds', 0)), 0), 15)
        with lock:
            state['pause_until'] = time.time()+seconds if mode == 'paused' else 0
            state['slow_until'] = time.time()+seconds if mode == 'slow' else 0
            state['delay_ms'] = min(max(float(body.get('delay_ms', 50)), 0), 200)
            state['mode'] = mode
            if len(state['transitions']) < 32:
                state['transitions'].append(dict(mode=mode, at=time.time(), seconds=seconds))
        self.do_GET()


def consume(conn):
    conn.settimeout(.2)
    pending = b''
    try:
        while not stop.is_set():
            if time.time() < state['pause_until']:
                stop.wait(.01)  # Deliberately NO recv while paused: kernel receive window fills.
                continue
            if time.time() < state['slow_until']:
                stop.wait(state['delay_ms']/1000)
            elif state['mode'] != 'normal':
                with lock:
                    state['mode'] = 'normal'
                    state['transitions'].append(dict(mode='normal', at=time.time(), automatic=True))
            try:
                chunk = conn.recv(65536)
            except socket.timeout:
                continue
            if not chunk:
                break
            with lock:
                state['bytes'] += len(chunk)
            if state['bytes'] > 160*1024*1024:
                stop.set()
                break
            pending += chunk
            if len(pending) > 131072:
                raise ValueError('Bounded NDJSON line limit exceeded')
            while b'\n' in pending:
                line, pending = pending.split(b'\n', 1)
                try:
                    e = json.loads(line)
                    with lock:
                        state['lines'] += 1
                        if e.get('event_id'):
                            db.execute('INSERT INTO events VALUES(?,?,?,?,?,?,?,?)',
                                       (e.get('run_id'), e['event_id'], time.time(), len(line)+1,
                                        e.get('@timestamp'), e.get('level'), e.get('app_name'), e.get('env')))
                            if state['lines'] % 100 == 0:
                                db.commit()
                except (ValueError, KeyError):
                    with lock:
                        state['invalid'] += 1
    finally:
        conn.close()


def halt(*_):
    stop.set()


signal.signal(signal.SIGTERM, halt)
signal.signal(signal.SIGINT, halt)
http = ThreadingHTTPServer(('127.0.0.1', a.control_port), Control)
threading.Thread(target=http.serve_forever, daemon=True).start()
threads = []
with socket.socket() as server:
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
    server.bind(('127.0.0.1', a.port))
    server.listen(4)
    server.settimeout(.2)
    print(json.dumps(dict(status='LISTENING', bind='127.0.0.1', port=a.port,
                          receive_buffer=server.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF))), flush=True)
    while not stop.is_set() and time.time()-state['started_at'] < min(a.max_seconds, 300):
        try:
            conn, _ = server.accept()
        except socket.timeout:
            continue
        state['connections'] += 1
        if state['connections'] > 8:
            conn.close()
            continue
        t = threading.Thread(target=consume, args=(conn,), daemon=True)
        threads.append(t)
        t.start()
stop.set()
for t in threads:
    t.join(1)
http.shutdown()
with lock:
    db.commit()
    pathlib.Path(a.database+'.summary.json').write_text(json.dumps(state, indent=2)+'\n')
    db.close()
