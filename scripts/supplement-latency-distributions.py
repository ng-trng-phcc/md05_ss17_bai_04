#!/usr/bin/env python3
"""Six independently paused-reading requests per policy; bounded ~40 MiB/policy."""
import concurrent.futures
import importlib.util
import json
import pathlib
import signal
import subprocess
import sys
import time
import uuid
import importlib.util

ROOT=pathlib.Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('bench',ROOT/'scripts/benchmark-logging-backpressure.py')
b=importlib.util.module_from_spec(spec);spec.loader.exec_module(b)
gs=importlib.util.spec_from_file_location('resource_guard',ROOT/'scripts/resource-guard.py')
gm=importlib.util.module_from_spec(gs);gs.loader.exec_module(gm)


def main():
    guard=gm.ResourceGuard(ROOT,docker_host=__import__('os').environ.get('DOCKER_HOST'),
        min_available_mib=3072,max_assignment_rss_mib=3072,max_runtime_seconds=240,interval_seconds=1,
        results_name='supplement-resource-guard-results.json')
    guard.start()
    guard.expect_containers()
    b.GUARD=guard
    db=ROOT/'.runtime/distribution-events.sqlite3'
    if db.exists():db.unlink()
    out=(ROOT/'.runtime/distribution-receiver.stdout').open('w')
    receiver=subprocess.Popen([sys.executable,str(ROOT/'tests/slow-receiver/server.py'),
        '--database',str(db),'--max-seconds','180'],stdout=out,stderr=subprocess.STDOUT,start_new_session=True)
    guard.register(receiver.pid)
    proc=None;lf=None
    b.wait_url(b.CONTROL)
    results={}
    configs=[('A-native',ROOT/'docs/legacy/logback-baseline.xml'),
             ('B-blocking',ROOT/'docs/experiments/logback-blocking.xml'),
             ('C-wrapper',ROOT/'application/src/main/resources/logback-spring.xml')]
    try:
        for name,config in configs:
            guard.assert_safe()
            proc,lf=b.start_app(config,'distribution-'+name)
            responses=[];health=[];metrics=[];runs={};accounting=[]
            for i in range(6):
                run='dist-'+name+'-'+uuid.uuid4().hex[:8];runs[run]=800
                before=time.monotonic()
                b.request(b.CONTROL,json.dumps({'mode':'paused','seconds':1}).encode())
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future=pool.submit(b.controlled,dict(run_id=run,count=800,payload=8192))
                    time.sleep(.15)
                    health.append(b.wait_health_samples(.3))
                    metrics.append(b.request(b.API+'/api/logs/metrics'))
                    time.sleep(max(0,1-(time.monotonic()-before)))
                    b.request(b.CONTROL,json.dumps({'mode':'normal'}).encode())
                responses.append(future.result(timeout=12))
                guard.assert_safe()
                # Bound drain and confirm exact IDs before starting the next trial.
                accounting.append(b.collect(db,{run:800}))
            b.request(b.API+'/api/logs/quiesce',b'{}')
            final=b.request(b.API+'/api/logs/metrics')
            shutdown=b.stop_app(proc,lf,'distribution-'+name);proc=None
            delivery=b.reconcile(b.collect(db,runs),shutdown,final)
            results[name]=dict(configuration=str(config.relative_to(ROOT)),request_samples=responses,
                http_round_trip_distribution=b.distribution([r['http_round_trip_ms'] for r in responses]),
                handler_distribution=b.distribution([r['response']['handler_ms'] for r in responses]),
                logging_call_distribution=b.distribution([r['response']['logging_call_ms'] for r in responses]),
                health_samples=health,queue_samples=metrics,event_accounting=delivery,
                per_request_accounting=accounting,shutdown=shutdown,
                workload=dict(request_count=6,events_per_request=800,payload_bytes=8192,receiver_pause_seconds=1,
                              producer_concurrency=1,drain_observation_deadline_seconds=30))
        b.save('policy-latency-distributions.json',results)
        latency=json.loads((b.EV/'latency-comparison.json').read_text())
        latency['six-requests-per-policy']={name:{k:r[k] for k in ('http_round_trip_distribution','handler_distribution','logging_call_distribution')}
                                           for name,r in results.items()}
        b.save('latency-comparison.json',latency)
        b.save('distribution-receiver-summary.json',b.request(b.CONTROL))
        for name,r in results.items():
            assert r['event_accounting']['missing']==0 and r['event_accounting']['duplicates']==0,(name,r['event_accounting'])
            assert all(s['exit_code']==0 for s in r['request_samples'])
            assert all(h['failed']==0 for h in r['health_samples'])
            print(name,json.dumps(r['handler_distribution']),r['event_accounting']['unique_received'],'/4800')
    finally:
        if proc is not None:b.stop_app(proc,lf,'distribution-failed-cleanup')
        receiver.send_signal(signal.SIGTERM)
        try:receiver.wait(timeout=3)
        except subprocess.TimeoutExpired:receiver.kill();receiver.wait(timeout=2)
        guard.unregister(receiver.pid)
        out.close()
        report=guard.close()
        if report['status']=='TRIPPED':raise RuntimeError('Supplemental experiment resource guard tripped: '+str(report['failure_reason']))


if __name__=='__main__':main()
