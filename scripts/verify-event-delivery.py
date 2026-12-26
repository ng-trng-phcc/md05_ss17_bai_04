#!/usr/bin/env python3
"""Correlate explicit IDs; missing at deadline != proven permanent loss."""
import argparse
import collections
import json
import sqlite3


def account(database, runs):
    expected = {f'{run}-{i}' for run, count in runs.items() for i in range(count)}
    db = sqlite3.connect(database)
    marks = ','.join('?' for _ in runs)
    rows = db.execute(f'SELECT event_id,received_at,bytes FROM events WHERE run_id IN ({marks})', list(runs)).fetchall()
    db.close()
    counts = collections.Counter(r[0] for r in rows)
    unique = set(counts) & expected
    missing = expected-unique
    times = [r[1] for r in rows]
    return dict(attempted=len(expected), received=len(rows), unique_received=len(unique),
                duplicates=sum(v-1 for v in counts.values()), missing=len(missing),
                missing_event_ids=sorted(missing), unexpected_ids=sorted(set(counts)-expected),
                delivery_ratio=len(unique)/len(expected), missing_ratio=len(missing)/len(expected),
                received_bytes=sum(r[2] for r in rows), first_received_at=min(times) if times else None,
                last_received_at=max(times) if times else None,
                receiver_active_eps=(len(rows)/(max(times)-min(times))) if len(set(times))>1 else None,
                missing_interpretation='Not received by bounded drain deadline; not automatically proven permanent loss')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('database')
    p.add_argument('runs_json')
    args = p.parse_args()
    print(json.dumps(account(args.database, json.loads(args.runs_json)), indent=2))
