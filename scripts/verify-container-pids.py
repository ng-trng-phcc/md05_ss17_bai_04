#!/usr/bin/env python3
"""Verify the delegated pids controller is actually enforced by container cgroups."""
import json
import os
import pathlib
import subprocess

env=dict(os.environ)
if 'DOCKER_HOST' not in env and pathlib.Path(f'/run/user/{os.getuid()}/docker.sock').exists():
    env['DOCKER_HOST']=f'unix:///run/user/{os.getuid()}/docker.sock'
results=[]
for name in ('rikkei-ss17-bai04-elasticsearch','rikkei-ss17-bai04-logstash'):
    data=json.loads(subprocess.check_output(['docker','inspect',name],env=env,text=True,timeout=4))[0]
    pid=data['State']['Pid'];path=pathlib.Path(f'/proc/{pid}/cgroup').read_text().split('0::',1)[1].strip()
    file=pathlib.Path('/sys/fs/cgroup'+path)/'pids.max'
    actual=file.read_text().strip() if file.is_file() else None
    expected=data['HostConfig'].get('PidsLimit')
    item=dict(name=name,hostconfig_pids_limit=expected,cgroup=str(file),actual_pids_max=actual)
    if expected!=256 or actual!=str(expected):raise SystemExit('pids_limit not enforced: '+json.dumps(item))
    results.append(item)
pathlib.Path('docs/evidence/container-pids-verification.json').write_text(json.dumps(
    dict(kernel_pids_limit_enforced=True,containers=results,
         note='pids controller only; CPU/memory cgroup limits absent and not claimed'),indent=2)+'\n')
print(json.dumps(results,indent=2))
