#!/usr/bin/env python3
"""Fail unless Docker actually applies the requested cgroup limits to both containers."""
import json
import os
import pathlib
import subprocess
import time

env=dict(os.environ)
if 'DOCKER_HOST' not in env and pathlib.Path(f'/run/user/{os.getuid()}/docker.sock').exists():
    env['DOCKER_HOST']=f'unix:///run/user/{os.getuid()}/docker.sock'

results=[]
for name in ('rikkei-ss17-bai04-elasticsearch','rikkei-ss17-bai04-logstash'):
    data=json.loads(subprocess.check_output(['docker','inspect',name],env=env,text=True,timeout=4))[0]
    host=data['HostConfig']; pid=data['State']['Pid']
    cg=pathlib.Path(f'/proc/{pid}/cgroup').read_text()
    # Locate the unified cgroup path in the host cgroup2 mount.
    path=cg.split('0::',1)[1].strip()
    base=pathlib.Path('/sys/fs/cgroup'+path)
    values={k:(base/k).read_text().strip() if (base/k).exists() else None
            for k in ('memory.max','cpu.max','pids.max')}
    result=dict(name=name,hostconfig_memory_bytes=host.get('Memory'),hostconfig_nano_cpus=host.get('NanoCpus'),
        hostconfig_pids_limit=host.get('PidsLimit'),container_cgroup=str(base),cgroup_values=values)
    if host.get('Memory',0)<1_000_000_000 or host.get('NanoCpus',0)<1 or host.get('PidsLimit',0)<1:
        raise SystemExit('Requested host config limit not applied: '+json.dumps(result))
    if not values['memory.max'] or values['memory.max']=='max' or int(values['memory.max'])!=host['Memory']:
        raise SystemExit('Kernel memory.max does not match configured limit: '+json.dumps(result))
    if not values['cpu.max'] or values['cpu.max']=='max 100000':
        raise SystemExit('Kernel cpu.max is unlimited: '+json.dumps(result))
    quota,period=map(int,values['cpu.max'].split())
    if quota<=0 or period<=0 or quota/period>1.01:
        raise SystemExit('Kernel cpu.max does not enforce requested <=1 CPU: '+json.dumps(result))
    if not values['pids.max'] or values['pids.max']=='max' or int(values['pids.max'])!=host['PidsLimit']:
        raise SystemExit('Kernel pids.max does not match configured limit: '+json.dumps(result))
    results.append(result)
pathlib.Path('docs/evidence/container-limit-verification.json').write_text(json.dumps(
    dict(kernel_cgroup_limits_enforced=True,containers=results),indent=2)+'\n')
print(json.dumps(results,indent=2))
