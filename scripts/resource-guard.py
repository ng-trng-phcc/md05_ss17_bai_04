#!/usr/bin/env python3
"""Host-side safety guard for rootless Docker without delegated CPU/memory cgroups.

This is a fail-closed workload monitor, NOT a kernel enforcement mechanism.
Only exact assignment container names and child processes registered by this run
are counted/stopped. Unrelated containers and processes are never signalled.
"""
import json
import os
import pathlib
import signal
import subprocess
import threading
import time


class ResourceGuard:
    def __init__(self, root, docker_host=None, min_available_mib=3072, max_assignment_rss_mib=3072,
                 max_runtime_seconds=420, interval_seconds=1, results_name='resource-guard-results.json'):
        self.root=pathlib.Path(root)
        self.docker_host=docker_host
        self.min_available=min_available_mib*1024*1024
        self.max_rss=max_assignment_rss_mib*1024*1024
        self.max_runtime=max_runtime_seconds
        self.interval=interval_seconds
        self.started=time.monotonic()
        self.active=set()
        self.stop_event=threading.Event()
        self.lock=threading.Lock()
        self.samples=[]
        self.peak_rss=0
        self.min_seen=None
        self.failure=None
        self.thread=None
        self.expected_containers=False
        self.observed_container_pids={}
        self.closed=False
        self.last_cpu_seconds=None
        self.last_cpu_timestamp=None
        self.log=self.root/'.runtime/resource-guard.jsonl'
        self.results_path=self.root/'docs/evidence'/results_name
        self.log.parent.mkdir(parents=True,exist_ok=True)
        self._write(dict(event='guard_start',timestamp=time.time(),pid=os.getpid(),
            minimum_host_available_bytes=self.min_available,maximum_assignment_rss_bytes=self.max_rss,
            max_runtime_seconds=self.max_runtime,
            scope='exact containers rikkei-ss17-bai04-* plus Java/receiver PIDs registered by this benchmark',
            enforcement='userspace RSS/MemAvailable watchdog; not cgroup enforcement'))

    def _write(self, value):
        with self.log.open('a') as f: f.write(json.dumps(value,sort_keys=True)+'\n')

    def register(self, pid):
        with self.lock:self.active.add(int(pid))

    def unregister(self, pid):
        with self.lock:self.active.discard(int(pid))

    @staticmethod
    def _tree_rss(roots, table):
        children={}
        for pid,(ppid,rss,*_) in table.items():children.setdefault(ppid,[]).append(pid)
        found=set();stack=list(roots)
        while stack:
            pid=stack.pop()
            if pid in found:continue
            found.add(pid);stack.extend(children.get(pid,[]))
        return sum(table.get(pid,(0,0))[1] for pid in found),sorted(found)

    def sample(self):
        available=None
        for line in pathlib.Path('/proc/meminfo').read_text().splitlines():
            if line.startswith('MemAvailable:'):
                available=int(line.split()[1])*1024;break
        table={}
        for p in pathlib.Path('/proc').iterdir():
            if not p.name.isdigit():continue
            try:
                stat=(p/'stat').read_text()
                close=stat.rfind(')'); fields=stat[close+2:].split()
                ppid=int(fields[1]); cpu_ticks=int(fields[11])+int(fields[12]); status=(p/'status').read_text()
                rss_kib=int(next(x for x in status.splitlines() if x.startswith('VmRSS:')).split()[1])
                table[int(p.name)]=(ppid,rss_kib*1024,cpu_ticks)
            except (OSError,ValueError,StopIteration,IndexError):continue
        roots=set()
        docker=['docker']
        env=dict(os.environ)
        if self.docker_host:env['DOCKER_HOST']=self.docker_host
        found_names=[];missing_names=[]
        for name in ('rikkei-ss17-bai04-elasticsearch','rikkei-ss17-bai04-logstash'):
            try:
                out=subprocess.check_output(docker+['inspect','--format','{{.State.Pid}}',name],
                    stderr=subprocess.DEVNULL,env=env,text=True,timeout=2).strip()
                pid=int(out)
                if pid>0:roots.add(pid);found_names.append(name)
                if pid>0:self.observed_container_pids[name]=pid
                else:missing_names.append(name)
            except (subprocess.SubprocessError,ValueError):pass
            if name not in found_names:missing_names.append(name)
        with self.lock: roots.update(self.active)
        rss,pids=self._tree_rss(roots,table)
        cpu_ticks=sum(table[pid][2] for pid in pids if pid in table)
        now_mono=time.monotonic();cpu_cores=None
        if self.last_cpu_seconds is not None and now_mono>self.last_cpu_timestamp:
            cpu_cores=max(0,(cpu_ticks-self.last_cpu_seconds)/os.sysconf('SC_CLK_TCK')/(now_mono-self.last_cpu_timestamp))
        self.last_cpu_seconds=cpu_ticks;self.last_cpu_timestamp=now_mono
        sample=dict(timestamp=time.time(),elapsed_seconds=round(time.monotonic()-self.started,3),
            host_mem_available_bytes=available,assignment_process_tree_rss_bytes=rss,
            assignment_process_tree_cpu_cores=cpu_cores,
            assignment_containers_found=sorted(set(found_names)),assignment_containers_missing=sorted(set(missing_names)),
            expected_containers_active=self.expected_containers,
            observed_root_pids=sorted(roots),observed_process_count=len(pids),
            enforcement='userspace observation only; no hard cgroup limit')
        self.peak_rss=max(self.peak_rss,rss)
        self.min_seen=available if self.min_seen is None else min(self.min_seen,available)
        self.samples.append(sample)
        return sample

    def _watch(self):
        while not self.stop_event.wait(self.interval):
            try:
                sample=self.sample()
                self._write(dict(event='resource_sample',**sample))
                if sample['host_mem_available_bytes']<self.min_available:
                    self.failure=f"host MemAvailable below {self.min_available} bytes"
                elif sample['assignment_process_tree_rss_bytes']>self.max_rss:
                    self.failure=f"assignment process-tree RSS above {self.max_rss} bytes"
                elif self.expected_containers and sample['assignment_containers_missing']:
                    self.failure='cannot observe expected assignment container process(es): '+','.join(sample['assignment_containers_missing'])
                elif self.expected_containers and sample['assignment_process_tree_rss_bytes']<=0:
                    self.failure='expected assignment process tree has no observable RSS; refusing unmonitored workload'
                elif sample['assignment_process_tree_cpu_cores'] is not None and sample['assignment_process_tree_cpu_cores']>6.0:
                    self.failure=f"assignment process-tree CPU exceeded 6.0 cores in a one-second observation"
                elif time.monotonic()-self.started>self.max_runtime:
                    self.failure=f"runtime exceeded {self.max_runtime} seconds"
                if self.failure:
                    self._write(dict(event='safety_trip',reason=self.failure,timestamp=time.time(),last_sample=sample))
                    self.stop_assignment_services()
                    return
            except Exception as exc:
                # Monitoring failing is itself a stop condition; never run blind.
                self.failure=f'resource watchdog failed: {type(exc).__name__}: {exc}'
                self._write(dict(event='safety_trip',reason=self.failure,timestamp=time.time()))
                self.stop_assignment_services();return

    def stop_assignment_services(self):
        with self.lock:pids=list(self.active)
        for pid in pids:
            try:os.kill(pid,signal.SIGTERM)
            except ProcessLookupError:pass
        env=dict(os.environ)
        if self.docker_host:env['DOCKER_HOST']=self.docker_host
        subprocess.run(['docker','compose','-p','rikkei-ss17-bai04','stop','-t','10'],
            cwd=self.root,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=20)

    def start(self):
        self.sample()
        if self.min_seen<self.min_available:
            self.failure=f'initial host MemAvailable below {self.min_available} bytes'
            self._write(dict(event='safety_trip',reason=self.failure,timestamp=time.time()))
            raise RuntimeError(self.failure)
        if self.peak_rss>self.max_rss:
            self.failure=f'initial assignment process-tree RSS above {self.max_rss} bytes'
            raise RuntimeError(self.failure)
        self.thread=threading.Thread(target=self._watch,name='ss17-bai04-resource-guard',daemon=True)
        self.thread.start()
        self._write(dict(event='guard_ready',timestamp=time.time()))

    def assert_safe(self):
        if self.failure:raise RuntimeError('assignment resource safety guard tripped: '+self.failure)

    def expect_containers(self):
        self.expected_containers=True
        sample=self.sample()
        if sample['assignment_containers_missing']:
            raise RuntimeError('resource watchdog cannot observe exact assignment containers: '+','.join(sample['assignment_containers_missing']))
        if sample['assignment_process_tree_rss_bytes']<=0:
            raise RuntimeError('resource watchdog cannot observe positive RSS for assignment container process trees')
        self._write(dict(event='assignment_containers_observed',timestamp=time.time(),sample=sample))

    def close(self):
        if self.closed:return json.loads(self.results_path.read_text())
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=3)
        sample=self.sample()
        self.min_seen=min(self.min_seen,sample['host_mem_available_bytes']) if self.min_seen is not None else sample['host_mem_available_bytes']
        self.peak_rss=max(self.peak_rss,sample['assignment_process_tree_rss_bytes'])
        report=dict(status='TRIPPED' if self.failure else 'WITHIN_USERSpace_THRESHOLDS',
            failure_reason=self.failure,minimum_mem_available_threshold_bytes=self.min_available,
            observed_minimum_mem_available_bytes=self.min_seen,
            maximum_assignment_rss_threshold_bytes=self.max_rss,
            observed_peak_assignment_rss_bytes=self.peak_rss,
            max_runtime_seconds=self.max_runtime,elapsed_seconds=round(time.monotonic()-self.started,3),
            maximum_observed_assignment_cpu_cores=max((s['assignment_process_tree_cpu_cores'] or 0 for s in self.samples),default=0),
            final_sample=sample,sample_count=len(self.samples),
            maximum_cpu_cores_observed_before_tripwire=6.0,
            enforcement='NOT KERNEL ENFORCED. JVM caps and watchdog are bounded-workload safeguards only.',
            rootless_docker_cgroup_warnings='CPU/memory/cpuset/io delegation absent; Docker reported no resource-limit support.')
        self.results_path.write_text(json.dumps(report,indent=2)+'\n')
        self._write(dict(event='guard_stop',timestamp=time.time(),report=report))
        self.closed=True
        return report
