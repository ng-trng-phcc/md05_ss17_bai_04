#!/usr/bin/env python3
"""Bounded end-to-end receiver experiment. Artifacts contain measurements, never canned PASS."""
import argparse
import concurrent.futures
import datetime
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import uuid
import importlib.util
import atexit

ROOT = pathlib.Path(__file__).resolve().parents[1]
EV = ROOT / 'docs/evidence'
RUN = ROOT / '.runtime'
API = 'http://127.0.0.1:18004'
CONTROL = 'http://127.0.0.1:15114'
_guard_spec=importlib.util.spec_from_file_location('resource_guard',ROOT/'scripts/resource-guard.py')
_guard_mod=importlib.util.module_from_spec(_guard_spec);_guard_spec.loader.exec_module(_guard_mod)
GUARD=None


def request(url, data=None, timeout=5):
    req = urllib.request.Request(url, data=data, method='POST' if data is not None else 'GET',
                                 headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.load(resp)


def wait_url(url, seconds=25):
    end = time.monotonic()+seconds
    while time.monotonic() < end:
        try:
            return request(url, timeout=1)
        except Exception:
            time.sleep(.2)
    raise RuntimeError(f'readiness deadline exceeded: {url}')


def logstash_stats():
    """Optional Monitoring API snapshot; API failure is reported, not hidden."""
    env=dict(os.environ)
    if not env.get('DOCKER_HOST') and pathlib.Path(f'/run/user/{os.getuid()}/docker.sock').exists():
        env['DOCKER_HOST']=f'unix:///run/user/{os.getuid()}/docker.sock'
    try:
        result=subprocess.run(['docker','exec','rikkei-ss17-bai04-logstash','curl','-fsS',
            '--noproxy','*','--max-time','2','http://127.0.0.1:9600/_node/stats'],env=env,
            capture_output=True,text=True,timeout=4)
        if result.returncode==0:return dict(available=True,stats=json.loads(result.stdout))
        return dict(available=False,transport='docker exec to container loopback',
                    error=result.stderr[-300:] or ('curl exit '+str(result.returncode)))
    except (subprocess.SubprocessError,json.JSONDecodeError) as exc:
        return dict(available=False,transport='docker exec to container loopback',error=repr(exc))


def logstash_pipeline_ready():
    env=dict(os.environ)
    if not env.get('DOCKER_HOST') and pathlib.Path(f'/run/user/{os.getuid()}/docker.sock').exists():
        env['DOCKER_HOST']=f'unix:///run/user/{os.getuid()}/docker.sock'
    started=subprocess.check_output(['docker','inspect','--format','{{.State.StartedAt}}',
        'rikkei-ss17-bai04-logstash'],env=env,text=True,timeout=4).strip()
    logs=subprocess.check_output(['docker','logs','--since',started,'rikkei-ss17-bai04-logstash'],
        env=env,stderr=subprocess.STDOUT,text=True,timeout=5)
    listener=('Starting tcp input listener' in logs and '0.0.0.0:5000' in logs)
    pipeline=('Pipelines running' in logs and listener)
    return dict(container='rikkei-ss17-bai04-logstash',started_at=started,
        fresh_start_logs_only=True,pipeline_ready=bool(pipeline),
        tcp_input_listener=bool(listener),
        pipelines_running=bool('Pipelines running' in logs),last_log_lines=logs.splitlines()[-14:])


def wait_logstash_pipeline_ready(seconds=120):
    end=time.monotonic()+seconds;last=None
    while time.monotonic()<end:
        if GUARD:GUARD.assert_safe()
        try:
            last=logstash_pipeline_ready()
            if last['pipeline_ready']:
                last['monitoring_api']=logstash_stats()
                return last
        except (subprocess.SubprocessError,json.JSONDecodeError) as exc:
            last=repr(exc)
        time.sleep(1)
    raise RuntimeError(f'Logstash TCP listener/pipeline startup deadline exceeded: {last}')


def controlled(call):
    outcome = {'call': call}
    before=time.monotonic()
    try:
        result = subprocess.run(['curl', '-fsS', '--max-time', '30', '-X', 'POST',
            API+'/api/logs/burst?run_id='+call['run_id']+'&count='+str(call['count'])+
            '&payloadBytes='+str(call['payload'])+'&rate='+str(call.get('rate', 0))],
            capture_output=True, text=True, timeout=33)
        outcome.update(exit_code=result.returncode, stdout=result.stdout,
                       stderr=result.stderr[-3000:], timed_out=False)
        if result.returncode == 0:
            outcome['response'] = json.loads(result.stdout)
    except subprocess.TimeoutExpired:
        outcome.update(exit_code=124, timed_out=True,
                       timeout_note='Client safety timeout; not counted as an application success')
    outcome['http_round_trip_ms']=(time.monotonic()-before)*1000
    return outcome


def start_receiver():
    db = RUN/'events.sqlite3'
    for candidate in (db, pathlib.Path(str(db)+'.summary.json')):
        candidate.unlink(missing_ok=True)
    f = (RUN/'receiver.stdout').open('w')
    p = subprocess.Popen([sys.executable, str(ROOT/'tests/slow-receiver/server.py'),
                          '--database', str(db), '--max-seconds', '260'],
                         stdout=f, stderr=subprocess.STDOUT, start_new_session=True)
    (RUN/'receiver.pid').write_text(str(p.pid))
    if GUARD:GUARD.register(p.pid)
    wait_url(CONTROL)
    return p, db, f


def start_app(config, name, outer=8192, inner=8192, destination='127.0.0.1:15104'):
    env = dict(os.environ, JAVA_TOOL_OPTIONS='-XX:ActiveProcessorCount=2 -Xms96m -Xmx320m',
               SPRING_PROFILES_ACTIVE='lab', APP_LOGGING_LOGSTASH_DESTINATION=destination,
               APP_LOGGING_OUTER_SIZE=str(outer), APP_LOGGING_RING_SIZE=str(inner))
    logfile = (RUN/(name+'.log')).open('w')
    p = subprocess.Popen(['java','-jar',str(ROOT/'application/target/logging-profile-demo.jar'),
                          '--logging.config='+str(config), '--server.port=18004'],
                         cwd=ROOT, env=env, stdout=logfile, stderr=subprocess.STDOUT,
                         start_new_session=True)
    (RUN/(name+'.pid')).write_text(str(p.pid))
    if GUARD:GUARD.register(p.pid)
    try:
        wait_url(API+'/health')
    except Exception:
        stop_app(p,logfile,name)
        raise
    return p, logfile


def stop_app(proc, logfile, name):
    before = time.monotonic()
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=18)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3)
    logfile.flush(); logfile.close()
    if GUARD:GUARD.unregister(proc.pid)
    text=(RUN/(name+'.log')).read_text(errors='replace') if (RUN/(name+'.log')).exists() else ''
    counters=[json.loads(line.split('LAB_FINAL_COUNTERS ',1)[1]) for line in text.splitlines()
              if line.startswith('LAB_FINAL_COUNTERS ')]
    return dict(name=name, shutdown_ms=(time.monotonic()-before)*1000,
                process_returncode=proc.returncode, bounded_wait_seconds=18,
                forced_kill=proc.returncode == -signal.SIGKILL,
                final_listener_counters=counters[-1] if counters else None,
                logger_context_shutdown='Spring graceful shutdown hook requested with SIGTERM; inspect console diagnostics and receiver accounting')


def receiver_state():
    return request(CONTROL)


def collect(db, runs):
    deadline=time.monotonic()+30
    while True:
        # Control GET commits the receiver's bounded SQLite transaction before another
        # connection performs the ID query. Without this, recent rows were invisible.
        request(CONTROL)
        result=json.loads(subprocess.check_output([sys.executable,
            str(ROOT/'scripts/verify-event-delivery.py'),str(db),json.dumps(runs)],text=True))
        if result['unique_received'] >= result['attempted'] or time.monotonic() >= deadline:
            result['drain_observation_deadline_seconds']=30
            return result
        time.sleep(.2)


def reconcile(delivery,shutdown,metrics):
    counters=shutdown.get('final_listener_counters') or metrics
    failed=counters.get('inner_append_failed',0)
    delivery['confirmed_inner_append_rejections']=failed
    delivery['outer_drop_counter']='not exposed by stock Logback AsyncAppender; no fabricated counter'
    delivery['outer_queued_at_pre_shutdown_snapshot']=metrics.get('outer_queued')
    delivery['inner_exact_pending']='not exposed by public encoder 8.1 API'
    delivery['unaccounted_missing_beyond_confirmed_inner_rejections']=max(0,delivery['missing']-failed)
    delivery['note']='Unaccounted includes possible outer drops and unobservable in-flight/shutdown state; not a confirmed permanent-loss counter.'
    return delivery


def wait_health_samples(seconds=2.0):
    samples=[]; end=time.monotonic()+seconds
    while time.monotonic()<end:
        now=time.monotonic()
        try:
            r=request(API+'/health',timeout=.7)
            samples.append(dict(ok=r.get('status')=='UP',instance=r.get('instance'),latency_ms=(time.monotonic()-now)*1000))
        except Exception as exc:
            samples.append(dict(ok=False,error=str(exc),latency_ms=(time.monotonic()-now)*1000))
        time.sleep(.08)
    ordered=sorted(x['latency_ms'] for x in samples)
    return dict(samples=samples,successful=sum(x['ok'] for x in samples),failed=sum(not x['ok'] for x in samples),
                p50_ms=ordered[len(ordered)//2] if ordered else None,
                p95_ms=ordered[min(len(ordered)-1,int(len(ordered)*.95))] if ordered else None,
                max_ms=max(ordered) if ordered else None)


def save(path, data):
    (EV/path).write_text(json.dumps(data,indent=2,sort_keys=True)+'\n')


def elasticsearch_check(run_id, expected):
    url='http://127.0.0.1:9200/order-service-*/_search?size=50'
    body=json.dumps({'query':{'term':{'run_id.keyword':run_id}},'sort':[{'event_id.keyword':'asc'}]}).encode()
    deadline=time.monotonic()+18
    last={}
    while True:
        env=dict(os.environ)
        if not env.get('DOCKER_HOST') and pathlib.Path(f'/run/user/{os.getuid()}/docker.sock').exists():
            env['DOCKER_HOST']=f'unix:///run/user/{os.getuid()}/docker.sock'
        output=subprocess.check_output(['docker','exec','rikkei-ss17-bai04-elasticsearch','curl','-fsS',
            '--max-time','4','-H','Content-Type: application/json','-X','POST',url,'-d',body.decode()],
            env=env,text=True,timeout=7)
        last=json.loads(output)
        hits=last.get('hits',{}).get('hits',[])
        if len(hits)>=expected or time.monotonic()>=deadline: break
        time.sleep(.4)
    hits=last.get('hits',{}).get('hits',[])
    ids=[h.get('_source',{}).get('event_id') for h in hits]
    expected_ids={f'{run_id}-{i}' for i in range(expected)}
    metadata_ok=all(h.get('_source',{}).get('app_name')=='order-service' and
                    h.get('_source',{}).get('env')=='production' and
                    h.get('_source',{}).get('level')=='INFO' and
                    h.get('_source',{}).get('request_id')==run_id and
                    h.get('_source',{}).get('@timestamp') and
                    h.get('_source',{}).get('message','').startswith('BACKPRESSURE_PROBE') for h in hits)
    return dict(run_id=run_id,expected_events=expected,index_pattern='order-service-*',
                elasticsearch_version='7.17.0',found=len(hits),total=last.get('hits',{}).get('total'),
                indices=sorted({h.get('_index') for h in hits}),sample_events=[h.get('_source') for h in hits[:3]],
                event_accounting=dict(attempted=expected,received=len(ids),unique_received=len(set(ids)&expected_ids),
                                      duplicates=len(ids)-len(set(ids)),missing_event_ids=sorted(expected_ids-set(ids))),
                metadata_valid=bool(hits) and metadata_ok,
                query_took_ms=last.get('took'),success=set(ids)==expected_ids and len(ids)==expected and metadata_ok)


def distribution(values):
    ordered=sorted(values)
    return dict(count=len(ordered),min_ms=min(ordered),p50_ms=ordered[len(ordered)//2],
                p95_ms=ordered[min(len(ordered)-1,int(len(ordered)*.95))],max_ms=max(ordered))


def multi_request_trials(config,db):
    """Final XML with default capacities: six real logging requests and concurrent health.

    A 1,600 x 8KiB preload ensures pending inner events while TCP reading is paused.
    All extra attempts have separate explicit IDs and are accounted independently.
    """
    proc,lf=start_app(config,'multi-request-final')
    run='multi-final-'+uuid.uuid4().hex[:8]
    runs={run:1600}
    before=time.monotonic()
    request(CONTROL,json.dumps({'mode':'paused','seconds':4}).encode())
    try:
        preload=controlled(dict(run_id=run,count=1600,payload=8192))
        samples=[];queue=[]
        for i in range(6):
            r=run+'-probe'+str(i);runs[r]=20
            samples.append(controlled(dict(run_id=r,count=20,payload=256)))
            queue.append(request(API+'/api/logs/metrics'))
            time.sleep(.13)
        health=wait_health_samples(.9)
        while time.monotonic()-before<4:
            time.sleep(.05)
        request(CONTROL,json.dumps({'mode':'normal'}).encode())
        request(API+'/api/logs/quiesce',b'{}')
        final_metrics=request(API+'/api/logs/metrics')
        shutdown=stop_app(proc,lf,'multi-request-final')
        proc=None
        delivery=reconcile(collect(db,runs),shutdown,final_metrics)
        values=[s['http_round_trip_ms'] for s in samples]
        return dict(runs=runs,preload=preload,request_samples=samples,
                    http_round_trip_distribution=distribution(values),health=health,queue_samples=queue,
                    final_metrics=final_metrics,shutdown=shutdown,event_accounting=delivery,
                    pause_seconds=4,default_outer_capacity=8192,default_inner_capacity=8192)
    finally:
        request(CONTROL,json.dumps({'mode':'normal'}).encode())
        if proc is not None:stop_app(proc,lf,'multi-request-final-cleanup')


def main():
    global GUARD
    p=argparse.ArgumentParser()
    p.add_argument('--events',type=int,default=1800)
    p.add_argument('--payload',type=int,default=4096)
    p.add_argument('--drain-seconds',type=float,default=5)
    args=p.parse_args()
    if not 100 <= args.events <= 8000 or not 256 <= args.payload <= 8192 or not 1 <= args.drain_seconds <= 12:
        raise SystemExit('Unsafe workload parameters; bounds are 100..8000 events, 256..8192 bytes, 1..12 s')
    EV.mkdir(parents=True,exist_ok=True); RUN.mkdir(exist_ok=True)
    docker=['docker']
    if not os.environ.get('DOCKER_HOST') and pathlib.Path(f'/run/user/{os.getuid()}/docker.sock').exists():
        os.environ['DOCKER_HOST']=f'unix:///run/user/{os.getuid()}/docker.sock'
    GUARD=_guard_mod.ResourceGuard(ROOT,docker_host=os.environ.get('DOCKER_HOST'),
        min_available_mib=3072,max_assignment_rss_mib=3072,max_runtime_seconds=420,interval_seconds=1)
    GUARD.start()
    atexit.register(GUARD.close)
    warnings=subprocess.check_output(docker+['info','--format','{{json .Warnings}}'],text=True,timeout=5)
    user_cg=subprocess.check_output(['systemctl','show',f'user@{os.getuid()}.service','-p','ControlGroup','--value'],text=True).strip()
    delegated=pathlib.Path('/sys/fs/cgroup'+user_cg+'/cgroup.controllers').read_text().split()
    limits_available=('cpu' in delegated and 'memory' in delegated and 'pids' in delegated and
                      'No memory limit support' not in warnings and 'No cpu cfs quota support' not in warnings)
    compose=docker+['compose']
    pids_available='pids' in delegated
    if limits_available:
        compose+=['-f','docker-compose.yml']
        resource_mode='kernel-cpu-memory-pids'
    elif pids_available:
        compose+=['-f','docker-compose.yml','-f','docker-compose.rootless-bounded.yml']
        resource_mode='kernel-pids-plus-JVM-and-userspace-CPU-memory-guard'
    else:
        compose+=['-f','docker-compose.yml','-f','docker-compose.rootless-no-controller.yml']
        resource_mode='JVM-and-userspace-watchdog-only-no-kernel-container-limits'
    if not limits_available:
        (EV/'resource-guard-policy.json').write_text(json.dumps(dict(
            kernel_container_limits='unavailable: user-manager delegated controllers='+','.join(delegated),
            docker_info_warnings=json.loads(warnings),
            selected_mode='safe bounded application/JVM workload with active host MemAvailable and assignment-process-RSS watchdog',
            thresholds=dict(min_mem_available_mib=3072,max_assignment_process_tree_rss_mib=3072,max_runtime_seconds=420),
            explicitly_not_equivalent_to_kernel_cgroup_enforcement=True,
            resource_override='resource overlay selected only after controller inspection; optional full quota overlay is not activated'),indent=2)+'\n')
    GUARD.assert_safe()
    subprocess.run(compose+['-p','rikkei-ss17-bai04','up','-d','--wait'],cwd=ROOT,check=True,timeout=180)
    GUARD.expect_containers()
    GUARD.assert_safe()
    if limits_available:
        enforce=ROOT/'scripts/verify-container-limits.py'
        subprocess.run([sys.executable,str(enforce)],cwd=ROOT,check=True,timeout=20,env=os.environ)
    else:
        (EV/'container-limit-verification.json').write_text(json.dumps(dict(
            kernel_cgroup_limits_enforced=False,reason='delegated user slice lacks cpu and memory; docker info warns no limit support',
            actual_safeguards='JVM heap/direct-memory/processor settings, finite workload and queues, watchdog thresholds; not a kernel limit',
            docker_inspect_hostconfig=dict(memory_bytes=0,nano_cpus=0,pids_limit=(256 if pids_available else 0)),
            selected_compose_resource_mode=resource_mode,
            warning='Docker stats 0B/0B is not zero RSS and is not evidence of a kernel limit'),indent=2)+'\n')
        if pids_available:
            subprocess.run([sys.executable,str(ROOT/'scripts/verify-container-pids.py')],cwd=ROOT,check=True,timeout=20,env=os.environ)
    ready_stats=wait_logstash_pipeline_ready(seconds=120)
    save('logstash-readiness.json',ready_stats)
    receiver,db,rf=start_receiver()
    GUARD.assert_safe()
    result={}; all_shutdown=[]; health={}; comparison={}; runs={};proc=None;lf=None
    configs=[('baseline-tcp',ROOT/'docs/legacy/logback-baseline.xml',8192,8192,1600),
             ('controlled-blocking',ROOT/'docs/experiments/logback-blocking.xml',64,64,1600),
             ('async-wrapper',ROOT/'application/src/main/resources/logback-spring.xml',8192,8192,1600),
             ('saturation-async',ROOT/'application/src/main/resources/logback-spring.xml',64,64,args.events),
             ('within-capacity-async',ROOT/'application/src/main/resources/logback-spring.xml',8192,8192,40)]
    try:
        for name,config,outer,inner,count in configs:
            GUARD.assert_safe()
            proc,lf=start_app(config,name,outer=outer,inner=inner)
            run=name+'-'+uuid.uuid4().hex[:8]
            runs[run]=count
            paused=name!='within-capacity-async'
            pause_end=time.monotonic()+4 if paused else 0
            if paused:
                request(CONTROL,json.dumps({'mode':'paused','seconds':4}).encode())
            if name=='controlled-blocking':
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future=pool.submit(controlled,dict(run_id=run,count=count,payload=8192))
                    time.sleep(.9)
                    health[name]=wait_health_samples(1.3)
                    try:
                        partial=request(API+'/api/logs/metrics',timeout=2)
                    except Exception as exc: partial={'metrics_error':str(exc)}
                    time.sleep(max(0,pause_end-time.monotonic()))
                    request(CONTROL,json.dumps({'mode':'normal'}).encode())
                    outcome=future.result(timeout=28)
            elif name=='saturation-async':
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future=pool.submit(controlled,dict(run_id=run,count=count,payload=8192))
                    time.sleep(.9)
                    health[name]=wait_health_samples(1.3)
                    partial=request(API+'/api/logs/metrics',timeout=2)
                    time.sleep(max(0,pause_end-time.monotonic()))
                    request(CONTROL,json.dumps({'mode':'normal'}).encode())
                    outcome=future.result(timeout=28)
            elif name in ('baseline-tcp','async-wrapper'):
                outcome=controlled(dict(run_id=run,count=count,payload=8192))
                time.sleep(max(0,pause_end-time.monotonic()))
                request(CONTROL,json.dumps({'mode':'normal'}).encode())
            elif name=='within-capacity-async':
                outcome=controlled(dict(run_id=run,count=count,payload=256))
            else: outcome={}
            try:
                request(API+'/api/logs/quiesce',b'{}')
            except Exception:
                pass
            metrics=request(API+'/api/logs/metrics')
            log_path=RUN/(name+'.log')
            pre_shutdown_log=log_path.read_text(errors='replace') if log_path.exists() else ''
            shutdown=stop_app(proc,lf,name)
            all_shutdown.append(shutdown)
            proc=None
            pre_shutdown_log=log_path.read_text(errors='replace') if log_path.exists() else pre_shutdown_log
            end=time.monotonic()+args.drain_seconds
            while time.monotonic()<end:
                time.sleep(.1)
            delivery=reconcile(collect(db,{run:count}),shutdown,metrics)
            result[name]=dict(configuration=str(config.relative_to(ROOT)),outer_capacity=outer,inner_ring_capacity=inner,
                workload=dict(run_id=run,attempted=count,payload_bytes=256 if name=='within-capacity-async' else 8192,producer_concurrency=1,
                              receiver_mode='read paused for 4 seconds, then resumed' if paused else 'normal reader',drain_deadline_seconds=args.drain_seconds),
                request=outcome,appender_metrics=metrics,metrics_during_congestion=(partial if name in ('controlled-blocking','saturation-async') else None),
                event_accounting=delivery,receiver=receiver_state(),shutdown=shutdown,
                appender_diagnostics=[line.strip() for line in pre_shutdown_log.splitlines() if 'Dropped ' in line or 'ERROR' in line])
            if name=='baseline-tcp': save('baseline-tcp-appender-results.json',result[name])
            elif name=='controlled-blocking': save('controlled-blocking-results.json',result[name])
            elif name=='async-wrapper': save('async-appender-results.json',result[name])
            elif name=='saturation-async': save('queue-saturation-results.json',result[name])
            elif name=='within-capacity-async': save('within-capacity-results.json',result[name])
            GUARD.assert_safe()
        for name in ('baseline-tcp','async-wrapper'):
            item=result[name]
            comparison[name]=dict(request_ms=(item['request'].get('response') or {}).get('handler_ms'),
                                  logging_call_ms=(item['request'].get('response') or {}).get('logging_call_ms'),
                                  delivered=item['event_accounting']['unique_received'],
                                  attempted=item['event_accounting']['attempted'])
        comparison.update(metadata=dict(event_count=1600,payload_bytes=8192,receiver_pause_seconds=4,
              external_observation='one process and identical TCP receiver, sequential configuration trials; startup/network/cache state can differ'))
        save('latency-comparison.json',comparison)
        save('event-delivery-comparison.json',{k:v['event_accounting'] for k,v in result.items()})
        save('application-health-results.json',health)
        save('shutdown-drain-results.json',all_shutdown)
        save('receiver-run-results.json',result)
        multi=multi_request_trials(ROOT/'application/src/main/resources/logback-spring.xml',db)
        GUARD.assert_safe()
        if not limits_available and pids_available:
            pids=json.loads((EV/'container-pids-verification.json').read_text())
            (EV/'container-limit-verification.json').write_text(json.dumps(dict(
                kernel_cgroup_limits_enforced=False,kernel_pids_limit_enforced=pids['kernel_pids_limit_enforced'],
                reason='cpu and memory controllers not delegated; pids controller is delegated and verified',
                actual_safeguards='kernel PID cap plus JVM heap/direct-memory caps and active userspace MemAvailable/RSS/CPU/runtime watchdog; NOT kernel memory or CPU enforcement',
                selected_compose_resource_mode=resource_mode,
                docker_inspect_hostconfig=dict(memory_bytes=0,nano_cpus=0,pids_limit=256),
                actual_pids_cgroup_values=pids['containers'],warning='Docker stats 0B/0B is not zero RSS'),indent=2)+'\n')
        save('multi-request-final-results.json',multi)
        health['default-final-multiple-requests']=multi['health']
        comparison['default-final-http-round-trips']=multi['http_round_trip_distribution']
        all_shutdown.append(multi['shutdown'])
        save('application-health-results.json',health)
        save('latency-comparison.json',comparison)
        # Independent real Elastic path, not the local TCP receiver. Do not create
        # documents by hand: these are actual application SLF4J records.
        proc,lf=start_app(ROOT/'application/src/main/resources/logback-spring.xml','real-logstash',
                          destination='127.0.0.1:15004')
        real_run='logstash-integration-'+uuid.uuid4().hex[:8]
        real_request=controlled(dict(run_id=real_run,count=40,payload=256))
        request(API+'/api/logs/quiesce',b'{}')
        real_shutdown=stop_app(proc,lf,'real-logstash')
        proc=None
        indexed=elasticsearch_check(real_run,40)
        indexed.update(request=real_request,shutdown=real_shutdown,
                       logstash_pipeline_readiness=logstash_pipeline_ready(),
                       logstash_monitoring_api=logstash_stats(),
                       elasticsearch_query_transport='docker exec to assignment-local Elasticsearch loopback:9200; avoids host rootless port forward')
        indexed['logstash_version']=(EV/'logstash-version.txt').read_text().strip().split()[-1]
        save('logstash-indexed-events.json',indexed)
        all_shutdown.append(real_shutdown)
        save('shutdown-drain-results.json',all_shutdown)
        GUARD.assert_safe()
        (EV/'baseline-tcp-appender-results.json').exists()
        return 0
    finally:
        try:
            if proc is not None and proc.poll() is None:
                stop_app(proc,lf,'failed-trial-cleanup')
            if receiver.poll() is None:
                receiver.send_signal(signal.SIGTERM)
                try: receiver.wait(timeout=3)
                except subprocess.TimeoutExpired: receiver.kill(); receiver.wait(timeout=2)
            rf.close()
            (RUN/'receiver.pid').unlink(missing_ok=True)
        finally:
            if GUARD:
                report=GUARD.close()
                if report['status']=='TRIPPED':
                    print('RESOURCE SAFETY WATCHDOG TRIPPED: '+str(report['failure_reason']),file=sys.stderr)
                    raise RuntimeError('Resource safety watchdog tripped; recorded guard report.')


if __name__=='__main__':
    try: raise SystemExit(main())
    except Exception as exc:
        print(f'LABORATORY EXPERIMENT INCOMPLETE: {type(exc).__name__}: {exc}',file=sys.stderr)
        raise
