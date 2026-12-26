#!/usr/bin/env python3
"""Machine acceptance checks over recorded runtime evidence, not canned output."""
import argparse
import hashlib
import json
import pathlib
import sys
import xml.etree.ElementTree as ET

ROOT=pathlib.Path(__file__).resolve().parents[1]
EV=ROOT/'docs/evidence'


def load(file):
    return json.loads((EV/file).read_text())


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--screenshots',action='store_true')
    args=parser.parse_args()
    checks=[]
    def check(name, condition, detail=''):
        checks.append(dict(check=name,passed=bool(condition),detail=detail))
    a=load('baseline-tcp-appender-results.json')
    b=load('controlled-blocking-results.json')
    c=load('async-appender-results.json')
    s=load('queue-saturation-results.json')
    w=load('within-capacity-results.json')
    real=load('logstash-indexed-events.json')
    multi=load('multi-request-final-results.json')
    health=load('application-health-results.json')
    shutdown=load('shutdown-drain-results.json')
    final=ET.parse(ROOT/'application/src/main/resources/logback-spring.xml').getroot()
    outer=next(x for x in final.findall('appender') if x.get('name')=='ASYNC_LOGSTASH')
    refs=[x.get('ref') for x in final.find('root').findall('appender-ref')]
    check('Final XML uses stock AsyncAppender',outer.get('class')=='ch.qos.logback.classic.AsyncAppender')
    check('Exactly one wrapped TCP path',refs.count('ASYNC_LOGSTASH')==1 and 'LOGSTASH' not in refs and
          [x.get('ref') for x in outer.findall('appender-ref')]==['LOGSTASH'])
    check('Explicit nonblocking outer policy',outer.findtext('neverBlock')=='true' and outer.findtext('discardingThreshold')=='0')
    check('Finite outer shutdown timeout',0<int(outer.findtext('maxFlushTime'))<=15000)
    check('Preserved legacy literal', '<destination>logstash:5000</destination>' in (ROOT/'docs/legacy/logback-spring.xml').read_text())
    for name,run in [('A original native TCP',a),('B controlled blocking',b),('C final wrapper',c),('S saturation',s),('W within capacity',w)]:
        acct=run['event_accounting'];resp=run.get('request',{}).get('response',{})
        check(name+' genuine producer completed',run['request'].get('exit_code')==0 and resp.get('attempted')==acct['attempted'])
        check(name+' event ID accounting',acct['attempted']==acct['unique_received']+acct['missing'] and
              len(acct['missing_event_ids'])==acct['missing'] and acct['duplicates']==0 and not acct['unexpected_ids'])
        check(name+' recorded logging and request duration',resp.get('logging_call_ms',-1)>=0 and
              resp.get('handler_ms',-1)>=resp.get('logging_call_ms',0) and run['request'].get('http_round_trip_ms',0)>0)
    check('A native appender no outer',a['appender_metrics']['outer_capacity']==0)
    check('A/C equivalent workload and ring',a['workload']['attempted']==c['workload']['attempted'] and
          a['workload']['payload_bytes']==c['workload']['payload_bytes'] and a['inner_ring_capacity']==c['inner_ring_capacity']==8192)
    partial=b['metrics_during_congestion']
    check('B outer queue actually full',partial.get('outer_queued')==partial.get('outer_capacity')==64 and
          partial.get('outer_remaining')==0 and partial.get('outer_never_block') is False)
    check('B producer delay observed under selected policy',b['request']['response']['logging_call_ms']>500,
          f"measured {b['request']['response']['logging_call_ms']:.3f} ms; not attributed to original default")
    check('C default policy delivered all within-capacity backlog',c['event_accounting']['missing']==0)
    check('W all expected receiver IDs',w['event_accounting']['unique_received']==w['event_accounting']['attempted']==40)
    check('S positive inner queue rejection evidence',s['appender_metrics']['inner_append_failed']>0 and
          any('ring buffer at max capacity' in x for x in s['appender_diagnostics']))
    check('S loss permitted and honestly accounted',s['event_accounting']['missing']>0 and
          s['event_accounting']['confirmed_inner_append_rejections']>0)
    check('Multiple final producer requests during paused receiver',len(multi['request_samples'])>=6 and
          all(x.get('exit_code')==0 and x.get('response',{}).get('attempted')==20 for x in multi['request_samples']))
    check('Multiple final health checks under congestion',all(v['failed']==0 and v['successful']>=8 for v in health.values()),
          '; '.join(f"{k}: {v['successful']} ok, {v['failed']} failed" for k,v in health.items()))
    check('Multiple request run receiver IDs accounted',multi['event_accounting']['missing']==0 and multi['event_accounting']['duplicates']==0)
    check('All tracked JVMs bounded graceful SIGTERM exits',len(shutdown)>=7 and
          all(not x['forced_kill'] and x['process_returncode'] in (0,143,-15) and x['shutdown_ms']<18000 for x in shutdown))
    check('Real Logstash Elasticsearch ID and metadata query',real['success'] and real['metadata_valid'] and real['found']==40 and
          real['event_accounting']['missing_event_ids']==[] and all(i.startswith('order-service-') for i in real['indices']))
    ready=real.get('logstash_pipeline_readiness',{})
    check('Actual Logstash 7.17 TCP listener and pipeline started',ready.get('pipeline_ready') and
          ready.get('tcp_input_listener') and ready.get('pipelines_running') and
          (EV/'logstash-version.txt').read_text().strip().endswith('7.17.0'))
    api=real.get('logstash_monitoring_api',{})
    check('Optional Logstash monitoring API result honestly recorded',isinstance(api.get('available'),bool))
    check('Measured Logstash document count agrees with prior JSON evidence',real.get('found')==40 and
          real['event_accounting']['unique_received']==40 and real['event_accounting']['duplicates']==0)
    check('Resolved dependency evidence exists',(EV/'dependency-versions.txt').is_file())
    guard=load('resource-guard-results.json')
    check('Active bounded-workload watchdog stayed within thresholds',guard['status']=='WITHIN_USERSpace_THRESHOLDS' and
          guard['observed_minimum_mem_available_bytes']>=guard['minimum_mem_available_threshold_bytes'] and
          guard['observed_peak_assignment_rss_bytes']<=guard['maximum_assignment_rss_threshold_bytes'] and
          guard['maximum_observed_assignment_cpu_cores']<=6.0 and guard['sample_count']>=5 and
          guard['elapsed_seconds']<=guard['max_runtime_seconds'],
          'Userspace monitor, not kernel enforcement')
    limits=load('container-limit-verification.json')
    check('No false container quota claim',limits['kernel_cgroup_limits_enforced'] is False and
          limits['docker_inspect_hostconfig']['memory_bytes']==0 and limits['docker_inspect_hostconfig']['nano_cpus']==0)
    if limits.get('kernel_pids_limit_enforced'):
        pids=load('container-pids-verification.json')
        check('Delegated pids cap verified in actual cgroups',pids['kernel_pids_limit_enforced'] and
              all(x['actual_pids_max']=='256' and x['hostconfig_pids_limit']==256 for x in pids['containers']))
        check('Container CPU/memory remain explicitly unbounded',limits['docker_inspect_hostconfig']['memory_bytes']==0 and
              limits['docker_inspect_hostconfig']['nano_cpus']==0 and
              'NOT kernel memory or CPU enforcement' in limits['actual_safeguards'])
    supplemental_guard=load('supplement-resource-guard-results.json')
    check('Supplemental latency run had active watchdog',supplemental_guard['status']=='WITHIN_USERSpace_THRESHOLDS' and
          supplemental_guard['sample_count']>=5 and supplemental_guard['observed_minimum_mem_available_bytes']>=supplemental_guard['minimum_mem_available_threshold_bytes'] and
          supplemental_guard['observed_peak_assignment_rss_bytes']<=supplemental_guard['maximum_assignment_rss_threshold_bytes'] and
          supplemental_guard['maximum_observed_assignment_cpu_cores']<=6)
    distributions=load('policy-latency-distributions.json') if (EV/'policy-latency-distributions.json').exists() else {}
    check('Six comparable requests per policy',len(distributions)==3 and all(
          len(v['request_samples'])==6 and v['event_accounting']['attempted']==4800 and
          v['event_accounting']['unique_received']==4800 and v['event_accounting']['duplicates']==0 and
          v['event_accounting']['missing']==0 for v in distributions.values()))
    if args.screenshots:
        shots=load('screenshot-sha256.json')
        check('Fourteen authentic screenshot files',len(shots)==14 and len({x['file'] for x in shots})==14)
        for x in shots:
            p=ROOT/'homework/session_17/exercise_04'/x['file']
            check('Screenshot checksum '+x['file'],p.is_file() and hashlib.sha256(p.read_bytes()).hexdigest()==x['sha256'] and
                  p.stat().st_size==x['size_bytes'] and x['ocr_chars']>=100)
    passed=all(x['passed'] for x in checks)
    result=dict(passed=passed,checks=checks,limitations=[
        'Controlled loopback synthetic bursts only; not production 10000 EPS benchmark.',
        'No real Logstash congestion pause experiment claimed; separate controlled receiver reproduces backpressure.',
        'Public encoder 8.1 API does not expose exact inner ring occupancy.',
        'Stock AsyncAppender exposes no direct outer-drop counter. Unaccounted missing IDs are not called confirmed permanent loss.',
        'Rootless Docker cgroup delegation unavailable: JVM heaps/direct memory/processor-count bounded, no container hard memory/CPU quota claimed.',
        'Screenshot/public release checks are separately verified before final publication.'
    ])
    (EV/'acceptance-checks.json').write_text(json.dumps(result,indent=2)+'\n')
    lines=['Session 17 Exercise 04 — runtime verification',f"Overall runtime acceptance: {'PASS' if passed else 'FAIL'}",
           f"Checks: {sum(x['passed'] for x in checks)}/{len(checks)+1}",'',
           f"A baseline: {a['event_accounting']['unique_received']}/{a['event_accounting']['attempted']}; handler {a['request']['response']['handler_ms']:.3f} ms",
           f"B blocking: {b['event_accounting']['unique_received']}/{b['event_accounting']['attempted']}; handler {b['request']['response']['handler_ms']:.3f} ms",
           f"C wrapper: {c['event_accounting']['unique_received']}/{c['event_accounting']['attempted']}; handler {c['request']['response']['handler_ms']:.3f} ms",
           f"S saturation: {s['event_accounting']['unique_received']}/{s['event_accounting']['attempted']}; missing {s['event_accounting']['missing']}; duplicates {s['event_accounting']['duplicates']}",
           f"Within capacity: {w['event_accounting']['unique_received']}/40; real Logstash -> Elasticsearch {real['found']}/40",
           f"Six-request handler p50 (ms): native {distributions.get('A-native',{}).get('handler_distribution',{}).get('p50_ms')}; blocking {distributions.get('B-blocking',{}).get('handler_distribution',{}).get('p50_ms')}; wrapper {distributions.get('C-wrapper',{}).get('handler_distribution',{}).get('p50_ms')}",
           f"Multi-request final: {len(multi['request_samples'])} bursts; health {multi['health']['successful']} successful; missing {multi['event_accounting']['missing']}",
           f"Bounded graceful JVM shutdowns: {sum(not x['forced_kill'] for x in shutdown)}/{len(shutdown)}",
           f"Rootless host cgroup: no kernel CPU/memory quota; guard min MemAvailable {guard['observed_minimum_mem_available_bytes']/1048576:.0f} MiB; assignment peak RSS {guard['observed_peak_assignment_rss_bytes']/1048576:.0f} MiB; {guard['sample_count']} samples",'',
           'Missing at deadline != automatically proven permanent loss.',
           'Full check details: docs/evidence/acceptance-checks.json',
           'Wrapper was not faster than native in the six-request samples; results are bounded workstation tests.',
           'No production-throughput or zero-log-loss guarantee; JVM/watchdog bounds are not kernel container quotas.']
    (EV/'verification-summary.txt').write_text('\n'.join(lines)+'\n')
    for c in checks:
        print(('PASS ' if c['passed'] else 'FAIL ')+c['check'])
    return 0 if passed else 1


if __name__=='__main__':
    raise SystemExit(main())
