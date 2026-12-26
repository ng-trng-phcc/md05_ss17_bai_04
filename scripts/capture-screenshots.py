#!/usr/bin/env python3
"""Capture 14 genuine, single-window Kitty evidence views; refuse unreadable/misfocused captures."""
import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
import textwrap
import time
import uuid

ROOT=pathlib.Path(__file__).resolve().parents[1]
OUT=ROOT/'homework/session_17/exercise_04'
EV=ROOT/'docs/evidence'
RUNTIME=ROOT/'.runtime'


def read_json(name):
    return json.loads((EV/name).read_text())


def compact_json(title, source, d):
    lines=[title, 'SOURCE: '+source, 'OBSERVED VALUES (read from saved run artifact):']
    for k,v in d.items():
        if isinstance(v,dict):
            lines.append(k+':')
            for key,value in v.items():
                text=json.dumps(value,ensure_ascii=False) if isinstance(value,(dict,list)) else str(value)
                if len(text)>99:text=text[:96]+'...'
                lines.append(f'  {key}: {text}')
        elif isinstance(v,list):
            lines.append(k+':')
            for value in v[:4]:
                text=json.dumps(value,ensure_ascii=False) if isinstance(value,(dict,list)) else str(value)
                if len(text)>119:text=text[:116]+'...'
                lines.append('  '+text)
        else:
            text=str(v)
            if len(text)>100:text=text[:97]+'...'
            lines.append(f'{k}: {text}')
    return '\n'.join(lines[:37])+'\n'


def views():
    views=[]
    def add(name,title,source,text): views.append((name,title,source,text))
    baseline=(ROOT/'docs/legacy/logback-spring.xml').read_text().splitlines()
    add('01_original_tcp_appender_configuration.png','01 Original TCP appender configuration',
        'docs/legacy/logback-spring.xml','\n'.join(['ORIGINAL ASSIGNMENT FRAGMENT','SOURCE: docs/legacy/logback-spring.xml']+baseline[:22])+'\n')
    research=(ROOT/'docs/research-notes.md').read_text().splitlines()
    picked=[x for x in research if 'Internally the TCP appenders' in x or 'LMAX Disruptor' in x or 'ring buffer' in x]
    add('02_tcp_appender_internal_async_architecture.png','02 TCP appender internal async architecture',
        'docs/research-notes.md; encoder 8.1 version-matched source',
        '\n'.join(['DOCUMENTED SOURCE FINDING — NOT A TIMING CLAIM','SOURCE: docs/research-notes.md','',
                  'LogstashTcpSocketAppender','  -> Disruptor ring (default 8192)','  -> dedicated TCP writer thread','  -> socket / Logstash',
                  'appendTimeout=0: discard immediately when inner ring is full',
                  'TCP appender already asynchronous; outer AsyncAppender is a second queue.',
                  'Public encoder 8.1 API does not expose inner ring occupancy.'])+'\n')
    rec=(RUNTIME/'receiver.stdout').read_text(errors='replace') if (RUNTIME/'receiver.stdout').exists() else 'not recorded'
    add('03_controlled_slow_receiver_running.png','03 Controlled slow receiver running',
        '.runtime/receiver.stdout (actual loopback bind record)',
        'CONTROLLED RECEIVER — NOT LOGSTASH\nSOURCE: .runtime/receiver.stdout\nACTUAL START RECORD:\n'+rec[:1000]+'\nReceiver source: tests/slow-receiver/server.py\nBound to 127.0.0.1; paused before recv(); SQLite event IDs.')
    d=read_json('baseline-tcp-appender-results.json')
    add('04_baseline_logging_performance.png','04 Baseline logging performance','docs/evidence/baseline-tcp-appender-results.json',compact_json('ACTUAL BASELINE RUN', 'docs/evidence/baseline-tcp-appender-results.json',{
        'request':{k:d['request']['response'][k] for k in ('handler_ms','logging_call_ms','instance')},
        'appender_metrics':{k:d['appender_metrics'].get(k) for k in ('outer_capacity','inner_accepted','inner_append_failed','tcp_event_sent_callbacks')},
        'event_accounting':{k:d['event_accounting'].get(k) for k in ('attempted','received','unique_received','duplicates','missing','delivery_ratio')},
        'diagnostics':d.get('appender_diagnostics')}))
    d=read_json('controlled-blocking-results.json')
    add('05_blocking_queue_backpressure_reproduced.png','05 Blocking queue backpressure reproduced','docs/evidence/controlled-blocking-results.json',compact_json('ACTUAL CONTROLLED-B COMPARISON','docs/evidence/controlled-blocking-results.json',{
        'outer_queue_metrics':{k:d['metrics_during_congestion'][k] for k in ('outer_capacity','outer_queued','outer_remaining','outer_never_block')},
        'request_response':{k:d['request']['response'][k] for k in ('handler_ms','logging_call_ms')},
        'health_during_congestion':{k:read_json('application-health-results.json')['controlled-blocking'][k] for k in ('successful','failed','p95_ms')},
        'event_accounting':{k:d['event_accounting'].get(k) for k in ('attempted','unique_received','missing','duplicates')},
        'explicit_status_diagnostics':d.get('appender_diagnostics',[])[:1]}))
    final=(ROOT/'application/src/main/resources/logback-spring.xml').read_text().splitlines()
    add('06_async_appender_configuration.png','06 AsyncAppender configuration','application/src/main/resources/logback-spring.xml',
        '\n'.join(['FINAL CONFIGURATION — SOURCE FILE (appender excerpt)','SOURCE: application/src/main/resources/logback-spring.xml']+final[6:28])+'\n')
    d=read_json('async-appender-results.json')
    add('07_queue_and_discard_policy_configuration.png','07 Queue and discard policy configuration','application/src/main/resources/logback-spring.xml + actual metrics',compact_json('OUTER QUEUE POLICY / INNER COUNTERS','docs/evidence/async-appender-results.json',{
        'configuration':str((ROOT/'application/src/main/resources/logback-spring.xml').relative_to(ROOT)),
        'outer_queue_observed':{k:d['appender_metrics'].get(k) for k in ('outer_capacity','outer_queued','outer_remaining','outer_never_block','outer_discarding_threshold')},
        'inner_listener_counts':{k:d['appender_metrics'].get(k) for k in ('inner_accepted','inner_append_failed','tcp_event_sent_callbacks','tcp_send_failure_callbacks')},
        'inner occupancy':d['appender_metrics'].get('inner_occupancy')}))
    h=read_json('application-health-results.json')
    add('08_application_responsive_under_congestion.png','08 Application responsiveness under congestion','docs/evidence/application-health-results.json',compact_json('SAMPLED HEALTH REQUESTS DURING PAUSED-READ INTERVAL','docs/evidence/application-health-results.json',
        {k:{q:v[q] for q in ('successful','failed','p50_ms','p95_ms','max_ms')} for k,v in h.items()}))
    d=read_json('latency-comparison.json')
    dist=read_json('policy-latency-distributions.json')
    add('09_actual_latency_comparison.png','09 Actual latency comparison','docs/evidence/latency-comparison.json',
        compact_json('SIX COMPARABLE REQUESTS / POLICY: HANDLER LATENCY (ms)','docs/evidence/policy-latency-distributions.json',
            {k:{q:round(v['handler_distribution'][q],3) for q in ('count','min_ms','p50_ms','p95_ms','max_ms')} for k,v in dist.items()}))
    d=read_json('queue-saturation-results.json')
    add('10_queue_saturation_event_accounting.png','10 Queue saturation event accounting','docs/evidence/queue-saturation-results.json',compact_json('ACTUAL SATURATION AND ACCOUNTING','docs/evidence/queue-saturation-results.json',{
        'queue_metrics_during':{k:d['appender_metrics'].get(k) for k in ('outer_capacity','inner_accepted','inner_append_failed')},
        'event_accounting':{k:d['event_accounting'].get(k) for k in ('attempted','received','unique_received','duplicates','missing','delivery_ratio','missing_ratio','confirmed_inner_append_rejections','unaccounted_missing_beyond_confirmed_inner_rejections')},
        'observed_drop_status':d.get('appender_diagnostics',[])[:1],'missing_is_permanent_loss':False}))
    d=read_json('within-capacity-results.json')
    add('11_within_capacity_log_delivery_verified.png','11 Within-capacity delivery verified','docs/evidence/within-capacity-results.json',compact_json('CONTROLLED WITHIN-CAPACITY DELIVERY RUN','docs/evidence/within-capacity-results.json',{
        'event_accounting':{k:d['event_accounting'].get(k) for k in ('attempted','received','unique_received','missing','duplicates','delivery_ratio')},
        'shutdown':{k:d['shutdown'].get(k) for k in ('shutdown_ms','forced_kill')},'receiver_mode':d.get('workload',{}).get('receiver_mode')}))
    d=read_json('logstash-indexed-events.json')
    add('12_logstash_elasticsearch_ingestion_verified.png','12 Logstash Elasticsearch ingestion verified','docs/evidence/logstash-indexed-events.json',compact_json('REAL APP -> REAL LOGSTASH TCP -> REAL ELASTICSEARCH QUERY','docs/evidence/logstash-indexed-events.json',{
        'run_id':d.get('run_id'),'expected_events':d.get('expected_events'),'found':d.get('found'),'indices':d.get('indices'),
        'sample_event_metadata':{k:d.get('sample_events',[{}])[0].get(k) for k in ('app_name','env','event_id','level','@timestamp','request_id')},
        'pipeline_ready':d.get('logstash_pipeline_readiness',{}).get('pipeline_ready'),
        'monitoring_api_available':d.get('logstash_monitoring_api',{}).get('available'),
        'success':d.get('success')}))
    d=read_json('shutdown-drain-results.json')
    add('13_graceful_queue_shutdown_verified.png','13 Graceful queue shutdown verified','docs/evidence/shutdown-drain-results.json',compact_json('BOUNDED PROCESS SHUTDOWN OBSERVATIONS','docs/evidence/shutdown-drain-results.json',
        {v['name']:f"{v['shutdown_ms']:.3f} ms; returncode={v['process_returncode']}; forced_kill={v['forced_kill']}" for v in d}))
    summary=(EV/'verification-summary.txt').read_text() if (EV/'verification-summary.txt').exists() else 'Verification summary is generated after the final run.'
    add('14_async_logging_verification_passed.png','14 Async logging verification summary','docs/evidence/verification-summary.txt',
        'FINAL EVIDENCE SUMMARY — see exact measured JSON artefacts\nSOURCE: docs/evidence/verification-summary.txt\n'+summary)
    return views


def main():
    OUT.mkdir(parents=True,exist_ok=True)
    hashes=[]
    for name,title,source,text in views():
        text=(title+'\n'+ '\n'.join(textwrap.fill(line,width=136,replace_whitespace=False,drop_whitespace=False)
                                   if len(line)>136 else line for line in text.splitlines())+
              f'\nSOURCE FILE: {source}\nEVIDENCE VIEW: {title}\n')
        if len(text.splitlines())>38 or any(len(line)>145 for line in text.splitlines()):
            raise SystemExit(f'view exceeds readable terminal bounds: {name}')
        temp=RUNTIME/'screenshot-current.txt'
        temp.write_text(text)
        klass='ss17-bai04-evidence-'+uuid.uuid4().hex[:8]
        code='import pathlib,sys; print(pathlib.Path(sys.argv[1]).read_text(),end="",flush=True); input("\\n[recorded evidence view]\")'
        proc=subprocess.Popen(['kitty','--class',klass,'--title',title,'-o','font_size=15',
            '-o','background_opacity=1.0','-o','background=#10151d','-o','foreground=#f0f4fa',
            '-o','background_image=none','-o','window_padding_width=12','-o','confirm_os_window_close=0',
            'python3','-c',code,str(temp)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
        address=None
        try:
            for _ in range(100):
                clients=json.loads(subprocess.check_output(['hyprctl','clients','-j'],text=True))
                found=[c for c in clients if c.get('class')==klass and c.get('pid')==proc.pid]
                if found: address=found[-1]['address']; break
                time.sleep(.1)
            if not address: raise RuntimeError('dedicated Kitty evidence window did not appear')
            active={}
            for _ in range(12):
                subprocess.run(['hyprctl','eval',f'hl.dispatch(hl.dsp.window.move({{window="address:{address}",workspace="27"}}))'],capture_output=True)
                subprocess.run(['hyprctl','eval',f'hl.dispatch(hl.dsp.focus({{window="address:{address}"}}))'],capture_output=True)
                time.sleep(.2)
                active=json.loads(subprocess.check_output(['hyprctl','activewindow','-j'],text=True))
                if active.get('address')==address:break
            if active.get('address')!=address or active.get('class')!=klass:
                raise RuntimeError(f'focused evidence window mismatch; capture refused: {active.get("class")} {active.get("address")} vs {klass} {address}')
            subprocess.run(['hyprctl','eval',f'hl.dispatch(hl.dsp.window.fullscreen({{mode="maximized",action="set"}}))'],capture_output=True)
            target=OUT/name
            candidate=RUNTIME/'screenshot-candidate.png'
            ocr=''
            for attempt in range(20):
                time.sleep(.25)
                active=json.loads(subprocess.check_output(['hyprctl','activewindow','-j'],text=True))
                if active.get('address')!=address:
                    raise RuntimeError('focus changed during capture; refusing different window')
                subprocess.run(['grim','-o','eDP-1',str(candidate)],check=True)
                ocr=subprocess.run(['tesseract',str(candidate),'stdout'],check=True,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True).stdout
                first_word=re.sub(r'[^A-Za-z]','',title.split()[1] if len(title.split())>1 else title).lower()
                normalized=re.sub(r'[^a-z]','',ocr.lower())
                expected_source=re.sub(r'[^a-z]','',source.lower())
                if len(ocr.strip())>=100 and 'sourcefile' in normalized and first_word[:5] in normalized and expected_source[:12] in normalized:
                    break
            else:
                raise RuntimeError(f'OCR/readability check failed for fresh candidate {name}; previous file preserved')
            shutil.copyfile(candidate,target)
            digest=hashlib.sha256(target.read_bytes()).hexdigest()
            hashes.append(dict(file=name,sha256=digest,size_bytes=target.stat().st_size,source=source,ocr_chars=len(ocr)))
            print(f'{name} sha256={digest} size={target.stat().st_size}')
        finally:
            if address:
                subprocess.run(['hyprctl','eval',f'hl.dispatch(hl.dsp.window.close({{window="address:{address}"}}))'],check=False,capture_output=True)
            elif proc.poll() is None:
                proc.terminate()
    (EV/'screenshot-sha256.json').write_text(json.dumps(hashes,indent=2)+'\n')
    if len(hashes)!=14: raise SystemExit('refusing incomplete screenshot set')


if __name__=='__main__':
    main()
