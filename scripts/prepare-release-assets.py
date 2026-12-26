#!/usr/bin/env python3
"""Stage exact 34 assignment Release assets; fail closed on absent/hash-invalid files."""
import hashlib
import json
import pathlib
import shutil
import sys

ROOT=pathlib.Path(__file__).resolve().parents[1]
DEST=ROOT/'release-downloads'
mapping={}
for line in (ROOT/'scripts/release-assets.txt').read_text().splitlines():
    filename=line.strip()
    if not filename:continue
    if filename.endswith('.png'):
        source=ROOT/'homework/session_17/exercise_04'/filename
    elif filename=='linux_commands.txt':source=ROOT/'homework/session_17/exercise_04/linux_commands.txt'
    elif filename=='logback-spring.xml':source=ROOT/'application/src/main/resources/logback-spring.xml'
    elif filename=='logstash.conf':source=ROOT/'logstash/pipeline/logstash.conf'
    elif filename=='docker-compose.yml':source=ROOT/'docker-compose.yml'
    elif filename in {'research-notes.md','logging-backpressure-analysis.md',
                      'async-appender-architecture.md','performance-and-delivery-report.md','verification-results.md'}:
        source=ROOT/'docs'/filename
    elif filename=='README.md':source=ROOT/'README.md'
    else:source=ROOT/'docs/evidence'/filename
    if not source.is_file():raise SystemExit('missing release asset: '+str(source))
    if filename.endswith('.png'):
        manifest=json.loads((ROOT/'docs/evidence/screenshot-sha256.json').read_text())
        item=next((x for x in manifest if x['file']==filename),None)
        if not item or hashlib.sha256(source.read_bytes()).hexdigest()!=item['sha256']:
            raise SystemExit('screenshot checksum mismatch: '+filename)
    mapping[filename]=source
if len(mapping)!=34 or len(set(mapping))!=34:raise SystemExit(f'expected exactly 34 unique names, got {len(mapping)}')
DEST.mkdir(exist_ok=True)
for filename,source in mapping.items():shutil.copyfile(source,DEST/filename)
manifest=[dict(name=name,size_bytes=(DEST/name).stat().st_size,sha256=hashlib.sha256((DEST/name).read_bytes()).hexdigest()) for name in sorted(mapping)]
(ROOT/'docs/evidence/release-asset-manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
print(f'Staged and hashed {len(manifest)} assets at {DEST}')
for row in manifest:print(row['name'],row['size_bytes'],row['sha256'])
