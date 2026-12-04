#!/usr/bin/env bash
# Read-only content audit. No SSH, service changes, proof scopes or repair calls.
set -euo pipefail
exec python3 - "$@" <<'PY'
import argparse, hashlib, json, os, pathlib, subprocess, sys, tempfile
p=argparse.ArgumentParser(description='Compare bucket and per-name storectl verification on one fixed name sample/window')
p.add_argument('--storectl', required=True)
p.add_argument('--campaign', required=True, help='campaign-window JSON or window block JSON')
p.add_argument('--sample-size', type=int, default=1024)
p.add_argument('--from', dest='start', type=int)
p.add_argument('--until', type=int)
p.add_argument('--output', required=True, help='new local evidence directory')
p.add_argument('--jwt-secret', help='local signing secret; otherwise BUCKYD_TOKEN is used')
p.add_argument('--carbonserver-port', type=int, default=8080)
p.add_argument('--names', help='optional existing sorted unique text sample')
a=p.parse_args()
c=json.load(open(a.campaign))
if isinstance(c.get('target'),dict):
    cluster=c['target']['cluster']
    target='http://'+c['target']['ip']+':4242'
    donors=['http://'+s['ip']+':4242' for s in c['sources'] if s['cluster']==cluster]
else:
    target=c['target']; donors=c['donors']
period=c.get('period',{})
start=a.start if a.start is not None else period.get('from')
until=a.until if a.until is not None else period.get('until')
if not start or not until or until<=start: p.error('supply --from/--until (campaign windows can contain stale bounds)')
if not donors or not 1<=a.sample_size<=65536: p.error('need donors and sample-size 1..65536')
out=pathlib.Path(a.output);out.mkdir(mode=0o700,parents=True,exist_ok=False)
common=[a.storectl,'verify','--to',target,'--from',','.join(donors),'--window',f'{start}:{until}','--sample-size',str(a.sample_size),'--carbonserver-port',str(a.carbonserver_port)]
if a.jwt_secret:common+=['--jwt-secret',a.jwt_secret]
names=out/'names.txt'
first=['--names-out',str(names)]
if a.names:first+=['--names',a.names]
def run(label,extra):
    r=subprocess.run(common+extra,text=True,capture_output=True)
    (out/(label+'.stdout')).write_text(r.stdout)
    (out/(label+'.stderr')).write_text(r.stderr)
    if r.returncode:sys.stderr.write(r.stderr);raise SystemExit(f'{label} failed rc={r.returncode}; evidence {out}')
    rows=[json.loads(line) for line in r.stdout.splitlines() if line.startswith('{')]
    result=next((x for x in reversed(rows) if 'dirty' in x and 'names_per_second' in x),None)
    if result is None:raise SystemExit(f'{label}: missing result')
    (out/(label+'.json')).write_text(json.dumps(result,indent=2)+'\n')
    return result
scan=run('scan',first)
normal=run('per-name',['--names',str(names),'--no-scan-digest'])
equal=(scan['dirty']==normal['dirty'] and scan['names']==normal['names'] and scan['from']==normal['from'] and scan['until']==normal['until'] and scan['scan'] and not normal['scan'])
report=dict(dirty_sets_equal=bool(equal),names=scan['names'],dirty_names=len(scan['dirty']),scan_names_per_second=scan['names_per_second'],per_name_names_per_second=normal['names_per_second'],clean_buckets=scan['clean_buckets'],dirty_buckets=scan['dirty_buckets'],names_sha256=hashlib.sha256(names.read_bytes()).hexdigest(),target=target,donors=donors,window=[start,until],writes='none')
(out/'verdict.json').write_text(json.dumps(report,indent=2)+'\n')
print(json.dumps(report,sort_keys=True))
print('VERDICT dirty sets equal '+('yes' if equal else 'NO')+f"; scan {scan['names_per_second']:.0f} names/s vs per-name {normal['names_per_second']:.0f} names/s; clean buckets {scan['clean_buckets']}; dirty buckets {scan['dirty_buckets']}; writes none")
if not equal:raise SystemExit(1)
PY
