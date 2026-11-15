#!/usr/bin/env python3
"""Reduce only complete, paired 60-second trials produced by summarize.py."""
import argparse,json
from pathlib import Path
from statistics import median
p=argparse.ArgumentParser();p.add_argument('directory',type=Path);a=p.parse_args()
for csv in a.directory.glob('*.csv'):
 contents=csv.read_text().rstrip();csv.write_text(contents+'\n' if contents else '')
rows=json.loads((a.directory/'writes.json').read_text())
assert len({r['sqlite_sourceid'] for r in rows}) == 1
pairs={}
for r in rows:
 meta=json.loads((Path(r['artifact']).parent/'run.json').read_text())
 assert int(meta['seconds'])==60 and meta['status']=='complete'
 assert not any(meta.get(k,False) for k in ['commit_trace','perf','sync_trace','file_trace'])
 assert meta.get('snapshot_logs') is None
 assert int(meta.get('warm_seconds',5))==5
 assert r['memory_limit_hits']==0
 pairs.setdefault((r['host'],r['case'],r['artifact']),{})[r['variant']]=r
assert all(set(v)=={'main','delta','sqlite'} for v in pairs.values())
result=[]
order=['counter-b1-w1','counter-b1-w32','counter-b10-w32','partial-64k-w8','replace-1024k-w1']
for case in sorted({r['case'] for r in rows},key=lambda c:order.index(c)):
 selected=[v for (h,c,run),v in pairs.items() if c==case]
 hosts=sorted({v['main']['host'] for v in selected});assert len(hosts)==3
 entry={'case':case,'paired_trials':len(selected),'hosts':hosts,'variants':{}}
 for variant in ['main','delta','sqlite']:
  entry['variants'][variant]={}
  for field in ['tps','p99_ms','p999_ms','cpu_cores','process_write_bytes_per_txn','cgroup_peak_mib','apply_ms_per_txn','apply_command_ms_per_txn','apply_metadata_ms_per_txn','admission_wait_ms_per_txn','payload_sync_ms_per_txn','checkpoint_publish_bytes_per_txn','checkpoint_reuse_bytes_per_txn','archive_upload_bytes_per_txn','archive_build_active_equivalents','archive_upload_active_equivalents','sql_txns_per_sync','arena_end_mib','metadata_end_mib','process_lifetime_arena_peak_mib','keeper_rss_end_mib','compute_rss_end_mib']:
   host_medians=[median(v[variant][field] for v in selected if v[variant]['host']==h and field in v[variant]) for h in hosts if any(v[variant]['host']==h and field in v[variant] for v in selected)]
   if host_medians:entry['variants'][variant][field]=median(host_medians)
 for field in ['tps','p99_ms','p999_ms']:
  ratios=[v['delta'][field]/v['main'][field] for v in selected]
  entry['new_to_main_'+field]={'median':median(ratios),'min':min(ratios),'max':max(ratios)}
 fractions=[v['delta']['tps']/v['sqlite']['tps'] for v in selected]
 entry['new_to_sqlite_tps']={'median':median(fractions),'min':min(fractions),'max':max(fractions)}
 result.append(entry)
(a.directory/'comparison.json').write_text(json.dumps(result,indent=2)+'\n')
for e in result:
 v=e['variants'];print('| {} | {:.0f} | {:.0f} | {:.0f} | {:+.1f}% | {:.3f} → {:.3f} | {:.3f} → {:.3f} |'.format(e['case'],v['main']['tps'],v['delta']['tps'],v['sqlite']['tps'],100*(e['new_to_main_tps']['median']-1),v['main']['p99_ms'],v['delta']['p99_ms'],v['main']['p999_ms'],v['delta']['p999_ms']))
