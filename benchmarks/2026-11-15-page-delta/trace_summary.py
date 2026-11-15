#!/usr/bin/env python3
"""Join bounded Keeper trace spans by Raft index, without summing percentiles.

These are Keeper proposals, not end-to-end SQL transactions. The ring can drop
older events and excludes gateway queue time. Keep this diagnostic separate
from the uninstrumented formal matrix.
"""
import argparse
import json
from pathlib import Path

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('trace',type=Path)
p.add_argument('--output',type=Path,required=True)
a=p.parse_args()
x=json.loads(a.trace.read_text())
events=x['events']
syncs=[e for e in events if e['phase']=='Sync']
applies={e['last_index']:e for e in events if e['phase']=='Apply'}
rows=[]
for e in events:
    if e['phase']!='Commit':continue
    index=e['last_index']
    apply=applies.get(index)
    sync=next((s for s in reversed(syncs) if s['first_index']<=index<=s['last_index']),None)
    if not sync or not apply:continue
    start,end=e['start_ns'],e['end_ns']
    # Require a complete, ordered proposal; do not silently turn unmatched
    # spans into zero durations or attribute them to a convenient stage.
    if not start<=sync['start_ns']<=sync['end_ns']<=apply['start_ns']<=apply['end_ns']<=end:continue
    rows.append(dict(index=index,total_ms=(end-e['keeper_start_ns'])/1e6,
        pre_proposal_ms=(start-e['keeper_start_ns'])/1e6,
        before_sync_ms=(sync['start_ns']-start)/1e6,
        sync_ms=(sync['end_ns']-sync['start_ns'])/1e6,
        sync_to_apply_ms=(apply['start_ns']-sync['end_ns'])/1e6,
        apply_ms=(apply['end_ns']-apply['start_ns'])/1e6,
        response_ms=(end-apply['end_ns'])/1e6))
rows.sort(key=lambda r:r['total_ms'],reverse=True)
def stats(values):
    values=sorted(values)
    if not values:return None
    import math
    return dict(count=len(values),mean=sum(values)/len(values),
                **{name:values[max(0,math.ceil(len(values)*q)-1)]
                   for name,q in [('p50',.5),('p99',.99),('p999',.999),('max',1)]})
result=dict(source=str(a.trace),dropped_events=x['dropped'],retained_events=len(events),
            retained_commits=sum(e['phase']=='Commit' for e in events),matched_commits=len(rows),
            phases={k:stats([r[k] for r in rows]) for k in rows[0] if k!='index'} if rows else {},
            worst20=rows[:20],
            scope='Bounded Keeper proposal spans; pre_proposal includes admission and encoding, '
                  'before_sync includes Raft scheduling/append, sync_to_apply includes waiting for '
                  'the state lock; gateway queue and Compute are outside this trace.')
a.output.write_text(json.dumps(result,indent=2)+'\n')
print('{} / {} retained commits have complete ordered spans'.format(len(rows),result['retained_commits']))
