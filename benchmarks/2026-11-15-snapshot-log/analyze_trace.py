#!/usr/bin/env python3
"""Join same-host monotonic spans by request ID and Raft index; keep diagnostics separate."""
import argparse
import collections
import json
import math
from pathlib import Path

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('directory',type=Path)
p.add_argument('--output',type=Path,required=True)
a=p.parse_args()
compute=json.loads((a.directory/'compute-trace.json').read_text())
keeper=json.loads((a.directory/'trace.json').read_text())
meta=json.loads((a.directory/'stdout.json').read_text())
assert compute['clock']==keeper['clock']=='CLOCK_MONOTONIC same-host only'
assert meta['regions'] == 1, 'This reducer joins one Region per process.'
window=meta['trace_window_ns']
requests=collections.defaultdict(lambda:collections.defaultdict(list))
for source in [compute,keeper]:
    for e in source['requests']:
        requests[(e['region'],tuple(e['request_id']))][e['phase']].append(e)
entries=collections.defaultdict(dict)
for e in keeper['events']:
    for index in range(e['first_index'],e['last_index']+1):
        entries[index][e['phase']]=e
batch_counts=collections.Counter(e['index'] for e in keeper['requests'] if e['phase']=='Proposal')
rows=[]
missing=collections.Counter()
retained=0
for key,phases in requests.items():
    sql=phases.get('SqlCommit',[])
    if len(sql)!=1: continue
    sql=sql[0]
    if not window[0]<=sql['start_ns']<=sql['end_ns']<=window[1]:continue
    retained+=1
    required=['ComputePrepare','ComputeRpc','ComputePublish','RpcEncode','RpcExchange','RpcDecode','ServerDecode','ServerHandle','GatewayQueue','Proposal']
    absent=[k for k in required if len(phases.get(k,[]))!=1]
    if absent:
        missing['missing_or_retried:'+','.join(absent)]+=1;continue
    q={k:phases[k][0] for k in required}
    index=q['Proposal']['index']
    r=entries[index]
    absent=[k for k in ['Commit','AppendQueue','Append','Sync','ApplyLock','Apply'] if k not in r]
    if absent:
        missing['raft:'+','.join(absent)]+=1;continue
    # Consecutive boundaries partition the SAME SQL COMMIT, with no summed
    # independent percentiles and no double-counted nested spans.
    boundaries=[
      ('capture',sql['start_ns']),
      ('prepare',q['ComputePrepare']['start_ns']),
      ('route',q['ComputeRpc']['start_ns']),
      ('rpc_encode',q['RpcEncode']['start_ns']),
      ('outbound_and_server_schedule',q['RpcExchange']['start_ns']),
      ('server_decode',q['ServerDecode']['start_ns']),
      ('server_dispatch_validate',q['ServerHandle']['start_ns']),
      ('gateway_queue',q['GatewayQueue']['start_ns']),
      ('gateway_dispatch',q['GatewayQueue']['end_ns']),
      ('admission_encode',q['Proposal']['start_ns']),
      ('raft_schedule',r['Commit']['start_ns']),
      ('append_slot_wait',r['AppendQueue']['start_ns']),
      ('append',r['Append']['start_ns']),
      ('flush_schedule',r['Append']['end_ns']),
      ('sync',r['Sync']['start_ns']),
      ('commit_to_apply',r['Sync']['end_ns']),
      ('apply_lock',r['ApplyLock']['start_ns']),
      ('apply',r['Apply']['start_ns']),
      ('raft_response',r['Apply']['end_ns']),
      ('gateway_response',r['Commit']['end_ns']),
      ('inbound_and_client_schedule',q['ServerHandle']['end_ns']),
      ('rpc_decode',q['RpcExchange']['end_ns']),
      ('receipt_validate',q['RpcDecode']['end_ns']),
      ('compute_publish',q['ComputePublish']['start_ns']),
      ('sqlite_return',q['ComputePublish']['end_ns']),
      ('end',sql['end_ns'])]
    if any(right[1]<left[1] for left,right in zip(boundaries,boundaries[1:])):
        missing['unordered']+=1;continue
    spans={left[0]:(right[1]-left[1])/1000 for left,right in zip(boundaries,boundaries[1:])}
    total=(sql['end_ns']-sql['start_ns'])/1000
    assert abs(sum(spans.values())-total)<0.001
    rows.append(dict(request_id=bytes(key[1]).hex(),index=index,batch_size=batch_counts[index],start_ns=sql['start_ns'],total_us=total,phases_us=spans,nested_request_us={name:(phases[name][0]['end_ns']-phases[name][0]['start_ns'])/1000 for name in ['Admission','RaftEncode'] if len(phases.get(name,[]))==1}))
rows.sort(key=lambda r:r['total_us'])
def stats(values):
    v=sorted(values)
    if not v:return None
    return dict(count=len(v),mean=sum(v)/len(v),**{k:v[max(0,math.ceil(len(v)*q)-1)] for k,q in [('p50',.5),('p99',.99),('p999',.999),('max',1)]})
def summarize(selected):
    if not selected:return None
    totals=sum(r['total_us'] for r in selected)
    return dict(count=len(selected),latency_us=stats(r['total_us'] for r in selected),phases={k:dict(mean_us=sum(r['phases_us'][k] for r in selected)/len(selected),share=sum(r['phases_us'][k] for r in selected)/totals) for k in selected[0]['phases_us']})
nested={}
for phase in ['ApplyCommand','MetadataWait','MetadataUpdate','MetadataCommit','ApplyComplete']:
    for cohort,selected in [('all',rows),('slowest_01pct',rows[-max(1,math.ceil(len(rows)*.001)):])]:
        values=[(entries[r['index']][phase]['end_ns']-entries[r['index']][phase]['start_ns'])/1000 for r in selected if phase in entries[r['index']]]
        if values:nested.setdefault(cohort,{})[phase]=stats(values)
for phase in ['Admission','RaftEncode']:
    for cohort,selected in [('all',rows),('slowest_01pct',rows[-max(1,math.ceil(len(rows)*.001)):])]:
        values=[r['nested_request_us'][phase] for r in selected if phase in r['nested_request_us']]
        if values:nested.setdefault(cohort,{})[phase]=stats(values)
result=dict(nested_apply_us=nested,directory=str(a.directory),scope='Diagnostic SQL COMMIT only, same host/boot. RPC gaps include OS scheduling, transport framing and instrumentation, not pure network latency. Shared batch work is experienced latency, not amortized CPU cost.',measured_sql_txns=meta['txns'],retained_sql_commits=retained,matched=len(rows),missing=missing,dropped={s:dict(events=t['dropped'],requests=t['dropped_requests']) for s,t in [('compute',compute),('keeper',keeper)]},all=summarize(rows),slowest_1pct=summarize(rows[-max(1,math.ceil(len(rows)*.01)):]),slowest_01pct=summarize(rows[-max(1,math.ceil(len(rows)*.001)):]),worst20=list(reversed(rows[-20:])),batch_sizes=stats(r['batch_size'] for r in rows))
a.output.parent.mkdir(parents=True,exist_ok=True)
a.output.write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps({k:result[k] for k in ['measured_sql_txns','retained_sql_commits','matched','missing','dropped','batch_sizes']}))
for name in ['all','slowest_01pct']:
    x=result[name]
    if x: print(name,x['latency_us'],sorted(x['phases'].items(),key=lambda x:x[1]['mean_us'],reverse=True)[:8])

if nested: print('nested_apply_us',json.dumps(nested))
