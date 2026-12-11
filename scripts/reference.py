"""Independent baseline/fixture checks; not a replacement for the Spark pipeline."""
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter, defaultdict
import csv, json, gzip, hashlib

def sha(path):
    with open(path,'rb') as f: return hashlib.file_digest(f,'sha256').hexdigest() if hasattr(hashlib,'file_digest') else _sha(f)
def _sha(f):
    h=hashlib.sha256()
    for b in iter(lambda:f.read(1024*1024),b''): h.update(b)
    return h.hexdigest()
def verify(directory):
    d=Path(directory); m=json.loads((d/'MANIFEST.json').read_text())
    assert m['sha256'], 'empty manifest'
    for file,h in m['sha256'].items():
        assert Path(file).name==file, 'invalid manifest name'
        assert sha(d/file)==h, f'SHA mismatch: {file}'
    return m

def timestamp(v):
    if not isinstance(v,str): raise ValueError('timestamp type')
    dt=datetime.fromisoformat(v.replace('Z','+00:00'))
    if dt.tzinfo is None or dt.utcoffset().total_seconds()!=0 or dt.microsecond%1000: raise ValueError('UTC/ms required')
    return dt.astimezone(timezone.utc)

def clean_rows(raw,inventory,start,end):
    """Returns accepted events iterator, exact quality counts via mutable dict; normalized UTC."""
    with open(inventory,newline='',encoding='utf-8-sig') as f: cells={r['cell_id']:r['region_id'] for r in csv.DictReader(f)}
    quality=Counter(input_rows=0,valid_rows=0,duplicate_rows=0,rejected_rows=0); rejected=Counter(); seen=set()
    def gen():
        opener=gzip.open if str(raw).endswith('.gz') else open
        with opener(raw,'rt',encoding='utf-8') as f:
            for line in f:
                quality['input_rows']+=1
                try: r=json.loads(line)
                except ValueError: rejected['MALFORMED_JSON']+=1; quality['rejected_rows']+=1; continue
                try:
                    if not isinstance(r,dict): raise ValueError('INVALID_FIELD_TYPE')
                    fields=('event_id','subscriber_id','cell_id','start_ts','end_ts','outcome','schema_version')
                    if any(k not in r or r[k] is None or r[k]=='' for k in fields): raise ValueError('MISSING_FIELD')
                    if any(not isinstance(r[k],str) for k in fields[:-1]) or type(r['schema_version']) is not int: raise ValueError('INVALID_FIELD_TYPE')
                    try: t0,t1=timestamp(r['start_ts']),timestamp(r['end_ts'])
                    except (ValueError,TypeError,OverflowError): raise ValueError('BAD_TIMESTAMP')
                    if t0>t1: raise ValueError('INVALID_TIME_ORDER')
                    if r['cell_id'] not in cells: raise ValueError('UNKNOWN_CELL')
                    if r['outcome'] not in ('COMPLETED','DROPPED','FAILED'): raise ValueError('INVALID_OUTCOME')
                    if r['schema_version']!=1: raise ValueError('UNSUPPORTED_SCHEMA')
                    if not start<=t1<end: raise ValueError('OUT_OF_RANGE')
                except ValueError as e: rejected[str(e)]+=1; quality['rejected_rows']+=1; continue
                if r['event_id'] in seen: quality['duplicate_rows']+=1; continue
                seen.add(r['event_id']); quality['valid_rows']+=1
                yield {**{k:r[k] for k in fields}, 'region_id':cells[r['cell_id']],
                       'start_ts':t0.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3], 'end_ts':t1.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3],
                       'window_start':t1.strftime('%Y-%m-%d %H:%M:00')}
    return gen(),quality,rejected

def reference(raw,inventory,start,end):
    events,quality,rejected=clean_rows(raw,inventory,start,end)
    groups=defaultdict(Counter)
    for e in events: groups[(e['cell_id'],e['window_start'],e['region_id'])][e['outcome']]+=1
    result={}
    for (cell,win,region),c in groups.items():
        a,b,d=c['COMPLETED'],c['DROPPED'],c['FAILED']
        result[(cell,win)]=(region,a,b,d,a+b,a+b+d)
    return result,dict(quality),dict(rejected)

if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('directory',type=Path);p.add_argument('--fixture',action='store_true');p.add_argument('--scope-end',required=True);p.add_argument('--scope-start',default='2026-01-01T00:00:00Z');a=p.parse_args()
    verify(a.directory)
    ref,q,r=reference(a.directory/('quality_fixture.jsonl' if a.fixture else 'cdr.jsonl.gz'),a.directory/'cell_inventory.csv',timestamp(a.scope_start),timestamp(a.scope_end))
    print(json.dumps({'quality':q,'reasons':r,'windows':len(ref),'C_D_F_E_A':[sum(x[i] for x in ref.values()) for i in range(1,6)]},indent=2))
