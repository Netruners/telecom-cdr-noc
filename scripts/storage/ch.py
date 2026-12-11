"""Tiny ClickHouse HTTP client; Python stdlib only. No secret in URL or SQL logs."""
from pathlib import Path
import json, os, urllib.request, urllib.parse, urllib.error
ROOT=Path(__file__).resolve().parents[2]

def settings():
    p=ROOT/'.env'
    data={}
    if p.exists():
        for line in p.read_text().splitlines():
            if line.strip() and not line.lstrip().startswith('#') and '=' in line:
                k,v=line.split('=',1); data[k]=v
    return {**data,**os.environ}

def literal(s):
    return "'"+str(s).replace('\\','\\\\').replace("'","\\'")+"'"

def query(sql, body=None, role='admin', timeout=180):
    cfg=settings()
    roles={'admin':(cfg.get('CLICKHOUSE_USER','noc_admin'),'CLICKHOUSE_PASSWORD'),
           'stream':('stream_writer','STREAM_CH_PASSWORD'),'batch':('batch_writer','BATCH_CH_PASSWORD'),
           'reader':('grafana_reader','GRAFANA_CH_PASSWORD')}
    user,key=roles[role]; pw=cfg.get(key)
    if not pw or pw=='GENERATE': raise RuntimeError(f'Missing configured {key}')
    # Pass SELECT/DDL in body. For INSERT data pass SQL as query parameter, payload in body.
    args={'wait_end_of_query':'1'}
    if role!='reader': args['async_insert']='0'
    if body is None: body=sql.encode()
    else: args['query']=sql
    url=cfg.get('CDR_CH_ADMIN_URL',f"http://127.0.0.1:{cfg.get('CH_HOST_PORT','8123')}")+'/?'+urllib.parse.urlencode(args)
    req=urllib.request.Request(url, data=body,headers={'X-ClickHouse-User':user,'X-ClickHouse-Key':pw},method='POST')
    try:
        with urllib.request.urlopen(req,timeout=timeout) as response: return response.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f'ClickHouse HTTP {e.code}: {e.read().decode(errors="replace")[:2000]}') from None

def text(sql,role='admin'): return query(sql,role=role).decode().strip()
def scalar(sql,role='admin'): return int(text(sql,role))
def rows(sql,role='admin'):
    return [json.loads(x) for x in query(sql+' FORMAT JSONEachRow',role=role).splitlines()]
def insert(table,records,columns,role='admin'):
    payload=b''.join((json.dumps({k:r[k] for k in columns},ensure_ascii=False,separators=(',',':'))+'\n').encode() for r in records)
    if payload: query(f'INSERT INTO {table} ({",".join(columns)}) FORMAT JSONEachRow',payload,role=role)
