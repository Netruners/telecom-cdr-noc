"""Owner-side operations for architecture v1.7. Run on Ubuntu host, one writer per DB."""
import argparse, csv, fcntl, json, math, os, re, subprocess, sys, time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from ch import ROOT, settings, query, text, rows, scalar, insert, literal
from generate_sql import DATASETS,TABLES,VIEWS,EVENT_COLS,KPI_COLS,VAL_COLS,statements,aggregate,diff,history
from reference import sha,verify,reference,timestamp
BASE={'dev':(10000,400,9474,247,279,2,8),'standard':(1000000,20000,954615,20053,25332,2,8)}
SCOPE={'dev':'2026-01-01T00:20:00Z','standard':'2026-01-01T01:40:00Z'}
METRICS='run_id,pipeline_type,input_rows,valid_rows,duplicate_rows,rejected_rows,duration_sec,status,kafka_lag'.split(',')

def require(condition,msg):
    if not condition: raise RuntimeError(msg)
def rid(s):
    require(isinstance(s,str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,100}',s),'Unsafe run_id'); return s

def db(ds):
    require(ds in DATASETS,'invalid dataset');return 'telecom_'+ds

def utc(s): return timestamp(s).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
def stamp(): return datetime.now(timezone.utc).isoformat()
def evidence(ds,run):
    p=ROOT/'evidence'/ds/rid(run);p.mkdir(parents=True,exist_ok=True);return p

def save(p,obj):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True);tmp=p.with_suffix(p.suffix+'.tmp');tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n');tmp.replace(p)

def export(p,sql):
    Path(p).write_bytes(query(sql+' FORMAT CSVWithNames'))

@contextmanager
def lock(ds):
    p=ROOT/'evidence'/ds;p.mkdir(parents=True,exist_ok=True)
    with (p/'.owner.lock').open('a') as f:
        try: fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError: raise RuntimeError('Another DB operation holds the dataset lock')
        yield

def exists(d,t): return scalar(f"SELECT count() FROM system.tables WHERE database={literal(d)} AND name={literal(t)}")!=0

def init():
    cfg=settings()
    # Never perform a migration over a different architecture. All existing objects must be target names/engines.
    for ds in DATASETS:
        d=db(ds); expected={**TABLES,**dict.fromkeys(VIEWS,'View')}
        actual={r['name']:r['engine'] for r in rows(f'SELECT name,engine FROM system.tables WHERE database={literal(d)}')}
        require(all(expected.get(k)==v or k in ('final_new','final_restore_test') and v=='MergeTree' for k,v in actual.items()),f'{d} incompatible tables present: {actual}; use fresh volume or manual recovery')
        for sql in statements(d): query(sql)
        require(text(f"SELECT engine FROM system.databases WHERE name={literal(d)}")=='Atomic',f'{d} not Atomic')
    for user,key in [('stream_writer','STREAM_CH_PASSWORD'),('batch_writer','BATCH_CH_PASSWORD'),('grafana_reader','GRAFANA_CH_PASSWORD')]:
        pw=cfg.get(key,'');require(bool(re.fullmatch('[a-f0-9]{48}',pw)),f'{key}: use generated hex password')
        query(f"CREATE USER IF NOT EXISTS {user} IDENTIFIED WITH sha256_password BY {literal(pw)}")
        query(f"ALTER USER {user} IDENTIFIED WITH sha256_password BY {literal(pw)}")
        if user=='grafana_reader': query('ALTER USER grafana_reader SETTINGS readonly=1, max_execution_time=30 CHANGEABLE_IN_READONLY')
        else: query(f'ALTER USER {user} SETTINGS async_insert=0')
    for ds in DATASETS:
        d=db(ds)
        for user,targets in {'stream_writer':['cdr_clean_stream','stream_progress','pipeline_metrics'],'batch_writer':['cdr_clean_batch_stage','pipeline_metrics']}.items():
            for t in targets: query(f'GRANT INSERT, SELECT ON {d}.{t} TO {user}')
            query(f'GRANT SELECT ON {d}.dim_cells TO {user}')
        for t in ['dim_cells','kpi_cell_minute_batch','pipeline_metrics',*VIEWS]: query(f'GRANT SELECT ON {d}.{t} TO grafana_reader')
    for ds in DATASETS:
        d=db(ds)
        require(scalar(f"SELECT count() FROM system.tables WHERE database={literal(d)} AND name NOT IN ('final_new','final_restore_test')")==15,'object count mismatch')
        for v in VIEWS: text(f'SELECT count() FROM {d}.{v}',role='reader')
    print('Initialized 3 databases, 24 tables, 21 views; reader queries OK.')

def read_inventory(d):
    result=rows(f'SELECT cell_id,region_id,technology,capacity_mbps,active FROM {d}.dim_cells ORDER BY cell_id')
    for r in result:
        r['capacity_mbps']=int(r['capacity_mbps'])
        r['active']=r['active'] in (True,1,'1','true','True')
    return result

def load_inventory(ds,path):
    d=db(ds); p=Path(path); m=json.loads((p.parent/'MANIFEST.json').read_text());require(sha(p)==m['sha256']['cell_inventory.csv'],'Inventory checksum mismatch')
    with p.open(newline='',encoding='utf-8-sig') as f:
        items=[{**r,'capacity_mbps':int(r['capacity_mbps']),'active':{'true':True,'false':False}[r['active'].lower()]} for r in csv.DictReader(f)]
    require(len(items)==m['stats']['cells'] and len({r['cell_id'] for r in items})==len(items),'Inventory count/duplicate mismatch')
    if ds in BASE: require(len(items)==(20 if ds=='dev' else 200),'wrong inventory for database')
    with lock(ds):
        current=read_inventory(d)
        target=sorted(items,key=lambda r:r['cell_id'])
        if current: require(current==target,'Inventory differs: do not mutate a live dataset')
        else: insert(f'{d}.dim_cells',items,['cell_id','region_id','technology','capacity_mbps','active'])
        require(read_inventory(d)==target,'inventory write differs')
        save(ROOT/'evidence'/ds/'inventory.json',{'sha256':sha(p),'path':str(p.resolve()),'rows':len(items)})
    print(f'{d}: inventory verified ({len(items)} cells)')

def inv_info(ds):
    p=ROOT/'evidence'/ds/'inventory.json';require(p.exists(),'Load inventory first')
    m=json.loads(p.read_text());require(scalar(f'SELECT count() FROM {db(ds)}.dim_cells')==m['rows'],'inventory count changed');return m

def snapshot(ds,rawdir,profile,scope_start,scope_end,raw_file=None):
    d=Path(rawdir); m=verify(d); inv=inv_info(ds)
    require(m['sha256']['cell_inventory.csv']==inv['sha256'],'Raw inventory differs from database inventory')
    name=raw_file or ('quality_fixture.jsonl' if profile=='fixture' else 'cdr.jsonl.gz')
    require(name in m['sha256'],'raw file not in manifest')
    if profile=='baseline':
        require(ds in BASE and name=='cdr.jsonl.gz','baseline dev/standard only')
        original=json.loads((ROOT/'04_storage'/'reference_data'/f'{ds}.MANIFEST.json').read_text())
        require(m['sha256']==original['sha256'],'baseline manifest is not original')
        require(timestamp(scope_start)==timestamp('2026-01-01T00:00:00Z') and timestamp(scope_end)==timestamp(SCOPE[ds]),'baseline scope mismatch')
    if profile=='fixture':
        require(ds=='fixture' and name=='quality_fixture.jsonl','fixture must be isolated')
        original=json.loads((ROOT/'04_storage'/'reference_data'/'dev.MANIFEST.json').read_text())
        require(m['sha256']==original['sha256'],'use original dev fixture')
    if profile=='derived': require(ds=='fixture','derived test must be isolated in fixture DB')
    require(timestamp(scope_start)<timestamp(scope_end),'invalid scope')
    require(all(timestamp(x).second==0 and timestamp(x).microsecond==0 for x in (scope_start,scope_end)),'scope minute-aligned only')
    return {'dataset':ds,'profile':profile,'raw_sha256':m['sha256'][name],'inventory_sha256':inv['sha256'],'scope_start':scope_start,'scope_end':scope_end,'raw_path':str((d/name).resolve()),'inventory_path':str((d/'cell_inventory.csv').resolve())}

def same_snapshot(s,meta):
    for k in ('dataset','raw_sha256','inventory_sha256'):
        require(s.get(k)==meta[k],f'{k} differs in handoff')
    for k in ('scope_start','scope_end'): require(timestamp(s[k])==timestamp(meta[k]),f'{k} differs in handoff')

def record_metrics(ds,s,kind):
    d=db(ds); run=rid(s['run_id']);r={k:s.get(k) for k in METRICS};r.update(run_id=run,pipeline_type=kind)
    require(r['status'] in ('SUCCESS','FAILED') and isinstance(r['duration_sec'],(int,float)) and math.isfinite(r['duration_sec']) and r['duration_sec']>=0,'invalid metric status/duration')
    for k in ('input_rows','valid_rows','duplicate_rows','rejected_rows','kafka_lag'):
        require(r[k] is None or type(r[k]) is int and r[k]>=0,'invalid metric '+k)
    if kind!='streaming': require(r['kafka_lag'] is None,'non-stream lag must be NULL')
    if all(r[k] is not None for k in ('input_rows','valid_rows','duplicate_rows','rejected_rows')): require(r['input_rows']==r['valid_rows']+r['duplicate_rows']+r['rejected_rows'],'quality accounting mismatch')
    prior=rows(f"SELECT {','.join(METRICS)} FROM {d}.pipeline_metrics WHERE pipeline_type={literal(kind)} AND run_id={literal(run)}")
    if prior:
        for item in prior:
            for k in ('input_rows','valid_rows','duplicate_rows','rejected_rows','kafka_lag'):
                if item[k] is not None: item[k]=int(item[k])
        require(prior==[r],'summary already exists with different values or duplicate rows')
    else: insert(f'{d}.pipeline_metrics',[r],METRICS)

def stage_check(ds,meta,expected):
    d=db(ds);t=f'{d}.cdr_clean_batch_stage'; start,end=map(utc,(meta['scope_start'],meta['scope_end']))
    n,u=map(int,text(f'SELECT count(),uniqExact(event_id) FROM {t}').split('\t'))
    require(n==u==expected and n>0,f'Batch stage incomplete/duplicated: n={n}, unique={u}, expected={expected}')
    bad=scalar(f'''SELECT count() FROM {t} e LEFT JOIN {d}.dim_cells d ON e.cell_id=d.cell_id
    WHERE empty(d.cell_id) OR e.region_id!=d.region_id OR e.end_ts<toDateTime64({literal(start)},3,'UTC') OR e.end_ts>=toDateTime64({literal(end)},3,'UTC')''')
    require(bad==0,f'Batch stage inventory/scope invalid: {bad}')
    return n

def kpi_dict(table):
    vals={};
    for r in rows(f'SELECT {KPI_COLS} FROM {table}'):
        key=(r['cell_id'],r['window_start']);require(key not in vals,f'duplicate KPI {key}')
        vals[key]=(r['region_id'],*[int(r[k]) for k in VAL_COLS.split(',')[1:]])
    return vals

def build_batch(ds,meta,s,p,check_reference=True):
    d=db(ds); stage=f'{d}.kpi_cell_minute_batch_stage'; published=f'{d}.kpi_cell_minute_batch'; n=stage_check(ds,meta,s['valid_rows'])
    query(f'TRUNCATE TABLE {stage}')
    query(f'INSERT INTO {stage} ({KPI_COLS}) '+aggregate(f'SELECT {EVENT_COLS} FROM {d}.cdr_clean_batch_stage'))
    actual=kpi_dict(stage);require(sum(v[-1] for v in actual.values())==n,'KPI count mismatch')
    counts=[sum(v[i] for v in actual.values()) for i in range(1,6)]
    if meta['profile']=='baseline':
        b=BASE[ds]; require((n,len(actual),*counts[:3])==b[:5],'baseline KPI aggregate mismatch')
    if meta['profile']=='fixture': require((n,len(actual),*counts[:3])==(1,1,1,0,0),'fixture mismatch')
    if check_reference:
        expected,q,reasons=reference(meta['raw_path'],meta['inventory_path'],timestamp(meta['scope_start']),timestamp(meta['scope_end']))
        require(all(q[k]==s[k] for k in q),'Spark quality counts differ from independent reference')
        require(actual==expected,'per-key KPI differs from independent raw reference')
        save(p/'reference.json',{'quality':q,'reasons':reasons,'windows':len(expected),'counts':counts})
    export(p/'batch_kpi.csv',f'SELECT {KPI_COLS},drop_rate,fail_rate FROM {stage} ORDER BY cell_id,window_start')
    # Only DB owner exchanges. The old published snapshot is now in stage until next build.
    query(f'EXCHANGE TABLES {stage} AND {published}')
    require(kpi_dict(published)==actual,'published Batch verification failed; stop and inspect before proceeding')
    save(p/'batch_published.json',{**meta,'run_id':s['run_id'],'valid_rows':n,'windows':len(actual),'counts':counts,'published_at':stamp()})
    save(ROOT/'evidence'/ds/'current_batch.json',{**meta,'run_id':s['run_id'],'evidence':str(p.resolve()),'valid_rows':n,'windows':len(actual),'counts':counts})
    print(f'Batch published: {n} events -> {len(actual)} KPI rows, {counts}')

def batch(args):
    ds=args.dataset;d=db(ds);run=rid(args.run_id);p=evidence(ds,run);meta=snapshot(ds,args.raw_dir,args.profile,args.scope_start,args.scope_end,args.raw_file)
    require(args.yes,'--yes required: clears only Batch staging tables; stop other Batch writers')
    cmd=args.command[1:] if args.command and args.command[0]=='--' else args.command
    require(cmd,'Provide a synchronous Spark command after --')
    summary=Path(args.summary).resolve();require(not summary.exists(),'summary already exists; choose new run/path (or inspect failed run)')
    with lock(ds):
        require(not exists(d,'final_new'),'previous Final staging exists; finish recovery before new Batch')
        # Invalidate the current pointer while changing snapshot. Published table remains readable until exchange.
        pointer=ROOT/'evidence'/ds/'current_batch.json'
        if pointer.exists(): pointer.unlink()
        query(f'TRUNCATE TABLE {d}.cdr_clean_batch_stage')
        start=time.monotonic();save(p/'batch_started.json',meta)
        env=dict(os.environ,CDR_DB=d,CDR_RUN_ID=run,CDR_DATASET=ds,CDR_SUMMARY=str(summary),CDR_RAW_SHA256=meta['raw_sha256'],CDR_INVENTORY_SHA256=meta['inventory_sha256'],CDR_SCOPE_START=meta['scope_start'],CDR_SCOPE_END=meta['scope_end'],CDR_RAW_PATH=meta['raw_path'],CDR_INVENTORY_PATH=meta['inventory_path'],CH_USER='batch_writer',CH_PASSWORD=settings()['BATCH_CH_PASSWORD'])
        env.setdefault('CH_HTTP_URL',f"http://127.0.0.1:{settings().get('CH_HOST_PORT','8123')}")
        env.setdefault('CH_HOST',f"127.0.0.1:{settings().get('CH_HOST_PORT','8123')}")
        subprocess.run(cmd,env=env,check=True)
        require(summary.exists(),'Batch summary missing; do not publish')
        s=json.loads(summary.read_text());same_snapshot(s,meta);require(s.get('run_id')==run and s.get('status')=='SUCCESS' and s.get('quality_status')=='PASS','Batch not ready / quality failed')
        for k in ('input_rows','valid_rows','duplicate_rows','rejected_rows'): require(type(s.get(k)) is int and s[k]>=0,'Batch must supply exact counts: '+k)
        require(s['input_rows']==s['valid_rows']+s['duplicate_rows']+s['rejected_rows'],'Batch quality accounting mismatch')
        meta['mock']=bool(s.get('mock',False))
        require(not meta['mock'] or ds=='fixture','Mock writes are restricted to fixture database')
        save(p/'batch_summary.json',s)
        # Teams hand off a file; owner records summary exactly once. No fabricated time.
        record_metrics(ds,s,'batch');build_batch(ds,meta,s,p)
        save(p/'db_batch_time.json',{'end_to_end_sec':time.monotonic()-start})

def new_stream(args):
    ds=args.dataset;d=db(ds);run=rid(args.run_id);require(args.yes,'--yes required; stop old writer and pause alerts first')
    with lock(ds):
        require(scalar(f'SELECT count() FROM {d}.cdr_clean_stream WHERE run_id={literal(run)}')==0,'run_id already used; for restart do NOT reset marker')
        require(scalar(f'SELECT count() FROM {d}.stream_progress WHERE run_id={literal(run)}')==0,'marker exists; restart not reset')
        p=evidence(ds,run);require(not (p/'stream_start.json').exists(),'run_id already reserved; use original checkpoint or fresh ID')
        old=rows(f'SELECT * FROM {d}.v_alert_run_state');save(p/'previous_marker.json',old)
        query(f'TRUNCATE TABLE {d}.stream_progress');save(p/'stream_start.json',{'run_id':run,'dataset':ds,'started_at':stamp()})
    print(f'New stream run {run}; use NEW checkpoint. For restart retain marker and same checkpoint.')

def classify_sql(d,cutoff,watermark):
    return f'''SELECT *, multiIf(in_stream=0 AND in_batch=1 AND window_start+INTERVAL 1 MINUTE>toDateTime64({literal(watermark)},3,'UTC'),'PENDING_WATERMARK',
 in_stream=0 AND in_batch=1 AND window_start+INTERVAL 1 MINUTE>toDateTime64({literal(cutoff)},3,'UTC'),'PENDING_PUBLICATION',
 in_batch=0,'EXTRA_STREAM',in_stream=0 AND in_batch=1,'MISSING_CLOSED',in_stream!=1 OR in_batch!=1,'INVALID_KEY_COUNT','VALUE_MISMATCH') AS diff_class
 FROM {d}.v_reconciliation_diff'''

def reconcile(args):
    ds=args.dataset;d=db(ds);run=rid(args.run_id);p=evidence(ds,run);require(args.yes,'Stop Streaming and Batch writers and pause alerts; pass --yes only then')
    require(not (p/'reconciliation.json').exists(),'use unique reconciliation run ID')
    t0=time.monotonic()
    with lock(ds):
        bp=ROOT/'evidence'/ds/'current_batch.json';require(bp.exists(),'No validated published Batch pointer; run batch first')
        b=json.loads(bp.read_text());s=json.loads(Path(args.stream_summary).read_text());same_snapshot(s,b);stream_run=rid(s['run_id'])
        require(s.get('status')=='SUCCESS' and s.get('quality_status')=='PASS' and s.get('drained') is True,'Stream not technically/quality/drain ready')
        require(bool(s.get('mock',False))==bool(args.mock) and bool(b.get('mock',False))==bool(args.mock),'Mock and real runs must not be mixed; use --mock only for synthetic rehearsal')
        require((ROOT/'evidence'/ds/stream_run/'stream_start.json').exists(),'stream run was not registered by owner')
        target=s['target_offsets'];processed=s['processed_offsets'];require(isinstance(target,dict) and bool(target) and set(target)==set(processed) and all(type(target[k]) is int and type(processed[k]) is int and target[k]>=0 and processed[k]==target[k] for k in target),'Target/processed next offsets do not exactly match frozen scope')
        states=rows(f'SELECT run_id,published_batch_id FROM {d}.v_alert_run_state');require(len(states)==1 and states[0]['run_id']==stream_run and int(states[0]['published_batch_id'])==s['published_batch_id'],'marker differs from stream handoff')
        wm=timestamp(s['watermark']);cut=timestamp(s['cutoff']);require((cut<=wm or cut==timestamp(b['scope_start']) and wm<cut) and cut.second==0 and cut.microsecond==0,'invalid cutoff (exclusive minute <= effective watermark, or empty scope at start)')
        require(cut>=timestamp(b['scope_start']) and cut<=timestamp(b['scope_end']),'cutoff outside scope; use scope_start for no closed windows')
        require(scalar(f"SELECT count() FROM {d}.v_kpi_stream WHERE window_start+INTERVAL 1 MINUTE>toDateTime64({literal(utc(s['cutoff']))},3,'UTC') OR window_start<toDateTime64({literal(utc(b['scope_start']))},3,'UTC')")==0,'Stream KPI outside confirmed closed scope')
        bad=scalar(f'''SELECT count() FROM (SELECT cell_id,window_start,count() n FROM {d}.v_kpi_stream GROUP BY cell_id,window_start HAVING n!=1)''');require(bad==0,'duplicate stream KPI key')
        require(scalar(f'''SELECT count() FROM {d}.v_kpi_stream s LEFT JOIN {d}.dim_cells i ON s.cell_id=i.cell_id WHERE empty(i.cell_id) OR s.region_id!=i.region_id''')==0,'Stream inventory mismatch')
        actual=kpi_dict(f'{d}.kpi_cell_minute_batch');require(len(actual)==b['windows'] and sum(x[-1] for x in actual.values())==b['valid_rows'],'published Batch changed')
        with (Path(b['evidence'])/'batch_kpi.csv').open(newline='') as f:
            frozen={(r['cell_id'],r['window_start']):(r['region_id'],*[int(r[k]) for k in VAL_COLS.split(',')[1:]]) for r in csv.DictReader(f)}
        require(actual==frozen,'published Batch differs from saved evidence')
        require(not exists(d,'final_new'),'final_new exists; recover previous publication before another reconcile')
        save(p/'stream_summary.json',s);save(p/'batch_reference.json',b);record_metrics(ds,s,'streaming')
        q=classify_sql(d,utc(s['cutoff']),utc(s['watermark'])); export(p/'diff_before.csv',q+' ORDER BY cell_id,window_start'); classes={r['diff_class']:int(r['windows']) for r in rows(f'SELECT diff_class,count() AS windows FROM ({q}) GROUP BY diff_class')}
        # Baseline/fixture must match closed scope; derived late test can have the documented mismatch.
        unexpected=sum(v for k,v in classes.items() if k!='PENDING_WATERMARK')
        if unexpected:
            require(args.allow_closed_diff and bool(args.reason),'Closed/publication discrepancy; inspect diff. To publish corrected Final after explaining it, use --allow-closed-diff --reason ...')
        if classes.get('PENDING_PUBLICATION',0): raise RuntimeError('Pending publication after drain: investigate before Final')
        if classes.get('INVALID_KEY_COUNT',0): raise RuntimeError('Invalid key count: fix before Final')
        query(f'CREATE TABLE {d}.final_new AS {d}.kpi_cell_minute_final')
        query(f'''INSERT INTO {d}.final_new ({KPI_COLS},source)
 SELECT b.cell_id,b.window_start,b.region_id,b.completed_cnt,b.dropped_cnt,b.failed_cnt,b.established_cnt,b.total_attempts,
 if(ifNull(b.region_id=s.region_id AND b.completed_cnt=s.completed_cnt AND b.dropped_cnt=s.dropped_cnt AND b.failed_cnt=s.failed_cnt AND b.established_cnt=s.established_cnt AND b.total_attempts=s.total_attempts,0),'streaming','reconciled')
 FROM {d}.kpi_cell_minute_batch b LEFT JOIN {d}.v_kpi_stream s ON b.cell_id=s.cell_id AND b.window_start=s.window_start SETTINGS join_use_nulls=1''')
        require(scalar('SELECT count() FROM ('+diff(f'{d}.final_new',f'{d}.kpi_cell_minute_batch')+')')==0,'Final stage differs')
        h=history(f'{d}.final_new'); a,i=map(int,text(f'SELECT count(),uniqExact(tuple(cell_id,run_start)) FROM ({h})').split('\t'))
        if b['profile']=='baseline':
            require((a,i)==(8,2),'baseline alerts differ')
            starts=(5,15) if ds=='dev' else (25,75)
            from datetime import timedelta
            origin=timestamp('2026-01-01T00:00:00Z')
            expected={(cell,(origin+timedelta(minutes=m+j)).strftime('%Y-%m-%d %H:%M:00')) for cell,m in zip(('CELL0002','CELL0004'),starts) for j in range(4)}
            require({(r['cell_id'],r['window_start']) for r in rows(h)}==expected,'baseline incident keys differ')
        if b['profile']=='fixture': require((a,i)==(0,0),'fixture alerts differ')
        export(p/'final_pre_publish_alerts.csv',h)
        # Never blindly retry EXCHANGE on ambiguous network failure. Keep old table for manual recovery.
        save(p/'before_exchange.json',{'old_rows':scalar(f'SELECT count() FROM {d}.kpi_cell_minute_final'),'new_rows':len(actual),'note':'If exchange response is ambiguous inspect actual tables; never blindly repeat.'})
        query(f'EXCHANGE TABLES {d}.final_new AND {d}.kpi_cell_minute_final')
        require(scalar(f'SELECT count() FROM {d}.v_final_diff')==0,'Final postcheck failed; preserve final_new and investigate')
        export(p/'diff_after.csv',f'SELECT * FROM {d}.v_final_diff');export(p/'incidents.csv',f'SELECT * FROM {d}.v_alert_history ORDER BY cell_id,window_start')
        save(p/'reconciliation.json',{'stream_run_id':stream_run,'batch_run_id':b['run_id'],'diff_classes':classes,'closed_scope_match':unexpected==0,'reason':args.reason,'final_diff':0,'alert_minutes':a,'incidents':i,'final_published':True,'mock':args.mock,'duration_sec':time.monotonic()-t0})
        record_metrics(ds,{'run_id':run,'status':'SUCCESS','duration_sec':time.monotonic()-t0},'reconciliation')
        # old snapshot preserved until explicit cleanup after verifying evidence/backup
        print(f'Final verified: diff=0, alert minutes={a}, incidents={i}; original Stream diff={classes}. Old Final retained in final_new; cleanup after verification.')

def cleanup(args):
    d=db(args.dataset); require(args.yes,'--yes required to remove prior Final snapshot');
    with lock(args.dataset):
        require(exists(d,'final_new'),'No temporary Final table')
        require(scalar(f'SELECT count() FROM {d}.v_final_diff')==0,'Final not verified; no cleanup')
        query(f'DROP TABLE {d}.final_new')

def backup(args):
    ds=args.dataset;d=db(ds);p=ROOT/'backups'/ds/rid(args.run_id);p.mkdir(parents=True,exist_ok=False)
    cols=KPI_COLS+',source,updated_at';t=f'{d}.kpi_cell_minute_final';rest=f'{d}.final_restore_test'
    with lock(ds):
        require(not exists(d,'final_restore_test'),'Restore test table already exists; inspect/drop manually')
        require(scalar(f'SELECT count() FROM {t}')>0,'Do not certify an empty backup')
        (p/'final.native').write_bytes(query(f'SELECT {cols} FROM {t} FORMAT Native'));(p/'SHA256.txt').write_text(sha(p/'final.native')+'  final.native\n');(p/'schema.sql').write_bytes(query(f'SHOW CREATE TABLE {t} FORMAT TSVRaw')+b';\n')
        query(f'CREATE TABLE {rest} AS {t}');query(f'INSERT INTO {rest} ({cols}) FORMAT Native',(p/'final.native').read_bytes())
        # compare complete values incl source/time; rates recompute from same counts
        require(scalar(f'''SELECT count() FROM (SELECT cell_id,window_start,countIf(side=1) a,countIf(side=2) b,uniqExact(tuple(region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts,source,updated_at)) versions FROM (SELECT {cols},1 side FROM {t} UNION ALL SELECT {cols},2 side FROM {rest}) GROUP BY cell_id,window_start HAVING a!=1 OR b!=1 OR versions!=1)''')==0,'Restore differs')
        query(f'DROP TABLE {rest}');save(p/'restore.json',{'rows':scalar(f'SELECT count() FROM {t}'),'exact_diff':0,'verified_at':stamp()});print(f'Backup/restore exact match: {p}')

def check():
    for ds in DATASETS:
        d=db(ds);print(d,text(f'SELECT count() FROM system.tables WHERE database={literal(d)}'))
        for t in ('v_kpi_stream','v_kpi_final','v_active_alerts','v_alert_history','v_reconciliation_diff','v_final_diff'): print(' ',t,text(f'SELECT count() FROM {d}.{t}',role='reader'))
    try: query('SELECT subscriber_id FROM telecom_dev.cdr_clean_stream LIMIT 0',role='reader')
    except RuntimeError as e:
        require('ACCESS_DENIED' in str(e) or 'Not enough privileges' in str(e),'reader negative check failed for wrong reason');print('reader raw-event access correctly denied')
    else: raise RuntimeError('reader can read subscriber IDs')
    print('SQL checks complete; verify Grafana Save & Test and actual panels separately.')

def main():
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='op',required=True)
    for n in ('ping','init','check'): sub.add_parser(n)
    def dsop(n,run=False,yes=False):
        a=sub.add_parser(n);a.add_argument('dataset',choices=DATASETS)
        if run:a.add_argument('--run-id',required=True)
        if yes:a.add_argument('--yes',action='store_true')
        return a
    a=dsop('load-inventory');a.add_argument('path')
    dsop('new-stream',True,True)
    a=dsop('batch',True,True);a.add_argument('--raw-dir',required=True);a.add_argument('--raw-file');a.add_argument('--profile',choices=['baseline','fixture','derived'],default='baseline');a.add_argument('--scope-start',default='2026-01-01T00:00:00Z');a.add_argument('--scope-end',required=True);a.add_argument('--summary',required=True)
    a=dsop('reconcile',True,True);a.add_argument('--stream-summary',required=True);a.add_argument('--allow-closed-diff',action='store_true');a.add_argument('--reason',default='');a.add_argument('--mock',action='store_true')
    dsop('cleanup-final',False,True);dsop('backup',True)
    a=dsop('sql');a.add_argument('query');a.add_argument('--role',choices=['admin','reader'],default='reader')
    # Split at explicit --, since argparse.REMAINDER after dataset otherwise swallows options.
    argv=sys.argv[1:];cmd=[]
    if '--' in argv:
        ix=argv.index('--');cmd=argv[ix+1:];argv=argv[:ix]
    args=p.parse_args(argv)
    if args.op=='batch':args.command=cmd
    if args.op=='ping':print(text('SELECT version(),timezone()'))
    elif args.op=='init':init()
    elif args.op=='check':check()
    elif args.op=='load-inventory':load_inventory(args.dataset,args.path)
    elif args.op=='new-stream':new_stream(args)
    elif args.op=='batch':batch(args)
    elif args.op=='reconcile':reconcile(args)
    elif args.op=='cleanup-final':cleanup(args)
    elif args.op=='backup':backup(args)
    elif args.op=='sql':print(text(args.query,role=args.role))

if __name__=='__main__':
    try: main()
    except Exception as e: print('ERROR:',e,file=sys.stderr);sys.exit(1)
