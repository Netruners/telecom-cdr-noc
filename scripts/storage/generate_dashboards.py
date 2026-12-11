"""Generate three provisioned dashboards; raw SQL remains visible and editable in source."""
import json
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
DS={'type':'grafana-clickhouse-datasource','uid':'ch-telecom'}
DB='${db:raw}'
FILT='WHERE $__timeFilter(window_start) AND region_id IN (${region:sqlstring}) AND cell_id IN (${cell:sqlstring})'
REG='region_id IN (${region:sqlstring}) AND cell_id IN (${cell:sqlstring})'

def target(sql,time=False):return {'refId':'A','datasource':DS,'editorType':'sql','queryType':'timeseries' if time else 'table','format':0 if time else 1,'rawSql':sql,'pluginVersion':'4.25.0'}
def panel(id,title,sql,kind,x,y,w,h,unit=None,desc=''):
    p={'id':id,'title':title,'type':kind,'datasource':DS,'gridPos':{'x':x,'y':y,'w':w,'h':h},'targets':[target(sql,kind=='timeseries')],'description':desc,'fieldConfig':{'defaults':{'unit':unit or 'short','noValue':'Unknown / no data'},'overrides':[]},'options':{}}
    if kind=='stat':p['options']={'reduceOptions':{'calcs':['lastNotNull'],'fields':'','values':False},'orientation':'auto','colorMode':'value','graphMode':'none','justifyMode':'auto'}
    if kind=='timeseries':p['fieldConfig']['defaults']['custom']={'drawStyle':'line','lineInterpolation':'linear','fillOpacity':8,'spanNulls':False};p['options']={'legend':{'displayMode':'list','placement':'bottom','showLegend':True},'tooltip':{'mode':'multi'}}
    if kind=='table':p['options']={'showHeader':True,'cellHeight':'sm'}
    return p

def var(name,q):return {'name':name,'label':name.capitalize(),'type':'query','datasource':DS,'query':q,'definition':q,'refresh':1,'multi':True,'includeAll':True,'allValue':None,'current':{'selected':True,'text':'All','value':'$__all'},'options':[],'sort':1}
def variables(network=True):
    # fixture explicitly available for local rehearsal; production dashboards default dev.
    v=[{'name':'db','label':'Dataset (fixture = TEST)','type':'custom','query':'telecom_dev,telecom_standard,telecom_fixture','multi':False,'includeAll':False,'current':{'text':'telecom_dev','value':'telecom_dev','selected':True},'options':[{'text':x,'value':x,'selected':x=='telecom_dev'} for x in ('telecom_dev','telecom_standard','telecom_fixture')]}]
    if network:v += [var('region',f'SELECT DISTINCT region_id FROM {DB}.dim_cells ORDER BY region_id'),var('cell',f'SELECT DISTINCT cell_id FROM {DB}.dim_cells WHERE region_id IN (${{region:sqlstring}}) ORDER BY cell_id')]
    return v

def dashboard(uid,title,panels,network=True,refresh=''):
    return {'uid':uid,'title':title,'schemaVersion':39,'version':1,'editable':True,'timezone':'utc','time':{'from':'2026-01-01T00:00:00.000Z','to':'2026-01-01T02:00:00.000Z'},'refresh':refresh,'tags':['CDR','v1.7'],'templating':{'list':variables(network)},'panels':panels,'description':'Historical event-time UTC. Fixture is TEST only; Pipeline Quality metrics use wall-clock time and ignore dashboard time.'}

def network_panels(view,final):
    t=f'{DB}.{view}'; alert=f'{DB}.v_alert_history' if final else f'{DB}.v_active_alerts'
    ps=[panel(1,'Total call attempts',f'SELECT sum(total_attempts) AS attempts FROM {t} {FILT}','stat',0,0,8,4),
        panel(2,'Weighted drop rate',f'SELECT 100.0*sum(dropped_cnt)/nullIf(sum(established_cnt),0) AS drop_pct FROM {t} {FILT}','stat',8,0,8,4,'percent'),
        panel(3,'Weighted fail rate',f'SELECT 100.0*sum(failed_cnt)/nullIf(sum(total_attempts),0) AS fail_pct FROM {t} {FILT}','stat',16,0,8,4,'percent'),
        panel(4,'Call volume per minute',f'SELECT window_start AS time,sum(completed_cnt) AS completed,sum(dropped_cnt) AS dropped,sum(failed_cnt) AS failed FROM {t} {FILT} GROUP BY time ORDER BY time','timeseries',0,4,12,8),
        panel(5,'Network drop / fail rates',f'SELECT window_start AS time,100.0*sum(dropped_cnt)/nullIf(sum(established_cnt),0) AS drop_pct,100.0*sum(failed_cnt)/nullIf(sum(total_attempts),0) AS fail_pct FROM {t} {FILT} GROUP BY time ORDER BY time','timeseries',12,4,12,8,'percent'),
        panel(6,'Weighted region KPIs',f'SELECT region_id,sum(total_attempts) AS attempts,100.0*sum(dropped_cnt)/nullIf(sum(established_cnt),0) AS drop_pct,100.0*sum(failed_cnt)/nullIf(sum(total_attempts),0) AS fail_pct FROM {t} {FILT} GROUP BY region_id ORDER BY region_id','table',0,12,12,7)]
    if final:
        ps+=[panel(7,'Historical incident windows',f'SELECT cell_id,region_id,window_start,run_start,run_windows,drop_rate,established_cnt FROM {alert} {FILT} ORDER BY window_start,cell_id','table',12,12,12,7,desc='Every qualified minute of a run of at least two consecutive minutes, including the first.'),
             panel(8,'Final source',f'SELECT source,count() AS windows,sum(total_attempts) AS attempts FROM {t} {FILT} GROUP BY source','table',0,19,24,5)]
    else:
        ps+=[panel(7,'Live alert state (network anchor)',f'SELECT cell_id,region_id,network_value,data_state,last_observed_window FROM {alert} WHERE {REG} ORDER BY network_value DESC NULLS LAST,cell_id','table',12,12,12,7,desc='NULL/UNKNOWN is not normal. Latest published network pair, independent of dashboard time.'),
             panel(8,'Published batch marker',f'SELECT * FROM {DB}.v_alert_run_state','table',0,19,24,5,desc='ClickHouse publication only, not Spark commit or watermark.')]
    return ps

qpan=[panel(1,'Pipeline terminal summaries (wall clock)',f'SELECT run_id,pipeline_type,status,input_rows,valid_rows,duplicate_rows,rejected_rows,duration_sec,kafka_lag,recorded_at FROM {DB}.pipeline_metrics ORDER BY recorded_at DESC LIMIT 100','table',0,0,24,9),
      panel(2,'Stream vs Batch raw diff',f'SELECT cell_id,window_start,in_stream,in_batch,toString(stream_values) AS stream_values,toString(batch_values) AS batch_values FROM {DB}.v_reconciliation_diff ORDER BY window_start,cell_id LIMIT 1000','table',0,9,24,9,desc='Full classified before report (watermark/cutoff) is exported to evidence by reconciliation.'),
      panel(3,'Final vs Batch difference keys',f'SELECT count() AS differing_keys FROM {DB}.v_final_diff','stat',0,18,8,4,desc='Zero is meaningful only after a validated Final publication; empty vs empty is not acceptance.'),
      panel(4,'Duplicate metric summaries',f'SELECT pipeline_type,run_id,count() AS copies FROM {DB}.pipeline_metrics GROUP BY pipeline_type,run_id HAVING copies>1','table',8,18,16,6)]
for obj in [dashboard('cdr-noc-live','NOC Live — CDR v1.7',network_panels('v_kpi_stream',False),refresh='10s'),dashboard('cdr-noc-final','NOC Final — CDR v1.7',network_panels('v_kpi_final',True)),dashboard('cdr-pipeline-quality','Pipeline Quality — CDR v1.7',qpan,False)]:
    (ROOT/'05_api_grafana'/'grafana'/'dashboards'/f"{obj['uid']}.json").write_text(json.dumps(obj,indent=2)+'\n')
