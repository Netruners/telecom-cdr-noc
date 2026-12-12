"""Generate identical isolated schemas from one source; no database connection."""
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
DATASETS=('dev','standard','fixture')
TABLES={'dim_cells':'MergeTree','cdr_clean_stream':'ReplacingMergeTree','cdr_clean_batch_stage':'MergeTree','kpi_cell_minute_batch':'MergeTree','kpi_cell_minute_batch_stage':'MergeTree','kpi_cell_minute_final':'MergeTree','pipeline_metrics':'MergeTree','stream_progress':'MergeTree'}
VIEWS=('v_alert_run_state','v_kpi_stream','v_kpi_final','v_reconciliation_diff','v_final_diff','v_active_alerts','v_alert_history')
EVENT_COLS='event_id,subscriber_id,cell_id,region_id,start_ts,end_ts,window_start,outcome,schema_version'
KPI_COLS='cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts'
VAL_COLS='region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts'
EVENT_DDL="""event_id String,
 subscriber_id String,
 cell_id String,
 region_id LowCardinality(String),
 start_ts DateTime64(3,'UTC'),
 end_ts DateTime64(3,'UTC'),
 window_start DateTime('UTC'),
 outcome LowCardinality(String),
 schema_version UInt32"""
EVENT_CHECKS="""CONSTRAINT nonempty_event CHECK notEmpty(event_id) AND notEmpty(subscriber_id) AND notEmpty(cell_id) AND notEmpty(region_id),
 CONSTRAINT valid_time CHECK start_ts <= end_ts AND window_start = toStartOfMinute(end_ts),
 CONSTRAINT valid_outcome CHECK outcome IN ('COMPLETED','DROPPED','FAILED'),
 CONSTRAINT valid_schema CHECK schema_version = 1"""
KPI_DDL="""cell_id String, window_start DateTime('UTC'), region_id LowCardinality(String),
 completed_cnt UInt64, dropped_cnt UInt64, failed_cnt UInt64,
 established_cnt UInt64, total_attempts UInt64,
 drop_rate Nullable(Float64) MATERIALIZED 100.0*dropped_cnt/nullIf(established_cnt,0),
 fail_rate Nullable(Float64) MATERIALIZED 100.0*failed_cnt/nullIf(total_attempts,0)"""
KPI_CHECKS="""CONSTRAINT valid_kpi CHECK notEmpty(cell_id) AND notEmpty(region_id) AND window_start=toStartOfMinute(window_start)
 AND established_cnt=completed_cnt+dropped_cnt AND total_attempts=established_cnt+failed_cnt AND total_attempts>0"""
BAD='established_cnt>=15 AND toUInt128(dropped_cnt)*5>toUInt128(established_cnt)'

def aggregate(source, rates=False):
    rate_sql=',\n  100.0*dropped_cnt/nullIf(established_cnt,0) AS drop_rate,\n  100.0*failed_cnt/nullIf(total_attempts,0) AS fail_rate' if rates else ''
    return f'''SELECT cell_id,window_start,region_id,
  countIf(outcome='COMPLETED') AS completed_cnt,
  countIf(outcome='DROPPED') AS dropped_cnt,
  countIf(outcome='FAILED') AS failed_cnt,
  completed_cnt+dropped_cnt AS established_cnt,
  count() AS total_attempts{rate_sql}
FROM ({source}) AS events GROUP BY cell_id,window_start,region_id'''

def diff(left,right):
    # Full key coverage including duplicate logical keys and exact values, not just totals.
    return f'''SELECT cell_id,window_start,
 countIf(side=1) AS in_stream, countIf(side=2) AS in_batch,
 groupArrayIf(tuple({VAL_COLS}), side=1) AS stream_values,
 groupArrayIf(tuple({VAL_COLS}), side=2) AS batch_values,
 uniqExact(tuple({VAL_COLS})) AS value_versions
FROM (
 SELECT {KPI_COLS}, toUInt8(1) AS side FROM {left}
 UNION ALL
 SELECT {KPI_COLS}, toUInt8(2) AS side FROM {right}
) AS sides
GROUP BY cell_id,window_start
HAVING in_stream!=1 OR in_batch!=1 OR value_versions!=1'''

def history(source):
    return f'''WITH bad AS (
 SELECT cell_id,region_id,window_start,drop_rate,established_cnt,
 toInt64(toUnixTimestamp(window_start))-60*toInt64(row_number() OVER (PARTITION BY cell_id ORDER BY window_start)) AS island
 FROM {source} WHERE {BAD}
), grouped AS (
 SELECT cell_id,region_id,window_start,drop_rate,established_cnt,
 min(window_start) OVER (PARTITION BY cell_id,island) AS run_start,
 count() OVER (PARTITION BY cell_id,island) AS run_windows FROM bad
)
SELECT cell_id,region_id,window_start,drop_rate,established_cnt,run_start,run_windows FROM grouped WHERE run_windows>=2'''

def statements(db):
    yield f'CREATE DATABASE IF NOT EXISTS {db} ENGINE=Atomic'
    yield f'''CREATE TABLE IF NOT EXISTS {db}.dim_cells (
 cell_id String, region_id LowCardinality(String), technology LowCardinality(String), capacity_mbps UInt32, active Bool,
 CONSTRAINT valid_cell CHECK notEmpty(cell_id) AND notEmpty(region_id) AND notEmpty(technology) AND capacity_mbps>0
) ENGINE=MergeTree ORDER BY cell_id'''
    yield f'''CREATE TABLE IF NOT EXISTS {db}.cdr_clean_stream (
 run_id String, batch_id UInt64, {EVENT_DDL}, inserted_at DateTime64(3,'UTC') DEFAULT now64(3),
 CONSTRAINT nonempty_run CHECK notEmpty(run_id), {EVENT_CHECKS}
) ENGINE=ReplacingMergeTree ORDER BY (run_id,event_id)'''
    yield f'''CREATE TABLE IF NOT EXISTS {db}.cdr_clean_batch_stage ({EVENT_DDL}, {EVENT_CHECKS}) ENGINE=MergeTree ORDER BY event_id'''
    for t in ('kpi_cell_minute_batch','kpi_cell_minute_batch_stage','kpi_cell_minute_final'):
        extra=", source LowCardinality(String), updated_at DateTime64(3,'UTC') DEFAULT now64(3), CONSTRAINT valid_source CHECK source IN ('streaming','reconciled')" if t.endswith('final') else ", computed_at DateTime64(3,'UTC') DEFAULT now64(3)"
        yield f'CREATE TABLE IF NOT EXISTS {db}.{t} ({KPI_DDL}{extra}, {KPI_CHECKS}) ENGINE=MergeTree ORDER BY (cell_id,window_start)'
    yield f'''CREATE TABLE IF NOT EXISTS {db}.pipeline_metrics (
 run_id String, pipeline_type LowCardinality(String), input_rows Nullable(UInt64), valid_rows Nullable(UInt64),
 duplicate_rows Nullable(UInt64), rejected_rows Nullable(UInt64), duration_sec Float64, status LowCardinality(String),
 kafka_lag Nullable(UInt64), recorded_at DateTime64(3,'UTC') DEFAULT now64(3),
 CONSTRAINT valid_run CHECK notEmpty(run_id) AND pipeline_type IN ('streaming','batch','reconciliation'),
 CONSTRAINT valid_status CHECK status IN ('SUCCESS','FAILED') AND isFinite(duration_sec) AND duration_sec>=0,
 CONSTRAINT valid_counts CHECK isNull(input_rows) OR isNull(valid_rows) OR isNull(duplicate_rows) OR isNull(rejected_rows) OR input_rows=valid_rows+duplicate_rows+rejected_rows,
 CONSTRAINT valid_lag CHECK pipeline_type='streaming' OR isNull(kafka_lag)
) ENGINE=MergeTree ORDER BY (pipeline_type,run_id,recorded_at)'''
    yield f'''CREATE TABLE IF NOT EXISTS {db}.stream_progress (run_id String,published_batch_id UInt64,published_at DateTime64(3,'UTC') DEFAULT now64(3), CONSTRAINT nonempty_run CHECK notEmpty(run_id)) ENGINE=MergeTree ORDER BY (run_id,published_batch_id)'''
    def view(name,sql): return f'CREATE VIEW IF NOT EXISTS {db}.{name} DEFINER = CURRENT_USER SQL SECURITY DEFINER AS\n{sql}'
    yield view('v_alert_run_state',f'SELECT any(p.run_id) AS run_id,max(p.published_batch_id) AS published_batch_id,max(p.published_at) AS published_at FROM {db}.stream_progress p HAVING uniqExact(p.run_id)=1')
    # Alias aggregate columns to avoid ClickHouse substitution of aggregate aliases in HAVING.
    yield view('v_kpi_stream',aggregate(f'''SELECT e.cell_id,e.window_start,e.region_id,e.outcome
 FROM (SELECT run_id,batch_id,event_id,cell_id,region_id,window_start,outcome FROM {db}.cdr_clean_stream FINAL) e
 CROSS JOIN {db}.v_alert_run_state r WHERE e.run_id=r.run_id AND e.batch_id<=r.published_batch_id''',True))
    yield view('v_kpi_final',f'SELECT {KPI_COLS},drop_rate,fail_rate,source,updated_at FROM {db}.kpi_cell_minute_final')
    yield view('v_reconciliation_diff',diff(f'{db}.v_kpi_stream',f'{db}.kpi_cell_minute_batch'))
    yield view('v_final_diff',diff(f'{db}.v_kpi_final',f'{db}.kpi_cell_minute_batch'))
    yield view('v_active_alerts',f'''SELECT d.cell_id AS cell_id,d.region_id AS region_id,
 if(ifNull(a.n,0)=2 AND ifNull(a.distinct_minutes,0)=2, toNullable(toFloat64(ifNull(a.bad,0)=2)), CAST(NULL,'Nullable(Float64)')) AS network_value,
 if(isNull(network_value),'UNKNOWN','KNOWN') AS data_state,
 if(ifNull(a.n,0)=0,NULL,a.latest_minute) AS last_observed_window
 FROM {db}.dim_cells d LEFT JOIN (
 SELECT cell_id,count() AS n,uniqExact(window_start) AS distinct_minutes,max(window_start) AS latest_minute,countIf({BAD}) AS bad
 FROM (SELECT *,max(window_start) OVER () AS anchor FROM {db}.v_kpi_stream)
 WHERE window_start=anchor OR window_start=anchor-INTERVAL 1 MINUTE GROUP BY cell_id
 ) a ON d.cell_id=a.cell_id''')
    yield view('v_alert_history',history(f'{db}.v_kpi_final'))

if __name__=='__main__':
    (ROOT/'04_storage'/'init.sql').write_text('-- Generated by scripts/generate_sql.py, fresh v1.7 only.\n\n'+';\n\n'.join(q for ds in DATASETS for q in statements('telecom_'+ds))+';\n')
