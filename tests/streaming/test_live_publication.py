"""Regression tests: no JVM, Kafka, ClickHouse, or real sleeps required."""
import json
from datetime import datetime, timezone
import pytest
from streaming.buffer import ClosedWindowBuffer
from streaming.committed import read_committed, publish_tick

START = 1767225600
WM = 1767226499000

def event(m, i=0):
    ts = datetime.fromtimestamp(START + 60*m, timezone.utc).isoformat()
    return (f'E{m}-{i}', START+60*m, 'S', 'C', 'R', ts, ts, ts, 'COMPLETED', 1)

def checkpoint(root, bid, wm, next_wm, *, commit=True):
    for d in ['offsets','commits']:
        (root/d).mkdir(exist_ok=True, parents=True)
    (root/'offsets'/str(bid)).write_text('v1\n'+json.dumps({'batchWatermarkMs':wm})+'\n'+json.dumps({'topic':{'0':10000}}))
    if commit:
        (root/'commits'/str(bid)).write_text('v1\n'+json.dumps({'nextBatchWatermarkMs':next_wm}))

def test_idle_live_publication_dev_shape(tmp_path):
    b=ClosedWindowBuffer(str(tmp_path/'buf.db')); cp=tmp_path/'main'; sent=[]
    sink=lambda rows,pid: sent.append((pid,len(rows)))
    b.add_events([event(m,i) for m in range(20) for i in range(500)],0)
    checkpoint(cp,0,0,WM)
    assert publish_tick(b,read_committed(cp),sink,0)==(0,0)
    b.add_events([],1)
    checkpoint(cp,1,WM,WM)
    # No more foreachBatch calls: driver can drain on idle ticks.
    for i in range(14): assert publish_tick(b,read_committed(cp),sink,0)==(i+1,500)
    assert publish_tick(b,read_committed(cp),sink,0)==(14,0)
    assert sum(n for _,n in sent)==7000 and b.pending_count()==3000
    b.close()

def test_uncommitted_and_final_watermark(tmp_path):
    b=ClosedWindowBuffer(str(tmp_path/'buf.db')); cp=tmp_path/'main'; sent=[]
    b.add_events([event(0)],0); checkpoint(cp,0,0,WM)
    b.add_events([event(0,1)],1); checkpoint(cp,1,WM,WM,commit=False)
    assert read_committed(cp).batch_id==0
    assert publish_tick(b,read_committed(cp),lambda r,p: sent.append(p),0,final=True)==(0,0)
    checkpoint(cp,1,WM,WM)
    assert publish_tick(b,read_committed(cp),lambda r,p: sent.append(p),0)==(1,2)
    assert sent==[1]; b.close()

def test_pace_across_calls_and_reopen(tmp_path):
    path=str(tmp_path/'b.db'); b=ClosedWindowBuffer(path)
    b.add_events([event(0),event(1),event(2)],0)
    wm=datetime.fromtimestamp(WM/1000,timezone.utc); sent=[]
    def tick(t): return b.publish_closed(wm,lambda rows,pid: sent.append(pid),20,committed_batch_id=0,clock=lambda:t)
    assert tick(100)==(1,1); assert tick(119)==(1,0)
    b.close(); b=ClosedWindowBuffer(path)
    assert tick(119.9)==(1,0); assert tick(120)==(2,1); assert tick(139)==(2,0); assert tick(140)==(3,1)
    assert sent==[1,2,3]; b.close()

def test_retry_preserves_id_and_rows(tmp_path):
    b=ClosedWindowBuffer(str(tmp_path/'b.db')); b.add_events([event(0)],0)
    assert b.add_events([event(0)],0)==0
    wm=datetime.fromtimestamp(WM/1000,timezone.utc); attempts=[]
    def fail(rows,pid):
        attempts.append((pid,rows)); raise OSError('sink unavailable')
    with pytest.raises(OSError): b.publish_closed(wm,fail,committed_batch_id=0)
    assert b.last_published_id()==0 and b.pending_count()==1
    assert b.publish_closed(wm,lambda r,p: attempts.append((p,r)),committed_batch_id=0)==(1,1)
    assert attempts[0]==attempts[1]
    b.add_events([event(1)],1)
    assert b.publish_closed(wm,lambda r,p: None,committed_batch_id=1)==(2,1)
    with pytest.raises(RuntimeError): b.add_events([event(0,2)],2)
    b.close()

def test_boundary_and_final_only_next_watermark(tmp_path):
    b=ClosedWindowBuffer(str(tmp_path/'b.db')); cp=tmp_path/'main'
    b.add_events([event(13),event(14)],0); checkpoint(cp,0,0,WM)
    sink=lambda r,p: None
    assert publish_tick(b,read_committed(cp),sink,0)==(0,0)
    assert publish_tick(b,read_committed(cp),sink,0,final=True)==(1,1)
    assert b.pending_count()==1; b.close()

def test_missing_staging_fails_closed(tmp_path):
    b=ClosedWindowBuffer(str(tmp_path/'b.db')); cp=tmp_path/'main'; checkpoint(cp,0,WM,WM)
    with pytest.raises(RuntimeError): publish_tick(b,read_committed(cp),lambda r,p: None,0)
    b.close()

def test_malformed_checkpoint_fails_closed(tmp_path):
    cp=tmp_path/'main'; checkpoint(cp,0,WM,WM)
    (cp/'commits'/'0').write_text('v2\n{}')
    with pytest.raises(RuntimeError): read_committed(cp)
