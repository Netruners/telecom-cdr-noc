"""Read only committed Spark 3.5.1 local checkpoint v1 metadata."""
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple


class Committed(NamedTuple):
    batch_id: int
    watermark: datetime
    next_watermark: datetime
    offsets: dict


def read_committed(path):
    root = Path(path)
    # Spark can prune old files concurrently. Retry on a missing selected file.
    for _ in range(3):
        ids = [int(p.name) for p in (root / 'commits').glob('*') if p.name.isdigit() and p.is_file()]
        if not ids:
            return None
        bid = max(ids)
        try:
            commit = (root / 'commits' / str(bid)).read_text().splitlines()
            offsets = (root / 'offsets' / str(bid)).read_text().splitlines()
        except FileNotFoundError:
            continue
        if len(commit) != 2 or len(offsets) != 3 or commit[0] != 'v1' or offsets[0] != 'v1':
            raise RuntimeError('Unsupported Spark checkpoint format; publication stopped')
        def utc(ms):
            return datetime.fromtimestamp(int(ms) / 1000, timezone.utc)
        return Committed(bid, utc(json.loads(offsets[1])['batchWatermarkMs']),
                         utc(json.loads(commit[1])['nextBatchWatermarkMs']),
                         {f'{topic}:{p}': int(n) for topic, parts in json.loads(offsets[2]).items() for p,n in parts.items()})
    return None


def publish_tick(buffer, state, sink, pace, *, final=False):
    if state is None:
        return buffer.last_published_id(), 0
    return buffer.publish_closed(state.next_watermark if final else state.watermark,
                                 sink, pace, committed_batch_id=state.batch_id)
