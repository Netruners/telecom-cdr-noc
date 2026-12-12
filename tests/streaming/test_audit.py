"""Unit tests for pre-watermark StreamAuditStore (I-07)."""

from streaming.audit import StreamAuditStore


def test_audit_store_quality_fixture_and_retry_idempotency(tmp_path):
    """Quality fixture: input=5, valid=1, duplicate=1, rejected=3; retries must not double-count."""
    db_path = tmp_path / "audit.db"
    store = StreamAuditStore(str(db_path))

    # Batch 0: 1 unique valid, 1 duplicate of same event_id, 3 rejected rows
    res0 = store.record_microbatch(
        batch_id=0,
        valid_event_ids=["evt-001", "evt-001"],
        rejected_rows=[
            ("malformed_json", "{bad"),
            ("invalid_outcome", '{"event_id":"evt-002"}'),
            ("unknown_or_inactive_cell", '{"event_id":"evt-003"}'),
        ],
    )
    assert res0 == {"input_rows": 5, "valid_rows": 1, "duplicate_rows": 1, "rejected_rows": 3}

    # Simulate Spark micro-batch retry on batch_id=0 -> must be a no-op
    retry0 = store.record_microbatch(
        batch_id=0,
        valid_event_ids=["evt-001", "evt-001"],
        rejected_rows=[("malformed_json", "{bad")],
    )
    assert retry0 == res0
    assert store.committed_batches() == 1
    assert store.get_counts() == {
        "input_rows": 5,
        "valid_rows": 1,
        "duplicate_rows": 1,
        "rejected_rows": 3,
    }

    # Batch 1: 1 cross-batch duplicate (evt-001) and 1 new valid event (evt-004)
    res1 = store.record_microbatch(
        batch_id=1,
        valid_event_ids=["evt-001", "evt-004"],
        rejected_rows=[],
    )
    assert res1 == {"input_rows": 2, "valid_rows": 1, "duplicate_rows": 1, "rejected_rows": 0}
    assert store.get_counts() == {
        "input_rows": 7,
        "valid_rows": 2,
        "duplicate_rows": 2,
        "rejected_rows": 3,
    }
    store.close()
