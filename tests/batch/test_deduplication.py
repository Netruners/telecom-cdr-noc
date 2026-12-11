
import json

import pytest

from pyspark.sql import SparkSession

from batch.ingestion import read_cdr_raw
from batch.timestamp_normalization import normalize_cdr_timestamps
from batch.validation import validate_cdr_records
from batch.deduplication import deduplicate_cdr_records


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Deduplication-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_record(event_id, **changes):
    payload = {
        "event_id": event_id,
        "subscriber_id": "S001",
        "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:01:00Z",
        "end_ts": "2026-01-01T00:02:00Z",
        "outcome": "COMPLETED",
        "schema_version": 1,
    }

    payload.update(changes)

    return json.dumps(payload)


def test_event_id_identity_preserves_all_occurrences(spark, tmp_path):
    original = make_record("C001")
    reordered = json.dumps(dict(reversed(list(json.loads(original).items()))), separators=(",", ":"))
    # The MVP does not audit differing payloads for the same ID either.
    changed = make_record("C001", subscriber_id="OTHER")
    invalid = make_record("C001", outcome="UNKNOWN")
    records = [original, original, reordered, changed, make_record("C002"), invalid]
    source = tmp_path / "identity.jsonl"
    source.write_text("\n".join(records) + "\n")
    validated = validate_cdr_records(normalize_cdr_timestamps(read_cdr_raw(spark, str(source))),
        scope_start_utc="2026-01-01T00:00:00Z", scope_end_utc="2026-01-01T00:20:00Z")
    result = deduplicate_cdr_records(validated)
    accepted = result.accepted.collect()
    duplicates = result.duplicates.collect()
    rejected = result.ineligible.collect()
    assert {r._parsed.event_id for r in accepted} == {"C001", "C002"}
    assert len(duplicates) == 3
    assert {r.deduplication_status for r in duplicates} == {"DUPLICATE_EVENT_ID"}
    assert result.conflicts.count() == 0
    assert len(rejected) == 1 and rejected[0]._raw_json == invalid
    from collections import Counter
    assert Counter(r._raw_json for r in accepted + duplicates + rejected) == Counter(records)
    # Representative selection is stable across partitioning and input order.
    again = deduplicate_cdr_records(validated.repartition(3))
    assert sorted(r._raw_json for r in again.accepted.collect()) == sorted(r._raw_json for r in accepted)


def test_deduplication_is_idempotent(
    spark,
    tmp_path,
):
    records = [
        make_record("C001"),
        make_record("C001"),
        make_record("C002"),
    ]

    input_file = tmp_path / "idempotency_fixture.jsonl"

    input_file.write_text(
        "\n".join(records) + "\n",
        encoding="utf-8",
    )

    raw_df = read_cdr_raw(
        spark,
        str(input_file),
    )

    normalized_df = normalize_cdr_timestamps(
        raw_df
    )

    validated_df = validate_cdr_records(
        normalized_df,
        scope_start_utc="2026-01-01T00:00:00Z",
        scope_end_utc="2026-01-01T00:20:00Z",
    )

    first_run = deduplicate_cdr_records(
        validated_df
    )

    second_run = deduplicate_cdr_records(
        first_run.accepted
    )

    assert first_run.accepted.count() == 2
    assert first_run.duplicates.count() == 1

    assert second_run.accepted.count() == 2
    assert second_run.duplicates.count() == 0
    assert second_run.conflicts.count() == 0

    print("\nDEDUPLICATION IDEMPOTENCY TEST: PASS")
