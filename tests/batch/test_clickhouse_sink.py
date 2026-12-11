from unittest.mock import MagicMock

import pytest

from batch import clickhouse_sink as sink


@pytest.fixture
def setup_sink(monkeypatch):
    events = MagicMock()

    validator = MagicMock()
    monkeypatch.setattr(
        sink, "validate_batch_events", validator
    )

    reader = (
        events.sparkSession.read
        .format.return_value
        .options.return_value
        .option.return_value
        .load.return_value
        .first
    )

    writer = (
        events.coalesce.return_value.write
        .format.return_value
        .options.return_value
        .option.return_value
        .option.return_value
        .option.return_value
        .mode.return_value
        .save
    )

    options = {
        "jdbc_url": "jdbc:clickhouse://localhost:8123/telecom_dev",
        "database": "telecom_dev",
        "user": "batch_writer",
        "password": "test-password",
        "expected_rows": 10,
    }

    return events, reader, writer, validator, options


def test_successful_write(setup_sink):
    events, reader, writer, validator, options = setup_sink

    reader.side_effect = [
        {"row_count": 0, "unique_count": 0},
        {"row_count": 10, "unique_count": 10},
    ]

    result = sink.write_batch_events(events, **options)

    assert result["status"] == "SUCCESS"
    assert result["inserted_rows"] == 10
    assert result["unique_event_ids"] == 10

    validator.assert_called_once_with(events, 10)
    writer.assert_called_once()


def test_invalid_database(setup_sink):
    events, reader, writer, _, options = setup_sink

    options["database"] = "invalid_database"

    with pytest.raises(ValueError, match="Unsupported"):
        sink.write_batch_events(events, **options)

    reader.assert_not_called()
    writer.assert_not_called()


def test_non_empty_stage(setup_sink):
    events, reader, writer, _, options = setup_sink

    reader.return_value = {
        "row_count": 5,
        "unique_count": 5,
    }

    with pytest.raises(RuntimeError, match="not empty"):
        sink.write_batch_events(events, **options)

    writer.assert_not_called()


@pytest.mark.parametrize(
    "actual, unique",
    [
        (8, 8),
        (10, 9),
    ],
)
def test_verification_failure(setup_sink, actual, unique):
    events, reader, writer, _, options = setup_sink

    reader.side_effect = [
        {"row_count": 0, "unique_count": 0},
        {"row_count": actual, "unique_count": unique},
    ]

    with pytest.raises(RuntimeError, match="verification failed"):
        sink.write_batch_events(events, **options)

    writer.assert_called_once()


def test_jdbc_write_failure(setup_sink):
    events, reader, writer, _, options = setup_sink

    reader.return_value = {
        "row_count": 0,
        "unique_count": 0,
    }

    writer.side_effect = RuntimeError("JDBC connection lost")

    with pytest.raises(RuntimeError, match="JDBC connection lost"):
        sink.write_batch_events(events, **options)

    assert reader.call_count == 1


def test_invalid_events(setup_sink):
    events, reader, writer, validator, options = setup_sink

    validator.side_effect = ValueError("Invalid events")

    with pytest.raises(ValueError, match="Invalid events"):
        sink.write_batch_events(events, **options)

    reader.assert_not_called()
    writer.assert_not_called()
