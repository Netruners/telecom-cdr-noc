#!/usr/bin/env python3
"""
Kafka Producer for CDR data.
Streams cdr.jsonl.gz (or plain .jsonl) line by line to Kafka topic with cell_id as key.
Invalid JSON / missing cell_id lines are still forwarded so Spark Streaming can quarantine them.
"""

import argparse
import gzip
import json
import logging
import os
import signal
import sys
import time
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getLogger(__name__)

# Global state for graceful shutdown and delivery tracking
running = True
delivery_errors = 0


def signal_handler(signum, frame):
    global running
    logger.info("Received signal %s, shutting down...", signum)
    running = False


def delivery_callback(err, msg):
    global delivery_errors
    if err:
        delivery_errors += 1
        logger.error("Message delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d] @ %d",
                     msg.topic(), msg.partition(), msg.offset())


def open_input_file(path: str):
    """Open either gzip-compressed (.gz) or plain UTF-8 text JSONL file."""
    if path.endswith('.gz'):
        return gzip.open(path, 'rt', encoding='utf-8')
    return open(path, 'rt', encoding='utf-8')


def produce_with_backpressure(producer: Producer, topic: str, key: bytes, value: bytes):
    """Produce a message, polling on BufferError instead of dropping records."""
    while True:
        try:
            producer.produce(
                topic,
                key=key,
                value=value,
                callback=delivery_callback,
            )
            return
        except BufferError:
            producer.poll(0.5)


def main():
    parser = argparse.ArgumentParser(description='Stream CDR JSONL to Kafka')
    parser.add_argument('--file', required=True, help='Path to cdr.jsonl.gz or .jsonl file')
    parser.add_argument('--topic', default=os.getenv('KAFKA_TOPIC', 'telecom.cdr.raw'),
                        help='Kafka topic name')
    parser.add_argument('--bootstrap-servers', default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
                        help='Kafka bootstrap servers')
    parser.add_argument('--rate', type=int, default=int(os.getenv('PRODUCER_RATE', '0')),
                        help='Records per second (0 = unlimited)')
    parser.add_argument('--limit', type=int, default=int(os.getenv('PRODUCER_LIMIT', '0')),
                        help='Max records to send (0 = all)')
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    # Producer configuration with idempotence and acks=all
    conf = {
        'bootstrap.servers': args.bootstrap_servers,
        'enable.idempotence': True,
        'acks': 'all',
        'max.in.flight.requests.per.connection': 5,
        'retries': 5,
        'retry.backoff.ms': 1000,
        'linger.ms': 5,
        'batch.size': 16384,
        'compression.type': 'snappy',
    }

    producer = Producer(conf)
    logger.info("Producer configured: bootstrap=%s, topic=%s", args.bootstrap_servers, args.topic)

    if not os.path.exists(args.file):
        logger.error("File not found: %s", args.file)
        sys.exit(1)

    sent = 0
    start_time = time.time()
    interval = 1.0 / args.rate if args.rate > 0 else 0

    try:
        with open_input_file(args.file) as f:
            for line in f:
                if not running:
                    break

                if args.limit > 0 and sent >= args.limit:
                    break

                line = line.strip()
                if not line:
                    continue

                # Extract cell_id as partition key; forward invalid lines with fallback key
                # so downstream Spark Streaming quarantine captures them.
                key_str = "__invalid__"
                try:
                    record = json.loads(line)
                    if isinstance(record, dict):
                        cell_id = record.get('cell_id')
                        if cell_id is not None and str(cell_id).strip():
                            key_str = str(cell_id).strip()
                except json.JSONDecodeError:
                    logger.debug("Forwarding malformed JSON line to Kafka for Spark quarantine")

                produce_with_backpressure(
                    producer,
                    args.topic,
                    key=key_str.encode('utf-8'),
                    value=line.encode('utf-8'),
                )
                sent += 1

                if interval > 0:
                    elapsed = time.time() - start_time
                    expected = sent * interval
                    if expected > elapsed:
                        time.sleep(expected - elapsed)

                producer.poll(0)

                if sent % 10000 == 0:
                    now = time.time()
                    rate = sent / (now - start_time) if now > start_time else 0
                    logger.info("Sent %d records (%.1f rec/s)", sent, rate)

    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.error("Error reading or producing file: %s", e)
        sys.exit(1)
    finally:
        logger.info("Flushing producer...")
        remaining = producer.flush(timeout=30)
        elapsed = time.time() - start_time
        rate = sent / elapsed if elapsed > 0 else 0
        logger.info("Done. Sent %d records in %.1fs (%.1f rec/s)", sent, elapsed, rate)

        if remaining or delivery_errors:
            logger.error("Delivery incomplete: %d remaining in queue, %d delivery errors",
                         remaining, delivery_errors)
            sys.exit(1)


if __name__ == '__main__':
    main()