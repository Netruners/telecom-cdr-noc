#!/usr/bin/env python3
"""
Kafka Producer for CDR data.
Streams cdr.jsonl.gz line by line to Kafka topic with cell_id as key.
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

# Global for graceful shutdown
running = True


def signal_handler(signum, frame):
    global running
    logger.info("Received signal %s, shutting down...", signum)
    running = False


def delivery_callback(err, msg):
    if err:
        logger.error("Message delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d] @ %d",
                     msg.topic(), msg.partition(), msg.offset())


def main():
    parser = argparse.ArgumentParser(description='Stream CDR JSONL to Kafka')
    parser.add_argument('--file', required=True, help='Path to cdr.jsonl.gz file')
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

    # Verify file exists
    if not os.path.exists(args.file):
        logger.error("File not found: %s", args.file)
        sys.exit(1)

    sent = 0
    start_time = time.time()
    last_log_time = start_time
    interval = 1.0 / args.rate if args.rate > 0 else 0

    try:
        with gzip.open(args.file, 'rt', encoding='utf-8') as f:
            for line in f:
                if not running:
                    break

                if args.limit > 0 and sent >= args.limit:
                    break

                line = line.strip()
                if not line:
                    continue

                try:
                    record = json.loads(line)
                    cell_id = record.get('cell_id', '')
                    if not cell_id:
                        logger.warning("Record missing cell_id, skipping: %s", line[:100])
                        continue

                    # Produce with cell_id as key for partitioning
                    producer.produce(
                        args.topic,
                        key=cell_id.encode('utf-8'),
                        value=line.encode('utf-8'),
                        callback=delivery_callback
                    )
                    sent += 1

                    # Rate limiting
                    if interval > 0:
                        elapsed = time.time() - start_time
                        expected = sent * interval
                        if expected > elapsed:
                            time.sleep(expected - elapsed)

                    # Poll for delivery callbacks
                    producer.poll(0)

                    # Progress log every 10000 records
                    if sent % 10000 == 0:
                        now = time.time()
                        rate = sent / (now - start_time) if now > start_time else 0
                        logger.info("Sent %d records (%.1f rec/s)", sent, rate)

                except json.JSONDecodeError as e:
                    logger.warning("Invalid JSON, skipping: %s", e)
                except Exception as e:
                    logger.error("Error producing record: %s", e)

    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.error("Error reading file: %s", e)
        sys.exit(1)
    finally:
        # Flush remaining messages
        logger.info("Flushing producer...")
        remaining = producer.flush(timeout=30)
        if remaining:
            logger.warning("%d messages not delivered", remaining)

        elapsed = time.time() - start_time
        rate = sent / elapsed if elapsed > 0 else 0
        logger.info("Done. Sent %d records in %.1fs (%.1f rec/s)", sent, elapsed, rate)


if __name__ == '__main__':
    main()