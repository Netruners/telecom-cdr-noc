# خط لوله پایش کیفیت CDR

پایش بی‌درنگ کیفیت رکوردهای جزئیات تماس (CDR) با استفاده از Kafka + Spark Structured Streaming.

## معماری

```mermaid
graph LR
    A[cdr.jsonl.gz] --> B[تولیدکننده Python]
    B --> C[Kafka KRaft\ntelecom.cdr.raw\n۴ پارتیشن]
    C --> D[Spark Structured Streaming\nlocal[2]]
    D --> E[تجزیه + اعتبارسنجی]
    E --> F[رکوردهای معتبر]
    E --> G[کرانتین\n/data/quarantine]
    F --> H[حذف تکرار با event_id\nWatermark ۵ دقیقه]
    H --> I[پنجره ۱ دقیقه Tumbling\nروی end_ts UTC]
    I --> J[تجمیع\ncompleted/dropped/failed]
    J --> K[رابط Sink]
    K --> L[ClickHouse\ncdr_metrics_1m]
    K --> M[Parquet\nتست محلی]
    K --> N[Console\nدیباگ]
    D --> O[Listener آمار خط لوله]
    O --> L
```

## شروع سریع

### پیش‌نیازها
- Docker & Docker Compose v2
- حداقل ۸ GB RAM (Kafka ۱.۵ GB, Spark ۴ GB)

### توسعه (Sink نوع Parquet)
```bash
# راه‌اندازی سرویس‌های اصلی
make up

# ارسال داده به Kafka
make produce

# مشاهده لاگ‌های استریم
make logs

# توقف همه چیز
make down
```

### تولید (Sink نوع ClickHouse)
```bash
# راه‌اندازی با ClickHouse تعبیه‌شده برای تست
make dev-sink-up

# ارسال داده
make dev-sink-produce

# اجرای استریم با ClickHouse sink
make dev-sink-stream
```

### دیتاست Standard
```bash
DATASET=standard make produce
DATASET=standard make up
```

## پیکربندی

تمام تنظیمات از طریق فایل `.env` (کپی از `.env.example`):

| متغیر | پیش‌فرض | توضیح |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | بروکر Kafka |
| `KAFKA_TOPIC` | `telecom.cdr.raw` | تاپیک ورودی |
| `SINK` | `parquet` | `clickhouse`, `parquet`, `console` |
| `DATASET` | `dev` | `dev` (۱۰K) یا `standard` (۱M) |
| `WATERMARK_DELAY` | `5 minutes` | واترمارک event-time |
| `TRIGGER_INTERVAL` | `10 seconds` | فاصله ماکرو-بتچ |
| `SPARK_SQL_SHUFFLE_PARTITIONS` | `8` | پارتیشن‌های شافل |
| `CHECKPOINT_LOCATION` | `/data/checkpoints` | دایرکتوری چک‌پوینت |
| `QUARANTINE_PATH` | `/data/quarantine` | رکوردهای نامعتبر |
| `CLICKHOUSE_HOST` | `clickhouse` | میزبان ClickHouse |
| `CLICKHOUSE_PORT` | `8123` | پورت HTTP ClickHouse |

## جریان داده

### فرمت ورودی (cdr.jsonl.gz)
```json
{
  "event_id": "C000000001",
  "subscriber_id": "S000000051",
  "cell_id": "CELL0001",
  "start_ts": "2025-12-31T23:58:49Z",
  "end_ts": "2026-01-01T00:00:00Z",
  "outcome": "COMPLETED",
  "schema_version": 1
}
```

### قوانین اعتبارسنجی
رکوردها رد شده (به کرانتین ارسال می‌شوند) برای:
- شکست تجزیه (JSON نامعتبر)
- فیلدهای الزامی مفقود (`event_id`, `cell_id`, `start_ts`, `end_ts`, `outcome`)
- فرمت timestamp نامعتبر
- `end_ts` < `start_ts`
- `outcome` خارج از {COMPLETED, DROPPED, FAILED}
- `cell_id` ناشناس یا غیرفعال (در `cell_inventory.csv` نیست)

### پنجره‌بندی
- **پنجره‌های ۱ دقیقه Tumbling** روی `end_ts` (event time, UTC)
- `start_window = date_trunc('minute', end_ts)`
- کلید: `(cell_id, start_window)`
- حالت خروجی: `update` (تعداد کامل برای هر پنجره)

### حذف تکرار
- `dropDuplicatesWithinWatermark(["event_id"])` با واترمارک ۵ دقیقه
- پیش‌فرض به `dropDuplicates(["event_id"])` در صورت عدم موجودی

### معنای بازنویسی (Overwrite Semantics)
هر ماکرو-بتچ **تعداد کامل فعلی** را برای پنجره‌های لمس شده صادر می‌کند.
Sink عملیات `INSERT` انجام می‌دهد — `ReplacingMergeTree(version)` جدیدترین version را نگه می‌دارد.
Version = `epoch_millis * 1000 + batch_id` (монوتونیک با tiebreaker).

**هرگز از آپدیت‌های افزایشی استفاده نکنید** — در replay باعث double-count می‌شود.

## قرارداد ClickHouse

جداولی که توسط job استریم‌نویسی می‌شوند:

### `cdr_metrics_1m`
```sql
CREATE TABLE cdr_metrics_1m (
    cell_id        String,
    start_window   DateTime('UTC'),
    region_id      String,
    completed      UInt32,
    dropped        UInt32,
    failed         UInt32,
    version        UInt64
) ENGINE = ReplacingMergeTree(version)
ORDER BY (cell_id, start_window);
```

### `pipeline_stats`
```sql
CREATE TABLE pipeline_stats (
    ts             DateTime('UTC'),
    batch_id       UInt64,
    input_rows     UInt64,
    valid_rows     UInt64,
    rejected_rows  UInt64,
    duplicate_rows UInt64,
    batch_ms       UInt64,
    lag_records    UInt64,
    watermark      Nullable(DateTime('UTC'))
) ENGINE = MergeTree()
ORDER BY (ts, batch_id);
```

**خواندن:** همیشه از `FINAL` برای دیدن حالت deduplicated استفاده کنید:
```sql
SELECT * FROM cdr_metrics_1m FINAL WHERE cell_id = 'CELL0001';
```

ستون‌های مشتق‌شده (نرخ‌ها، مجموع‌ها) توسط هم‌تیمی محاسبه می‌شوند.

## درستی Replay

۳ سناریوی replay توسط `scripts/check_replay.sh` تأیید شده:

| سناریو | توضیح |
|----------|-------------|
| (a) اجرا کامل | پردازش تمام داده‌ها، ثبت مجموع‌ها |
| (b) Kill و restart | Kill در میون اجرا، restart با همان checkpoint |
| (c) Replay کامل | حذف checkpoint، replay از earliest |

**هر سه باید مجموع‌های یکسان تولید کنند** (completed, dropped, failed).

## مدیریت داده‌های دیررسید (Late Data)

- Watermark: ۵ دقیقه (قابل تنظیم)
- داده در محدوده watermark: توسط استریم پردازش می‌شود
- داده فراتر از watermark: توسط استریم drop می‌شود، توسط job batch بازیابی می‌شود
- اندازه‌گیری lateness: `python3 scripts/measure_lateness.py dev/cdr.jsonl.gz`

## تست‌ها

```bash
# تست واحد (منطق اعتبارسنجی)
make test

# بررسی درستی replay
make check-replay

# تست داده‌های دیررسید (دستی)
# 1. تولید داده
# 2. توقف استریم
# 3. تزریق رکورد دیررسید به Kafka
# 4. راه‌اندازی مجدد استریم
# 5. تایید ~۱ دقیقه دیر پذیرفته شده، ~۱۰ دقیقه دیر drop شده
```

## استقرار روی VPS

```bash
# ۱. نصب Docker & Compose
curl -fsSL https://get.docker.com | sh
docker compose version

# ۲. کلون repo
git clone <repo> && cd <repo>

# ۳. پیکربندی UFW (فقط SSH)
ufw allow 22
ufw enable

# ۴. کپی env و ویرایش
cp .env.example .env
# ویرایش CLICKHOUSE_HOST به نمونه هم‌تیمی

# ۵. راه‌اندازی
make up
make produce

# ۶. مانیتورینگ
make logs
```

**هرگز** پورت Kafka (9092) یا Spark UI (4040) را به طور عمومی expose نکنید. فقط به 127.0.0.1 bind کنید.

## ساختار پروژه

```
cdr-monitoring/
├── docker-compose.yml          # سرویس‌های اصلی
├── .env.example                # قالب پیکربندی
├── Makefile                    # دستورات
├── producer/                   # تولیدکننده Python Kafka
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── streaming/                  # Spark Structured Streaming
│   ├── Dockerfile
│   ├── job.py                  # Job اصلی استریم
│   ├── schema.py               .Schemaهای صریح
│   ├── sink.py                 # رابط Sink
│   └── test_validation.py      # تست‌های واحد
├── sql/
│   └── clickhouse_contract.sql # DDL ClickHouse
├── docs/
│   └── clickhouse_contract.md  # مستندات قرارداد
├── scripts/
│   ├── measure_lateness.py     # تنظیم watermark
│   └── check_replay.sh         # تأیید replay
└── dev/ /standard/             # داده‌ها (gitignored)
```

## عیب‌یابی

| مسئله | راه‌حل |
|-------|----------|
| `Unknown topic` | اجرای `docker compose up -d kafka kafka-init` |
| `Mkdirs failed` | بررسی permissionهای volume، rebuild image |
| `TimestampType cannot accept str` | اطمینان از parsing صحیح watermark برای رشته‌های ISO |
| حافظه بالا | کاهش `SPARK_EXECUTOR_MEMORY`، افزایش shuffle partitions |
| داده‌ای در ClickHouse نیست | بررسی `SINK=clickhouse`، تایید `CLICKHOUSE_HOST` |

## مجوز

پروژه مانیتورینگ MCI Academy Capstone Project 1