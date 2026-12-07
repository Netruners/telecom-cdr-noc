# قرارداد خروجی Spark Structured Streaming برای ClickHouse و Grafana

**نسخه پیشنهادی 1.4-alerting-review-draft | مخاطب: مسئول Streaming | مالک مقصد: مسئول ClickHouse/Grafana**

هدف: بعد از خواندن این فایل بتوانی مستقل از آماده شدن بقیه تیم، خروجی Spark را دقیقاً مطابق جدول مقصد تولید و با داده dev تست کنی. قرارداد بر `01_init.sql` اصلاح‌شده نسخه ۱.۴ استوار است؛ نسخه ۱.۱ با گزارش R&D خودت هم‌راستا شده: Append در یک query اصلی، Quarantine مستقل، staging replay و writer جدا. تصمیم نهایی پس از smoke test تیم. هشت ستون بدون تغییر؛ raw CDR در CH لازم نیست. KPI پنجره بسته‌شده، نه هر پنجره باز.

## تغییرات اجرایی نسخه ۱.۴ — هشدار زنده و Final

این نسخه جایگزین ۱.۳ است؛ سند و SQL همراه مرجع جدید و تصمیم معماری مورد تأیید مالک ClickHouse/Grafana است (تست محیط واقعی هنوز باقی است). **هشت ستون KPI ورودی Spark بدون تغییر است.** `threshold_breach_flag UInt8 MATERIALIZED` در هر چهار جدول فیزیکی KPI (Stream، Batch، Batch stage، Final) اضافه شد. Flag فقط شرط یک دقیقه است، نه هشدار قطعی. ClickHouse با شرط established>=15 و dropped*5>established و حداقل دو پنجره دقیقاً متوالی برای هر سلول، هشدار Live و Final را محاسبه می‌کند. هیچ‌یک از نرخ‌ها، flag یا alert_flag را Spark ارسال نمی‌کند. `cell_alerts` فقط تاریخچه Final؛ Grafana-managed rule از `v_active_alerts` در زمان اجرا ارزیابی و notification ارسال می‌کند. زمان‌بندی داخلی Grafana، نه حلقه مستقل SQL/Python. `03_Alerting_Runbook.md` جزئیات کامل، تنظیمات، آزمون‌ها و lifecycle را دارد. `alert_run_control.py` helper انتشار کنترل و `publish_final_alerts.sh` task تاریخچه بعد از Reconciliation است. در این نسخه هیچ‌یک از این سرویس‌ها در محیط واقعی اجرا نشده‌اند.

**وظیفه تکمیلی Streaming:** علاوه بر progress JSONL موجود، ناشر واحد Driver/orchestrator باید `live_alert_control` را پس از batch موفق به‌روز کند. این تغییر در قرارداد metadata است، نه هشت ستون KPI. از helper همراه یا همان INSERT صریح استفاده کن. `closed_through` آغاز آخرین دقیقه تأییدشده (inclusive)، نه watermark خام یا آخرین سطر درج‌شده؛ `scope_start` آغاز scope، `status` و `run_id` و `revision` هم لازم‌اند. بدون انتشار این metadata، Live view هیچ KPI تأییدشده‌ای نمی‌بیند و نباید Grafana را فعال کرد. بخش «۸.۱» را قبل از شروع integration بخوان.

## تغییرات نسخه ۱.۳ — فرهنگ داده و SQL هم‌راستا (تاریخچه)

این نسخه جایگزین کامل ۱.۲ است؛ بخش‌های تاریخچه، معماری، گیت‌های پذیرش و اعداد مرجع حفظ شده‌اند. مرجع اجرایی جدید فایل `01_init.sql` کنار این سند است. هر هشت ستون KPI ورودی Spark بدون تغییر. نرخ‌ها اکنون MATERIALIZED، CHECKها اضافه، Batch stage از پیش ساخته و چهار count کیفیت در `pipeline_metrics` nullable هستند. `pipeline_type` در DB fixture همچنان streaming/batch است. `source` نهایی را DB owner صریحاً تعیین می‌کند. فایل SQL صرفاً fresh init است، migration حجم موجود نیست. این تصمیمات پیشنهادی برای توافق و smoke-test هستند؛ کد Spark/SQL در محیط سرویس واقعی اجرا نشده است.

## بازبینی مستقل فنی — نسخه ۱.۲ (تاریخچه تصمیم‌ها) (تصمیم پیشنهادی، نه تأیید اجرای موفق)

مبنای داوری: PDF رسمی پروژه، داده و Manifest، سپس مستندات رسمی و آزمون عملی؛ گزارش R&D هم‌تیمی و پیشنهادهای قبلی خودمان هر دو ورودی قابل نقد هستند. بخش تغییرات ۱.۱ در ادامه صرفاً تاریخچه است. هیچ‌یک از انتخاب‌های مشروط این نسخه بدون آزمون PASS قطعی نیست.

### گیت تصمیم Streaming

- Append یک query اصلی را ابتدا با Spark 3.5.6 و correctness check فعال تست کن؛ پذیرفتن آن مشروط به صحت dev، duplicate بین micro-batchها، late، restart و replay است. اگر KPI پنجره باز لازم شد یا زنجیره معتبر نبود، دو query durable (dedup append → aggregation update) را جدا تست کن. هر دو همزمان روی یک جدول ننویسند.
- Watermark 5 دقیقه فرض شروع است؛ تأخیر فایل تضمین ترتیب خواندن Kafka نیست. offsets و watermark مؤثر، مقادیر late و exact per-key diff را در اجرای واقعی ثبت کن؛ فقط قدیمی‌بودن پیام از threshold را معادل drop قطعی نگیر.
- `confluent-kafka` پیش‌فرض `consistent_random` دارد، نه murmur2؛ در صورت نیاز به hash مشابه Java صریحاً `partitioner=murmur2_random` انتخاب و توزیع partition را اندازه‌گیری کنید. 12 partition و 8 shuffle قطعی نیستند. PySpark Standalone را با `--deploy-mode client` و Driver پایدار اجرا کن.
- `foreachBatch` at-least-once است. پس از درج بخشی از batch و پس از درج کامل قبل از commit تست crash انجام بده؛ خطای sink را مخفی نکن. یک writer، snapshot کامل ثابت و `FINAL` برای خواندن. `updated_at` تضمین نسخه منطقی نیست؛ replay کامل در staging جدید.
- Restart همان checkpoint؛ Replay تازه از snapshot ثابت به topic ایزوله یا محدوده offsets کنترل‌شده. `startingOffsets=earliest` به تنهایی کافی نیست. dev/standard/fixture جدا؛ producer finished، target offsets، آخرین batch موفق و cutoff تحویل شود.
- برای اثبات کامل بودن Streaming در پایان replay محدود، تست جدا با رکوردهای معتبر جلوبرنده و Batch reference متناظر؛ داده اصلی و شمارنده‌های مرجع را آلوده نکن. قبل از Reconciliation شواهد raw streaming و اختلاف per-key حفظ شود؛ Final صحیح به تنهایی گواه Streaming صحیح نیست.
- قرارداد ۸ ستون و قانون established_cnt >= 15 بدون تغییر. Prometheus مشروط به منابع، ولی progress JSONL و lag از offsets واقعی Spark الزامی برای گزارش تیم است. تنظیمات امنیت و نسخه‌ها تا تست اتصال پیشنهادی‌اند.

منابع داوری: [Spark 3.5.6 Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)، [Kafka integration](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html)، [Spark submit](https://spark.apache.org/docs/3.5.6/submitting-applications.html)، [Kafka 3.9 KRaft](https://kafka.apache.org/39/operations/kraft/)، [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)، [ClickHouse ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree). این بازبینی مستندمحور است؛ اجرای واقعی سرویس‌ها یا آزمون crash در این مرحله انجام نشده است.


## ۱. تحویل سریع در یک نگاه

| موضوع | قرارداد |
|---|---|
| ورودی | Kafka JSON؛ key=cell_id؛ raw archive از نفر Ingestion |
| خروجی | یک سطر snapshot کامل به ازای هر cell و دقیقه بسته‌شده توسط Watermark |
| مقصد dev | `telecom_dev.kpi_cell_minute_stream` |
| مقصد standard | `telecom_standard.kpi_cell_minute_stream` |
| مقصد fixture | `telecom_fixture.kpi_cell_minute_stream` |
| کلید | `(cell_id, window_start)` در همان DB |
| زمان | `end_ts`, UTC، tumbling 1 minute، ابتدای پنجره |
| حالت | Append در query KPI، foreachBatch synchronous، append JDBC |
| اعتبارسنجی | explicit schema، quarantine، dedup event_id، region lookup |
| Watermark | ۵ دقیقه اولیه پیشنهادی، ثبت progress، بدون drop عادی در baseline |
| اتصال | `jdbc:clickhouse://clickhouse:8123/<db>` از شبکه مشترک؛ user پیشنهادی `stream_writer` |
| نوشتن ممنوع | final، alerts، batch، dim_cells؛ این‌ها به‌عهده مالک DB/Batch هستند |

`stream_writer` نام پیشنهادی جدید با مجوز محدود است؛ تحقیقات قبلی `spark_writer` داشتند. قبل از شروع اتصال، نام کاربری، رمز (خارج Git)، host و نسخه JDBC را از DB owner بگیر. اگر Spark روی سیستم جداست `clickhouse` DNS فقط در شبکه Docker مشترک resolve می‌شود؛ تونل/شبکه خصوصی با DB owner هماهنگ شود، هیچ DB public. از داخل کانتینر localhost اشتباه است. Spark `spark.sql.session.timeZone=UTC` و JVM UTC.

## ۲. ورودی و کیفیت

Topic پیشنهادی ۱.۱ `cdr.raw.v1.dev`, `cdr.raw.v1.standard`, `cdr.raw.v1.fixture` (نام پایه گزارش تو `cdr.raw.v1`، suffix پیشنهادی برای جداسازی؛ با Producer توافق کن). هر dataset/topic/checkpoint و DB جدا؛ fixture قبل از تست clean، inventory متناظر. Schema واقعی JSON:

```json
{"event_id":"C000000001","subscriber_id":"S000006556","cell_id":"CELL0001","start_ts":"2025-12-31T23:58:49Z","end_ts":"2026-01-01T00:00:00Z","outcome":"COMPLETED","schema_version":1}
```

سه شناسه String غیرخالی، start/end timestamp UTC معتبر، outcome فقط سه مقدار COMPLETED/DROPPED/FAILED، schema_version integer=1، cell_id در inventory همان dataset. شرط `start_ts <= end_ts` (FAILED مساوی است). BAD timestamp، NULL، JSON خراب یا UNKNOWN به quarantine؛ Inner Join نکن، Left Join و کنترل unmatched. `region_id` را از CSV inventory یا `dim_cells FINAL` snapshot ثابت و یکتا بگیر. `active` فعلاً همه true؛ حذف inactive در داده آینده نیاز به توافق. به زمان دیواری اعتبارسنجی نکن؛ داده مربوط به 2026-01-01 است. scope end_ts baseline: dev [00:00,00:20)، standard [00:00,01:40)، UTC. شروع تماس قبل از روز مجاز است. کنترل محدوده end_ts پیشنهاد برای جلوگیری از آلودگی state؛ قبل از watermark اجرا شود. برای late test کنترل‌شده دامنه همان snapshot مشتق‌شده.

قبل از dedup همه validation انجام شود. تکرار event_id با payload یکسان فقط یک بار accepted؛ payload متناقض quarantine و اعلام failure/تصمیم مشترک. برای fixture، ورودی ۵: C000000001 اول valid، دوم duplicate؛ BAD1 UNKNOWN، BAD2 start>end، BAD3 schema_version=99. خروجی مرجع Batch/Final فقط یک تلاش (C1,D0,F0)، `input=5,valid=1,duplicate=1,rejected=3`. در Append ممکن است هنوز صفر ردیف Stream باشد؛ تست sink با ورودی معتبر جلوبرنده در محیط مجزا و reference متناظر. هیچ رکورد fixture وارد main نشود.

Quarantine ترجیحاً Parquet/JSONL پایدار: dataset, run_id, raw_payload, event_id nullable, reason_code, observed_at UTC, topic, partition, offset؛ شناسه offset برای retry. مسیر پیشنهادی `quarantine/<dataset>/<run_id>/`. کدهای مشترک MALFORMED_JSON, MISSING_FIELD, BAD_TIMESTAMP, INVALID_TIME_ORDER, UNKNOWN_CELL, INVALID_OUTCOME, UNSUPPORTED_SCHEMA, OUT_OF_RANGE, CONFLICTING_EVENT_ID. late معتبر با invalid فرق دارد؛ raw و evidence حفظ و Batch آن را می‌شمارد.

## ۳. اسکیما دقیق خروجی

| ستون اجباری | Spark | ClickHouse | مثال |
|---|---|---|---|
| cell_id | StringType | String | CELL0001 |
| window_start | TimestampType | DateTime('UTC') | 2026-01-01 00:02:00 |
| region_id | StringType | LowCardinality(String) | R1 |
| completed_cnt | LongType | UInt64 | 23 |
| dropped_cnt | LongType | UInt64 | 1 |
| failed_cnt | LongType | UInt64 | 1 |
| established_cnt | LongType | UInt64 | 24 |
| total_attempts | LongType | UInt64 | 25 |

تمام ستون‌ها non-null و counts نامنفی. Timestamp واقعی نه String، نه struct `window`؛ `window.start` را alias کن. ثانیه و میلی‌ثانیه صفر. `established=C+D`, `total=C+D+F`. نرخ قطع `100*D/established` و fail `100*F/total`، مخرج صفر NULL. **ستون‌های rate را نفرست**؛ DB با MATERIALIZED حساب می‌کند. `updated_at` را هم نفرست؛ در schema نسخه ۱.۳ DB زمان درج می‌گذارد. ستون‌های اضافه مثل `window_end`, `event_id`, `source`, `batch_id` را در KPI sink نفرست؛ metadata جدا. این DDL هنوز revision منطقی ندارد؛ اگر تیم revision را پذیرفت، نسخه جدید قرارداد ابلاغ شود.

نمونه JSON نمایشی خروجی واقعی baseline dev (فقط فرمت مثال، timestamp در Spark نوع Timestamp):

```json
{"cell_id":"CELL0001","window_start":"2026-01-01T00:02:00Z","region_id":"R1","completed_cnt":23,"dropped_cnt":1,"failed_cnt":1,"established_cnt":24,"total_attempts":25}
```

برای window با فقط FAILED: C0,D0,F10, established0,total10، drop=NULL و fail=100%. پنجره بدون رخداد ارسال نکن. منطقه KPI وزنی در DB محاسبه می‌شود؛ خروجی region-level لازم نیست و در جدول سلول درج نشود. دو دقیقه متوالی هشدار از final در DB محاسبه می‌شود؛ مسئول Streaming فقط KPI و کیفیت. تصحیح گزارش R&D §۲.۱: حداقل ۱۵ established=C+D، نه ۱۵ COMPLETED؛ شرط `established_cnt>=15 AND 5*dropped_cnt>established_cnt`. در dev شرط C>=15 سه پنجره هشدار صحیح را حذف می‌کند.

## ۳.۱. فرهنگ داده کامل KPI و مثال از خام تا مقصد — نسخه ۱.۳

تمام هشت ستون زیر **الزامی، غیر NULL، مسئول تولید Spark** هستند. نوع Spark باید همان نوع جدول قرارداد باشد؛ در JDBC `window_start` از نوع timestamp است، نه JSON String؛ همه counts با `long`/`BIGINT` cast شوند. `LowCardinality(String)` در ClickHouse جزئیات ذخیره‌سازی است و Spark مقدار String می‌فرستد. ترتیب ستون‌ها در `.select(*COLS)` ثابت است. هیچ‌کدام از counts با درصد یا تعداد delta جایگزین نشوند. Spark باید قبل از ارسال null و منفی و نبود فیلد را بررسی کند؛ ClickHouse ممکن است برای ستون حذف‌شده مقدار پیش‌فرض نوع بسازد، پس CHECK به‌تنهایی جای validation نیست.

### منشأ داده: Data Lineage ورودی (قبل از ساخت KPI)

هر سطر خام یک **تلاش تماس** است، نه یک مشترک و نه یک دقیقه. شمارش بر مبنای رخداد معتبر یکتای `event_id` است. در این جدول هیچ `subscriber_id` یا `event_id` ذخیره نمی‌شود؛ قابلیت trace با آرشیو و evidence حفظ می‌شود. 

| فیلد ورودی | نوع Spark / منبع | معنی و اثر در مقصد | کنترل لازم |
|---|---|---|---|
| `event_id` | String / CDR | شناسه یکتای تلاش تماس در snapshot؛ تعیین dedup؛ ستون KPI نیست | غیرخالی؛ payload یکسان تکراری فقط یک بار؛ conflict گزارش و توقف انتشار تا رفع |
| `subscriber_id` | String / CDR | شناسه مشترک؛ برای trace و validation، نه `COUNT(DISTINCT subscriber_id)` | غیرخالی؛ یک مشترک می‌تواند چند تماس داشته باشد |
| `cell_id` | String / CDR | شناسه سلول؛ مستقیم به کلید خروجی | exact match با inventory همان snapshot؛ UNKNOWN مردود |
| `start_ts` | Timestamp / CDR | زمان شروع تماس؛ برای validation، نه group by | parse ISO UTC، `start_ts <= end_ts`؛ شروع قبل از روز مجاز است |
| `end_ts` | Timestamp / CDR | پایان تماس؛ event time برای window | parse ISO UTC و scope dataset؛ آینده نامعتبر قبل از state رد شود |
| `outcome` | String / CDR | یکی از سه وضعیت؛ تعیین شمارنده‌ها | فقط `COMPLETED`, `DROPPED`, `FAILED`؛ NULL/مقدار دیگر مردود |
| `schema_version` | Integer / CDR | نسخه قرارداد داده خام | فقط مقدار ۱؛ در KPI ذخیره نمی‌شود |
| `region_id` | String / inventory | منطقه وابسته به سلول؛ از lookup به دست می‌آید | lookup ثابت و یکتا روی `cell_id`؛ missing/ambiguous رد یا fail run |
| `technology`, `capacity_mbps`, `active` | inventory CSV | مشخصات سلول در `dim_cells`؛ نه ستون KPI | در این snapshot ثابت؛ active فیلتر KPI نیست؛ join تله‌متری لازم نیست |

Schema اصلی و inventory را از فایل‌های همان dataset بگیر. timestamp ها در Spark و JVM و مقصد UTC باشند. یک سلول فقط یک منطقه دارد؛ `region_id` را در aggregation نگه می‌داریم ولی کلید منطقی تنها `(cell_id,window_start)` است. اگر lookup چند منطقه برای یک سلول بدهد، group by سه‌تایی مشکل را حل نمی‌کند؛ inventory نامعتبر است و انتشار ممنوع. در صورت تغییر inventory بین runها hash و snapshot متفاوت است و نتایج بدون تعیین scope مقایسه نمی‌شوند.

### فرهنگ ستون‌به‌ستون: هشت ستون اجباری

#### 1. `cell_id` — شناسه سلول شبکه

- نوع: Spark `StringType` → ClickHouse `String`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: از `CDR.cell_id` بعد از validation؛ هیچ تولید شناسه یا join با subscriber لازم نیست.
- مثال: `CELL0001`؛ دو تماس در یک سلول در یک دقیقه، یک کلید می‌سازند.
- کنترل صحت: غیرخالی، عضو inventory ثابت؛ با دقیقه کلید منطقی است.
- مصرف: فیلتر و drill-down سلول و اتصال به dim_cells.

#### 2. `window_start` — آغاز دقیقه پایان تماس

- نوع: Spark `TimestampType` → ClickHouse `DateTime('UTC')`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: floor timestamp فیلد `end_ts` تا دقیقه؛ در Streaming `window(end_ts, "1 minute").start` و Batch `date_trunc('minute', end_ts)`.
- مثال: `2026-01-01T00:02:59Z → 00:02:00Z`؛ `00:03:00Z → 00:03:00Z`؛ تماس شروع 00:01 و پایان 00:02 در دقیقه 00:02 است.
- کنترل صحت: UTC، بدون ثانیه/اعشار غیرصفر، در scope؛ بازه `[window_start, window_start+60s)`.
- مصرف: محور زمانی Grafana، کلید تطبیق و تشخیص دقیقه‌های متوالی.

#### 3. `region_id` — منطقه مخابراتی سلول

- نوع: Spark `StringType` → ClickHouse `LowCardinality(String)`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: Left lookup `CDR.cell_id = inventory.cell_id` بعد از schema validation؛ unmatched را جدا رد کن.
- مثال: `CELL0001 → R1` طبق inventory واقعی.
- کنترل صحت: یک مقدار غیرخالی ثابت برای سلول؛ نه از فرمول شماره سلول یا ورودی Kafka به‌تنهایی.
- مصرف: تجمیع وزنی در سطح منطقه و فیلتر؛ منطقه جزو کلید نیست.

#### 4. `completed_cnt` — تعداد تماس‌هایی که با وضعیت موفق تمام شده‌اند

- نوع: Spark `LongType` → ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: `SUM(CASE WHEN outcome='COMPLETED' THEN 1 ELSE 0 END)` روی رکوردهای معتبر یکتا در کلید.
- مثال: اگر سه event_id مجزا COMPLETED و یک retry تکراری داشته باشیم، مقدار ۳ است نه ۴.
- کنترل صحت: عدد صحیح غیرمنفی؛ FAILED و DROPPED را نشمار؛ صفر واقعی مجاز.
- مصرف: حجم تماس موفق و بخشی از مخرج Drop Rate.

#### 5. `dropped_cnt` — تعداد تماس‌های برقرارشده که قطع شده‌اند

- نوع: Spark `LongType` → ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: `SUM(CASE WHEN outcome='DROPPED' THEN 1 ELSE 0 END)` روی همان گروه.
- مثال: دو رخداد معتبر یکتای DROPPED → ۲.
- کنترل صحت: غیرمنفی؛ `dropped_cnt <= established_cnt`؛ FAILED را نشمار.
- مصرف: صورت Drop Rate و هشدار افت کیفیت.

#### 6. `failed_cnt` — تعداد تلاش‌هایی که برقرار نشده‌اند

- نوع: Spark `LongType` → ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: `SUM(CASE WHEN outcome='FAILED' THEN 1 ELSE 0 END)` روی همان گروه.
- مثال: یک FAILED با start=end یک تلاش است.
- کنترل صحت: غیرمنفی؛ `failed_cnt <= total_attempts`؛ جزو established نیست.
- مصرف: صورت Fail Rate و تشخیص مشکل برقراری تماس.

#### 7. `established_cnt` — کل تماس‌های برقرارشده، شامل موفق و قطع‌شده

- نوع: Spark `LongType` → ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: `completed_cnt + dropped_cnt`؛ مستقیماً از همان دو aggregate بساز.
- مثال: C=23,D=1,F=1 → established=24.
- کنترل صحت: `established_cnt = C+D`؛ می‌تواند صفر باشد اگر همه FAILED؛ `<= total_attempts`.
- مصرف: مخرج Drop Rate و حداقل ۱۵ تماس برای eligibility هشدار.

#### 8. `total_attempts` — کل تلاش‌های معتبر یکتا در سلول و دقیقه

- نوع: Spark `LongType` → ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده Spark.
- منشأ و روش: `completed_cnt + dropped_cnt + failed_cnt`؛ برابر count سطرهای valid unique همان گروه.
- مثال: C=23,D=1,F=1 → total=25.
- کنترل صحت: بزرگ‌تر از صفر برای سطر منتشرشده؛ دقیقاً C+D+F؛ در محدوده signed Long Spark؛ دقیقه خالی اصلاً سطر ندارد.
- مصرف: مخرج Fail Rate، حجم ترافیک و کنترل جمع رکوردها.

### ستون‌هایی که Spark نباید ارسال کند

| ستون | جدول / نوع ClickHouse | تعریف، فرمول، مثال، مسئول |
|---|---|---|
| `drop_rate` | هر سه KPI / Nullable(Float64) MATERIALIZED | `100.0*dropped_cnt/nullIf(established_cnt,0)`؛ مثال C23/D1 → 4.1666667؛ واحد **درصد ۰ تا ۱۰۰** نه نسبت ۰ تا ۱؛ وقتی همه FAILED مخرج صفر و NULL است. ClickHouse محاسبه می‌کند. |
| `fail_rate` | هر سه KPI / Nullable(Float64) MATERIALIZED | `100.0*failed_cnt/nullIf(total_attempts,0)`؛ مثال F1/25 → 4.0؛ با سطر معتبر total>0 پس non-null، نوع nullable برای دفاع از مخرج صفر. ClickHouse محاسبه می‌کند. |
| `threshold_breach_flag` | Stream, Batch, Batch stage, Final / UInt8 MATERIALIZED | 1 فقط اگر `established_cnt>=15 AND toUInt128(dropped_cnt)*5>toUInt128(established_cnt)`؛ شرط یک دقیقه، نه دو دقیقه متوالی. DB محاسبه می‌کند؛ Spark ارسال نکند. |
| `updated_at` | stream و final / DateTime64(3,'UTC') DEFAULT now64(3) | زمان درج سمت DB با دقت میلی‌ثانیه؛ نه end_ts، watermark یا زمان پردازش Spark. نسخه replacement است، نه نسخه منطقی قطعی؛ در retry ممکن است عوض شود. |
| `computed_at` | batch و batch_stage / DateTime64(3,'UTC') DEFAULT now64(3) | زمان ثبت سطر در DB؛ نه زمان پایان Spark SQL یا انتشار snapshot. DB تنظیم می‌کند. |
| `source` | final / LowCardinality(String) | مالک DB صریحاً `streaming` وقتی کلید/region/همه شمارنده‌ها دقیقاً با Batch match هستند، وگرنه `reconciled`؛ در ۱.۳ DEFAULT حذف شده تا منشأ اشتباه پنهان نشود. Spark ارسال نمی‌کند. |

نرخ‌ها در نسخه ۱.۳ `MATERIALIZED` هستند، نه `DEFAULT` قابل override. از insert با لیست ستون صریح استفاده کن، `insert_allow_materialized_columns` را فعال نکن. خواندن مستقیم با `SELECT *` ممکن است ستون‌های MATERIALIZED را ندهد؛ برای Stream/Final از viewها و برای Batch از نام ستون صریح استفاده کن. نرخ منطقه/کل شبکه = نسبت مجموع صورت به مجموع مخرج، نه `AVG(drop_rate)` یا `AVG(fail_rate)`؛ NULL به‌عنوان zero fill نمایش داده نشود. نمونه فقط FAILED با C0,D0,F10: established=0,total=10,drop=NULL,fail=100. نمونه بدون رکورد: هیچ سطر KPI تولید نمی‌شود (no data ≠ zero).

### مثال آموزشی کامل (ساختگی، جدا از دیتاست‌های اصلی)

فرض: inventory ثابت `CELL0001 → R1`؛ همه ردیف‌های معتبر `schema_version=1` و subscriber غیرخالی دارند، UTC و start_ts معتبر دارند. در جدول زیر تنها ستون‌های لازم برای توضیح نشان داده شده‌اند. `X1` دوبار با payload یکسان آمده است؛ `X5` سلول UNKNOWN دارد.

| event_id | cell_id | end_ts (روز 2026-01-01 UTC) | outcome | نتیجه validation/dedup |
|---|---|---|---|---|
| X1 | CELL0001 | 00:02:05 | COMPLETED | valid unique |
| X2 | CELL0001 | 00:02:25 | DROPPED | valid unique |
| X1 | CELL0001 | 00:02:05 | COMPLETED | duplicate؛ حذف |
| X3 | CELL0001 | 00:02:59 | FAILED | valid unique |
| X4 | CELL0001 | 00:03:00 | FAILED | valid unique؛ دقیقه بعد |
| X5 | UNKNOWN | 00:02:11 | COMPLETED | rejected؛ quarantine |

کیفیت: `input=6, valid=4, duplicate=1, rejected=1`؛ هر ورودی دقیقاً یک طبقه. برای Streaming مثال فرض می‌کند همه رکوردهای valid به موقع و قبل از eviction دیده شده‌اند و پنجره‌ها بسته شده‌اند. Batch هر دو دقیقه را مستقل از watermark می‌شمارد. خروجی دو سطر، نه چهار، نه شش:

| cell_id | window_start UTC | region_id | completed_cnt | dropped_cnt | failed_cnt | established_cnt | total_attempts |
|---|---|---|---:|---:|---:|---:|---:|
| CELL0001 | 2026-01-01 00:02:00 | R1 | 1 | 1 | 1 | 2 | 3 |
| CELL0001 | 2026-01-01 00:03:00 | R1 | 0 | 0 | 1 | 0 | 1 |

پس از درج، DB سطر اول `drop_rate=50`, `fail_rate≈33.333333` و سطر دوم `drop_rate=NULL`, `fail_rate=100` می‌سازد. جمع attempts=4. با وجود ۵۰٪ drop در دقیقه اول، هیچ alert نداریم: established=2<15 و دو دقیقه متوالی qualifying نداریم. این مثال آموزشی جای اعداد مرجع اصلی نیست. نمونه واقعی dev CELL0001 دقیقه 00:02 همان `23,1,1,24,25` است.

### کنترل خروجی Spark قبل از هر write

برای هر سطر schema، ۸ ستون و نوع، non-null، nonempty IDs، دقیقه UTC aligned، counts نامنفی، `C+D=established`، `C+D+F=attempts`، `attempts>0` و lookup inventory را بررسی کن. برای هر snapshot خروجی کلید تکراری ممنوع؛ برای Streaming duplicate فیزیکی ناشی از retry همان snapshot جدا از duplicate داخل aggregation است. اگر مقدار نادرست دیدی fail کن، با cast خاموش، `fillna(0)` یا ساخت region فرضی آن را پنهان نکن. 

نمونه validator روی DataFrame **غیر Streaming** (داخل foreachBatch یا خروجی نهایی Batch؛ قبل از JDBC، برای dev؛ cache/unpersist در کد واقعی تا actionهای متعدد نتیجه ثابت داشته باشند):

```python
from pyspark.sql import functions as F, types as T
from functools import reduce

COLS = ['cell_id','window_start','region_id','completed_cnt','dropped_cnt',
        'failed_cnt','established_cnt','total_attempts']
COUNTS = COLS[3:]

def validate_kpi_snapshot(df):
    expected = [T.StringType(), T.TimestampType(), T.StringType()] + [T.LongType()]*5
    if df.columns != COLS or [f.dataType for f in df.schema.fields] != expected:
        raise ValueError('KPI schema mismatch')
    nulls = reduce(lambda a,b: a | b, [F.col(c).isNull() for c in COLS])
    negatives = reduce(lambda a,b: a | b, [F.col(c) < 0 for c in COUNTS])
    C,D,Fc,E,A = [F.col(c).cast('decimal(38,0)') for c in COUNTS]
    bad = (nulls | negatives | (F.length(F.trim('cell_id')) == 0)
           | (F.length(F.trim('region_id')) == 0)
           | (F.col('window_start') != F.date_trunc('minute','window_start'))
           | (E != C+D) | (A != C+D+Fc) | (A <= 0))
    if df.where(bad).limit(1).count():
        raise ValueError('Invalid KPI snapshot')
    if df.groupBy('cell_id','window_start').count().where('count != 1').limit(1).count():
        raise ValueError('Duplicate KPI key inside snapshot')
    return df
```

این تابع صرفاً کنترل محلی grain و schema است؛ عضویت و region را با inventory و scope را با run metadata جدا کنترل کن. در Streaming stateful، هر micro-batch را به‌طور کامل consume کن؛ validator با cache و writer در همان foreachBatch اجرا شود و روی DataFrame streaming مستقیم `count()` نزن. validator و JDBC این نسخه هنوز در محیط Spark اجرا نشده‌اند.

### کاربرد فرهنگ داده برای مسئول Streaming

- خروجی `foreachBatch` فقط snapshot کامل KPI برای پنجره‌های بسته‌شده است؛ هر سطر هشت ستون. اگر پنجره هنوز باز است، هیچ سطر fake با صفر نده. اگر retry همان micro-batch، snapshot ثابت با همان C/D/F؛ `updated_at` را سرور تولید می‌کند. 
- ثبت metrics با run scope/offsetهای موفق و quarantine جدا؛ همان run_id در Restart، run_id جدید برای Replay، و نام مقصد replay از DB owner. خطای validation یا write را propagate کن. در صورت انتخاب Update جایگزین، snapshot کامل پنجره نه delta؛ به تغییر contract ستون نیاز نیست ولی mode/coverage متفاوت است.
- برای درج مستقیم ۸ ستون، نمونه SQL پایین فقط demo؛ اجرای واقعی PySpark از `.select(*COLS)` و JDBC append استفاده کند. در foreachBatch روی DataFrame persist شده `validate_kpi_snapshot` و write و سپس unpersist در finally؛ با failure به Spark اجازه retry بده. Spark اجازه نوشتن computed rates/final/alerts/dim را ندارد.

## ۴. پیاده‌سازی پیشنهادی و نکته حیاتی Spark

طبق R&D شما، Spark/PySpark 3.5.6، Java 17، Scala 2.12 و connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6` کاندید. Kafka 3.9.0 و JDBC/ClickHouse connector هنوز نیازمند تأیید عملی‌اند. ۱۲ partition، ۸ shuffle partition، ۴ executor core، `maxOffsetsPerTrigger=50000` نقطه شروع، نه الزام. `startingOffsets=earliest` فقط بدون checkpoint، `failOnDataLoss=true`. `spark.sql.session.timeZone=UTC`.

مسیر اصلی: query KPI: parse + validation + region lookup (left join ثابت) → Watermark 5m → `dropDuplicatesWithinWatermark(['event_id'])` → aggregation window 1m → Append → foreachBatch JDBC. Quarantine query مستقل با checkpoint و offset evidence جدا. Checkpoint روی filesystem پایدار و قابل دسترس Worker/Driver، نه /tmp و نه volume محلی غیرمشترک در کلاستر چندمیزبانه. Spark 3.5.6 chaining چند عملگر stateful را در Update/Complete پشتیبانی نمی‌کند. Append محدودیت خاص Update را ندارد، اما query دقیق باید با dev، fixture، watermark، duplicate و restart تست شود؛ correctness check را خاموش نکن. Dedup bounded بعد از eviction تضمین سراسری ندارد. اگر نیاز واقعی به پنجره باز یا شکست تست Append وجود داشت، جایگزین دو query: A dedup → durable clean Parquet append، B aggregation Update با checkpoint مستقل و کنترل ترتیب داده و drain هر دو. هر دو مسیر همزمان به یک مقصد ننویسند.

کد نمونه query KPI، فرض می‌کند `validated_df` معتبر (ولی ممکن است تکراری)، `end_ts Timestamp`، `event_id` و `region_id` موجود و نسخه Spark/JDBC تست شده است:

```python
import os
from pyspark.sql import functions as F

spark.conf.set('spark.sql.session.timeZone', 'UTC')
DB = os.environ['CDR_DB']
assert DB in {'telecom_dev', 'telecom_standard', 'telecom_fixture'}
COLS = ['cell_id','window_start','region_id','completed_cnt','dropped_cnt',
        'failed_cnt','established_cnt','total_attempts']
kpi = (validated_df.withWatermark('end_ts','5 minutes')
    .dropDuplicatesWithinWatermark(['event_id'])
    .groupBy('cell_id','region_id',F.window('end_ts','1 minute'))
    .agg(*[F.sum(F.when(F.col('outcome')==name,1).otherwise(0)).cast('long').alias(col)
           for name,col in [('COMPLETED','completed_cnt'),('DROPPED','dropped_cnt'),('FAILED','failed_cnt')]])
    .withColumn('window_start',F.col('window.start'))
    .withColumn('established_cnt',F.col('completed_cnt')+F.col('dropped_cnt'))
    .withColumn('total_attempts',F.col('established_cnt')+F.col('failed_cnt'))
    .select(*COLS))

def sink(df, batch_id):
    # Define validate_kpi_snapshot from the dictionary section first.
    snapshot = df.select(*COLS).persist()
    try:
        validate_kpi_snapshot(snapshot)
        # Also validate inventory and run scope before actual integration.
        # Synchronous write; propagate failures so Spark can retry.
        (snapshot.coalesce(2).write.format('jdbc')
          .option('url',f"jdbc:clickhouse://{os.environ.get('CH_HOST','clickhouse:8123')}/{DB}")
          .option('driver','com.clickhouse.jdbc.ClickHouseDriver')
          .option('dbtable',os.environ.get('CH_STREAM_TABLE','kpi_cell_minute_stream'))
          .option('user',os.environ['CH_USER'])
          .option('password',os.environ['CH_PASSWORD'])
          .option('batchsize','5000').mode('append').save())
    finally:
        snapshot.unpersist()

query = (kpi.writeStream.outputMode('append').foreachBatch(sink)
    .option('checkpointLocation',os.environ['KPI_CHECKPOINT'])
    .start())
```

این نمونه کل job نیست و اجرا نشده؛ validation، quarantine مستقل، metrics و کنترل run را خودت پیاده‌سازی کن. `CH_STREAM_TABLE` فقط نام مقصد مجاز DB owner، `KPI_CHECKPOINT` پایدار و جدا. درایور pinned و timezone JDBC را smoke-test کن، `coalesce(2)` فقط نقطه شروع، در صورت مشکل type mapping از connector سازگار یا HTTP با explicit column list استفاده کن. هر batch باید تمام سطرهای output مصرف شوند؛ اگر هیچ داده‌ای نبود writer fail مصنوعی نکند. نسخه و dependency دقیق Spark/Kafka/JDBC در README.

## ۵. Idempotency، restart و replay

ClickHouse `ReplacingMergeTree(updated_at)` از کلید window استفاده می‌کند. **Snapshot کامل هر پنجره را بفرست، delta نه.** در Append اگر C30,D15,F2 برای یک کلید ارسال و retry شود، نتیجه منطقی همچنان C30,D15,F2 است نه C60,D30,F4. دو snapshot متفاوت برای کلید بسته‌شده در همان run باید به عنوان خطا بررسی شوند؛ مثال نسخه قبلی (Update) برای Append عادی نیست. با `FINAL` تکرار منطقی حذف می‌شود، ولی event_id تکراری داخل aggregation تصحیح نمی‌شود. foreachBatch at-least-once است؛ commit بعد از write موفق. در retry همان batch snapshot کامل تکرار می‌شود؛ asynchronous یا retry دیرهنگام بعد از batch بعدی ممنوع، فقط یک writer برای یک dataset. `updated_at` زمان درج است نه revision مطمئن؛ replay کامل تازه روی مقصد موجود انجام نده.

Restart: همان checkpoint و source offsets، checkpoint KPI/Quarantine جدا. Replay کامل: DB owner یک مقصد staging جدا می‌دهد (یا test DB جدا)، checkpoint تازه، raw snapshot/offset محدوده مشخص، بعد از drain و exact comparison scope بسته‌شده و ثبت tail، مالک DB publish کنترل‌شده می‌کند. مقایسه قبل از reconcile الزامی، چون Batch ممکن است خطای Streaming را بپوشاند. `startingOffsets=earliest` فقط query با checkpoint تازه. Kafka retention را برای آزمون‌ها کافی نگه دارید؛ offsets اولیه/نهایی، producer finished marker یا metadata خارج KPI. Kafka lag صفر به‌تنهایی کافی نیست؛ آخرین batch موفق، offset هدف و watermark مؤثر و emit بررسی شود. Append تنها پنجره‌های بسته‌شده را می‌نویسد. آخرین حدود ۵–۶ دقیقه ممکن است پس از replay محدود باقی بماند؛ sleep یا AvailableNow به‌تنهایی event-time را جلو نمی‌برد. Batch/Final کامل tail را پوشش می‌دهد، نه درج آن به نام Stream. در هر run آخرین closed cutoff و scope را تحویل بده. closed windows (end <= watermark مؤثر و فرصت emit) باید با مرجع دقیق برابر باشند؛ missing closed/extra/mismatch خطاست مگر دیررس عمدی توضیح‌داده‌شده. tail را جدا `PENDING_WATERMARK` گزارش کن. replay مجدد در staging با همان snapshot و محدوده، مقایسه قبل از reconcile؛ اختلاف coverage را پنهان نکن.

## ۶. Watermark و آزمون late

۵ دقیقه شروع: دیررسی واقعی فایل dev=239s، standard=119s، اما Kafka partitions ممکن است بیشتر شود. ثبت `StreamingQueryProgress` برای هر query: batchId, inputRowsPerSecond, processedRowsPerSecond, numInputRows, durationMs, eventTime.max/watermark, stateOperators.numRowsDroppedByWatermark و offsets. Watermark بر اساس event time است؛ `start_ts` غلط BAD2 را قبل از state رد کن، end_ts غلط نیز کنترل شود. اگر بدون تزریق late drop دیده شد علت و تنظیم را بررسی کن؛ نتیجه را با Batch مقایسه کن.

تست late در dev ایزوله، پس از جلو رفتن watermark مؤثر از 00:03 و emit واقعی پنجره 00:02 و drain baseline:

```json
{"event_id":"LATE0001","subscriber_id":"S000000001","cell_id":"CELL0001","start_ts":"2026-01-01T00:02:00Z","end_ts":"2026-01-01T00:02:30Z","outcome":"DROPPED","schema_version":1}
```

همان پیام به Kafka و آرشیو مشتق‌شده Batch؛ فایل اصلی و Manifest دست‌نخورده. انتظار با late drop واقعی: Stream آن پنجره 23/1/1، Batch 23/2/1، پس از reconcile Final=Batch. `numRowsDroppedByWatermark`/evidence و actual window diff را تحویل بده. علاوه بر یک mismatch عمدی در closed scope، tail طبیعی را جدا گزارش کن. اگر drop نشد بررسی کن watermark مؤثر و وضعیت بسته‌شدن پنجره؛ صرفاً اضافه کردن پیام پس از sleep کافی نیست. baseline جدا اجرا شود.

## ۷. متریک‌ها و تحویل

جدول `pipeline_metrics` همان DB: run_id String ثابت، pipeline_type='streaming' (حتی در fixture)، input_rows,valid_rows,duplicate_rows,rejected_rows Nullable(UInt64)، duration_sec Float64، status='SUCCESS'/'FAILED'، kafka_lag Nullable UInt64 (backlog offsets). recorded_at default. یک رکورد خلاصه منطقی؛ برای progress JSONL جدا. valid_rows = unique valid قبل از late؛ `input=valid+duplicate+rejected` در صورت شمارش دقیق و یک دسته. late جدا در evidence (DDL نسخه ۱.۳ late_rows ندارد)، شمارش دقیق ناموجود را در DB به صورت NULL و دلیل را در evidence بنویس، نه صفر ساختگی. retry metrics را دوباره sum نکن. ثبت trace برای یک event_id (raw payload/offset، outcome، window key، وضعیت accepted و سهم در counters). مسئول DB فقط aggregate می‌خواهد، نه raw CDR داخل CH.

| معیار baseline کامل Batch/Final (نه لزوماً Stream Append) | dev | standard |
|---|---:|---:|
| logical windows | 400 | 20,000 |
| total_attempts | 10,000 | 1,000,000 |
| completed | 9474 | 954615 |
| dropped | 247 | 20053 |
| failed | 279 | 25332 |
| established | 9721 | 974668 |

```sql
SELECT count(),uniqExact(tuple(cell_id,window_start)),sum(total_attempts),
 sum(completed_cnt),sum(dropped_cnt),sum(failed_cnt)
FROM telecom_dev.v_kpi_stream;
```

این فقط کنترل اولیه است؛ در Stream Append تعداد کامل ۴۰۰/۲۰۰۰۰ اجباری نیست؛ exact per-key diff با batch روی closed scope بعد از drain، tail جدا و Final کامل. DB owner `v_reconciliation_diff` را در اختیار تیم قرار می‌دهد. قبل از publish: نام dataset/run/snapshot، پایان offsets، checkpoint paths، schema output، sample 10 rows، logs، counts، late evidence، timing/CPU/RAM، تست restart و fixture را تحویل بده. روز ۱ schema و connectivity، روز ۵ dev end-to-end، روز ۶–۷ standard، روز ۸–۹ replay evidence. تغییر schema یا Watermark را قبل از اجرا با Batch/DB اعلام کن.

## ۷.۱. فرهنگ داده و اندازه‌گیری `pipeline_metrics` — نسخه ۱.۳

این جدول KPI تماس نیست؛ یک **خلاصه پایانی برای هر اجرای منطقی** است. raw progress هر micro-batch در JSONL/Prometheus می‌ماند. یک summary را در هر دو query Quarantine و KPI یا هر بار task retry ننویس. `run_id` باید در scope DB و `pipeline_type` یکتا باشد (در DB unique constraint نداریم؛ DB owner پیش از retry درج وضعیت را کنترل می‌کند). Restart همان run و checkpoint ادامه است؛ Replay یا اجرای کامل مجدد run_id جدید دارد. نوع fixture با DB مشخص می‌شود؛ `pipeline_type` همچنان `streaming` یا `batch` است. نوع `reconciliation` مخصوص DB owner. نوع‌های مجاز در ۱.۳ با CHECK محدود شده‌اند.

| ستون | نوع Spark (هنگام درج) → ClickHouse | تعریف دقیق، نحوه به دست آوردن، مثال و مسئولیت |
|---|---|---|
| `run_id` | StringType → String | شناسه یکتای اجرای منطقی، از orchestration/CLI؛ مثلاً `dev-stream-001` یا `dev-batch-001`؛ در restart عادی ثابت، replay تازه جدید؛ timestamp ساده بدون کنترل یکتایی کافی نیست. DB آن را تولید نمی‌کند. |
| `pipeline_type` | StringType → LowCardinality(String) | `streaming` برای Spark Streaming، `batch` برای Spark SQL، `reconciliation` برای مالک DB؛ حتی در telecom_fixture. |
| `input_rows` | LongType nullable → Nullable(UInt64) | تعداد رکوردهای خام واقعاً در scope دیده‌شده، شامل malformed/duplicate/rejected، نه count پیام‌های retry یک task. Batch از raw physical lines/records با parser حفظ‌کننده malformed؛ Streaming از محدوده مصرف‌شده واقعی و evidence offset یکتا، نه جمع دو query. dev baseline 10000؛ fixture 5؛ اگر دقیق معلوم نیست NULL. |
| `valid_rows` | LongType nullable → Nullable(UInt64) | تعداد event_id معتبر یکتا **قبل از late/watermark**؛ validation و dedup دقیق مرجع. fixture=1، dev baseline=10000. در Streaming این عدد لزوماً خروجی پنجره‌های بسته‌شده نیست. اگر state/metrics فقط تقریب می‌دهد NULL؛ audit مستقل لازم است. |
| `duplicate_rows` | LongType nullable → Nullable(UInt64) | تعداد وقوع اضافی payload یکسان پس از اولین event_id معتبر؛ اگر ۳ نسخه یکسان، duplicate=2 و valid=1. duplicate transport یا replay خارج scope را با داده خام اشتباه نگیر. conflict دسته جدا در evidence و توقف پذیرش تا حل. |
| `rejected_rows` | LongType nullable → Nullable(UInt64) | تعداد رخدادهای خام نامعتبر، هر رخداد یک بار، نه تعداد reason_codeها. fixture=3؛ malformed و UNKNOWN و timestamp/schema نامعتبر؛ late معتبر rejected نیست. evidence quarantine مطابق scope و شناسه رکورد شمارش شود. |
| `duration_sec` | DoubleType → Float64 | زمان سپری‌شده دیواری اجرای منطقی از start تا terminal (validation، compute، sink یا failure)، شامل توقف در restart همان run؛ اندازه‌گیری wall-clock UTC و ثبت start/end در evidence؛ برای اجرای بدون restart monotonic timer مناسب است. عدد nonnegative/finite. زمان Spark compute جداگانه اندازه‌گیری شود. |
| `status` | StringType → LowCardinality(String) | `SUCCESS` وقتی scope هدف job و write تکمیل شده‌اند؛ `FAILED` هنگام توقف ناموفق نهایی. SUCCESS به معنی PASS آزمون کیفیت/تطبیق نیست؛ acceptance verdict جدا در evidence. Run در حال اجرا summary terminal ندارد. |
| `kafka_lag` | LongType nullable → Nullable(UInt64) | فقط Streaming: آخرین backlog قابل مقایسه به واحد **offset** نه ثانیه؛ مجموع `max(0, LEO_p - processed_next_offset_p)` برای همه partitionهای همان scope/topic و isolation semantics. مثال LEO 1000 و endOffset 980 → 20؛ اگر هر partition یا timestamp نامعلوم است NULL؛ Batch/Reconciliation همیشه NULL. |
| `recorded_at` | ارسال نشود → DateTime64(3,'UTC') | DB `DEFAULT now64(3)`؛ زمان ثبت summary، نه زمان پایان job. timestamp پایان در evidence. |

چهار count در ۱.۳ nullable شده‌اند تا داده اندازه‌گیری‌نشده یا اجرای ناقص با صفر اشتباه نشود. مقدار صفر فقط در صورت مشاهده و اندازه‌گیری واقعی؛ NULL=unknown. هر چهار count دقیق و مربوط به scope یکسان باشند: `input_rows = valid_rows + duplicate_rows + rejected_rows`. اگر conflict باعث fail شد، طبقه‌بندی ناتمام را با NULL گزارش کن و reason را در evidence بنویس. برای job reconciliation این چهار count تنها اگر معنای یکسان raw audit دارند ثبت شوند؛ در غیر این صورت NULL. هیچ late یا watermark به هشت ستون KPI اضافه نشده؛ در evidence جدا (در نسخه آینده می‌توان جدول run/offset metadata ساخت). `valid_rows - late_rows` فقط اگر late تعداد دقیق رخداد یکتای حذف‌شده است معنی دارد؛ در Append هنوز tail منتشرنشده را هم باید در نظر بگیری.

### روش اندازه‌گیری مستقل کیفیت و lag

- برای Batch، قبل از parse تعداد رکوردهای خام را ثبت و malformed را حفظ کن. سپس `rejected_count` از جدول invalid؛ از valid های دارای payload یکسان پس از کنترل conflict، `duplicate_count = valid_before_dedup - valid_unique`; `valid_rows = valid_unique.count()`. برای جلوگیری از چند بار خواندن raw، intermediate ثابت/cached و evidence را حفظ کن. `count` روی JSON خوانده‌شده‌ای که malformed را drop کرده، تعداد input واقعی نیست.
- برای Streaming، Kafka `(topic,partition,offset)` شناسه هر پیام ورودی است؛ retry خواندن همان offset نباید به input اضافه شود. Quarantine query و query KPI ممکن است هر دو همان پیام را ببینند؛ مجموعشان input نیست. `numInputRows` progress را به تنهایی برای exact counts/valid/duplicate کافی ندان. شمارش واقعی از audit معتبر scope و offsets processed؛ برای valid unique قبل از late از audit کامل raw مصرف‌شده و validation/dedup ثابت استفاده کن، یا NULL + دلیل. `numRowsDroppedByWatermark` یک metric state operator است، تعداد یکتای دیررس کل لزوماً نیست. 
- Lag را با offset **exclusive next** آخرین batch موفق و end offset قابل مشاهده در یک زمان نزدیک محاسبه کن؛ اگر query چند source دارد فقط Kafka source متناظر. committed consumer-group lag برای Spark کافی نیست. offset distance لزوماً تعداد دقیق پیام قابل مصرف نیست (compaction/gap/transactions). در run محدود، lag نسبت به target offsets را هم جدا ثبت کن تا Kafka ورودی دیگر باعث اشتباه نشود.

نمونه درج با لیست صریح (اعداد کیفیت fixture واقعی؛ زمان 2.4 ثانیه و lag نمونه فرضی‌اند، در اجرای واقعی اندازه‌گیری شوند):

```sql
INSERT INTO telecom_fixture.pipeline_metrics
(run_id,pipeline_type,input_rows,valid_rows,duplicate_rows,rejected_rows,duration_sec,status,kafka_lag)
VALUES ('fixture-batch-001','batch',5,1,1,3,2.4,'SUCCESS',NULL);
INSERT INTO telecom_fixture.pipeline_metrics
(run_id,pipeline_type,input_rows,valid_rows,duplicate_rows,rejected_rows,duration_sec,status,kafka_lag)
VALUES ('fixture-stream-001','streaming',5,1,1,3,3.8,'SUCCESS',0);
-- نمونه failure فرضی با counts اندازه گیری نشده:
INSERT INTO telecom_fixture.pipeline_metrics
(run_id,pipeline_type,input_rows,valid_rows,duplicate_rows,rejected_rows,duration_sec,status,kafka_lag)
VALUES ('fixture-stream-failure-002','streaming',NULL,NULL,NULL,NULL,1.1,'FAILED',NULL);
```

SUCCESS نمونه Stream صرفاً drain/sink و job کامل است؛ صفر KPI در fixture به خاطر pending watermark ممکن است. Batch باید یک KPI تولید کند. این insertها فقط روی DB آزمایشی جدا، نه دیتاست اصلی. در Spark schema ستون‌های nullable را explicit تعریف کن؛ DataFrame با همه NULL نمی‌تواند نوع را خودکار درست infer کند. `recorded_at` را ارسال نکن.

### نمونه ساخت DataFrame متریک‌ها با Schema صریح برای نقش streaming

تابع زیر فقط الگوی ارسال **یک** summary نهایی است؛ ورودی‌های اندازه‌گیری‌شده run خودت را به آن بده. قبل از فراخوانی، DB owner ثبت نشدن summary قبلی را تأیید کند. هیچ اجرای خودکار در نمونه وجود ندارد. این کد به همان `DB` و credential و نسخه JDBC کد KPI وابسته است.

```python
import os
from pyspark.sql import types as T

METRIC_SCHEMA = T.StructType([
    T.StructField('run_id', T.StringType(), False),
    T.StructField('pipeline_type', T.StringType(), False),
    T.StructField('input_rows', T.LongType(), True),
    T.StructField('valid_rows', T.LongType(), True),
    T.StructField('duplicate_rows', T.LongType(), True),
    T.StructField('rejected_rows', T.LongType(), True),
    T.StructField('duration_sec', T.DoubleType(), False),
    T.StructField('status', T.StringType(), False),
    T.StructField('kafka_lag', T.LongType(), True),
])

def write_run_summary(run_id, input_rows, valid_rows, duplicate_rows,
                      rejected_rows, duration_sec, status, kafka_lag=None):
    if status not in ('SUCCESS','FAILED') or not run_id:
        raise ValueError('Invalid terminal summary')
    counts = [input_rows, valid_rows, duplicate_rows, rejected_rows, kafka_lag]
    if any(v is not None and (not isinstance(v, int) or v < 0 or v > 2**63-1)
           for v in counts):
        raise ValueError('Invalid count')
    if all(v is not None for v in counts[:4]):
        if input_rows != valid_rows + duplicate_rows + rejected_rows:
            raise ValueError('Count classification mismatch')
    if 'streaming' != 'streaming' and kafka_lag is not None:
        raise ValueError('Batch lag must be NULL')
    import math
    if not math.isfinite(duration_sec) or duration_sec < 0:
        raise ValueError('Invalid duration')
    row = (run_id, 'streaming', input_rows, valid_rows, duplicate_rows,
           rejected_rows, float(duration_sec), status, kafka_lag)
    summary = spark.createDataFrame([row], schema=METRIC_SCHEMA)
    (summary.coalesce(1).write.format('jdbc')
     .option('url',f"jdbc:clickhouse://{os.environ.get('CH_HOST','clickhouse:8123')}/{DB}")
     .option('driver','com.clickhouse.jdbc.ClickHouseDriver')
     .option('dbtable','pipeline_metrics')
     .option('user',os.environ['CH_USER'])
     .option('password',os.environ['CH_PASSWORD'])
     .mode('append').save())
```

این تابع خود متریک‌ها را اندازه نمی‌گیرد و برای درج تکراری atomic check ندارد؛ از orchestration واحد و سیاست retry بخش بعد استفاده کن. مقادیر Python `None` به SQL NULL تبدیل شوند (در smoke-test بررسی کن).

برای ثبت run summary، پس از failure درج مبهم ابتدا DB owner وجود `(pipeline_type,run_id)` را بررسی کند؛ اگر همان payload ثبت شده دوباره insert نکند. اگر payload متفاوت یا چند سطر موجود است، reconcile دستی و evidence؛ `ReplacingMergeTree` روی metrics نداریم، MergeTree تاریخچه را نگه می‌دارد. پنل Grafana جمع retryهای فیزیکی را به عنوان تعداد اجرا نشان ندهد؛ duplicate run را جدا flag کند.

```sql
SELECT pipeline_type,run_id,count() AS copies
FROM telecom_fixture.pipeline_metrics
GROUP BY pipeline_type,run_id HAVING copies > 1;
```

اقلام evidence غیرستونی: `dataset`, `raw_snapshot_id`, `inventory_hash`, scope start/end UTC، زمان واقعی شروع/پایان، `run_id`, job attempt/restart IDs، `input/output` hash، validation counts و reason، Spark version/config، خروجی per-key، status و PASS/FAIL مستقل، برای Streaming target/processed offsets, watermark, progress, late/coverage؛ برای Batch مسیر staging، count/sums/unique keys و نتیجه publish. CSV/JSONL/Parquet نام‌گذاری شده با run_id حفظ شود؛ اطلاعات شخصی/رمز در log ممنوع. 

## ۸. تحویل Monitoring به مسئول Grafana (جدید)

طبق §۴.۳ گزارش R&D، همان Grafana دو datasource دارد: ClickHouse برای KPI/summary، Prometheus برای runtime. لطفاً در کنار Spark job، JSONL پایدار progress و در صورت توافق تیم endpoint قابل scrape برای Prometheus یا exporter تحویل بده. مسئول Kafka/Streaming exporter را راه‌اندازی می‌کند؛ DB owner پنل می‌سازد. قبل از integration نام service/DNS، port/path، نمونه metric output، labelها، scrape interval و auth توافق شود؛ نام metricهای نهایی از exporter واقعی، نه حدس. labelهای محدود dataset/query/topic/partition، نه event_id. در صورت نبود Prometheus JSONL و lag واقعی + summary CH همچنان ضروری‌اند.

| دسته | داده مورد نیاز |
|---|---|
| Spark | batchId، query id/name، numInputRows، inputRowsPerSecond، processedRowsPerSecond، durationMs، eventTime.max/watermark، stateOperators.numRowsDroppedByWatermark به تفکیک operator، sink status، زمان آخرین progress موفق UTC |
| Lag واقعی | per topic/partition: LEO و endOffset آخرین batch موفق (next exclusive offset)، lag=max(0, LEO-endOffset)، sum؛ بدون commit استاندارد Spark به __consumer_offsets؛ exporter lag معمولی کافی نیست. isolation semantics یکسان؛ unknown/stale را اعلام کن |
| Kafka | با مسئول Kafka هماهنگ: under-replicated/offline partitions، active controller، disk، throughput/request errors/ISR و exporter endpoints |
| Data quality | input/unique valid/duplicate/rejected و late evidence؛ metricهای dropped per operator را کور جمع نکن |
| Coverage | run_id, dataset, raw_snapshot_id, output_mode='append', target offsets, last successful offsets, effective watermark/closed cutoff, sink_success، و مسیر progress/evidence؛ DB owner تعداد closed/pending/mismatch را با Batch محاسبه می‌کند |

`pipeline_metrics` فقط run summary دارد؛ watermark و late را به ۸ ستون KPI اضافه نکن. در ۱.۴ metadata عملیاتی لازم برای alert به `live_alert_control` جداگانه منتشر می‌شود؛ progress/offset/late evidence JSONL همچنان لازم است. مثال metadata (مقادیر نمونه، نه اندازه‌گیری):

```json
{"dataset":"dev","run_id":"dev-replay-001","raw_snapshot_id":"manifest-sha256-example","output_mode":"append","effective_watermark_utc":"2026-01-01T00:14:59Z","sink_success":true,"progress_path":"evidence/dev/dev-replay-001/progress.jsonl"}
```

offset map کامل per topic/partition و timestamp آخرین موفقیت همراه این فایل؛ cutoff باید از progress و emit تأیید شود. پنجره باز missing به معنی صفر نیست. Grafana Live فقط پنجره بسته‌شده و Final بعد از reconcile.

مرجع R&D: `kafka-spark-streaming-rnd-fa(1).md` §۳.۲، §۳.۵، §۳.۶، §۴.۳ و §۶. مرجع فنی: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html و https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html (stateful chaining, output modes, foreachBatch). قرارداد داده با بررسی فایل‌های واقعی بسته و `01_init.sql` اولیه (اکنون با DDL نسخه ۱.۳ تطبیق داده شده) نوشته شده؛ کد نمونه نیازمند تست واقعی است.

## ۸.۱. قرارداد عملیاتی هشدار زنده — نسخه ۱.۴

این بخش همراه هشت ستون، برای Integration الزامی است. جدول KPI بدون تغییر ورودی، flag توسط DB. Spark نباید `cell_alerts` را بنویسد. Trigger پیشنهادی اولیه `processingTime="10 seconds"`، Window یک دقیقه Event Time، Append و Watermark 5m مشروط به تست. `live_alert_control` باید از ناشر واحد سریالی Driver/orchestrator بعد از commit موفق Spark و emit موفق sink به‌روز شود. موارد تحویل: `revision UInt64` سراسری در DB، `run_id String` ثابت در restart، `status` (RUNNING/DRAINING/COMPLETED/FAILED/IDLE)، `scope_start DateTime UTC` ثابت، `closed_through Nullable(DateTime UTC)` شروع آخرین دقیقه واقعاً تأییدشده؛ `heartbeat_at` خود DB. جزئیات و مثال در بخش ۳ runbook؛ `alert_run_control.py` helper آماده برای import است، نه کد کامل integration. عدم قطعیت watermark یعنی frontier قبلی، نه حدس. `max(window_start)` کافی نیست. heartbeat هر batch موفق یا health صریحاً تأییدشده، بدون جلو بردن frontier اگر emit ثابت نشده. FAILED/COMPLETED frontier را جلو نمی‌برند. تنها بعد از write کامل و commit evidence. اگر data قبلاً committed است، بازنویسی متفاوت ممنوع. Replay/staging جدا و Rule اصلی mute برای reset. در خروجی test، علاوه بر progress JSONL و offset map، sample واقعی `SELECT * FROM db.v_alert_run_state` و `v_active_alerts` را به مالک DB بده. آزمون crash پس از partial sink و قبل از commit، missing minute، stale driver، restart و replay الزامی است؛ Rule شبکه نباید از missing/stale به عنوان recovery استفاده کند.
