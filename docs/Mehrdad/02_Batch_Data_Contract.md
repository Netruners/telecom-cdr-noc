# قرارداد خروجی Spark SQL Batch برای ClickHouse و Grafana

**نسخه پیشنهادی 1.4-alerting-review-draft | مخاطب: مسئول Spark SQL Batch | مالک مقصد: مسئول ClickHouse/Grafana**

هدف تو ساخت مرجع مستقل حقیقت برای مقایسه Streaming و اصلاح پنجره‌های نهایی است. خروجی‌ات را به همان grain و ستون‌های Streaming می‌خواهم، ولی بدون Watermark؛ تمام رخدادهای معتبر یکتا از raw snapshot حساب می‌شوند، حتی دیررس‌ها. این سند با `01_init.sql` نسخه ۱.۴ همراه آن هم‌راستاست؛ stage از پیش ساخته می‌شود و فرآیند انتشار باید روز اول توافق شود. کار تو از Producer و Streaming مستقل است و می‌توانی از روز اول روی فایل dev شروع کنی. تاریخچه نسخه ۱.۱: Streaming طبق R&D جدید به Append تغییر پیشنهادی دارد؛ این تغییر نه schema و نه محاسبات Batch را عوض می‌کند، فقط نحوه مقایسه و تحویل tail را تغییر می‌دهد.

## تغییرات اجرایی نسخه ۱.۴ — هشدار زنده و Final

این نسخه جایگزین ۱.۳ است؛ سند و SQL همراه مرجع جدید و تصمیم معماری مورد تأیید مالک ClickHouse/Grafana است (تست محیط واقعی هنوز باقی است). **هشت ستون KPI ورودی Spark بدون تغییر است.** `threshold_breach_flag UInt8 MATERIALIZED` در هر چهار جدول فیزیکی KPI (Stream، Batch، Batch stage، Final) اضافه شد. Flag فقط شرط یک دقیقه است، نه هشدار قطعی. ClickHouse با شرط established>=15 و dropped*5>established و حداقل دو پنجره دقیقاً متوالی برای هر سلول، هشدار Live و Final را محاسبه می‌کند. هیچ‌یک از نرخ‌ها، flag یا alert_flag را Spark ارسال نمی‌کند. `cell_alerts` فقط تاریخچه Final؛ Grafana-managed rule از `v_active_alerts` در زمان اجرا ارزیابی و notification ارسال می‌کند. زمان‌بندی داخلی Grafana، نه حلقه مستقل SQL/Python. `03_Alerting_Runbook.md` جزئیات کامل، تنظیمات، آزمون‌ها و lifecycle را دارد. `alert_run_control.py` helper انتشار کنترل و `publish_final_alerts.sh` task تاریخچه بعد از Reconciliation است. در این نسخه هیچ‌یک از این سرویس‌ها در محیط واقعی اجرا نشده‌اند.

**وظیفه Batch:** فقط هشت ستون و run evidence قبلی، بدون watermark و بدون alert flag. DB owner بعد از انتشار Final معتبر، `v_alerts_final` و `publish_final_alerts.sh` را اجرا می‌کند. Batch نه در `live_alert_control` و نه در `cell_alerts` می‌نویسد. در گزارش مستقل خود می‌توانی دو incident و ۸ پنجره هر baseline را cross-check کنی؛ این کار جای تولید تاریخچه توسط DB را نمی‌گیرد.

## تغییرات نسخه ۱.۳ — فرهنگ داده و SQL هم‌راستا (تاریخچه)

این نسخه جایگزین کامل ۱.۲ است؛ بخش‌های تاریخچه، معماری، گیت‌های پذیرش و اعداد مرجع حفظ شده‌اند. مرجع اجرایی جدید فایل `01_init.sql` کنار این سند است. هر هشت ستون KPI ورودی Spark بدون تغییر. نرخ‌ها اکنون MATERIALIZED، CHECKها اضافه، Batch stage از پیش ساخته و چهار count کیفیت در `pipeline_metrics` nullable هستند. `pipeline_type` در DB fixture همچنان streaming/batch است. `source` نهایی را DB owner صریحاً تعیین می‌کند. فایل SQL صرفاً fresh init است، migration حجم موجود نیست. این تصمیمات پیشنهادی برای توافق و smoke-test هستند؛ کد Spark/SQL در محیط سرویس واقعی اجرا نشده است.

## بازبینی مستقل فنی — نسخه ۱.۲ (تاریخچه تصمیم‌ها) (تصمیم پیشنهادی، نه تأیید اجرای موفق)

مبنای داوری: PDF رسمی پروژه، داده و Manifest، سپس مستندات رسمی و آزمون عملی؛ گزارش R&D هم‌تیمی و پیشنهادهای قبلی خودمان هر دو ورودی قابل نقد هستند. بخش تغییرات ۱.۱ در ادامه صرفاً تاریخچه است. هیچ‌یک از انتخاب‌های مشروط این نسخه بدون آزمون PASS قطعی نیست.

### اثر داوری مستقل بر قرارداد Batch

محاسبات، schema و انتشار staging بدون تغییر. Append هنوز یک انتخاب مشروط برای Streaming است؛ Batch نباید به output mode آن وابسته شود. هر بار snapshot ثابت raw، hash/inventory و run scope مشترک را ثبت کن. صحت Batch مستقل از Streaming و بدون Watermark اثبات شود. در هر مقایسه، اختلاف پیش از اصلاح را حفظ کن: closed scope، pending tail، missing closed، extra و count mismatch جدا. اگر cutoff نامعلوم است یا پوشش replayها متفاوت است نتیجه را پنهان نکن. صرف صفر شدن اختلاف Final با Batch پس از کپی/اصلاح، اثبات صحت Streaming نیست. برای تست پایان replay با پیام جلوبرنده معتبر، فقط snapshot مشتق‌شده و ایزوله را با مرجع متناظر مقایسه کن؛ fixture و baseline اصلی تغییر نکنند. قانون هشدار `established_cnt >= 15` حفظ شود. در صورت انتخاب Update دو مرحله‌ای، هشت ستون و مرجع Batch ثابت‌اند و فقط قرارداد coverage/مقایسه تغییر می‌کند.

منابع داوری: [Spark 3.5.6 Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)، [Kafka integration](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html)، [Spark submit](https://spark.apache.org/docs/3.5.6/submitting-applications.html)، [Kafka 3.9 KRaft](https://kafka.apache.org/39/operations/kraft/)، [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)، [ClickHouse ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree). این بازبینی مستندمحور است؛ اجرای واقعی سرویس‌ها یا آزمون crash در این مرحله انجام نشده است.


## ۱. تحویل سریع در یک نگاه

| موضوع | قرارداد |
|---|---|
| ورودی | `dev/cdr.jsonl.gz` یا `standard/cdr.jsonl.gz` یا Parquet مشتق‌شده از همان raw snapshot، و inventory متناظر |
| روش | Spark SQL مستقل، explicit schema، validation، dedup event_id، group by cell و دقیقه |
| grain / key | `(cell_id, window_start)` در dataset جدا |
| زمان | `end_ts`, UTC، پنجره `[start,start+60s)` |
| مقصد نهایی dev | `telecom_dev.kpi_cell_minute_batch` |
| مقصد نهایی standard | `telecom_standard.kpi_cell_minute_batch` |
| مقصد fixture | `telecom_fixture.kpi_cell_minute_batch` (در صورت اجرای تست Batch) |
| مقصد مستقیم نوشتن پیشنهادی | staging از پیش ساخته‌شده `kpi_cell_minute_batch_stage` در DB مربوطه، خالی و اختصاصی run |
| writer | `batch_writer` پیشنهادی، فقط INSERT در stage و metrics و SELECT لازم |
| انتشار | بعد از کنترل صحت، DB owner با Atomic EXCHANGE منتشر می‌کند |
| Late | بدون Watermark؛ معتبر یکتا را بشمار |
| ممنوع | خواندن KPI Stream یا clean stream به‌عنوان منبع، نوشتن در final/alerts، overwrite/drop/create خودسرانه |

نام stage در SQL اولیه نبود؛ `01_init.sql` نسخه ۱.۳ آن را از پیش می‌سازد. مالک DB خالی بودن stage و قفل run را قبل از اتصال تأیید می‌کند. اگر در تست اولیه فقط جدول batch اصلی آماده است، با اجازه مالک DB و در محیط disposable، جدول خالی را append کن؛ در integration واقعی stage. `spark_writer` نام قبلی تحقیقات است؛ نام پیشنهادی جدید با محدودسازی دسترسی باید توافق شود. اطلاعات credential از خارج Git و URL/نسخه driver از مالک DB. `jdbc:clickhouse://clickhouse:8123/telecom_dev` در شبکه مشترک؛ از host localhost:8123، از ماشین جدا فقط مسیر خصوصی/تونل هماهنگ؛ DNS Docker بین میزبان‌ها کار نمی‌کند. هیچ پورت عمومی DB.

## ۲. ورودی و کنترل کیفیت مشترک با Streaming

هر خط JSON یک تلاش تماس. نمونه واقعی Fixture standard:

```json
{"event_id":"C000000001","subscriber_id":"S000006556","cell_id":"CELL0001","start_ts":"2025-12-31T23:58:49Z","end_ts":"2026-01-01T00:00:00Z","outcome":"COMPLETED","schema_version":1}
```

| فیلد | نوع Spark | قاعده |
|---|---|---|
| event_id | String | غیرخالی، dedup در همان dataset |
| subscriber_id | String | غیرخالی |
| cell_id | String | در inventory همان dataset |
| start_ts/end_ts | Timestamp | parse معتبر UTC، start <= end |
| outcome | String | COMPLETED/DROPPED/FAILED |
| schema_version | Integer | فقط ۱ |

`region_id` از inventory (`cell_id,region_id,technology,capacity_mbps,active`) ثابت و یک سطر در هر cell. Left Join + بررسی unmatched؛ Inner Join رکورد خراب را بی‌صدا حذف می‌کند. validation قبل از dedup. FAILED دارای start=end است و معتبر. ابتدا malformed/null، بعد timestamp/type/version/outcome/reference؛ `end_ts` scope baseline: dev روز 2026-01-01 [00:00,00:20)، standard [00:00,01:40)؛ start می‌تواند ۳۱ دسامبر باشد. کنترل دامنه پیشنهاد برای داده ثابت پروژه، با قرارداد Streaming یکسان. duplicate یکسان را یک بار حساب کن؛ conflicting payload با ID یکسان را جدا quarantine و اعلام failure/تصمیم مشترک؛ `dropDuplicates` بدون کنترل conflict کافی نیست. raw و rejected evidence را حفظ کن.

Quarantine: dataset, run_id, raw_payload, event_id nullable, reason_code, observed_at UTC، و raw filename/line یا شناسه پایدار رکورد در صورت دسترس؛ MALFORMED_JSON, MISSING_FIELD, BAD_TIMESTAMP, INVALID_TIME_ORDER, UNKNOWN_CELL, INVALID_OUTCOME, UNSUPPORTED_SCHEMA, OUT_OF_RANGE, CONFLICTING_EVENT_ID. تعداد ردشده به ازای رکورد، نه تعداد دلیل. یک رکورد معتبر دیررس را rejected نکن. fixture هر دو dataset: ۵ خط → ۱ unique valid، ۱ duplicate، ۳ rejected (BAD1 UNKNOWN، BAD2 start>end، BAD3 schema_version=99)، KPI یک completed. در DB و مسیر جدا. dev و standard شناسه‌های مشترک دارند اما dataset مستقل‌اند؛ هیچ union بین دو مجموعه.

### ۲.۱. Raw snapshot و HDFS/Parquet

`verify_integrity.py` چهار SHA هر dataset را چک می‌کند و تعداد واقعی را جدا بشمار. Seed هر دو 42. از فایل اصلی آفلاین استفاده کن، نه خروجی پاک‌شده Streaming؛ اگر آن را بخوانی مرجع مستقل برای اثبات correctness نیست. اگر Parquet ورودی است، ثابت کن از همان raw بدون حذف رکورد/تغییر timestamp ساخته شده و manifest snapshot والد ثبت شده. برای late test نسخه مشتق‌شده raw شامل رخداد اضافی با hash/manifest جدا؛ اصل تغییر نکند. raw files و inventory hash، scope، run_id و نسخه Spark در output metadata ثبت شود.

آزمایشگاه HDFS طبق PDF رسمی کوچک و جدا: فایل raw یا Parquet روی HDFS، خواندن با Spark SQL/Hive و evidence؛ HA لازم نیست. هماهنگی با نفر Ingestion/HDFS. benchmark JSONL.gz vs Parquet با همان داده و منابع، هزینه conversion جدا، نتایج exact برابر. تله‌متری اختیاری و مستقل، KPI تماس نباید به آن join شود.

## ۳. اسکیما دقیق خروجی و مثال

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

تمام فیلدها non-null، counts نامنفی. Timestamp واقعی با دقیقه aligned و UTC. فرمول `established=C+D`, `attempts=C+D+F`, drop rate `100*D/(C+D)`, fail rate `100*F/(C+D+F)`. مخرج صفر NULL، نه صفر و NaN. نرخ‌ها را نفرست: DB با MATERIALIZED حساب می‌کند. `computed_at` را نفرست (DB default)، `source`, `updated_at`, `window_end`, `event_id`, `run_id` در جدول KPI لازم نیست. metadata run جدا. پنجره بدون event را بساز نکن؛ region aggregates از همین counters در ClickHouse حساب می‌شود. هیچ AVG درصد منطقه. فرمول واحد با Streaming؛ تغییر schema فقط با هماهنگی DB owner.

نمونه خروجی واقعی dev (نمایش JSON، نه نوع timestamp رشته در Spark):

```json
{"cell_id":"CELL0001","window_start":"2026-01-01T00:02:00Z","region_id":"R1","completed_cnt":23,"dropped_cnt":1,"failed_cnt":1,"established_cnt":24,"total_attempts":25}
```

فقط FAILED با ۱۰ تلاش: C0,D0,F10, established0,total10؛ drop=NULL و fail=100%. مثال مرز: 00:02:59 در دقیقه 00:02، 00:03:00 در دقیقه 00:03.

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

### کاربرد فرهنگ داده برای مسئول Batch

- ابتدا raw snapshot مستقل را با Schema صریح و validation/dedup بخوان؛ هر دقیقه دارای رخداد معتبر یکتا را محاسبه کن، بدون watermark. برای هر کلید دقیقاً یک سطر تحویل بده. Scope و inventory دقیقاً همان Stream برای مقایسه است، ولی clean stream منبع تو نیست.
- فقط `kpi_cell_minute_batch_stage` با ۸ ستون؛ قبل از شروع قفل/خالی بودن stage توسط DB owner تأیید شود. validator را روی خروجی کامل اجرا کن؛ سپس کنترل scope و region، count/sum و تطابق per-key با فایل خروجی، درج JDBC append و تحویل evidence. پس از نوشتن، DB owner stage را validate و EXCHANGE می‌کند. خودت هیچ `TRUNCATE`, `OVERWRITE`, `EXCHANGE` یا نوشتن مستقیم Final/Alerts انجام نده.
- `computed_at` زمان ثبت DB است، نه پایان job. `kafka_lag` همیشه NULL. هرگز tail را به خاطر Append حذف نکن. اجرای Batch و انتشار دو وضعیت جدا هستند. اگر stage نوشته شد ولی publish fail شد، stage را append مجدد نکن؛ DB owner آن را بررسی/پاک‌سازی می‌کند و run/attempt را گزارش می‌دهد.

## ۴. نمونه Spark SQL (هسته محاسبه)

این مثال فرض می‌کند validation/dedup کامل شده و `valid_unique_cdr` شامل outcome/end_ts معتبر، region_id lookup و event_id یکتا است. این کد کل job نیست. Spark session و JVM timezone UTC؛ برای parse از schema صریح و timestamp ISO استفاده کن. همه قواعد کیفیت در بخش ۲ اجباری‌اند. مستقیماً از raw بخوان و خودت view معتبر یکتا را بساز.

```python
import os
spark.conf.set('spark.sql.session.timeZone','UTC')
# valid_unique_df: validated deduplicated from RAW independently
valid_unique_df.createOrReplaceTempView('valid_unique_cdr')
kpi = spark.sql('''
WITH minute_counts AS (
  SELECT cell_id, date_trunc('minute',end_ts) AS window_start, region_id,
    CAST(SUM(CASE WHEN outcome='COMPLETED' THEN 1 ELSE 0 END) AS BIGINT) AS completed_cnt,
    CAST(SUM(CASE WHEN outcome='DROPPED' THEN 1 ELSE 0 END) AS BIGINT) AS dropped_cnt,
    CAST(SUM(CASE WHEN outcome='FAILED' THEN 1 ELSE 0 END) AS BIGINT) AS failed_cnt
  FROM valid_unique_cdr
  GROUP BY cell_id, date_trunc('minute',end_ts), region_id
)
SELECT cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,
       completed_cnt+dropped_cnt AS established_cnt,
       completed_cnt+dropped_cnt+failed_cnt AS total_attempts
FROM minute_counts
''')
# cache if reused for multiple actions; record exact output artifact before publication
DB = os.environ['CDR_DB']
assert DB in {'telecom_dev','telecom_standard','telecom_fixture'}
COLS = ['cell_id','window_start','region_id','completed_cnt','dropped_cnt','failed_cnt','established_cnt','total_attempts']
# Define validate_kpi_snapshot from the dictionary section first.
snapshot = kpi.select(*COLS).persist()
try:
    validate_kpi_snapshot(snapshot)
    # Validate scope/region and persist the exact output artifact before write.
    (snapshot.coalesce(2).write.format('jdbc')
        .option('url',f"jdbc:clickhouse://{os.environ.get('CH_HOST','clickhouse:8123')}/{DB}")
        .option('driver','com.clickhouse.jdbc.ClickHouseDriver')
        .option('dbtable','kpi_cell_minute_batch_stage')
        .option('user',os.environ['CH_USER'])
        .option('password',os.environ['CH_PASSWORD'])
        .option('batchsize','5000').mode('append').save())
finally:
    snapshot.unpersist()
```

قبل از write schema و non-null/unique/invariants را validate کن. در صورت mapping JDBC مشکل، connector سازگار یا HTTP با لیست ستون explicit. batchsize و تعداد partitions نقطه شروع، تنظیم نهایی با benchmark؛ dependency version/pin را گزارش کن. `mode('overwrite')` ممکن است جدول drop و نوع ستون‌ها عوض شود؛ ممنوع. Spark task retry می‌تواند insert تکراری بسازد، stage uniqueness بعد از نوشتن حتماً کنترل شود؛ با stage جدید retry کل run، نه append به مرحله ناقص. DB مالک DDL و swap است.

## ۵. انتشار امن و Reconciliation

Batch اصلی MergeTree است و برخلاف stream خودش duplicate را حذف نمی‌کند. مدل اولیه `TRUNCATE + INSERT` در failure جدول ناقص می‌گذارد و Spark writer فعلی هم مجوز truncate ندارد. پیشنهاد:

1. اعلام dataset, raw_snapshot_id, run_id و scope به DB owner؛ یک job فعال برای stage ثابت (قفل)، stage خالی با schema یکسان دریافت کن. DB مالک `CREATE TABLE ... AS ...` و grant است. هیچ reader به stage وابسته نیست.
2. Spark خروجی کامل، local/Parquet artifact و metrics را ذخیره و با append بنویسد. در failure منتشر نکن؛ DB stage را ایزوله کند، retry با stage پاک/تازه. در حالت empty dataset استثنا با قرارداد صریح؛ فایل‌های فعلی nonempty هستند.
3. کنترل خروجی Spark و stage: count و distinct key برابر، همه window_start aligned، region درست، count >=0 و denominators دقیق، sum total = raw valid unique، sum outcomeها مطابق raw، scope کامل. تطابق per-key با output artifact، نه صرفاً جمع. `COUNT>0` به‌تنهایی کافی نیست. Job status=SUCCESS و hash ثبت شود.
4. DB owner در database Atomic با `EXCHANGE TABLES db.kpi_cell_minute_batch_stage AND db.kpi_cell_minute_batch` جابه‌جا می‌کند؛ snapshot قبلی برای rollback موقت بماند. این دستور را خود Spark با کاربر writer اجرا نکند. سپس `v_reconciliation_diff` را قبل از اصلاح export می‌کنیم. DB از Batch تأییدشده Final را کامل rebuild و alerts را compute می‌کند؛ source='streaming' یعنی match با Stream، 'reconciled' یعنی اختلاف/عدم وجود. stream-only window از Final حذف می‌شود. `v_final_diff` پس از publish صفر باشد. اختلاف Stream قدیمی با Batch بعد از reconcile ممکن است باقی بماند؛ آن را پنهان نکن. در Append، tail باز (window_end > watermark مؤثر پس از drain؛ پنجره بسته‌شده که پس از فرصت emit غایب است خطا یا نیازمند بررسی است) را جدا از missing closed/mismatch گزارش می‌کنیم؛ فقط closed scope بدون late عمدی باید پیش از reconcile دقیقاً برابر باشد. Final کل snapshot را پوشش می‌دهد. هیچ truncate یا نوشتن Batch در Stream برای پنهان کردن اختلاف انجام نشود.
5. Backfill MVP کل dataset snapshot را مجدداً محاسبه کند؛ اگر تیم scope جزئی خواست باید کل دقیقه‌ها و حفظ داده خارج scope و alert boundary را از قبل تعریف کند. دو dataset یا دو run متفاوت مقایسه نشود. انتشار Final و Alerts دو swap جداست؛ هماهنگی snapshot/readers با مالک DB.

نمونه کنترل stage (با کمک مالک DB در صورت نداشتن SELECT):

```sql
SELECT count(),uniqExact(tuple(cell_id,window_start)),sum(total_attempts),
 sum(completed_cnt),sum(dropped_cnt),sum(failed_cnt),sum(established_cnt)
FROM telecom_dev.kpi_cell_minute_batch_stage;
SELECT count() AS invalid FROM telecom_dev.kpi_cell_minute_batch_stage
WHERE established_cnt != completed_cnt+dropped_cnt
 OR total_attempts != completed_cnt+dropped_cnt+failed_cnt
 OR toUnixTimestamp(window_start)%60 != 0 OR total_attempts=0;
SELECT cell_id,window_start,count() AS n FROM telecom_dev.kpi_cell_minute_batch_stage
GROUP BY cell_id,window_start HAVING n!=1;
```

## ۶. اعداد مرجع و آزمون دیررس

اعداد از فایل‌های تحویلی به‌طور مستقل محاسبه شده‌اند (نه تخمین یا نتیجه Spark):

| شاخص | dev | standard |
|---|---:|---:|
| raw records / unique valid | 10,000 | 1,000,000 |
| duplicate / rejected baseline | 0 / 0 | 0 / 0 |
| cell / region | 20 / 4 | 200 / 4 |
| windows | 400 | 20,000 |
| completed | 9474 | 954615 |
| dropped | 247 | 20053 |
| failed | 279 | 25332 |
| established | 9721 | 974668 |
| drop rate (%) | 2.540890855 | 2.057418526 |
| fail rate (%) | 2.79 | 2.5332 |

انتظار دو اختلال در داده اصلی: CELL0002 R2 و CELL0004 R4؛ dev 00:05–00:08 و 00:15–00:18، standard 00:25–00:28 و 01:15–01:18، همه روز 2026-01-01 UTC. ۸ سطر مشمول هشدار، دو run. قانون DB (اصلاح اختلاف گزارش R&D Streaming §۲.۱): established=COMPLETED+DROPPED>=15، نه COMPLETED>=15؛ dropped*5>established و حداقل دو دقیقه متوالی (gap رشته را قطع کند). بازشماری داده واقعی: شرط اشتباه COMPLETED>=15 در dev فقط ۵ پنجره را نگه می‌دارد، در standard هر ۸ باقی می‌ماند. تو لازم نیست جدول alert بنویسی؛ در تحلیل مستقل می‌توانی خروجی را برای cross-check بدهی.

Late test: هماهنگی با Streaming روی dev ایزوله. raw مشتق‌شده شامل رکورد زیر علاوه بر ۱۰,۰۰۰ اصلی باشد؛ فایل اصلی/Manifest را تغییر ندهید. Batch بدون watermark همیشه این valid unique را حساب می‌کند.

```json
{"event_id":"LATE0001","subscriber_id":"S000000001","cell_id":"CELL0001","start_ts":"2026-01-01T00:02:00Z","end_ts":"2026-01-01T00:02:30Z","outcome":"DROPPED","schema_version":1}
```

نتیجه window CELL0001 00:02: C23,D2,F1, established25, attempts26, drop8%, fail≈3.8461538%. کل dev: 10001 attempts، D248، 400 پنجره. Stream در صورت drop واقعی به دلیل watermark همان 23/1/1 می‌ماند؛ قبل یک mismatch عمدی در scope بسته‌شده به‌علاوه tail طبیعی Append، بعد Final=Batch. snapshot late و baseline جدا و run evidence جدا؛ نتیجه در baseline مرجع به‌روزرسانی نشود.

## ۶.۱. اثر Append بر تحویل Batch و Reconciliation (جدید)

Streaming دیگر برای پنجره باز snapshot موقت نمی‌دهد. با Watermark پنج‌دقیقه‌ای پایان replay محدود معمولاً حدود ۵–۶ دقیقه tail منتشرنشده دارد؛ مقدار واقعی از progress ثبت می‌شود. **Batch نباید Watermark بگذارد، پنجره‌های tail را حذف کند یا برای match کردن Stream به داده clean stream وابسته شود.** خروجی کامل 400/20000 پنجره و همه valid unique (از جمله late) تحویل بده. Fixture ۱ valid، ۱ duplicate، ۳ rejected؛ Batch یک تلاش، Stream Append ممکن است صفر ردیف تا بسته‌شدن پنجره داشته باشد. برای هر run، raw_snapshot_id/hash، inventory hash، scope UTC کامل، run_id، schema/output artifact و sums را اعلام کن؛ DB owner آن را با closed cutoff و offset target/processed موفق Streaming مرتبط می‌کند.

قبل از اصلاح، DB گزارش سه دسته را تهیه می‌کند: expected pending watermark (tail)، اختلاف واقعی scope بسته‌شده (missing/extra/counters/region؛ late عمدی جدا)، و coverage. صفر diff کلی Stream قبل از reconcile انتظار عمومی نیست. بعد از Final publish باید exact full diff با Batch صفر باشد؛ جدول Stream برای audit دست‌نخورده بماند. Spark Batch خودت لازم نیست exporter Kafka یا Prometheus بسازی؛ run metrics و benchmark را تحویل بده. نسخه Spark/PySpark 3.5.6 و Java 17 کاندید مشترک تیم، JDBC/connector را با DB owner smoke-test کن، نه انتخاب مستقل ناسازگار.

## ۷. متریک‌ها و اقلام تحویلی

`pipeline_metrics` همان DB: run_id String ثابت، pipeline_type='batch' (حتی در fixture)، input_rows,valid_rows,duplicate_rows,rejected_rows Nullable(UInt64)، duration_sec Float64، status='SUCCESS'/'FAILED'، kafka_lag=NULL، recorded_at default. valid_rows=unique valid، همه valid در Batch وارد KPI می‌شوند؛ `input=valid+duplicate+rejected` در صورت طبقه‌بندی دقیق. ثبت یک خلاصه منطقی؛ run ID retry را ثبت و دوباره جمع نکن؛ metrics با publish جدول یکی فرض نشود. مدرک schema، sample 10 rows، raw/input hash و counts، quarantine، خروجی Parquet یا CSV، مرحله HDFS/Parquet، runtime/CPU/peak RAM/disk، log Spark SQL، run status، تعداد و per-key diff قبل/بعد، raw snapshot id را به DB owner بده. Spark SQL خروجی و data quality مستقل کافی است؛ Reconciliation و Grafana مسئول DB. API از Final می‌خواند، نه stage.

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

چهار count در ۱.۳ nullable شده‌اند تا داده اندازه‌گیری‌نشده یا اجرای ناقص با صفر اشتباه نشود. مقدار صفر فقط در صورت مشاهده و اندازه‌گیری واقعی؛ NULL=unknown. هر چهار count دقیق و مربوط به scope یکسان باشند: `input_rows = valid_rows + duplicate_rows + rejected_rows`. اگر conflict باعث fail شد، طبقه‌بندی ناتمام را با NULL گزارش کن و reason را در evidence بنویس. برای job reconciliation این چهار count تنها اگر معنای یکسان raw audit دارند ثبت شوند؛ در غیر این صورت NULL. هیچ late یا watermark به هشت ستون KPI اضافه نشده؛ در evidence جدا، و جدول live_alert_control نسخه ۱.۴ فقط توسط ناشر Streaming/orchestrator نوشته می‌شود. `valid_rows - late_rows` فقط اگر late تعداد دقیق رخداد یکتای حذف‌شده است معنی دارد؛ در Append هنوز tail منتشرنشده را هم باید در نظر بگیری.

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

### نمونه ساخت DataFrame متریک‌ها با Schema صریح برای نقش batch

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
    if 'batch' != 'streaming' and kafka_lag is not None:
        raise ValueError('Batch lag must be NULL')
    import math
    if not math.isfinite(duration_sec) or duration_sec < 0:
        raise ValueError('Invalid duration')
    row = (run_id, 'batch', input_rows, valid_rows, duplicate_rows,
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

### چک‌لیست تحویل:

- [ ] روز ۱ اسکیما و مسیر stage توافق، روز ۲–۴ Batch dev مستقل با خروجی مرجع.
- [ ] روز ۵ اتصال DB، stage validation و اولین compare dev، fixture ایزوله.
- [ ] روز ۶–۷ standard: ۱M، ۲۰k window، counts exact، late test و publish.
- [ ] روز ۸–۹ bench HDFS/Parquet با نفر Ingestion، evidence و گزارش فنی.
- [ ] هیچ overwrite/truncate خودسرانه، هیچ dependency به KPI Streaming، هیچ rate نادرست/NULL ساختگی، هیچ merge dataset.

منابع قرارداد: گزارش جدید `kafka-spark-streaming-rnd-fa(1).md` §۳.۲، §۳.۶ و §۶؛ PDF رسمی پروژه، فایل‌های واقعی dev/standard و Manifest و generate.py، `01_init.sql` و تحقیقات v2. کد نمونه SQL/PySpark و staging در محیط واقعی هنوز اجرا نشده‌اند؛ ابتدا smoke test dev و سپس freeze قرارداد.

## ۸. اثر معماری هشدار ۱.۴ بر تحویل Batch

قرارداد هشت ستون، مقصد batch_stage، validation و انتشار DB owner بدون تغییر است. `threshold_breach_flag` جدید MATERIALIZED است؛ اگر دو دقیقه متوالی flag=1 باشند، DB incident را تولید می‌کند. Batch محاسبه مستقل از Stream/Watermark را حفظ کند. مسئول DB ابتدا Final را با Batch تطبیق می‌دهد و سپس `publish_final_alerts.sh` را در همان maintenance gate اجرا می‌کند؛ Final/Alert دو swap مستقل‌اند. Batch مستقیم `cell_alerts` یا `live_alert_control` ننویسد. Alert نهایی در dev و standard هرکدام ۸ دقیقه، ۲ incident است؛ در modified snapshot از expected واقعی استفاده کن. Alerting زنده متعلق به Stream و Grafana و مستقل از Batch است. اگر fixture فقط یک پنجره دارد alert نهایی صفر است، نه failure. جزئیات در runbook ۱.۴.
