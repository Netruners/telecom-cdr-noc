# قرارداد خروجی Spark SQL Batch برای ClickHouse و Grafana

**نسخه 1.7 — Simplified MVP | پیشنهاد فنی برای تأیید تیم و آزمون عملی | ClickHouse-only | 2026-12-10**

این نسخه بر پایه ۱.۶.۱ است؛ آن نسخه و ZIP آن برای بازگشت دست‌نخورده‌اند. در ۱.۷ هر دو مسیر Spark رخداد معتبر یکتا تحویل می‌دهند و تمام محاسبات KPI، نرخ، Roll-up و هشدار در ClickHouse انجام می‌شود. شمارش‌های Data Quality در Spark و بافر stateful پنجره در Streaming، محاسبه KPI نیستند. فقط سه سند Markdown تغییر کرده‌اند؛ SQL اجرایی، Compose، اسکریپت‌ها و Runbook هنوز ۱.۴ هستند. PostgreSQL، CDC، Debezium و Kafka Connect در معماری هدف وجود ندارند.

قرارداد Streaming با ۱۱ ستون حفظ شده؛ قرارداد نوشتن Batch به ۹ ستون رخداد تغییر کرده است. هشت ستون KPI همچنان schema منطقی مشترک و schema جدول‌های KPI Batch/Final است. سه داشبورد، مالکیت و دسته‌بندی Reconciliation، اعداد مرجع و الزامات رسمی نسخه قبل حفظ می‌شوند. استقلال منابع و پاک‌سازی دو مسیر حفظ شده است، اما دیگر دو موتور مستقل Aggregation نداریم؛ خطای مشترک SQL ممکن است در Reconciliation آشکار نشود. برای کنترل، fixture و اعداد مرجع مستقل قبلی را بررسی می‌کنیم؛ PDF و داده‌ها در این بازنویسی مجدداً تحلیل نشده‌اند و نمونه‌های SQL/Spark تست اجرایی نشده‌اند.


## تغییرات نسبت به ۱.۶.۱

Spark SQL دیگر KPI Aggregation نمی‌کند؛ فقط Raw Archive مستقل را parse، validate، deduplicate و enrich می‌کند و window_start را برای هر رخداد تعیین می‌کند. ClickHouse از رخداد Batch مستقل KPI کامل را محاسبه می‌کند. قرارداد ۹ ستون رخداد جایگزین قرارداد ارسال ۸ ستون KPI است. هیچ Watermark در Batch نیست. Reconciliation در DB باقی می‌ماند؛ مقایسه دو موتور Aggregation دیگر وجود ندارد، اما استقلال منابع حفظ می‌شود.

## ۱. تحویل سریع در یک نگاه

| موضوع | قرارداد |
|---|---|
| ورودی | Raw JSONL.gz یا Parquet معادل و inventory همان snapshot |
| Spark SQL | validation، dedup event_id، enrichment، date_trunc دقیقه؛ بدون KPI Aggregation |
| grain | event_id در dataset و stage اختصاصی run |
| زمان | UTC، end_ts و window_start؛ بدون Watermark |
| مقصد مستقیم | `telecom_dev.cdr_clean_batch_stage` یا standard/fixture متناظر |
| مقصد KPI | DB owner: `kpi_cell_minute_batch_stage` سپس `kpi_cell_minute_batch` |
| writer | `batch_writer` فقط INSERT رخداد stage و metrics و SELECT لازم |
| انتشار | قفل stage، بررسی کامل رخدادها، ClickHouse GROUP BY، validate و EXCHANGE |
| ممنوع | خواندن clean stream/KPI Stream، نوشتن KPI/Final/Alert، overwrite/drop/create/truncate خودسرانه |

مالک DB stage را پیش از load آماده می‌کند. credential خارج Git، JDBC `jdbc:clickhouse://clickhouse:8123/telecom_dev` در شبکه مشترک؛ از host localhost و از میزبان دیگر مسیر خصوصی/VPN/SSH. هیچ پورت عمومی DB. Retry کامل با stage پاک و هماهنگی مالک DB؛ stage ناقص publish نشود.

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

`region_id` از inventory (`cell_id,region_id,technology,capacity_mbps,active`) ثابت و یک سطر در هر cell. Left Join + بررسی unmatched؛ Inner Join رکورد خراب را بی‌صدا حذف می‌کند. validation قبل از dedup. FAILED دارای start=end است و معتبر. ابتدا malformed/null، بعد timestamp/type/version/outcome/reference؛ `end_ts` scope baseline: dev روز 2026-01-01 [00:00,00:20)، standard [00:00,01:40)؛ start می‌تواند ۳۱ دسامبر باشد. کنترل دامنه پیشنهاد برای داده ثابت پروژه، با قرارداد Streaming یکسان. پس از validation، با `dropDuplicates(["event_id"])` هر شناسه را یک بار حساب کن. raw و rejected evidence را حفظ کن.

Quarantine: dataset, run_id, raw_payload, event_id nullable, reason_code, observed_at UTC، و raw filename/line یا شناسه پایدار رکورد در صورت دسترس؛ MALFORMED_JSON, MISSING_FIELD, INVALID_FIELD_TYPE, BAD_TIMESTAMP, INVALID_TIME_ORDER, UNKNOWN_CELL, INVALID_OUTCOME, UNSUPPORTED_SCHEMA, OUT_OF_RANGE. تعداد ردشده به ازای رکورد، نه تعداد دلیل. یک رکورد معتبر دیررس را rejected نکن. fixture هر دو dataset: ۵ خط → ۱ unique valid، ۱ duplicate، ۳ rejected (BAD1 UNKNOWN، BAD2 start>end، BAD3 schema_version=99)، KPI یک completed. در DB و مسیر جدا. dev و standard شناسه‌های مشترک دارند اما dataset مستقل‌اند؛ هیچ union بین دو مجموعه.

### ۲.۰. قرارداد مشترک کیفیت داده و هویت رخداد — نسخه ۱.۷

**هویت رخداد و کیفیت داده — MVP.** پس از validation و تبدیل نوع‌ها، `event_id` در همان dataset شناسه یکتای رخداد است. داده مصنوعی پروژه بر این فرض استوار است که ارسال مجدد یک شناسه در همان dataset همان تماس را با محتوای ثابت بازمی‌فرستد. زمان‌ها UTC با دقت حداکثر میلی‌ثانیه (دقت بیشتر بدون سیاست مصوب رد شود)، شناسه‌ها بدون تغییر پنهانی case/trim و schema_version عدد صحیح ۱. SHA-256 اجباری برای هر رخداد یا هر Micro-batch نداریم؛ SHA فایل‌های Raw و Inventory طبق Manifest همچنان حفظ می‌شود.

**Batch:** پس از validation، روی کل snapshot و پیش از فیلتر پنجره‌های هدف با `dropDuplicates(["event_id"])` فقط یک رخداد به ازای هر شناسه نگه دارید. **Streaming:** از `dropDuplicatesWithinWatermark(["event_id"])` استفاده کنید؛ دامنه state محدود است و Raw Archive برای Batch مستقل حفظ می‌شود. `ReplacingMergeTree + FINAL` تکرار یکسان Sink را حذف می‌کند؛ retry همان batch باید event_id، batch_id و payload یکسان داشته باشد. هیچ مقایسه جداگانه payload یا state سفارشی برای این کار لازم نیست.

**Reason Code مشترک:** `MALFORMED_JSON`, `MISSING_FIELD` (غایب/null یا شناسه خالی), `INVALID_FIELD_TYPE`, `BAD_TIMESTAMP`, `INVALID_TIME_ORDER`, `UNKNOWN_CELL`, `INVALID_OUTCOME`, `UNSUPPORTED_SCHEMA`, `OUT_OF_RANGE`. هر رکورد ردشده یک بار شمرده شود؛ در صورت چند دلیل، همان ترتیب برای دلیل اصلی پیشنهاد می‌شود. Late معتبر رد کیفیت نیست. `active=false` به‌تنهایی باعث حذف تماس معتبر نمی‌شود؛ UNKNOWN_CELL همچنان رد است.

آزمون کیفیت: Fixture اصلی بدون تغییر است؛ ۵ رکورد شامل ۱ معتبر یکتا، ۱ تکراری و ۳ نامعتبر. JSON با ترتیب کلید متفاوت ولی همان event_id و محتوای یکسان نیز فقط یک رخداد محسوب می‌شود.

نمونه dedup در Batch (پس از validation روی کل snapshot):

```python
valid_unique_df = valid_df.dropDuplicates(["event_id"])
```


### ۲.۱. Raw snapshot و HDFS/Parquet

`verify_integrity.py` چهار SHA هر dataset را چک می‌کند و تعداد واقعی را جدا بشمار. Seed هر دو 42. از فایل اصلی آفلاین استفاده کن، نه خروجی پاک‌شده Streaming؛ اگر آن را بخوانی مرجع مستقل برای اثبات correctness نیست. اگر Parquet ورودی است، ثابت کن از همان raw بدون حذف رکورد/تغییر timestamp ساخته شده و manifest snapshot والد ثبت شده. برای late test نسخه مشتق‌شده raw شامل رخداد اضافی با hash/manifest جدا؛ اصل تغییر نکند. raw files و inventory hash، scope، run_id و نسخه Spark در output metadata ثبت شود.

آزمایشگاه HDFS طبق PDF رسمی کوچک و جدا: فایل raw یا Parquet روی HDFS، خواندن با Spark SQL/Hive و evidence؛ HA لازم نیست. هماهنگی با نفر Ingestion/HDFS. benchmark JSONL.gz vs Parquet با همان داده و منابع، هزینه conversion جدا، نتایج exact برابر. تله‌متری اختیاری و مستقل، KPI تماس نباید به آن join شود.

## ۳. اسکیما دقیق خروجی رخداد

هر سطر یک تلاش تماس معتبر یکتا از Raw Archive مستقل است؛ همه ۹ ستون non-null و به ترتیب زیر ارسال شوند. `run_id` در summary و قفل stage ثبت می‌شود، نه در payload؛ `batch_id` جریانی برای Batch لازم نیست. Batch هیچ شمارنده یا نرخ KPI نمی‌فرستد.

| ستون | Spark | ClickHouse | قاعده |
|---|---|---|---|
| event_id | StringType | String | یکتا در snapshot |
| subscriber_id | StringType | String | غیرخالی |
| cell_id | StringType | String | عضو inventory |
| region_id | StringType | LowCardinality(String) | از inventory همان snapshot |
| start_ts | TimestampType | DateTime64(3,'UTC') | UTC و <= end_ts |
| end_ts | TimestampType | DateTime64(3,'UTC') | Event Time |
| window_start | TimestampType | DateTime('UTC') | floor دقیقه end_ts |
| outcome | StringType | LowCardinality(String) | COMPLETED / DROPPED / FAILED |
| schema_version | IntegerType | UInt32 | ۱ |

مقصد مستقیم `cdr_clean_batch_stage` در DB مربوطه است. فقط یک Batch run با قفل مالک DB مجاز است. جدول staging با MergeTree عادی و کلید event_id است؛ Spark قبل از نوشتن dedup می‌کند، اما retry JDBC می‌تواند duplicate فیزیکی ایجاد کند. در پایان load یکتایی و تعداد رخدادها کنترل شود؛ stage ناقص یا تکراری را publish نکنید، با پاک‌سازی توسط DB owner کل load را دوباره اجرا کنید. هیچ ReplacingMergeTree یا marker اضافی برای Batch لازم نیست؛ stage پیش از انتشار به reader ارائه نمی‌شود. stage تا پایان validation/reconciliation و ثبت evidence حفظ و سپس قابل پاک‌سازی است؛ raw اصلی قابل بازسازی می‌ماند.

### ۳.۱. فرهنگ داده کامل KPI و مثال از خام تا مقصد — نسخه ۱.۷

تمام هشت ستون KPI در هر دو مسیر **الزامی و غیر NULL** و حاصل محاسبات ClickHouse هستند. نوع‌ها به جدول KPI اشاره دارند نه payload Spark. هیچ شمارنده‌ای با درصد یا delta جایگزین نشود. Spark schema رخداد را پیش از write و DB owner schema و invariants KPI را پس از Aggregation کنترل می‌کند.

### منشأ داده: Data Lineage ورودی (قبل از ساخت KPI)

هر سطر خام یک **تلاش تماس** است، نه یک مشترک و نه یک دقیقه. شمارش بر مبنای رخداد معتبر یکتای `event_id` است. در خروجی KPI هیچ `subscriber_id` یا `event_id` ذخیره نمی‌شود؛ قابلیت trace با آرشیو و evidence حفظ می‌شود. 

| فیلد ورودی | نوع Spark / منبع | معنی و اثر در مقصد | کنترل لازم |
|---|---|---|---|
| `event_id` | String / CDR | شناسه یکتای تلاش تماس در snapshot؛ تعیین dedup؛ ستون KPI نیست | غیرخالی؛ payload یکسان تکراری فقط یک بار |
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

- نوع: ClickHouse `String`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: از `CDR.cell_id` بعد از validation؛ هیچ تولید شناسه یا join با subscriber لازم نیست.
- مثال: `CELL0001`؛ دو تماس در یک سلول در یک دقیقه، یک کلید می‌سازند.
- کنترل صحت: غیرخالی، عضو inventory ثابت؛ با دقیقه کلید منطقی است.
- مصرف: فیلتر و drill-down سلول و اتصال به dim_cells.

#### 2. `window_start` — آغاز دقیقه پایان تماس

- نوع: ClickHouse `DateTime('UTC')`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: floor timestamp فیلد `end_ts` تا دقیقه؛ در Streaming `window(end_ts, "1 minute").start` و Batch `date_trunc('minute', end_ts)`.
- مثال: `2026-01-01T00:02:59Z → 00:02:00Z`؛ `00:03:00Z → 00:03:00Z`؛ تماس شروع 00:01 و پایان 00:02 در دقیقه 00:02 است.
- کنترل صحت: UTC، بدون ثانیه/اعشار غیرصفر، در scope؛ بازه `[window_start, window_start+60s)`.
- مصرف: محور زمانی Grafana، کلید تطبیق و تشخیص دقیقه‌های متوالی.

#### 3. `region_id` — منطقه مخابراتی سلول

- نوع: ClickHouse `LowCardinality(String)`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: Left lookup `CDR.cell_id = inventory.cell_id` بعد از schema validation؛ unmatched را جدا رد کن.
- مثال: `CELL0001 → R1` طبق inventory واقعی.
- کنترل صحت: یک مقدار غیرخالی ثابت برای سلول؛ نه از فرمول شماره سلول یا ورودی Kafka به‌تنهایی.
- مصرف: تجمیع وزنی در سطح منطقه و فیلتر؛ منطقه جزو کلید نیست.

#### 4. `completed_cnt` — تعداد تماس‌هایی که با وضعیت موفق تمام شده‌اند

- نوع: ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: `countIf(outcome='COMPLETED')` روی رکوردهای معتبر یکتا در کلید.
- مثال: اگر سه event_id مجزا COMPLETED و یک retry تکراری داشته باشیم، مقدار ۳ است نه ۴.
- کنترل صحت: عدد صحیح غیرمنفی؛ FAILED و DROPPED را نشمار؛ صفر واقعی مجاز.
- مصرف: حجم تماس موفق و بخشی از مخرج Drop Rate.

#### 5. `dropped_cnt` — تعداد تماس‌های برقرارشده که قطع شده‌اند

- نوع: ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: `countIf(outcome='DROPPED')` روی همان گروه.
- مثال: دو رخداد معتبر یکتای DROPPED → ۲.
- کنترل صحت: غیرمنفی؛ `dropped_cnt <= established_cnt`؛ FAILED را نشمار.
- مصرف: صورت Drop Rate و هشدار افت کیفیت.

#### 6. `failed_cnt` — تعداد تلاش‌هایی که برقرار نشده‌اند

- نوع: ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: `countIf(outcome='FAILED')` روی همان گروه.
- مثال: یک FAILED با start=end یک تلاش است.
- کنترل صحت: غیرمنفی؛ `failed_cnt <= total_attempts`؛ جزو established نیست.
- مصرف: صورت Fail Rate و تشخیص مشکل برقراری تماس.

#### 7. `established_cnt` — کل تماس‌های برقرارشده، شامل موفق و قطع‌شده

- نوع: ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: `completed_cnt + dropped_cnt`؛ مستقیماً از همان دو aggregate بساز.
- مثال: C=23,D=1,F=1 → established=24.
- کنترل صحت: `established_cnt = C+D`؛ می‌تواند صفر باشد اگر همه FAILED؛ `<= total_attempts`.
- مصرف: مخرج Drop Rate و حداقل ۱۵ تماس برای eligibility هشدار.

#### 8. `total_attempts` — کل تلاش‌های معتبر یکتا در سلول و دقیقه

- نوع: ClickHouse `UInt64`؛ غیر NULL؛ تولیدکننده KPI: ClickHouse در هر دو مسیر.
- منشأ و روش: `completed_cnt + dropped_cnt + failed_cnt`؛ برابر count سطرهای valid unique همان گروه.
- مثال: C=23,D=1,F=1 → total=25.
- کنترل صحت: بزرگ‌تر از صفر برای سطر منتشرشده؛ دقیقاً C+D+F؛ در محدوده signed Long Spark؛ دقیقه خالی اصلاً سطر ندارد.
- مصرف: مخرج Fail Rate، حجم ترافیک و کنترل جمع رکوردها.

### ستون‌هایی که Spark نباید ارسال کند

| ستون | جدول / نوع ClickHouse | تعریف، فرمول، مثال، مسئول |
|---|---|---|
| `drop_rate` | Batch/Stage/Final / Nullable(Float64) MATERIALIZED | `100.0*dropped_cnt/nullIf(established_cnt,0)`؛ مثال C23/D1 → 4.1666667؛ واحد **درصد ۰ تا ۱۰۰** نه نسبت ۰ تا ۱؛ وقتی همه FAILED مخرج صفر و NULL است. ClickHouse محاسبه می‌کند. |
| `fail_rate` | Batch/Stage/Final / Nullable(Float64) MATERIALIZED | `100.0*failed_cnt/nullIf(total_attempts,0)`؛ مثال F1/25 → 4.0؛ با سطر معتبر total>0 پس non-null، نوع nullable برای دفاع از مخرج صفر. ClickHouse محاسبه می‌کند. |
| `updated_at` | final / DateTime64(3,'UTC') DEFAULT now64(3) | زمان درج سمت DB با دقت میلی‌ثانیه؛ نه end_ts، watermark یا زمان پردازش Spark. فقط timestamp درج snapshot است؛ کاربرد version replacement ندارد. |
| `computed_at` | batch و batch_stage / DateTime64(3,'UTC') DEFAULT now64(3) | زمان ثبت سطر در DB؛ نه زمان پایان job Spark یا انتشار snapshot. DB تنظیم می‌کند. |
| `source` | final / LowCardinality(String) | مالک DB صریحاً `streaming` وقتی کلید/region/همه شمارنده‌ها دقیقاً با Batch match هستند، وگرنه `reconciled`؛ در طراحی پایه DEFAULT حذف شده تا منشأ اشتباه پنهان نشود. Spark ارسال نمی‌کند. |

نرخ‌ها در جداول فیزیکی `MATERIALIZED` هستند، نه `DEFAULT` قابل override. از insert با لیست ستون صریح استفاده کن، `insert_allow_materialized_columns` را فعال نکن. خواندن مستقیم با `SELECT *` ممکن است ستون‌های MATERIALIZED را ندهد؛ برای Stream/Final از Viewها و برای Batch از نام ستون صریح استفاده کن. نرخ منطقه/کل شبکه = نسبت مجموع صورت به مجموع مخرج، نه `AVG(drop_rate)` یا `AVG(fail_rate)`؛ NULL به‌عنوان zero fill نمایش داده نشود. نمونه فقط FAILED با C0,D0,F10: established=0,total=10,drop=NULL,fail=100. نمونه بدون رکورد: هیچ سطر KPI تولید نمی‌شود (no data ≠ zero).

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

کیفیت: `input=6, valid=4, duplicate=1, rejected=1`؛ هر ورودی دقیقاً یک طبقه. برای Streaming مثال فرض می‌کند همه رکوردهای valid به موقع و قبل از eviction دیده شده‌اند و پنجره‌ها بسته شده‌اند. Batch هر دو دقیقه را مستقل از watermark می‌شمارد. خروجی منطقی KPI دو سطر است؛ در Stream چهار رخداد accepted در مقصد ذخیره و با View تجمیع می‌شوند. در Batch نیز چهار رخداد به stage رخداد ارسال می‌شوند و ClickHouse دو سطر KPI زیر را در stage KPI می‌سازد:

| cell_id | window_start UTC | region_id | completed_cnt | dropped_cnt | failed_cnt | established_cnt | total_attempts |
|---|---|---|---:|---:|---:|---:|---:|
| CELL0001 | 2026-01-01 00:02:00 | R1 | 1 | 1 | 1 | 2 | 3 |
| CELL0001 | 2026-01-01 00:03:00 | R1 | 0 | 0 | 1 | 0 | 1 |

پس از محاسبه View یا Aggregation و درج KPI Batch، DB سطر اول `drop_rate=50`, `fail_rate≈33.333333` و سطر دوم `drop_rate=NULL`, `fail_rate=100` می‌سازد. جمع attempts=4. با وجود ۵۰٪ drop در دقیقه اول، هیچ alert نداریم: established=2<15 و دو دقیقه متوالی qualifying نداریم. این مثال آموزشی جای اعداد مرجع اصلی نیست. نمونه واقعی dev CELL0001 دقیقه 00:02 همان `23,1,1,24,25` است.

## ۴. نمونه Spark SQL برای آماده‌سازی رخداد و نوشتن

نمونه زیر از `valid_unique_df` مستقل از Raw شروع می‌شود که validation، dedup و join inventory را طبق بخش ۲ کامل کرده است؛ `region_id` باید در آن موجود باشد. این کد KPI نمی‌سازد. زمان آماده‌سازی و load رخداد را ثبت کنید؛ DB owner زمان Aggregation و publish را ثبت کند تا benchmark end-to-end کامل باشد. `spark.sql.session.timeZone=UTC` باید قبل از parse تنظیم شود و JVM/driver در smoke test بررسی شود.

```python
import os
from pyspark.sql import functions as F, types as T

spark.conf.set('spark.sql.session.timeZone', 'UTC')
DB = os.environ['CDR_DB']
assert DB in {'telecom_dev','telecom_standard','telecom_fixture'}
COLS = ['event_id','subscriber_id','cell_id','region_id','start_ts','end_ts',
        'window_start','outcome','schema_version']
expected = [T.StringType()]*4 + [T.TimestampType()]*3 + [T.StringType(), T.IntegerType()]
valid_unique_df.createOrReplaceTempView('batch_valid_unique')
events = spark.sql("""
SELECT event_id, subscriber_id, cell_id, region_id, start_ts, end_ts,
       date_trunc('minute',end_ts) AS window_start, outcome, schema_version
FROM batch_valid_unique
""").select(*COLS).persist()
try:
    if [f.dataType for f in events.schema.fields] != expected:
        raise ValueError('Event schema mismatch')
    from functools import reduce
    nulls = reduce(lambda a,b: a | b, [F.col(c).isNull() for c in COLS])
    bad = (nulls | (F.col('start_ts') > F.col('end_ts'))
           | ~F.col('outcome').isin('COMPLETED','DROPPED','FAILED')
           | (F.col('schema_version') != 1))
    if events.where(bad).limit(1).count():
        raise ValueError('Invalid event payload')
    # Check scope, inventory, nonempty IDs, unique event_id and record valid_rows
    # using the already validated input. Stage is empty and locked by DB owner.
    (events.coalesce(2).write.format('jdbc')
        .option('url',f"jdbc:clickhouse://{os.environ.get('CH_HOST','clickhouse:8123')}/{DB}")
        .option('driver','com.clickhouse.jdbc.ClickHouseDriver')
        .option('dbtable','cdr_clean_batch_stage')
        .option('user',os.environ['CH_USER'])
        .option('password',os.environ['CH_PASSWORD'])
        .option('batchsize','5000').mode('append').save())
finally:
    events.unpersist()
```

`valid_rows` از کنترل کیفیت داده است، نه KPI؛ ثبت count و duplicate/rejected در Spark همچنان لازم است. عدم موفقیت هر task یعنی عدم مجوز Aggregation؛ stage پاک و load کامل تکرار شود. `async_insert=0`؛ schema و driver با DB owner smoke-test شوند. نمونه‌ها اجرایی کامل نیستند و validation ورودی در بخش ۲ باید پیاده‌سازی شود.

## ۵. Aggregation در ClickHouse، انتشار امن و Reconciliation

```sql
-- فقط در محیط تازه/مهاجرت کنترل‌شده؛ نمونه dev، برای DBهای دیگر تکرار شود.
CREATE TABLE telecom_dev.cdr_clean_batch_stage
(
    event_id String,
    subscriber_id String,
    cell_id String,
    region_id LowCardinality(String),
    start_ts DateTime64(3,'UTC'),
    end_ts DateTime64(3,'UTC'),
    window_start DateTime('UTC'),
    outcome LowCardinality(String),
    schema_version UInt32
)
ENGINE = MergeTree ORDER BY event_id;

-- پس از موفقیت کامل load و توقف writer؛ انتظار: n=unique_events=valid_rows ثبت‌شده
SELECT count() AS n, uniqExact(event_id) AS unique_events
FROM telecom_dev.cdr_clean_batch_stage;

-- انتظار invalid=0؛ inventory/scope نیز جداگانه با snapshot ثابت کنترل شود.
SELECT count() AS invalid
FROM telecom_dev.cdr_clean_batch_stage
WHERE empty(event_id) OR empty(subscriber_id) OR empty(cell_id) OR empty(region_id)
   OR start_ts > end_ts OR window_start != toStartOfMinute(end_ts)
   OR outcome NOT IN ('COMPLETED','DROPPED','FAILED') OR schema_version != 1;

-- DB owner؛ فقط پس از تأیید stage رخداد و خالی بودن stage KPI
INSERT INTO telecom_dev.kpi_cell_minute_batch_stage
(cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts)
SELECT cell_id,window_start,region_id,
       countIf(outcome='COMPLETED') AS completed_cnt,
       countIf(outcome='DROPPED') AS dropped_cnt,
       countIf(outcome='FAILED') AS failed_cnt,
       completed_cnt+dropped_cnt AS established_cnt,
       count() AS total_attempts
FROM telecom_dev.cdr_clean_batch_stage
GROUP BY cell_id,window_start,region_id;
```

KPI stage پس از کنترل exact key، scope، region، مجموع‌ها و fixture با `EXCHANGE TABLES` به Batch منتشر می‌شود؛ نرخ‌ها MATERIALIZED جدول KPI هستند. قبل از EXCHANGE، DB owner نوع/نام ستون‌ها و Atomic database را کنترل می‌کند. هیچ writer Spark اجازه درج در KPI stage ندارد. خروجی Batch کامل است و هیچ فیلتر Watermark یا published marker ندارد. برای اعتبارسنجی مستقل از کوئری تولید، از اعداد مرجع داده، fixture و چند مثال دستی per-key استفاده کنید؛ صرف برابری Stream و Batch دلیل کافی برای درست بودن فرمول مشترک نیست.

کنترل stage KPI (با مالک DB):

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

ترتیب عملیاتی: مالک DB قفل Run و stageهای خالی را فراهم می‌کند؛ Spark رخدادها را synchronous می‌نویسد و status و valid_rows و شواهد را تحویل می‌دهد؛ DB owner پس از تأیید کامل stage رخداد، KPI stage را می‌سازد و validate می‌کند. پس از گیت کیفیت با `EXCHANGE TABLES telecom_dev.kpi_cell_minute_batch_stage AND telecom_dev.kpi_cell_minute_batch` منتشر می‌کند. در شکست Aggregation، KPI stage پاک و از stage رخداد تأییدشده بازسازی شود؛ هیچ publish ناقص و هیچ تغییر جدول فعال. stage رخداد تا ثبت شواهد و پایان Reconciliation حفظ شود. نسخه قدیمی KPI برای rollback موقت باقی بماند. Batch و Final دو انتشار مستقل‌اند.

Reconciliation و Final مسئول DB هستند: diff پیش از اصلاح حفظ، Final از Batch معتبر rebuild، source='streaming' برای match و 'reconciled' برای اختلاف، stream-only حذف، exact Final↔Batch صفر؛ Stream دست‌نخورده. طبقه‌بندی pending watermark/pending publication/missing closed/mismatch/extra و scope/coverage همان گزارش جامع است. Backfill فقط rebuild کامل raw snapshot. هیچ Refresh مستقل Alert لازم نیست.

### Output Hash اختیاری برای Batch

Hash اختیاری روی artifact هشت ستون KPI محاسبه‌شده در ClickHouse، با ترتیب ثابت `(cell_id,window_start)` و UTC؛ بدون timestamp درج/rate/source. نبود Hash مانع publish نیست؛ exact diff و گیت‌های مستقل ضروری‌اند. SHA-256 فایل‌های Raw و Inventory مطابق Manifest همچنان الزامی است.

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

انتظار دو اختلال در داده اصلی: CELL0002 R2 و CELL0004 R4؛ dev 00:05–00:08 و 00:15–00:18، standard 00:25–00:28 و 01:15–01:18، همه روز 2026-01-01 UTC. ۸ سطر مشمول هشدار، دو run. قانون DB (اصلاح اختلاف گزارش R&D Streaming §۲.۱): established=COMPLETED+DROPPED>=15، نه COMPLETED>=15؛ dropped*5>established و حداقل دو دقیقه متوالی (gap رشته را قطع کند). بازشماری داده واقعی: شرط اشتباه COMPLETED>=15 در dev فقط ۵ پنجره را نگه می‌دارد، در standard هر ۸ باقی می‌ماند. جدول فیزیکی alert در ۱.۷ وجود ندارد؛ در تحلیل مستقل می‌توانی خروجی را برای cross-check بدهی.

Late test: هماهنگی با Streaming روی dev ایزوله. raw مشتق‌شده شامل رکورد زیر علاوه بر ۱۰,۰۰۰ اصلی باشد؛ فایل اصلی/Manifest را تغییر ندهید. Batch بدون watermark همیشه این valid unique را حساب می‌کند.

```json
{"event_id":"LATE0001","subscriber_id":"S000000001","cell_id":"CELL0001","start_ts":"2026-01-01T00:02:00Z","end_ts":"2026-01-01T00:02:30Z","outcome":"DROPPED","schema_version":1}
```

نتیجه window CELL0001 00:02: C23,D2,F1, established25, attempts26, drop8%, fail≈3.8461538%. کل dev: 10001 attempts، D248، 400 پنجره. Stream در صورت drop واقعی به دلیل watermark همان 23/1/1 می‌ماند؛ قبل یک mismatch عمدی در scope بسته‌شده به‌علاوه tail طبیعی Append، بعد Final=Batch. snapshot late و baseline جدا و run evidence جدا؛ نتیجه در baseline مرجع به‌روزرسانی نشود.

## ۶.۱. اثر Append بر تحویل Batch و Reconciliation (جدید)

Streaming دیگر برای پنجره باز snapshot موقت نمی‌دهد. با Watermark پنج‌دقیقه‌ای پایان replay محدود معمولاً حدود ۵–۶ دقیقه tail منتشرنشده دارد؛ مقدار واقعی از progress ثبت می‌شود. **Batch نباید Watermark بگذارد، پنجره‌های tail را حذف کند یا برای match کردن Stream به داده clean stream وابسته شود.** همه valid unique (از جمله late) را در سطح رخداد تحویل بده؛ DB خروجی کامل 400/20000 پنجره را محاسبه می‌کند. Fixture ۱ valid، ۱ duplicate، ۳ rejected؛ Batch یک تلاش، Stream Append ممکن است صفر ردیف تا بسته‌شدن پنجره داشته باشد. برای هر run، raw_snapshot_id/hash، inventory hash، scope UTC کامل، run_id، schema/event artifact (در صورت نیاز) و valid_rows را اعلام کن؛ DB مسئول sums KPI است؛ DB owner آن را با published_batch_id، cutoff تأییدشده و offset target/processed موفق Streaming مرتبط می‌کند.

قبل از اصلاح، DB گزارش سه دسته را تهیه می‌کند: expected pending watermark (tail)، اختلاف واقعی scope بسته‌شده (missing/extra/counters/region؛ late عمدی جدا)، و coverage. صفر diff کلی Stream قبل از reconcile انتظار عمومی نیست. بعد از Final publish باید exact full diff با Batch صفر باشد؛ جدول Stream برای audit دست‌نخورده بماند. Spark Batch خودت لازم نیست exporter Kafka یا Prometheus بسازی؛ run metrics و benchmark را تحویل بده. نسخه Spark/PySpark 3.5.6 و Java 17 کاندید مشترک تیم، JDBC/connector را با DB owner smoke-test کن، نه انتخاب مستقل ناسازگار.

## ۷. متریک‌ها و اقلام تحویلی

`pipeline_metrics` همان DB: run_id String ثابت، pipeline_type='batch' (حتی در fixture)، input_rows,valid_rows,duplicate_rows,rejected_rows Nullable(UInt64)، duration_sec Float64، status='SUCCESS'/'FAILED'، kafka_lag=NULL، recorded_at default. valid_rows=unique valid، همه valid در Batch وارد KPI می‌شوند؛ `input=valid+duplicate+rejected` در صورت طبقه‌بندی دقیق. ثبت یک خلاصه منطقی؛ run ID retry را ثبت و دوباره جمع نکن؛ metrics با publish جدول یکی فرض نشود. مدرک schema، sample 10 rows، raw/input hash و counts، quarantine، خروجی Parquet یا CSV، مرحله HDFS/Parquet، runtime/CPU/peak RAM/disk، log Spark SQL، run status، تعداد و per-key diff قبل/بعد، raw snapshot id را به DB owner بده. Spark SQL رخداد معتبر و data quality مستقل تحویل می‌دهد؛ Aggregation، Reconciliation و Grafana مسئول DB. API از Final می‌خواند، نه stage.

## ۷.۱. فرهنگ داده و اندازه‌گیری `pipeline_metrics` — نسخه ۱.۷

این جدول KPI تماس نیست؛ یک **خلاصه پایانی برای هر اجرای منطقی** است. raw progress هر micro-batch در JSONL/Prometheus می‌ماند. یک summary را در هر دو query Quarantine و رخداد یا هر بار task retry ننویس. `run_id` باید در scope DB و `pipeline_type` یکتا باشد (در DB unique constraint نداریم؛ DB owner پیش از retry درج وضعیت را کنترل می‌کند). Restart همان run و checkpoint ادامه است؛ Replay یا اجرای کامل مجدد run_id جدید دارد. نوع fixture با DB مشخص می‌شود؛ `pipeline_type` همچنان `streaming` یا `batch` است. نوع `reconciliation` مخصوص DB owner. نوع‌های مجاز در ۱.۳ با CHECK محدود شده‌اند.

| ستون | نوع Spark (هنگام درج) → ClickHouse | تعریف دقیق، نحوه به دست آوردن، مثال و مسئولیت |
|---|---|---|
| `run_id` | StringType → String | شناسه یکتای اجرای منطقی، از orchestration/CLI؛ مثلاً `dev-stream-001` یا `dev-batch-001`؛ در restart عادی ثابت، replay تازه جدید؛ timestamp ساده بدون کنترل یکتایی کافی نیست. DB آن را تولید نمی‌کند. |
| `pipeline_type` | StringType → LowCardinality(String) | `streaming` برای Spark Streaming، `batch` برای Spark SQL، `reconciliation` برای مالک DB؛ حتی در telecom_fixture. |
| `input_rows` | LongType nullable → Nullable(UInt64) | تعداد رکوردهای خام واقعاً در scope دیده‌شده، شامل malformed/duplicate/rejected، نه count پیام‌های retry یک task. Batch از raw physical lines/records با parser حفظ‌کننده malformed؛ Streaming از محدوده مصرف‌شده واقعی و evidence offset یکتا، نه جمع دو query. dev baseline 10000؛ fixture 5؛ اگر دقیق معلوم نیست NULL. |
| `valid_rows` | LongType nullable → Nullable(UInt64) | تعداد event_id معتبر یکتا **قبل از late/watermark**؛ validation و dedup دقیق مرجع. fixture=1، dev baseline=10000. در Streaming این عدد لزوماً خروجی پنجره‌های بسته‌شده نیست. اگر state/metrics فقط تقریب می‌دهد NULL و دلیل؛ audit کامل اضافی در Streaming لازم نیست. |
| `duplicate_rows` | LongType nullable → Nullable(UInt64) | تعداد وقوع اضافی payload یکسان پس از اولین event_id معتبر؛ اگر ۳ نسخه یکسان، duplicate=2 و valid=1. duplicate transport یا replay خارج scope را با داده خام اشتباه نگیر. |
| `rejected_rows` | LongType nullable → Nullable(UInt64) | تعداد رکوردهای خام نامعتبر، هر رکورد یک بار، نه تعداد reason_codeها. fixture=3؛ malformed و UNKNOWN و timestamp/schema نامعتبر؛ late معتبر rejected نیست. evidence quarantine مطابق scope و شناسه رکورد شمارش شود. |
| `duration_sec` | DoubleType → Float64 | زمان سپری‌شده دیواری اجرای منطقی از start تا terminal (validation، compute، sink یا failure)، شامل توقف در restart همان run؛ اندازه‌گیری wall-clock UTC و ثبت start/end در evidence؛ برای اجرای بدون restart monotonic timer مناسب است. عدد nonnegative/finite. زمان Spark compute جداگانه اندازه‌گیری شود. |
| `status` | StringType → LowCardinality(String) | `SUCCESS` وقتی scope هدف job و write تکمیل شده‌اند؛ `FAILED` هنگام توقف ناموفق نهایی. SUCCESS به معنی PASS آزمون کیفیت/تطبیق نیست؛ acceptance verdict جدا در evidence. Run در حال اجرا summary terminal ندارد. |
| `kafka_lag` | LongType nullable → Nullable(UInt64) | فقط Streaming: آخرین backlog قابل مقایسه به واحد **offset** نه ثانیه؛ مجموع `max(0, LEO_p - processed_next_offset_p)` برای همه partitionهای همان scope/topic و isolation semantics. مثال LEO 1000 و endOffset 980 → 20؛ اگر هر partition یا timestamp نامعلوم است NULL؛ Batch/Reconciliation همیشه NULL. |
| `recorded_at` | ارسال نشود → DateTime64(3,'UTC') | DB `DEFAULT now64(3)`؛ زمان ثبت summary، نه زمان پایان job. timestamp پایان در evidence. |

چهار count در طراحی پایه nullable شده‌اند تا داده اندازه‌گیری‌نشده یا اجرای ناقص با صفر اشتباه نشود. مقدار صفر فقط در صورت مشاهده و اندازه‌گیری واقعی؛ NULL=unknown. هر چهار count دقیق و مربوط به scope یکسان باشند: `input_rows = valid_rows + duplicate_rows + rejected_rows`. برای job reconciliation این چهار count تنها اگر معنای یکسان raw audit دارند ثبت شوند؛ در غیر این صورت NULL. هیچ late یا watermark به هشت ستون KPI اضافه نشده؛ در evidence جدا، و marker جدول stream_progress توسط همان Streaming writer ثبت می‌شود. `valid_rows - late_rows` فقط اگر late تعداد دقیق رخداد یکتای حذف‌شده است معنی دارد؛ در Append هنوز tail منتشرنشده را هم باید در نظر بگیری.

### روش اندازه‌گیری مستقل کیفیت و lag

- برای Batch، قبل از parse تعداد رکوردهای خام را ثبت و malformed را حفظ کن. سپس `rejected_count` از رکوردهای نامعتبر، بدون شمارش مجدد؛ از رکوردهای معتبر، `duplicate_count = valid_before_dedup - valid_unique`; `valid_rows = valid_unique.count()`. برای جلوگیری از چند بار خواندن raw، intermediate ثابت/cached و evidence را حفظ کن. `count` روی JSON خوانده‌شده‌ای که malformed را drop کرده، تعداد input واقعی نیست.
- برای Streaming، Kafka `(topic,partition,offset)` شناسه هر پیام ورودی است؛ retry خواندن همان offset نباید به input اضافه شود. Quarantine query و query رخداد ممکن است هر دو همان پیام را ببینند؛ مجموعشان input نیست. `numInputRows` progress را به تنهایی برای exact counts/valid/duplicate کافی ندان. شمارش واقعی از audit معتبر scope و offsets processed؛ برای valid unique قبل از late از شواهد قابل اتکا یا NULL + دلیل استفاده کن؛ Batch مرجع کامل raw است. `numRowsDroppedByWatermark` یک metric state operator است، تعداد یکتای دیررس کل لزوماً نیست. 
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

SUCCESS نمونه Stream صرفاً drain/sink و job کامل است؛ صفر KPI در fixture به خاطر pending watermark ممکن است. ClickHouse باید از رخداد Batch یک KPI تولید کند. این insertها فقط روی DB آزمایشی جدا، نه دیتاست اصلی. در Spark schema ستون‌های nullable را explicit تعریف کن؛ DataFrame با همه NULL نمی‌تواند نوع را خودکار درست infer کند. `recorded_at` را ارسال نکن.

### نمونه ساخت DataFrame متریک‌ها با Schema صریح برای نقش batch

تابع زیر فقط الگوی ارسال **یک** summary نهایی است؛ ورودی‌های اندازه‌گیری‌شده run خودت را به آن بده. قبل از فراخوانی، DB owner ثبت نشدن summary قبلی را تأیید کند. هیچ اجرای خودکار در نمونه وجود ندارد. این کد به همان `DB` و credential و نسخه JDBC کد رخداد وابسته است.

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

### Run Summary و Quality Gate — MVP

`pipeline_metrics.status` نتیجه فنی `SUCCESS/FAILED` است؛ در یک فایل ساده `evidence/<dataset>/<run_id>/summary.json` یا log پایدار، `quality_status=PASS/FAIL/UNKNOWN` و دلیل کوتاه ثبت شود. PASS فنی به‌تنهایی مجوز انتشار Final نیست؛ گیت‌های کیفیت و stage باید پاس شوند. Fixture با reject مورد انتظار می‌تواند PASS باشد. Streaming و Batch هرکدام گیت‌های کیفیت مسیر خود را ارزیابی می‌کنند.

حداقل evidence: dataset/run_id، raw manifest/hash و inventory hash، scope UTC، زمان شروع/پایان، شمارش input/valid/duplicate/rejected، status و quality_status، و مسیر artifact/log. Streaming: target/processed offsets، آخرین progress، watermark مؤثر، late/tail و آخرین batch منتشرشده؛ Batch: count/unique event_id و stage رخداد؛ DB: sums/unique KPI keys و نتیجه publish. گزارش اختلاف و تست‌ها جدا و ساده حفظ شوند. نه framework Audit، نه versioning وضعیت و نه جدول جدید لازم است.

برای شمارش دقیق و غیرهم‌پوشان `input_rows = valid_rows + duplicate_rows + rejected_rows`. اگر مقدار دقیق در Stream مشخص نیست، NULL و دلیل، نه صفر؛ audit مستقل کل raw در Streaming لازم نیست. Late معتبر جدا از rejected است. نمونه فرضی summary:

```json
{"dataset":"dev","run_id":"dev-batch-example","status":"SUCCESS","quality_status":"FAIL","reason":"UNEXPECTED_REJECT_COUNT","input_rows":1000,"valid_rows":950,"duplicate_rows":30,"rejected_rows":20}
```

این اطلاعات تکمیلی در فایل/log هستند؛ ستون‌های `pipeline_metrics` بدون تغییر می‌مانند. در مثال، تعداد ردشده بیشتر از مقدار مورد انتظار Run فرضی است.

### چک‌لیست تحویل:

- [ ] روز ۱ اسکیما و مسیر stage توافق، روز ۲–۴ Batch dev مستقل با رخداد معتبر و شواهد کیفیت؛ DB محاسبه KPI مرجع.
- [ ] روز ۵ اتصال DB، stage رخداد و KPI validation و اولین compare dev، fixture ایزوله.
- [ ] روز ۶–۷ standard: ۱M، ۲۰k window، counts exact، late test و publish.
- [ ] روز ۸–۹ bench HDFS/Parquet با نفر Ingestion، evidence و گزارش فنی.
- [ ] هیچ overwrite/truncate خودسرانه، هیچ dependency به KPI Streaming، هیچ rate نادرست/NULL ساختگی، هیچ merge dataset.

منابع قرارداد: گزارش جدید `kafka-spark-streaming-rnd-fa(1).md` §۳.۲، §۳.۶ و §۶؛ PDF رسمی پروژه، فایل‌های واقعی dev/standard و Manifest و generate.py، `01_init.sql` و تحقیقات v2. کد نمونه SQL/PySpark و staging در محیط واقعی هنوز اجرا نشده‌اند؛ ابتدا smoke test dev و سپس freeze قرارداد.


## ۸. اثر معماری هشدار و Aggregation نسخه ۱.۷ بر تحویل Batch

قرارداد Spark Batch اکنون ۹ ستون رخداد است؛ قرارداد KPI هشت ستون صرفاً DB داخلی باقی می‌ماند. نرخ‌ها و تمام KPIها در ClickHouse محاسبه می‌شوند. DB owner `v_reconciliation_diff` را میان `v_kpi_stream` و KPI Batch ساخته‌شده از stage مستقل مقایسه می‌کند. قبل از مقایسه run، snapshot، inventory و cutoff ثبت و freeze شود؛ tail و late جدا. پس از Final publish، `v_final_diff` صفر و `v_alert_history` برای baseline ۸ دقیقه و ۲ incident؛ fixture صفر incident. هیچ Job فیزیکی Alert وجود ندارد. Batch نباید stream_progress یا cdr_clean_stream یا KPI stage را بنویسد. این تغییر استقلال موتور Aggregation را کاهش می‌دهد؛ گیت‌های داده مرجع و fixture از خطای مشترک محافظت می‌کنند اما جای مرجع محاسباتی مستقل کامل را نمی‌گیرند. هیچ اجرای جدید Spark/ClickHouse در این بازنویسی انجام نشده است. نسخه ۱.۶.۱ محفوظ است.
