# CDR Team Data Contract

## قرارداد مشترک داده و یکپارچگی بین Batch، Streaming و ClickHouse/Grafana

**Project:** CAPSTONE 01 — Telecom Network Quality Monitoring  
**Version:** 2.0  
**Date:** 2026-12-09  
**Status:** Draft for cross-team review and approval  
**Primary interfaces:** Person 2 (Streaming) ↔ Person 4 (Batch) ↔ Person 3 (ClickHouse/Grafana)

> هدف این سند تعریف قرارداد مشترک داده و رابط همکاری برای کل تیم است؛ نه شرح وظایف یا گزارش پیشرفت یک عضو. مواردی که هنوز تأیید نشده‌اند با برچسب مشخص شده‌اند.

------------------------------------------------------------------------

## 0. وضعیت تصمیم‌ها

| برچسب                  | مفهوم                                              |
|------------------------|----------------------------------------------------|
| **\[REQ\]**            | الزام پروژه که باید رعایت شود.                     |
| **\[BASELINE\]**       | مبنایی که در اسناد معماری فعلی تیم آمده است.       |
| **\[RECOMMENDATION\]** | پیشنهاد فنی این قرارداد؛ هنوز تصمیم قطعی تیم نیست. |
| **\[OPEN\]**           | موضوعی که باید با حضور مالکان مربوطه نهایی شود.    |
| **\[DDL-CURRENT\]**    | وضعیت واقعی فایل `01_init.sql` فعلی.               |

هر تغییری در Schema، فرمول KPI، رفتار Watermark، کلید منطقی، مالکیت یا روش انتشار باید با نسخه جدید این قرارداد ثبت و توسط مالکان مرتبط بازبینی شود.

## 1. هدف و معماری مشترک

### 1.1 هدف

پروژه دو مسیر مستقل دارد:

- **Streaming:** تولید KPIهای نزدیک به زمان واقعی از پیام‌های Kafka.
- **Batch:** محاسبه مستقل KPI از Raw Archive، بدون وابستگی به خروجی پاک‌سازی‌شده یا KPI مسیر Streaming.

ClickHouse نتایج را نگهداری می‌کند. Reconciliation اختلاف دو مسیر را مشخص می‌کند و Final Dataset را می‌سازد. Grafana نتایج زنده و نهایی را نمایش می‌دهد.

### 1.2 جریان داده

``` text
                         ┌──────────────────────────┐
                         │ Raw CDR + Cell Inventory │
                         │ Immutable Archive        │
                         └────────────┬─────────────┘
                                      │
                    ┌─────────────────┴─────────────────┐
                    │                                   │
                    ▼                                   ▼
             Kafka / Producer                    Spark Batch
                    │                                   │
                    ▼                                   ▼
          Spark Structured Streaming          Validation / Dedup
                    │                           Enrichment / KPI
                    ▼                                   │
          Stream KPI (8 columns)                        ▼
                    │                            Batch KPI (8 columns)
                    ▼                                   │
          ClickHouse: Stream Table             ClickHouse: Batch Table
                    │                                   │
                    └─────────────────┬─────────────────┘
                                      ▼
                              Reconciliation
                                      │
                         Mismatch / Coverage Report
                                      │
                              Backfill if needed
                                      │
                                      ▼
                           ClickHouse: Final Table
                                      │
                            Recalculate Final Alerts
                                      │
                                      ▼
                                Grafana / API
```

### 1.3 اصول مشترک

1.  یک تعریف داده، Validation، Deduplication، Event Time، Window و KPI برای دو مسیر.
2.  Batch فقط از Raw Snapshot و Inventory متناظر محاسبه می‌کند؛ Stream KPI یا Clean Stream ورودی Batch نیست.
3.  Raw Archive باید تغییرناپذیر و برای Replay/Backfill قابل استفاده باشد.
4.  خروجی هر Window یک Aggregate کامل است؛ اجرای دوباره نباید Countها را به مقدار قبلی اضافه کند.
5.  خروجی اولیه Stream و گزارش اختلاف قبل از اصلاح حفظ شوند.
6.  پس از Reconciliation، Final باید با Batch معتبر همان Snapshot برابر شود؛ جدول Stream برای پنهان کردن اختلاف تغییر نمی‌کند.
7.  برای هر لایه یک مالک مشخص وجود دارد؛ دو پیاده‌سازی موازی از Reconciliation ساخته نمی‌شود.

## 2. مالکیت اعضا و قرارداد تحویل

### 2.1 تقسیم مسئولیت

| عضو                                              | مالکیت اصلی             | مسئولیت‌ها                                                                                                                                                    |
|--------------------------------------------------|-------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Person 1 — Producer / Kafka**                  | ورود داده و Raw Archive | خواندن Dataset، تولید پیام، Topic/Key/Partition، ثبت وضعیت ارسال، نگهداری Raw Archive و Manifest/Checksum                                                    |
| **Person 2 — Streaming**                         | پردازش جریانی           | Kafka Source، Explicit Schema، Validation/Dedup در محدوده State، Event Time، Watermark، Window KPI، Checkpoint/Recovery و نوشتن Stream KPI                   |
| **Person 3 — ClickHouse / Grafana**              | ذخیره‌سازی و Serving     | DDL، Database/Table/View، Dimension، User/Permission، Sink Contract، Stage، Final Publication، SQLهای Alert، API/Grafana و Queryهای داشبورد                  |
| **Person 4 — Batch / Reconciliation / Backfill** | پردازش مستقل و صحت‌سنجی  | Batch از Raw، Validation/Dedup مستقل، Enrichment، Silver/Gold، Batch KPI، منطق Reconciliation، تحلیل اختلاف، Backfill Calculation/Validation و Orchestration |
| **Person 5 — Infrastructure / CI**               | زیرساخت و قابلیت اجرا   | Docker/Network/Volumes، منابع، Health/Monitoring زیرساخت، CI و هماهنگی استقرار                                                                               |

### 2.2 مرز Person 2، Person 3 و Person 4

| موضوع                                                   | مالک منطق/تصمیم                              | مالک پیاده‌سازی                                       |
|---------------------------------------------------------|----------------------------------------------|------------------------------------------------------|
| معنای Event و Validation مشترک                          | Person 2 + Person 4                          | هر دو در کد مسیر خود؛ تغییر قرارداد با تأیید مشترک   |
| Streaming Watermark و Coverage                          | Person 2                                     | Person 2                                             |
| Batch KPI و صحت محاسبات Batch                           | Person 4                                     | Person 4                                             |
| معیار Reconciliation، دسته‌بندی اختلاف و Root Cause      | Person 4                                     | Person 4                                             |
| SQL/View مقایسه در ClickHouse                           | Person 4 تعریف می‌کند؛ Person 3 بازبینی می‌کند | Person 3 مالک DDL/View و دسترسی DB                   |
| Backfill Calculation و اعتبارسنجی خروجی                 | Person 4                                     | Person 4                                             |
| Stage، Exchange/Publish و Final Table                   | Person 3                                     | Person 3                                             |
| Alert SQL، ذخیره Alert و Grafana                        | طبق پیشنهاد، Person 3                        | Person 3                                             |
| Orchestration کل جریان Batch → Reconciliation → Publish | Person 4                                     | Person 4؛ عملیات DB از Interface مورد توافق Person 3 |
| Offset/Watermark/Sink Evidence                          | Person 2                                     | Person 2                                             |
| Integration نهایی                                       | هر سه نفر                                    | هر کدام در محدوده مالکیت خود                         |

**\[RECOMMENDATION\] مرز Reconciliation:** مالکیت معنایی و عملیاتی فرایند Reconciliation با Person 4 باشد؛ مالکیت ساختار ClickHouse و عملیات فیزیکی انتشار امن با Person 3.

- Person 4 تعیین می‌کند چه چیزی مقایسه شود، چه زمانی مقایسه معتبر است، اختلاف چه معنایی دارد، چه چیزی Backfill شود و معیار پذیرش بعد از اصلاح چیست.
- Person 3 جدول‌ها، Viewها، SQLهای ClickHouse، مجوزها، Stage، عملیات Exchange و Final Publication را پیاده‌سازی می‌کند.
- Person 2 شواهد Streaming را تحویل می‌دهد و درباره Offset، Watermark، Checkpoint و علت‌های مرتبط با Stream پاسخ‌گو است.
- یک جریان Reconciliation مشترک ساخته می‌شود؛ نه یک `reconcile.sh` مستقل از Person 3 و یک پیاده‌سازی موازی از Person 4.

این تقسیم مسئولیت پیشنهاد این قرارداد است و باید با Person 2 و Person 3 تأیید شود.

## 3. قرارداد ورودی CDR و Inventory

### 3.1 CDR Event Schema

هر پیام نماینده یک **Call Attempt** است.

| Field            | نوع منطقی | الزام                                                  |
|------------------|-----------|--------------------------------------------------------|
| `event_id`       | String    | اجباری، غیرخالی؛ شناسه یکتای رخداد در محدوده Dataset   |
| `subscriber_id`  | String    | اجباری، غیرخالی                                        |
| `cell_id`        | String    | اجباری؛ باید در Inventory همان Dataset وجود داشته باشد |
| `start_ts`       | Timestamp | زمان شروع تماس، UTC                                    |
| `end_ts`         | Timestamp | زمان پایان تماس، UTC؛ مبنای Event Time                 |
| `outcome`        | String    | یکی از `COMPLETED`, `DROPPED`, `FAILED`                |
| `schema_version` | Integer   | نسخه قرارداد پیام؛ نسخه فعلی `1`                       |

قواعد مشترک:

- Timestamp باید قابل Parse و دارای timezone مشخص UTC باشد.
- شرط زمانی `start_ts <= end_ts` است؛ `FAILED` می‌تواند `start_ts == end_ts` داشته باشد.
- `end_ts` برای Windowing استفاده می‌شود؛ زمان ورود به Kafka یا زمان پردازش جایگزین آن نیست.
- `cell_id` ناشناخته باید Reject/Quarantine شود، نه اینکه با Inner Join بی‌صدا حذف شود.
- هر دو مسیر باید روی فیلدهای اجباری، نوع‌ها، مقادیر مجاز و Schema Version توافق داشته باشند.
- فیلدهای اضافه و رفتار نسخه‌های آینده Schema باید پیش از تغییر Producer/Consumer تعیین تکلیف شوند.

### 3.2 Cell Inventory

Schema فعلی:

``` text
cell_id, region_id, technology, capacity_mbps, active
```

قواعد:

- `cell_id` در هر Inventory یکتا باشد.
- هر Cell دقیقاً یک `region_id` داشته باشد.
- `region_id` برای محاسبه Region KPI از Inventory گرفته شود، نه از حدس یا مقدار hard-code.
- Batch و Streaming باید از یک Snapshot منطقی Inventory استفاده کنند.
- Hash/Version Inventory همراه شواهد هر Run ثبت شود.
- **\[OPEN\]** مقدار `active=false` به‌تنهایی باعث حذف Cell از KPI نشود، مگر اینکه تیم صریحاً چنین قانون کسب‌وکاری را تصویب کند.

### 3.3 جداسازی Datasetها

| Dataset    | ClickHouse Database |                 حجم مرجع |
|------------|---------------------|-------------------------:|
| `dev`      | `telecom_dev`       |     10,000 CDR / 20 Cell |
| `standard` | `telecom_standard`  | 1,000,000 CDR / 200 Cell |
| `fixture`  | `telecom_fixture`   |          داده تست ایزوله |

- Dev، Standard و Fixture نباید با هم Merge شوند.
- `event_id` بین Datasetهای مختلف الزاماً یکتا نیست؛ Deduplication در محدوده Dataset انجام می‌شود.
- در ساختار فعلی که هر Dataset Database جدا دارد، کلید فیزیکی جدول KPI می‌تواند `(cell_id, window_start)` باشد.
- کلید منطقی در سطح کل سیستم `(dataset_id, cell_id, window_start)` است. اگر Datasetها در یک جدول مشترک قرار گرفتند، `dataset_id` باید جزو کلید شود.
- داده تزریقی برای تست Late Event باید در Snapshot مشتق‌شده و ایزوله ثبت شود؛ فایل Raw اصلی تغییر نکند.

## 4. Validation، Quarantine و Deduplication مشترک

### 4.1 ترتیب منطقی

``` text
Parse with Explicit Schema
    → Structural Validation
    → Semantic Validation
    → Cell Inventory Validation
    → Duplicate / Conflict Classification
    → Valid Unique Events
    → Window Aggregation
```

- رکورد نامعتبر وارد KPI نمی‌شود.
- Deduplication پیش از Aggregation انجام می‌شود.
- Batch باید Dedup را روی کل Snapshot مربوط به Dataset انجام دهد، نه فقط روی هر فایل یا هر Window.
- Streaming Dedup به‌دلیل State و Watermark محدودیت زمانی دارد؛ این محدودیت باید در گزارش Streaming ثبت شود.

### 4.2 سیاست Duplicate و Conflict

| حالت                              | رفتار مشترک پیشنهادی                                                                               |
|-----------------------------------|----------------------------------------------------------------------------------------------------|
| `event_id` یکتا                   | یک رخداد معتبر                                                                                     |
| `event_id` یکسان و Payload یکسان  | یک رخداد نگه داشته شود؛ نسخه‌های اضافه Exact Duplicate هستند                                        |
| `event_id` یکسان و Payload متفاوت | `DUPLICATE_CONFLICT`؛ تمام رخدادهای متعارض Quarantine شوند؛ انتخاب تصادفی یا First/Last Wins ممنوع |
| Validation نامعتبر                | Reject/Quarantine؛ وارد KPI نشود                                                                   |

**\[RECOMMENDATION\] تعریف Payload یکسان:** مقایسه بر اساس Hash یک Payload Canonical از فیلدهای کسب‌وکاری قرارداد پس از Parse/Normalize انجام شود؛ نه صرفاً بایت‌های خام JSON. تفاوت فاصله یا ترتیب کلیدهای JSON نباید به‌تنهایی Conflict بسازد. متن خام برای Audit حفظ شود.

**\[OPEN\] محدودیت Streaming:** `dropDuplicatesWithinWatermark(["event_id"])` به‌تنهایی تشخیص نمی‌دهد Payload دو رخداد با یک ID متفاوت است؛ فقط Duplicate را در محدوده State حذف می‌کند. Person 2 باید یکی از این رفتارها را صریحاً انتخاب کند:

1.  تشخیص Payload Conflict را در مسیر Streaming نیز پیاده کند و رخداد متعارض را Quarantine کند؛ یا
2.  محدودیت Streaming را مستند کند و تشخیص نهایی Conflict را به Batch روی Raw Archive بسپارد.

تا زمان حل این مورد، نباید ادعا شود رفتار Conflict Detection دو مسیر کاملاً یکسان است.

**\[RECOMMENDATION\] رفتار در Conflict:** وجود Conflict برای یک `event_id` باید Quality Gate آن Dataset/Run را Fail کند یا انتشار Final را متوقف کند تا بررسی انجام شود. هیچ مسیری نباید یکی از Payloadهای متعارض را به‌صورت دلخواه معتبر انتخاب کند.

### 4.3 Reason Codeهای مشترک

فهرست پیشنهادی:

``` text
MALFORMED_JSON
INVALID_FIELD_TYPE
MISSING_FIELD
BAD_TIMESTAMP
INVALID_TIME_ORDER
UNKNOWN_CELL
INVALID_OUTCOME
UNSUPPORTED_SCHEMA
OUT_OF_RANGE
CONFLICTING_EVENT_ID
```

- Person 2 و Person 4 باید بر نام و معنای نهایی Reason Codeها توافق کنند.
- هر رکورد Reject فقط یک‌بار در `rejected_rows` شمرده شود؛ تعداد Reason Codeها می‌تواند بیشتر از تعداد رکوردهای Reject باشد.
- Conflict نوعی Reject/Quarantine با Reason اختصاصی است؛ شمارش آن در گزارش جزئیات جداگانه داشته باشد.
- Late Event معتبر، Validation Reject نیست؛ فقط ممکن است به‌دلیل Watermark در خروجی Stream وارد نشود.

## 5. Event Time، Window و KPI Contract

### 5.1 Event Time و Window

**\[REQ\]** Event Time برابر `end_ts` است و تمام Timestampها UTC هستند.

**\[BASELINE\]** Window از نوع Tumbling، یک‌دقیقه‌ای است.

``` text
window = [window_start, window_start + 60 seconds)
window_start = floor(end_ts to minute)
```

مثال: رخدادی با `end_ts = 10:02:00Z` متعلق به Window `10:02` است، نه `10:01`.

Batch و Streaming باید دقیقاً همین مرز را اعمال کنند.

### 5.2 تعریف Outcome و شمارنده‌ها

| Outcome     | معنی                                               | شمارنده         |
|-------------|----------------------------------------------------|-----------------|
| `COMPLETED` | تماس با موفقیت برقرار و پایان یافته است            | `completed_cnt` |
| `DROPPED`   | تماس برقرار شده، اما پیش از پایان عادی قطع شده است | `dropped_cnt`   |
| `FAILED`    | تلاش تماس به مرحله برقراری نرسیده است              | `failed_cnt`    |

``` text
established_cnt = completed_cnt + dropped_cnt

total_attempts =
    completed_cnt + dropped_cnt + failed_cnt
```

### 5.3 فرمول نرخ‌ها

``` text
drop_rate (%) =
    100 * dropped_cnt / established_cnt

fail_rate (%) =
    100 * failed_cnt / total_attempts
```

- اگر مخرج صفر باشد، Rate باید `NULL`/نامشخص باشد، نه صفر، `NaN` یا `Infinity`.
- نرخ Region با جمع صورت‌ها و مخرج‌ها محاسبه می‌شود؛ میانگین ساده Rate سلول‌ها ممنوع است.
- مقایسه Reconciliation فقط با درصد نهایی کافی نیست؛ شمارنده‌ها باید دقیقاً مقایسه شوند.
- برای هر Window خروجی‌دار، `total_attempts > 0` است.
- **\[RECOMMENDATION\] Window بدون رخداد:** سطر مصنوعی با Count صفر تولید نشود. هر دو مسیر فقط Windowهای دارای حداقل یک رخداد معتبر یکتا را منتشر کنند. Reconciliation با Coverage و Raw Snapshot تشخیص می‌دهد نبود سطر به معنی نبود رخداد است یا Missing واقعی.

## 6. قرارداد خروجی مشترک Streaming و Batch

### 6.1 Grain و Schema

هر دو مسیر باید خروجی KPI با هشت ستون زیر تولید کنند:

|  \# | Column            | نوع منطقی     | ClickHouse Type          | توضیح                 |
|----:|-------------------|---------------|--------------------------|-----------------------|
|   1 | `cell_id`         | String        | `String`                 | شناسه Cell            |
|   2 | `window_start`    | Timestamp UTC | `DateTime('UTC')`        | شروع Window یک‌دقیقه‌ای |
|   3 | `region_id`       | String        | `LowCardinality(String)` | از Inventory          |
|   4 | `completed_cnt`   | Integer ≥ 0   | `UInt64`                 | تعداد Completed       |
|   5 | `dropped_cnt`     | Integer ≥ 0   | `UInt64`                 | تعداد Dropped         |
|   6 | `failed_cnt`      | Integer ≥ 0   | `UInt64`                 | تعداد Failed          |
|   7 | `established_cnt` | Integer ≥ 0   | `UInt64`                 | Completed + Dropped   |
|   8 | `total_attempts`  | Integer ≥ 0   | `UInt64`                 | مجموع سه Outcome      |

کلید منطقی:

``` text
(dataset_id, cell_id, window_start)
```

در ساختار فعلی که هر Dataset Database جدا دارد، `ORDER BY (cell_id, window_start)` در هر جدول کافی است.

### 6.2 فیلدهایی که در KPI Payload ارسال نمی‌شوند

**\[RECOMMENDATION\]** فقط هشت ستون بالا از Spark به جدول KPI ارسال شوند. موارد زیر در لایه مقصد یا Run Metadata مدیریت شوند:

| Field                              | مالک                        | دلیل                            |
|------------------------------------|-----------------------------|---------------------------------|
| `drop_rate`                        | ClickHouse                  | یک فرمول مشترک و واحد           |
| `fail_rate`                        | ClickHouse                  | یک فرمول مشترک و واحد           |
| `updated_at`                       | ClickHouse                  | زمان Version/Insert در DB       |
| `computed_at`                      | ClickHouse                  | زمان ثبت خروجی Batch در DB      |
| `source` / `reconciliation_status` | Reconciliation / ClickHouse | نتیجه تطبیق، نه داده خام KPI    |
| `run_id`                           | Run Metadata                | شناسه اجرای Pipeline            |
| `event_id`                         | Raw/Audit                   | در سطح Aggregate نگهداری نمی‌شود |
| `threshold_breach_flag`            | ClickHouse، در صورت تصویب   | مشتق از شمارنده‌ها؛ Spark نفرستد |

Spark می‌تواند Rate را برای تست داخلی محاسبه کند، اما مقدار مرجع ذخیره‌شده باید در ClickHouse از روی Countها ساخته شود. DDL فعلی از `DEFAULT` استفاده می‌کند؛ تبدیل آن به `MATERIALIZED` تغییر DDL جداگانه است.

### 6.3 کنترل خروجی پیش از Write

هر دو مسیر باید قبل از Write این موارد را کنترل کنند:

- Schema و نوع ستون‌ها مطابق قرارداد باشد.
- هیچ مقدار Null در هشت ستون اجباری وجود نداشته باشد.
- `window_start` روی مرز دقیقه و UTC باشد.
- Countها منفی نباشند.
- `established_cnt = completed_cnt + dropped_cnt`.
- `total_attempts = completed_cnt + dropped_cnt + failed_cnt`.
- `region_id` با Inventory همان Dataset تطابق داشته باشد.
- در هر Snapshot برای هر کلید منطقی دقیقاً یک سطر وجود داشته باشد.
- مجموع Countها با تعداد رخدادهای Valid Unique همان Snapshot سازگار باشد.

## 7. قرارداد Streaming — Person 2

### 7.1 مسئولیت و خروجی

Person 2 مالک این موارد است:

- اتصال Spark Structured Streaming به Kafka؛
- Parsing با Explicit Schema؛
- Validation و Quarantine؛
- Deduplication با State محدود به Watermark؛
- Event Time، Window و Watermark؛
- KPI Aggregation؛
- Checkpoint و Recovery؛
- تحویل KPI به `kpi_cell_minute_stream`؛
- گزارش Offset، Watermark، Progress و Coverage برای Reconciliation.

### 7.2 Output Mode

در اسناد فعلی دو انتخاب متفاوت وجود دارد:

- R&D مربوط به Spark 3.5.6، زنجیره `dropDuplicatesWithinWatermark` و Window Aggregation را در `append` پیشنهاد می‌کند و محدودیت زنجیره Stateful در `update`/`complete` را مطرح می‌کند.
- راهنمای قدیمی ClickHouse/Grafana نمونه `outputMode("update")` دارد.

**\[RECOMMENDATION\] انتخاب مبنا: `append`.**

دلیل:

1.  با طراحی دو عملیات Stateful در R&D سازگارتر است.
2.  هر Window پس از عبور Watermark از انتهای آن به‌عنوان نتیجه نهایی Stream منتشر می‌شود.
3.  نیازی به ارسال مکرر Snapshotهای موقت هر Window نیست.
4.  با Batch Reconciliation برای تکمیل Late Eventها و Tail سازگار است.

پیامد Append این است که پنجره‌های انتهایی Replay ممکن است تا زمانی که Watermark از انتهای آن‌ها عبور نکرده منتشر نشوند. این پنجره‌ها باید `PENDING_TAIL` تلقی شوند، نه Missing قطعی.

**\[OPEN\]** Person 2 باید این انتخاب را با اجرای واقعی روی نسخه Spark تیم تأیید کند. اگر `update` انتخاب شود، محدودیت Stateful Operators و معماری Queryها باید دوباره بررسی شود؛ صرف تغییر یک تنظیم کافی نیست.

### 7.3 Watermark و Late Event

**\[RECOMMENDATION\] مقدار شروع:**

``` python
withWatermark("end_ts", "5 minutes")
```

دلیل پیشنهاد: بیشینه Out-of-Order گزارش‌شده در داده‌ها حدود 239 ثانیه در Dev و 119 ثانیه در Standard است؛ پنج دقیقه حاشیه اولیه ایجاد می‌کند.

این مقدار تا زمان تست و مشاهده Progress، مقدار نهایی Production نیست.

قواعد:

- رخداد معتبر با `end_ts` قدیمی‌تر از Watermark ممکن است از State/Window جریانی حذف شود.
- چنین رخدادی Invalid نیست و نباید در Batch حذف شود.
- Batch بدون Watermark از Raw Archive تمام رخدادهای معتبر یکتا را محاسبه می‌کند.
- `numRowsDroppedByWatermark` باید در شواهد Streaming ثبت شود؛ این Metric به‌تنهایی شمارش دقیق کل رخدادهای دیررس نیست.
- Raw Archive باید رخداد دیررس را نگه دارد؛ در غیر این صورت Batch هم قادر به اصلاح آن نیست.

### 7.4 پایان Replay و Coverage

تمام شدن Producer به معنی آماده بودن خروجی Stream نیست.

برای هر Dataset/Run، Person 1 و Person 2 باید این اطلاعات را هماهنگ کنند:

- Topic و Partitionها؛
- Target End Offset هر Partition که Producer ارسال کرده است؛
- آخرین Offset پردازش‌شده/Commit‌شده توسط Spark؛
- وضعیت موفقیت Micro-Batch و Sink؛
- Checkpoint مربوط به Query؛
- آخرین Watermark؛
- تعداد Windowهای Emit شده؛
- تعداد ردیف‌های Drop شده توسط Watermark؛
- محدوده Tail که هنوز در Append منتشر نشده است.

**نکته:** در R&D اتصال Spark به Kafka، Offsetهای Kafka Source در Checkpoint خود Spark نگهداری می‌شوند؛ بنابراین Consumer Group Lag نباید تنها معیار پایان پردازش باشد. مقایسه Target Offset با Offset پردازش‌شده Spark معیار اصلی است؛ Lag معمولی Kafka فقط شاخص کمکی است.

## 8. قرارداد Batch — Person 4

Person 4 مالک پردازش مستقل از Raw Archive است.

- ورودی Batch باید Raw Snapshot تغییرناپذیر و Inventory متناظر باشد.
- Batch نباید KPI یا Clean Output مسیر Streaming را بخواند.
- Validation و Deduplication با معنای مشترک بخش 4 انجام شود.
- Deduplication روی کل Dataset پیش از محدود کردن خروجی به Windowهای هدف انجام شود.
- Batch Watermark ندارد.
- تمام رخدادهای معتبر یکتا، از جمله Late Eventها، در KPI لحاظ می‌شوند.
- Batch همان Window یک‌دقیقه‌ای و همان هشت ستون بخش 6 را تولید می‌کند.
- برای Dataset آفلاین، Batch لازم نیست هر دقیقه اجرا شود؛ پس از آماده شدن Snapshot می‌تواند کل Dataset را یک‌بار پردازش کند.
- Batch مالک منطق داده `kpi_cell_minute_batch` است؛ دسترسی و روش Load را با Person 3 هماهنگ می‌کند.
- Batch نباید مستقیماً در جدول Stream، Final، Alert یا کنترل Live Alert بنویسد.

Baseline داده برای کنترل خروجی:

| Metric                    |    Dev |  Standard |
|---------------------------|-------:|----------:|
| Raw CDR                   | 10,000 | 1,000,000 |
| Cell                      |     20 |       200 |
| Region                    |      4 |         4 |
| Expected Cell-Minute Rows |    400 |    20,000 |
| Completed                 |  9,474 |   954,615 |
| Dropped                   |    247 |    20,053 |
| Failed                    |    279 |    25,332 |
| Established               |  9,721 |   974,668 |
| Total Attempts            | 10,000 | 1,000,000 |

این Baselineها برای Datasetهای اصلی هستند؛ تست‌های تزریقی باید Snapshot جدا داشته باشند و اعداد مرجع اصلی را تغییر ندهند.

## 9. Reconciliation — همکاری Person 2، Person 3 و Person 4

### 9.1 زمان شروع Reconciliation

برای Dataset آفلاین، Reconciliation کامل پس از آماده بودن هر دو طرف اجرا می‌شود:

1.  Person 1 پایان ارسال را همراه Target Offset هر Partition اعلام کند.
2.  Person 2 پردازش Spark تا Target Offsetها، Commit موفق و وضعیت Sink را تأیید کند.
3.  Person 2 Watermark و Tail منتشرنشده را گزارش کند.
4.  Person 4 Batch را از Raw Snapshot متناظر محاسبه کند.
5.  Person 3 داده Stream و Batch را از ClickHouse در دسترس مقایسه قرار دهد.
6.  Person 4 گزارش Reconciliation را تولید/تأیید کند.
7.  در صورت نیاز Backfill و Final Publication انجام شود.

برای سیستم دائمی، Reconciliation دوره‌ای با Lookback Window می‌تواند توسعه بعدی باشد؛ برای Dataset آفلاین فعلی، اجرای کامل پس از تکمیل Run مبناست.

### 9.2 شرط قابل‌مقایسه بودن دو مسیر

قبل از مقایسه باید این موارد یکسان باشند:

- Dataset ID؛
- Raw Snapshot/Manifest؛
- Inventory Version/Hash؛
- Scope زمانی UTC؛
- Schema Version؛
- تعریف Validation و Dedup؛
- تعریف Window و KPI.

اگر یکی از این موارد متفاوت باشد، نتیجه باید `NOT_COMPARABLE` باشد، نه `MATCH` یا `MISMATCH`.

### 9.3 سطح و فیلدهای مقایسه

کلید:

``` text
(dataset_id, cell_id, window_start)
```

برای هر کلید بررسی شود:

- وجود سطر در Stream و Batch؛
- `region_id`؛
- `completed_cnt`؛
- `dropped_cnt`؛
- `failed_cnt`؛
- `established_cnt`؛
- `total_attempts`؛
- Rateهای مشتق‌شده پس از تأیید Countها.

Countها باید دقیقاً برابر باشند. Rateها از Countهای یکسان محاسبه می‌شوند؛ در صورت مقایسه اعشاری باید Precision/Tolerance مشترک تعریف شود.

### 9.4 وضعیت‌های Reconciliation

| Status           | معنی                                                                               |
|------------------|------------------------------------------------------------------------------------|
| `MATCH`          | کلید و داده دو مسیر برابر است                                                      |
| `MISMATCH`       | کلید در هر دو وجود دارد ولی داده متفاوت است                                        |
| `MISSING_STREAM` | در Batch وجود دارد، در Stream وجود ندارد و Window در محدوده بسته‌شده/قابل‌مقایسه است |
| `MISSING_BATCH`  | در Stream وجود دارد، در Batch وجود ندارد                                           |
| `PENDING_TAIL`   | Window هنوز طبق Watermark در Append منتشر نشده است                                 |
| `NOT_COMPARABLE` | Snapshot، Scope، Inventory یا Coverage دو طرف قابل تطبیق نیست                      |

علت اختلاف جدا از Status ثبت شود:

``` text
LATE_EVENT
OPEN_AT_END
OFFSET_NOT_CAUGHT_UP
SCOPE_MISMATCH
INVENTORY_MISMATCH
INVALID_OR_CONFLICTING_INPUT
UNEXPLAINED
```

غیبت یک سطر در Stream به‌تنهایی اثبات Data Loss نیست. ابتدا باید Offset Coverage و Watermark بررسی شود.

### 9.5 گزارش قبل از اصلاح

قبل از هر Backfill باید Snapshot اولیه Stream و گزارش اختلاف حفظ شود.

گزارش حداقل شامل:

``` text
dataset_id
raw_snapshot_id
inventory_hash
stream_run_id
batch_run_id
scope_start_utc
scope_end_utc
watermark
target_offsets
processed_offsets
cell_id
window_start
stream_values
batch_values
reconciliation_status
reason
detected_at
```

صفر شدن اختلاف پس از Backfill به‌تنهایی اثبات نمی‌کند Streaming از ابتدا صحیح بوده است؛ اختلاف اولیه و علت آن باید قابل مشاهده باقی بماند.

## 10. Backfill و ساخت Final

### 10.1 سیاست Backfill

**\[RECOMMENDATION\] برای نسخه فعلی پروژه، Full Snapshot Rebuild انتخاب شود.**

1.  Raw Snapshot و Inventory ثابت مشخص شوند.
2.  Batch کل Dataset را با همان Validation/Dedup محاسبه کند.
3.  KPI کامل Batch برای تمام Windowهای دارای رخداد معتبر ساخته شود.
4.  خروجی کامل در Stage مقصد بارگذاری و Validate شود.
5.  Person 3 Final را از روی Snapshot معتبر Batch بازسازی و منتشر کند.
6.  Alertهای Final دوباره محاسبه شوند.
7.  Final دوباره با Batch مقایسه شود.

Backfill باید مقدار کامل هر Window را جایگزین کند؛ Delta یا Increment نیست.

``` text
Old total_attempts = 25
Recomputed total_attempts = 26
Final total_attempts = 26
```

نباید مقدار 26 به 25 اضافه شود.

### 10.2 چرا Full Snapshot برای MVP بهتر است؟

- حجم پروژه محدود و Datasetها مشخص هستند.
- پنجره‌های Stream-only نیز از Final حذف می‌شوند.
- نگهداری و اثبات Idempotency ساده‌تر است.
- مرجع Final به‌سادگی با Batch کامل مقایسه می‌شود.

Backfill هدفمند بر اساس Cell/Window می‌تواند بعداً اضافه شود؛ در آن حالت باید اثر Windowهای مجاور، حفظ داده خارج محدوده و تغییر زنجیره Alert از قبل تعریف شود.

### 10.3 مالکیت

- Person 4: انتخاب Scope، محاسبه مجدد Batch، تولید خروجی کامل، Validation و تأیید نتیجه.
- Person 3: Stage، عملیات DB، Publish/Exchange جدول Final، Viewها و Refresh Alert.
- Person 2: ارائه شواهد Stream اولیه و کمک به تحلیل علت اختلاف.
- جدول Stream برای پنهان کردن اختلاف یا برابر کردن مصنوعی آن با Batch بازنویسی نمی‌شود.

## 11. قرارداد ClickHouse و Grafana — Person 3

### 11.1 Database و جدول‌ها

Databaseهای مستقل:

``` text
telecom_dev
telecom_standard
telecom_fixture
```

ساختار جدول‌های موجود در `01_init.sql`:

| Table                    | Engine فعلی                      | کاربرد                 |
|--------------------------|----------------------------------|------------------------|
| `dim_cells`              | `ReplacingMergeTree(updated_at)` | Cell Inventory         |
| `kpi_cell_minute_stream` | `ReplacingMergeTree(updated_at)` | خروجی Streaming        |
| `kpi_cell_minute_batch`  | `MergeTree`                      | خروجی مرجع Batch       |
| `kpi_cell_minute_final`  | `ReplacingMergeTree(updated_at)` | خروجی نهایی            |
| `cell_alerts`            | `MergeTree`                      | تاریخچه Alertهای Final |
| `pipeline_metrics`       | `MergeTree`                      | متریک Pipeline         |

Viewهای موجود:

``` text
v_kpi_stream
v_kpi_final
v_reconciliation_diff
v_final_diff
```

### 11.2 قرارداد ReplacingMergeTree و Idempotency

- `ReplacingMergeTree` فقط نسخه‌های دارای کلید `ORDER BY` یکسان را هنگام Merge پس‌زمینه حذف می‌کند؛ این Merge فوری نیست.
- این Engine جای Deduplication در Spark را نمی‌گیرد.
- این Engine قید Unique مانند PostgreSQL ایجاد نمی‌کند.
- برای خواندن نتیجه منطقی از `FINAL` یا روش معادل مبتنی بر آخرین Version استفاده شود.
- هر Write باید Snapshot کامل Window باشد، نه Delta.
- Checkpoint Spark به‌تنهایی Exactly-once در ClickHouse را تضمین نمی‌کند؛ Sink باید در برابر Retry/Replay Idempotent باشد.
- جدول Batch با Engine فعلی `MergeTree` است و Duplicate فیزیکی را حذف نمی‌کند؛ قبل از Publish باید Unique Key کنترل شود.

### 11.3 Stage و Publish

الگوی پیشنهادی:

``` text
Stage → Validate → Atomic Publish / EXCHANGE
```

- **Final Stage:** برای جلوگیری از دیده‌شدن جدول ناقص توسط API/Grafana ضروری است.
- **Batch Stage:** برای حفظ Snapshot قبلی هنگام شکست Load توصیه می‌شود. در نسخه آموزشی می‌توان درباره ضرورت آن تصمیم ساده‌تری گرفت، ولی `TRUNCATE + INSERT` روی جدول مرجع فعال نباید بدون کنترل و امکان Rollback اجرا شود.
- Stage باید Schema برابر جدول مقصد داشته باشد.
- قبل از Publish باید Row Count، Unique Key، Sum Countها، Invariantها، Region و Scope بررسی شوند.
- در صورت استفاده از Stage ثابت، فقط یک Run هم‌زمان مجاز است؛ Lock یا Run Isolation لازم است.
- `EXCHANGE TABLES` باید با Engine دیتابیس و نسخه ClickHouse واقعی سازگار باشد؛ مالک DB آن را تأیید می‌کند.
- Person 4 مستقیماً Final را تغییر نمی‌دهد؛ Person 3 عملیات Publish را انجام می‌دهد.

### 11.4 نرخ‌ها و ستون Source

**Rate Calculation**

**\[RECOMMENDATION\]** ClickHouse مالک محاسبه Rateهای ذخیره‌شده باشد. Spark فقط هشت ستون پایه را ارسال کند. در DDL فعلی Rateها با `DEFAULT` محاسبه می‌شوند؛ تبدیل آن به `MATERIALIZED` تغییر DDL جداگانه است. در هر دو حالت، Spark نباید Rate متفاوتی را به‌عنوان مقدار مرجع ارسال کند.

**Source**

در Final فعلی ستون `source` وجود دارد و مقدار پیش‌فرض آن `streaming` است.

پیشنهاد معنایی:

- `streaming`: مقادیر این Window با خروجی Stream دقیقاً Match بوده‌اند.
- `reconciled`: مقدار نهایی از Batch برای اصلاح یا تکمیل اختلاف/عدم وجود Stream استفاده شده است.

از آنجا که Final در این طراحی از Snapshot Batch بازسازی می‌شود، `source` به معنی فیزیکی منبع سطر نیست؛ به معنی وضعیت تطبیق آن Window است.

**\[RECOMMENDATION\]** برای جلوگیری از مقدار اشتباه، `source` در Publish صریحاً تعیین شود و به Default فعلی اتکا نشود. تغییر نام به `reconciliation_status` از نظر مفهومی بهتر است، اما برای جلوگیری از تغییر غیرضروری Schema، در نسخه اول می‌توان نام `source` را نگه داشت.

### 11.5 Viewهای Reconciliation

Viewهای فعلی `v_reconciliation_diff` و `v_final_diff` وجود Key و Region و سه Count اصلی (`completed_cnt`, `dropped_cnt`, `failed_cnt`) را بررسی می‌کنند.

**محدودیت:** در تعریف فعلی، `established_cnt` و `total_attempts` و Coverage/Watermark/Tail به‌صورت کامل در Diff لحاظ نشده‌اند. SQL View به‌تنهایی علت اختلاف را نمی‌داند.

**\[RECOMMENDATION\]** Person 3 با تعریف مورد انتظار Person 4، View/Query را تکمیل کند تا:

- Missing/Extra Key و Duplicate Key مشخص باشد؛
- Region و تمام Countهای پایه بررسی شوند؛
- Invariantهای `established_cnt` و `total_attempts` کنترل شوند؛
- Coverage و Pending Tail از اختلاف واقعی جدا شوند؛
- خروجی برای هر Key قابل Audit باشد.

روش `UNION ALL` با شمارش حضور هر سمت یا `FULL OUTER JOIN` با تنظیم صریح Nullها قابل استفاده است؛ انتخاب نهایی باید در ClickHouse تست شود.

### 11.6 Grafana و Serving

- Grafana در زمان اجرای Streaming باید داده Stream را نمایش دهد؛ نباید تا پایان Reconciliation خالی بماند.
- پس از Reconciliation، پنل‌های Final باید از `kpi_cell_minute_final` بخوانند.
- Live و Final باید از نظر معنای داده از هم قابل تشخیص باشند.
- API/داشبورد اصلی Final را به‌عنوان نتیجه نهایی مصرف می‌کند؛ Stage نباید به مصرف‌کننده‌ها نمایش داده شود.
- Timezone داشبورد UTC باشد.
- پنل‌های اصلی حداقل تعداد تماس، Drop Rate و Alertها را نمایش دهند.

## 12. قرارداد Alert

### 12.1 الزام پروژه

- Drop Rate **بیشتر از 20%** باشد.
- شرط در حداقل دو Window یک‌دقیقه‌ای متوالی برقرار باشد.
- در هر Window حداقل 15 تماس وجود داشته باشد.
- دو اختلال تزریق‌شده Dataset شناسایی شوند.

### 12.2 تعریف دقیق شرط حداقل 15 تماس

در اسناد اولیه، عبارت «حداقل 15 تماس» مشخص نمی‌کند کدام Count مدنظر است.

گزینه‌ها: - `total_attempts`: شامل FAILED نیز می‌شود. - `completed_cnt`: فقط تماس موفق را می‌شمارد. - `established_cnt`: تماس‌های برقرارشده، یعنی COMPLETED + DROPPED.

**\[RECOMMENDATION\] انتخاب:**

``` text
established_cnt >= 15
AND drop_rate > 20%
```

دلیل: مخرج Drop Rate همان `established_cnt` است. استفاده از `total_attempts` ممکن است با افزایش FAILED شرط حداقل تماس را برقرار کند، درحالی‌که تعداد تماس‌های برقرارشده برای ارزیابی Drop Rate کافی نیست. استفاده از `completed_cnt` نیز تماس‌های Dropped را از حجم نمونه حذف می‌کند.

برای جلوگیری از خطای اعشاری:

``` text
dropped_cnt * 5 > established_cnt
```

### 12.3 دو Window متوالی

- دو Window باید دقیقاً یک دقیقه فاصله داشته باشند.
- وجود Gap، Window فاقد حداقل حجم نمونه یا Window زیر آستانه، زنجیره را قطع می‌کند.
- Flag یک Window به‌تنهایی Incident نهایی نیست؛ Incident زمانی است که شرط در دو Window متوالی برقرار شود.

### 12.4 مالکیت محاسبه Alert

در اسناد تیم، Alert Detection در مسئولیت Streaming آمده است؛ در قرارداد ClickHouse نسخه 1.4، محاسبه Flag/Incident در لایه ClickHouse و ارزیابی Notification در Grafana پیشنهاد شده است.

**\[RECOMMENDATION\]** برای جلوگیری از دو تعریف متفاوت:

- Person 2 KPIهای Stream را تولید کند؛ منطق مستقل و متفاوت Alert در Spark نسازد.
- Person 3 یک تعریف SQL مشترک برای تشخیص شرط هر Window و دو Window متوالی بسازد.
- همان منطق روی Stream برای Live Alert و روی Final برای Final Alert اجرا شود.
- Grafana Notification/Presentation را مدیریت کند، نه اینکه فرمول KPI یا شرط حداقل تماس جداگانه‌ای تعریف کند.
- Person 4 بعد از Reconciliation صحت Alertهای Final را با Batch/Final Cross-check کند.
- Alertهای Final بعد از هر Backfill مجدداً محاسبه شوند؛ اصلاح یک Window ممکن است Incident چند Window را تغییر دهد.

این پیشنهاد نیازمند تأیید Person 2 و Person 3 است.

## 13. Run Metadata، Metrics و Orchestration

### 13.1 شناسه‌ها و Metadata

هر Pipeline Run حداقل این اطلاعات را داشته باشد:

``` text
dataset_id
run_id
pipeline_type
raw_snapshot_id / raw_hash
inventory_hash
scope_start_utc
scope_end_utc
schema_version
started_at_utc
finished_at_utc
status
```

برای Streaming علاوه بر آن:

``` text
topic
partition
target_end_offset
processed_end_offset
watermark
checkpoint_location
emitted_windows
rows_dropped_by_watermark
sink_status
```

برای Batch:

``` text
input_rows
valid_unique_rows
duplicate_rows
rejected_rows
conflict_rows
output_rows
output_hash
count_sums
```

برای Reconciliation:

``` text
stream_run_id
batch_run_id
match_count
mismatch_count
missing_stream_count
missing_batch_count
pending_tail_count
not_comparable_count
```

### 13.2 Pipeline Metrics

جدول فعلی `pipeline_metrics` شامل `run_id`, `pipeline_type`, `input_rows`, `valid_rows`, `duplicate_rows`, `rejected_rows`, `duration_sec`, `status`, `kafka_lag`, `recorded_at` است.

- `pipeline_type` حداقل `streaming`, `batch`, `reconciliation` را مشخص کند.
- `kafka_lag` برای Batch و Reconciliation برابر NULL است.
- مقدار اندازه‌گیری‌نشده نباید به‌صورت صفر ثبت شود.
- `status=SUCCESS` فقط موفقیت اجرای فنی است؛ به معنی Match بودن Reconciliation یا Quality PASS نیست.
- جزئیات Conflict و Reason Codeها در Audit/Quality Report نیز قابل دسترسی باشد.

**\[OPEN\]** DDL فعلی چهار Count را `UInt64` غیر Nullable تعریف کرده، درحالی‌که برای مقدار نامعلوم/اجرای ناقص به Nullable نیاز است. Person 3 باید تصمیم بگیرد DDL اصلاح شود یا مقادیر دقیق و نامعلوم در یک Run Audit جدا نگهداری شوند. تبدیل Unknown به صفر مجاز نیست.

### 13.3 Orchestration

**\[RECOMMENDATION\]** مالک Orchestration مسیر Batch/Reconciliation، Person 4 باشد. عملیات DB و Publish در اختیار Person 3 باقی بماند.

``` text
preflight
  → verify_raw_and_inventory
  → wait_for_stream_coverage
  → run_batch
  → load_batch
  → validate_batch
  → reconcile_before
  → build_final_snapshot
  → publish_final
  → refresh_final_alerts
  → reconcile_after
  → report
```

- در صورت اختلاف اولیه مورد انتظار، گزارش ساخته شود و فرآیند اصلاح بتواند ادامه یابد.
- در صورت Snapshot نامعتبر، Coverage ناقص یا شکست Load/Publish، انتشار Final متوقف شود.
- بعد از Publish، `Final ↔ Batch` باید دقیقاً برابر باشد.
- برای نسخه پایه، Bash/CLI و اجرای مستند کافی است؛ Airflow فقط در صورت نیاز واقعی به زمان‌بندی/وابستگی‌های بیشتر اضافه شود.

## 14. Git و تغییر قرارداد

**\[RECOMMENDATION\]** روش مشترک توسعه:

- هر عضو روی Feature Branch مربوط به حوزه خودش کار کند.
- تغییرات از طریق Merge Request به Branch یکپارچه‌سازی `dev` وارد شوند.
- تغییر Schema، نام ستون، KPI، Reason Code، Watermark یا Sink Contract باید Review مالکان مرتبط را داشته باشد.
- تغییر DDL بدون هماهنگی با مصرف‌کنندگان انجام نشود.
- Secret، `.env`، Credential و Raw Dataset حجیم وارد Git نشوند.
- فایل‌های قرارداد و نمونه Schema در Repository به‌عنوان مرجع نسخه‌گذاری شوند.

نام پیشنهادی Branch:

``` text
feature/streaming-<topic>
feature/clickhouse-<topic>
feature/batch-<topic>
feature/integration-<topic>
```

## 15. تعارض‌ها و پیشنهاد تصمیم نهایی

این بخش برای جلسه هماهنگی تیم است. «پیشنهاد تصمیم» نظر فنی این قرارداد است؛ تا وقتی Personهای مالک تأیید نکرده‌اند، تصمیم مصوب تیم محسوب نمی‌شود.

### 15.1 مالکیت Reconciliation و Backfill

**تعارض:** Roadmap نفر چهارم، Batch/Reconciliation/Backfill را متعلق به Person 4 می‌داند؛ راهنمای ClickHouse نیز نمونه `reconcile.sh` و SQL مربوط به Reconciliation را در محدوده Person 3 قرار داده است.

**ریسک:** دو پیاده‌سازی مستقل، اختلاف در تعریف Match/Mismatch، دو بار اصلاح Final و ابهام در زمان Publish.

**پیشنهاد تصمیم:** - Person 4 مالک منطق Reconciliation، معیارها، تحلیل اختلاف، تصمیم Backfill، محاسبه و Orchestration باشد. - Person 3 مالک SQL/View/DDL، Stage، Permission و عملیات Publish/Final باشد. - فقط یک جریان اجرایی مشترک ساخته شود؛ Person 4 آن را Orchestrate کند و عملیات DB توسط Interface مورد تأیید Person 3 انجام شود.

### 15.2 Append در برابر Update

**تعارض:** R&D Spark 3.5.6، `append` را برای زنجیره Deduplication و Window Aggregation پیشنهاد می‌کند؛ نمونه قدیمی ClickHouse/Grafana از `update` استفاده می‌کند.

**ریسک:** انتخاب Update ممکن است با محدودیت Stateful Operators در نسخه Spark انتخابی ناسازگار باشد؛ انتخاب Append نیز باعث می‌شود پنجره‌ها تا عبور Watermark منتشر نشوند.

**پیشنهاد تصمیم:** `append` مبنای طراحی باشد. پنجره‌های Tail با Batch تکمیل شوند. اگر Person 2 Update را لازم می‌داند، باید معماری Queryها و تست Spark 3.5.6 را ارائه کند؛ تغییر ساده تنظیم Output Mode کافی نیست.

### 15.3 مقدار Watermark

**تعارض:** سند معماری می‌گوید مقدار باید از داده و تأخیر واقعی انتخاب شود؛ R&D مقدار 5 دقیقه را با توجه به تأخیرهای 119 و 239 ثانیه پیشنهاد می‌کند.

**ریسک:** Watermark کوچک، رخدادهای عادی را حذف می‌کند؛ Watermark بزرگ، تأخیر انتشار KPI و مصرف State را افزایش می‌دهد.

**پیشنهاد تصمیم:** پنج دقیقه مقدار شروع باشد، اما پس از تست Late Event و بررسی Progress نهایی شود. Watermark تنظیم Streaming است و Batch نباید از آن برای حذف رخداد استفاده کند.

### 15.4 Deduplication و Conflicting Payload

**تعارض:** Deduplication ساده با `event_id`، رخداد تکراری را حذف می‌کند اما لزوماً Payload متفاوت با ID یکسان را تشخیص نمی‌دهد.

**ریسک:** انتخاب First/Last Wins می‌تواند داده اشتباه را وارد KPI کند و اختلاف Batch/Stream را پنهان سازد.

**پیشنهاد تصمیم:** Exact Duplicate و Conflict دو وضعیت جدا باشند. Payload Canonical Hash مبنا باشد. Conflict به Quarantine برود و تا تعیین تکلیف، Quality Gate/Final Publication را متوقف کند. محدودیت State در Streaming صریحاً ثبت شود.

### 15.5 کلید Dedup و کلید KPI

**تعارض:** بعضی اسناد فقط `event_id` یا `(cell_id, window_start)` را بیان می‌کنند؛ Dataset نیز در بعضی طرح‌ها به‌صورت ستون و در SQL فعلی به‌صورت Database جدا مدل شده است.

**پیشنهاد تصمیم:**

``` text
Dedup key = (dataset_id, event_id)
KPI key   = (dataset_id, cell_id, window_start)
```

در ساختار سه Database جدا، `dataset_id` از Database مشخص می‌شود و لازم نیست فعلاً به تمام جدول‌ها اضافه شود.

### 15.6 محاسبه Rate در Spark یا ClickHouse

**تعارض:** هر دو مسیر Spark می‌توانند Rate محاسبه کنند؛ ClickHouse نیز Default Expression دارد.

**ریسک:** تفاوت فرمول، Precision یا رفتار تقسیم بر صفر بین مسیرها.

**پیشنهاد تصمیم:** هر دو مسیر فقط Countهای پایه را به ClickHouse ارسال کنند؛ ClickHouse Rate مرجع را محاسبه کند. Spark برای تست داخلی می‌تواند Rate را محاسبه و با مقدار DB مقایسه کند، اما آن را به‌عنوان مقدار مرجع Insert نکند.

### 15.7 Stage در برابر TRUNCATE + INSERT

**تعارض:** قرارداد Batch نسخه 1.4، Stage از پیش ساخته را فرض کرده؛ Review ClickHouse استفاده از Stage را برای Batch بهبود متوسط و برای Final مهم می‌داند؛ اما DDL فعلی Stage ندارد.

**ریسک:** شکست Insert بعد از TRUNCATE می‌تواند جدول مرجع را خالی/ناقص کند؛ شکست Final نیز می‌تواند داشبورد را با Snapshot ناقص مواجه کند.

**پیشنهاد تصمیم:** - Stage و Publish اتمیک برای Final الزامی باشد. - Stage برای Batch نیز ترجیح داده شود تا Snapshot قبلی حفظ شود. - اگر برای Batch در نسخه آموزشی از روش ساده استفاده شد، فقط در DB/Run ایزوله و با امکان بازسازی انجام شود؛ روی جدول مرجع فعال TRUNCATE بدون کنترل ممنوع. - Person 3 باید Stage را در DDL واقعی اضافه و Engine دیتابیس/پشتیبانی EXCHANGE را تأیید کند.

### 15.8 ستون `source` در Final

**تعارض:** Final از Batch بازسازی می‌شود، اما ستون `source` می‌تواند `streaming` یا `reconciled` باشد و DDL فعلی Default آن را `streaming` می‌گذارد.

**ریسک:** Default ممکن است به اشتباه سطری را Match نشان دهد که در واقع اصلاح شده است.

**پیشنهاد تصمیم:** فعلاً نام ستون برای جلوگیری از تغییر غیرضروری حفظ شود؛ معنی آن «وضعیت تطبیق» باشد، نه منبع فیزیکی داده. مقدار آن در Publish صریح تعیین شود. تغییر نام به `reconciliation_status` به نسخه بعد موکول شود.

### 15.9 مالک Alert Detection و محاسبه شرط

**تعارض:** سند تقسیم وظایف، Alert Detection را در حوزه Streaming قرار می‌دهد؛ طراحی ClickHouse نسخه 1.4 محاسبه Flag/Incident را به SQL/ClickHouse و Notification را به Grafana می‌سپارد.

**ریسک:** دو پیاده‌سازی Alert در Spark و ClickHouse ممکن است خروجی متفاوت بدهند؛ بعد از Backfill نیز Alert قدیمی باقی بماند.

**پیشنهاد تصمیم:** Person 2 فقط KPI Stream و شواهد لازم را تولید کند؛ Person 3 منطق مشترک Alert را در ClickHouse برای Stream و Final پیاده کند و Grafana Notification را مدیریت کند. Person 4 صحت Alert Final پس از Backfill را بررسی کند. اگر تیم محاسبه Alert در Spark را ترجیح می‌دهد، باید یک مرجع واحد برای Live و Final و رفتار اصلاح آن تعریف شود.

### 15.10 تعریف حداقل 15 تماس در Alert

**تعارض:** الزام رسمی می‌گوید حداقل 15 تماس در هر Window، اما Count دقیق را مشخص نمی‌کند.

**پیشنهاد تصمیم:**

``` text
established_cnt >= 15
AND dropped_cnt * 5 > established_cnt
```

`established_cnt` شامل COMPLETED و DROPPED است و با مخرج Drop Rate هم‌معناست. `total_attempts` شامل FAILED نیز هست و برای این شرط مناسب نیست؛ `completed_cnt` نیز تماس‌های Dropped را از حجم نمونه حذف می‌کند.

### 15.11 Reconciliation View و پوشش اختلاف‌ها

**تعارض:** Viewهای فعلی وجود Key و Region و سه Count اصلی را مقایسه می‌کنند، اما Coverage، Pending Tail، علت اختلاف و تمام کنترل‌های لازم را پوشش نمی‌دهند.

**پیشنهاد تصمیم:** Person 3 View/SQL را با نیازهای Person 4 تکمیل کند. Presence هر سمت، Duplicate Key، Region، Countها، Invariantها و وضعیت Coverage باید قابل گزارش باشد. تشخیص علت `LATE_EVENT` یا `OPEN_AT_END` فقط با SQL مقایسه Countها ممکن نیست؛ Metadata مربوط به Person 2 نیز لازم است.

### 15.12 پایان Kafka و شرط شروع Reconciliation

**تعارض:** بعضی توضیحات از Consumer Lag صفر به‌عنوان شرط پایان استفاده می‌کنند؛ R&D Spark توضیح می‌دهد Offsetهای Kafka Source در Checkpoint خود Spark ثبت می‌شوند.

**پیشنهاد تصمیم:** Target End Offset هر Partition از Person 1 دریافت و با Processed/Committed Offset Spark از Person 2 مقایسه شود. وضعیت Sink و Watermark نیز بررسی شود. Consumer Group Lag فقط Metric کمکی باشد، نه تنها شرط شروع Reconciliation.

### 15.13 Window خالی و Missing واقعی

**تعارض:** اگر برای Cell/Minute هیچ رخداد معتبری وجود نداشته باشد، آیا باید سطر با Count صفر ساخته شود یا اصلاً سطری وجود نداشته باشد؟

**پیشنهاد تصمیم:** خروجی Sparse باشد؛ برای Window بدون رخداد معتبر سطر مصنوعی ساخته نشود. در Reconciliation، نبود سطر فقط با بررسی Raw Snapshot و Coverage تفسیر شود؛ Missing Stream در Tail نباید به‌عنوان Data Loss گزارش شود.

### 15.14 DDL و مستندات با هم یکسان نیستند

وضعیت واقعی `01_init.sql` فعلی:

| موضوع                                | وضعیت DDL فعلی         | اختلاف با قرارداد/طرح‌های جدید                                |
|--------------------------------------|------------------------|--------------------------------------------------------------|
| `kpi_cell_minute_batch_stage`        | وجود ندارد             | در نسخه 1.4 قرارداد Batch فرض شده بود                        |
| `threshold_breach_flag`              | وجود ندارد             | در طرح Alert نسخه 1.4 پیشنهاد شده                            |
| `v_active_alerts` و `v_alerts_final` | وجود ندارند            | در طرح Alert نسخه 1.4 مطرح شده‌اند                            |
| `live_alert_control`                 | وجود ندارد             | در طرح Alert نسخه 1.4 مطرح شده است                           |
| Rate Columns                         | `DEFAULT`              | در قرارداد قبلی `MATERIALIZED` پیشنهاد شده                   |
| `source` در Final                    | `DEFAULT 'streaming'`  | مقدار باید بر اساس نتیجه Reconciliation صریح باشد            |
| `pipeline_metrics` counts            | `UInt64` غیر Nullable  | برای داده اندازه‌گیری‌نشده به Nullable یا Audit جدا نیاز است   |
| Reconciliation Views                 | Region و سه Count اصلی | Coverage، Tail و کنترل کامل همه ستون‌ها/Invariantها را ندارند |

**پیشنهاد تصمیم:** Person 3 مالک تطبیق DDL و Viewها با قرارداد نهایی باشد. فایل `01_init.sql` فعلی روی Volume موجود به‌تنهایی Migration انجام نمی‌دهد؛ تغییر Schema باید با Migration/اجرای کنترل‌شده یا محیط Fresh انجام شود.

## 16. موارد لازم برای تأیید نهایی تیم

| موضوع                                             | تأییدکننده اصلی                | وضعیت    |
|---------------------------------------------------|--------------------------------|----------|
| Schema، Validation، Reason Code و Conflict Policy | Person 2 + Person 4            | \[OPEN\] |
| Output Mode و Watermark                           | Person 2                       | \[OPEN\] |
| Offset/Coverage Contract                          | Person 1 + Person 2            | \[OPEN\] |
| هشت ستون KPI و تعریف Countها                      | Person 2 + Person 4 + Person 3 | \[OPEN\] |
| Stage، DDL، Writer Permission و Publish           | Person 3                       | \[OPEN\] |
| مالکیت Reconciliation و مرز عملیات DB             | Person 3 + Person 4            | \[OPEN\] |
| Alert Threshold و محل محاسبه Alert                | Person 2 + Person 3 + Person 4 | \[OPEN\] |
| Metrics Schema و مقادیر Nullable                  | Person 3 + Person 2 + Person 4 | \[OPEN\] |
| Git/PR و محل نگهداری قرارداد                      | همه اعضا                       | \[OPEN\] |

پس از تأیید این موارد، نسخه 2.0 باید به‌عنوان قرارداد مشترک Freeze شود. تغییر بعدی باید با Version جدید، دلیل تغییر و اثر آن بر Producer، Streaming، Batch و ClickHouse ثبت شود.

------------------------------------------------------------------------

## منابع داخلی مبنا

- `CDR_Five_Person_Execution_Plan.md` — معماری کلان، KPI، نقش اعضا، قراردادهای مشترک و جریان Reconciliation/Backfill.
- `CDR_Person4_Batch_Execution_Roadmap_FA.md` — مرز Batch، Reconciliation، Backfill و تقسیم مسئولیت با ClickHouse.
- `02_Batch_Data_Contract.md` — قرارداد هشت ستون KPI، Raw مستقل، انتشار، Metrics و پیشنهادهای نسخه‌های قبلی.
- `kafka-spark-streaming-rnd-fa.md` — Spark 3.5.6، Stateful Processing، Offset/Checkpoint، Watermark و Append.
- `clickhouse_grafana_cdr_v2.md` — مدل جداول، ReplacingMergeTree، Sink، Reconciliation، Alert و Grafana.
- `01_init.sql` — DDL فعلی سه Database و جداول/Viewهای ClickHouse.
- `init_sql_clickhouse_v2.md` — تشریح جداول، Engineها و Viewهای ClickHouse.
- `CDR_ClickHouse_Review_Recommendations_FA.md` — Review مربوط به Idempotency، Stage، Rate، Source و Alert.

**یادداشت وضعیت:** این سند قرارداد پیشنهادی تیمی است. موارد \[RECOMMENDATION\] و \[OPEN\] تا زمان تأیید مالکان مربوطه، تصمیم قطعی تیم محسوب نمی‌شوند. وجود یک جدول/ستون/فرآیند در این سند به معنی پیاده‌سازی یا تست موفق آن نیست.
