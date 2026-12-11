# قرارداد تحویل تیم — CDR Phase 02: Validation & Deduplication

> این سند وضعیت تاریخی فاز دو است. قواعد جاری dedup، زمان و خروجی ۹ستونی در [قرارداد پیاده‌سازی ۱.۷](batch-contract-1.7.md) آمده است؛ شواهد قدیمی تأیید نسخه جدید نیستند.

نسخه سند: `1.0`  
نسخه JSON Quality Report: `1.3`  
پروژه: `/home/amirsut/projects/cdr-project` در WSL Ubuntu-F  
وضعیت پذیرش: **PASS — تکمیل محدوده فاز دو روی Dev/fixture در 2026-12-09**.

## ۱. محدوده و مسئولیت‌ها

فاز دو شامل خواندن Raw CDR و Inventory، نرمال‌سازی زمان، اعتبارسنجی، کنترل مرجع، Deduplication، تشخیص Conflict، ساخت و ذخیره Quarantine، آمار کیفیت، گزارش موفقیت/شکست و اجرای مستقل Batch است.

خروجی‌های پایدار این فاز **Quarantine Parquet، گزارش JSON و اطلاعات run/attempt** هستند. داده پذیرفته‌شده از API به‌صورت DataFrame در دسترس است؛ فایل Silver برای آن ساخته نمی‌شود. `run.output_artifact` در گزارش اجرای کامل، مسیر **CDR Quarantine** است، نه فایل داده پاک یا Gold.

Enrichment، Silver، Gold/KPI تحلیلی، HDFS/Benchmark و انتشار در ClickHouse خارج از محدوده‌اند. طبق تصمیم اعلام‌شده کاربر، Reconciliation و Backfill و انتشار ClickHouse بر عهده نفر ClickHouse است. Parquet مربوط به Quarantine جزو همین فاز است. این سند تضمین کارایی Standard/Production یا ذخیره‌سازی توزیع‌شده نمی‌دهد.

## ۲. محیط اجرا

- محیط تأییدشده: Linux/WSL، Python `3.12.3`، PySpark `3.5.6`، Java `17`.
- وابستگی‌ها در `requirements.txt`: `pyspark==3.5.6` و `pytest==8.3.5`.
- نشست Spark باید UTC باشد. CLI آن را تنظیم می‌کند؛ API نشست را از فراخواننده می‌گیرد.
- قفل run از POSIX `flock` استفاده می‌کند و قرارداد ذخیره‌سازی برای فایل‌سیستم محلی است.
- CLI نشست Spark را می‌سازد و می‌بندد. فراخواننده Python API مسئول عمر نشست خود است.

راه‌اندازی در ریشه پروژه، در صورت نبود محیط مجازی:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## ۳. ورودی و هویت snapshot

CLI یک پوشه دارای `MANIFEST.json` با `project="telecom"` و نگاشت غیرخالی `sha256` می‌گیرد. همه فایل‌های ثبت‌شده، حتی فایل‌های اختیاری، پیش از شروع Spark بررسی می‌شوند. نام فایل باید فقط basename باشد؛ مسیر خارج از پوشه و symlink منتهی به بیرون پذیرفته نمی‌شود.

برای هر فایل، SHA-256 روی بایت‌های واقعی فایل محاسبه می‌شود؛ برای `.gz` روی بایت‌های فشرده، نه متن بازشده. CLI داده خام یا Manifest را بازنویسی نمی‌کند. ورودی باید در طول اجرای Spark **تغییرناپذیر** بماند؛ CLI snapshot فایل‌سیستمی ایجاد نمی‌کند.

| فیلد گزارش | تعریف در CLI |
|---|---|
| `run.raw_snapshot.snapshot_id` | `manifest-sha256:<SHA256 بایت‌های MANIFEST.json>` |
| `run.raw_snapshot.sha256` | SHA-256 فایل CDR انتخاب‌شده، شامل فشرده‌سازی در صورت وجود |
| `run.inventory_snapshot.sha256` | SHA-256 فایل Inventory انتخاب‌شده |

در API مستقیم `run_batch`، شناسه و hashها را فراخواننده می‌دهد؛ API قالب آن‌ها را اعتبارسنجی می‌کند اما بایت فایل را hash نمی‌کند. برای بررسی خودکار صحت snapshot از CLI استفاده شود. Manifest مرجع مورد اعتماد محلی است، نه امضای دیجیتال یا اثبات اصالت ناشر.

## ۴. قرارداد schema و زمان

### CDR

ورودی JSONL یا JSONL فشرده با gzip است. فیلدهای ضروری:

| فیلد | نوع و قاعده |
|---|---|
| `event_id` | رشته غیرخالی؛ کلید Deduplication |
| `subscriber_id` | رشته غیرخالی |
| `cell_id` | رشته غیرخالی؛ باید در Inventory معتبر وجود داشته باشد |
| `start_ts`, `end_ts` | رشته زمان UTC |
| `outcome` | یکی از `COMPLETED`, `DROPPED`, `FAILED` |
| `schema_version` | عدد صحیح `1`؛ boolean به‌عنوان integer پذیرفته نمی‌شود |

زمان CDR باید قالب `YYYY-MM-DDTHH:MM:SS[.fraction]Z` یا offset برابر `+00:00` داشته باشد؛ کسر ثانیه حداکثر شش رقم است. زمان نامعتبر به NULL نرمال و سپس رد می‌شود. شرط ترتیب زمان `start_ts <= end_ts` است.

محدوده پردازش بر اساس **`end_ts`** و نیمه‌باز است:

```text
scope_start_utc <= end_ts < scope_end_utc
```

شروع تماس می‌تواند پیش از ابتدای scope باشد. Batch مستقل از watermark است و ترتیب ورود فایل به معنی ترتیب event-time نیست.

`_raw_json` متن اصلی هر خط بدون newline را حفظ می‌کند و `_source_file` مبدأ Spark را نگه می‌دارد. فیلدهای اضافی JSON در schema پردازش نادیده گرفته می‌شوند، اما در متن خام باقی می‌مانند. IDs و payload برای Deduplication به‌صورت خودکار trim یا canonicalize نمی‌شوند.

### Inventory

CSV با ترتیب ستون‌های زیر:

```text
cell_id,region_id,technology,capacity_mbps,active
```

- همه مقادیر ضروری غیرخالی‌اند.
- `region_id`: یکی از `R1`, `R2`, `R3`, `R4`.
- `technology`: یکی از `4G`, `5G`.
- `capacity_mbps`: عدد متناهی و بزرگ‌تر از صفر؛ NaN و infinity نامعتبرند.
- `active`: رشته دقیق `true` یا `false`. مقدار false به‌تنهایی رکورد را نامعتبر نمی‌کند و مرجع را حذف نمی‌کند.
- همه رکوردهای دارای `cell_id` تکراری نامعتبر می‌شوند؛ فقط یک رکورد از گروه نگه داشته نمی‌شود.
- parser فعلی CSV ستون اضافی را ممکن است نادیده بگیرد؛ قرارداد، تشخیص سخت‌گیرانه تعداد ستون اضافه را تضمین نمی‌کند. ستون مفقود/خالی توسط validation بررسی می‌شود.
- `_raw_csv` و اطلاعات مبدأ حفظ می‌شوند.

## ۵. Fail Closed و ترتیب اجرا

```text
Preflight و رزرو attempt
→ خواندن و اعتبارسنجی Inventory
→ ساخت Inventory Quarantine و اندازه‌گیری آمار معتبر
→ کنترل خالی‌نبودن و نبود رکورد نامعتبر
→ ساخت Trusted Inventory Reference از کل Inventory
→ خواندن CDR
→ Timestamp Normalization
→ CDR Validation
→ Reference Validation
→ Deduplication و اندازه‌گیری گروه‌ها
→ ساخت و تأیید تعداد CDR Quarantine
→ ذخیره و تأیید Quarantine
→ جمع‌آوری آمار کامل کیفیت
→ ساخت و ذخیره اتمیک گزارش نهایی
```

Inventory خالی، نامعتبر، دارای کلید تکراری یا شکست مراحل آن، مانع فراخوانی خواننده CDR می‌شود. برای عبور از gate، رکورد نامعتبر از Inventory حذف نمی‌شود. در صورت آماده‌بودن Inventory Quarantine، ذخیره آن در مسیر شکست به‌صورت best effort انجام می‌شود و حتی شکست این ذخیره مانع تلاش برای گزارش شکست نیست.

وجود DataFrame به معنی انجام محاسبات نیست. Orchestrator چهار شاخه دسته‌بندی CDR را با action شمارش می‌کند. خطای lazy Spark در این قسمت با مرحله `CDR_CLASSIFICATION_EVALUATION` ثبت می‌شود؛ مبدأ قدیمی‌تر خطا حدس زده نمی‌شود.

## ۶. قواعد دسته‌بندی و reason codeها

Deduplication فقط روی CDRهای معتبر پس از کنترل مرجع اجرا می‌شود:

| گروه | رفتار |
|---|---|
| Accepted | یک رکورد معتبر برای event_id با payload یکتا |
| Exact duplicate | event_id یکسان و متن خام JSON دقیقاً یکسان؛ نسخه‌های اضافی جدا می‌شوند |
| Conflict | event_id یکسان و چند متن خام متفاوت؛ **همه** رکوردهای آن event_id به Conflict می‌روند |
| Validation rejected / ineligible | رکوردهای نامعتبر حفظ می‌شوند و وارد Deduplication معتبرها نمی‌شوند |

تفاوت فاصله‌ها یا ترتیب کلیدها در متن JSON نیز تفاوت payload است. اگر payloadهای A، A و B زیر یک event_id باشند، هر سه Conflict محسوب می‌شوند. انتخاب نماینده تکراری‌ها بر اساس ترتیب متن خام و مبدأ انجام می‌شود؛ شناسه فیزیکیِ خط مشخصی از نسخه‌های کاملاً یکسان تضمین نمی‌شود.

Reason codeهای CDR:

```text
MALFORMED_JSON
INVALID_FIELD_TYPE
MISSING_FIELD
BAD_TIMESTAMP
INVALID_TIME_ORDER
INVALID_OUTCOME
UNSUPPORTED_SCHEMA
OUT_OF_RANGE
UNKNOWN_CELL
CONFLICTING_EVENT_ID
```

`UNKNOWN_CELL` در مرحله مرجع به رکوردهایی افزوده می‌شود که تا آن مرحله معتبر بوده‌اند. `CONFLICTING_EVENT_ID` دلیل گروه Conflict است.

Reason codeهای Inventory:

```text
INCOMPLETE_ROW
DUPLICATE_CELL_ID
INVALID_CAPACITY
INVALID_REGION
INVALID_TECHNOLOGY
INVALID_ACTIVE
```

روابط حسابداری:

```text
CDR input = accepted_unique + exact_duplicate + validation_rejected + conflict_rows
CDR quarantine = validation_rejected + conflict_rows
Inventory input = valid + rejected
Inventory quarantine = rejected
```

فراوانی reason codeها تعداد رخداد هر دلیل است؛ یک رکورد ممکن است چند دلیل داشته باشد و مجموع فراوانی‌ها لزوماً برابر تعداد رکوردهای ردشده نیست.

## ۷. قرارداد Quarantine و خروجی پایدار

تکراری دقیق وارد Quarantine نمی‌شود. رکوردهای ردشده و Conflict وارد آن می‌شوند.

| ستون | نوع و معنی |
|---|---|
| `dataset`, `run_id` | string؛ شناسه‌های اجرای منطقی |
| `source_type` | string؛ `CDR` یا `CELL_INVENTORY` |
| `source_file` | string؛ مبدأ ثبت‌شده توسط Spark |
| `source_record_id` | string؛ SHA-256 مشتق‌شده از نوع منبع، dataset، مسیر، hash متن خام و شماره occurrence |
| `event_id` | string nullable؛ برای Inventory یا CDR فاقد شناسه ممکن است NULL باشد |
| `raw_payload` | string؛ متن خام رکورد |
| `reason_codes` | array<string> غیرخالی با دلایل غیرتکراری |
| `observed_at` | timestamp UTC؛ زمان ثابت مشاهده برای run؛ حفظ UTC مستقل از timezone میزبان |

`source_record_id` مستقل از `run_id` است؛ شماره occurrence نسخه‌های یکسان در یک فایل را متمایز می‌کند و شماره خط اصلی فایل نیست.

مسیرهای پیش‌فرض:

```text
data/quarantine/inventory/dataset=<dataset>/run_id=<run_id>/
data/quarantine/cdr/dataset=<dataset>/run_id=<run_id>/
```

خروجی غیرخالی بر اساس `source_type` partition می‌شود. خروجی خالی نیز Parquet معتبر با schema دارد. نویسنده ابتدا staging می‌سازد، سپس schema، تعداد و multiset کامل محتوا را از دیسک تأیید و بعد منتشر می‌کند. خروجی نهایی موجود بازنویسی نمی‌شود؛ فقط محتوای دقیقاً یکسان دوباره استفاده می‌شود. نام فایل‌های part، تعداد فایل‌ها و ترتیب رکوردهای Parquet جزو قرارداد نیستند.

Inventory معتبر با صفر Reject در مسیر موفق، الزاماً فایل Quarantine جدا ندارد؛ وضعیت ذخیره آن `NOT_ATTEMPTED` است. CDR Quarantine در اجرای کامل حتی با صفر رکورد ذخیره و تأیید می‌شود.

وضعیت ذخیره:

| وضعیت | تفسیر |
|---|---|
| `NOT_ATTEMPTED` | نویسنده هنوز فراخوانی نشده؛ persisted_rows و output_path برابر NULL |
| `WRITTEN` | ذخیره/خروجی موجود تأیید شده؛ verified=true و persisted_rows عدد معتبر |
| `FAILED` | نوشتن یا تأیید شکست خورده؛ persisted_rows و output_path برابر NULL و جزئیات failure موجود است |

تعداد DataFrame Quarantine با تعداد تأییدشده روی دیسک یک مفهوم نیست. شکست ذخیره، آمار اندازه‌گیری‌شده را صفر نمی‌کند. پس از شکست گزارش نهایی ممکن است Quarantine معتبر روی دیسک باقی بماند؛ وجود فایل به‌تنهایی علامت موفقیت Batch نیست.

## ۸. قرارداد Quality Report نسخه 1.3

بخش‌های اصلی: `report_schema_version`, `run`, `quality_verdict`, `quality_reasons`, `failure`, `cdr`, `inventory`, `accounting`, `pipeline_metrics` و در مسیر کامل `quarantine_storage`.

- `run`: dataset، run_id، attempt_id، execution_status، زمان‌های UTC، مدت، نسخه Spark، scope، هویت snapshotها و output_artifact.
- `cdr`: input_rows، accepted_unique_rows، exact_duplicate_rows، validation_rejected_rows، conflict_rows، conflict_event_ids، quarantine_rows و validation_reason_frequencies.
- `inventory`: input_rows، valid_rows، rejected_rows، quarantine_rows و reason_code_frequencies.
- `quarantine_storage.inventory` و `.cdr`: status، output_path، persisted_rows، verified و failure.
- `failure` در گزارش نهایی اجرای کامل NULL است؛ در گزارش شکست دارای stage، code، message و exception_type است.
- زمان پایان اجرای موفق پس از جمع‌آوری آمار، هنگام آماده‌سازی گزارش ثبت می‌شود؛ زمان نوشتن/flush خود گزارش در duration درج‌شده آن گزارش لحاظ نمی‌شود.

`execution_status` و `quality_verdict` مستقل‌اند:

| حالت | execution_status | quality_verdict |
|---|---|---|
| مراحل کامل، بدون مشکل کیفیت تعریف‌شده | SUCCESS | PASS |
| مراحل کامل با Conflict یا ناسازگاری حسابداری | SUCCESS | FAIL |
| خطای اجرا/ذخیره/گزارش | FAILED | FAIL در Failure Report |

**وجود رکورد Validation Reject به‌تنهایی کیفیت را FAIL نمی‌کند.** قواعد فعلی FAIL شامل Conflict، حسابداری ناسازگار/ناقص و Inventory خالی/نامعتبر است. بنابراین PASS به معنی صفر بودن Rejectها نیست؛ مصرف‌کننده باید تعداد و دلایل را نیز بررسی کند. هیچ آستانه درصد خطای جدیدی به‌طور ضمنی تعریف نشده است.

وضعیت Accounting: `PASS`, `PASS_WITH_CONFLICTS`, `MISMATCH`, `INCOMPLETE`. شمارش‌های قابل انتشار در `pipeline_metrics` فقط وقتی دسته‌بندی کامل، بدون Conflict و دارای تطابق حسابداری باشد عدد می‌شوند؛ در غیر این صورت NULL هستند. این‌ها معیار کیفیت Batch هستند، نه KPIهای Gold. `kafka_lag` برای Batch برابر NULL است.

در Failure Report:

- آمار کامل موجود Inventory حفظ می‌شود؛ نبود آمار با NULL نمایش داده می‌شود، نه صفر یا Inventory خالی.
- آمار CDR محافظه‌کارانه NULL و Accounting برابر INCOMPLETE است.
- `cdr.processing_status` یکی از NOT_STARTED، FAILED یا COMPLETED است. COMPLETED یعنی دسته‌بندی CDR تمام شده؛ الزاماً گزارش‌سازی نهایی یا Accounting گزارش کامل نیست.
- اگر دسته‌بندی تمام شده ولی ذخیره یا گزارش شکست بخورد، اجرای Batch FAILED می‌ماند.
- اگر نوشتن Failure Report هم شکست بخورد، خطای اصلی در استثنای API حفظ می‌شود؛ وجود فایل گزارش تضمین نمی‌شود.

خطاهای تنظیمات، snapshot، رزرو attempt یا شروع Spark پیش از مرز گزارش‌پذیر ممکن است فقط در خروجی CLI/استثنا باشند. خطاهای ساخت Inventory/CDR، محاسبات، نوشتن Quarantine و QUALITY_REPORTING داخل مسیر گزارش شکست‌اند. خود خطای failure-report writer باعث تلاش بازگشتی یا جمع‌آوری دوباره آمار نمی‌شود.

## ۹. run_id، attempt_id و اجرای مجدد

در `run_batch` و CLI، dataset/run_id/attempt_id باید با الگوی زیر سازگار باشند:

```text
^[A-Za-z0-9][A-Za-z0-9._-]*$
```

هر `attempt_id` یک‌بار مصرف است؛ پس از خطا یا قطع پردازش نیز باید تلاش جدید شناسه تازه بگیرد. `run_id` همان داده و scope را نمایندگی می‌کند. Manifest داخلی run موارد زیر را ثابت نگه می‌دارد:

- dataset و run_id؛ scope؛ شناسه و hashهای snapshot؛ مسیرهای canonical ورودی.
- ریشه‌های Inventory/CDR Quarantine؛ نسخه Spark؛ نسخه schema گزارش.
- یک مقدار ثابت `observed_at_utc` برای Quarantine همه تلاش‌ها.

تغییر این هویت نیازمند run_id جدید است. مسیر `report_root` نیز باید در تلاش‌های بعدی ثابت بماند. CLI فایل‌ها را دوباره hash می‌کند؛ API مستقیم بر صحت hashهای اعلام‌شده و تغییرناپذیری ورودی تکیه دارد. Manifest داخلی hash کد اجرایی را ثبت نمی‌کند؛ پس از تغییر منطق پردازش، حتی اگر شماره schema ثابت باشد، مسئول اجرا باید run_id جدید انتخاب کند.

```text
reports/batch/dataset=<dataset>/run_id=<run_id>/
  run.json
  .run.lock
  attempts/attempt_id=<attempt_id>/quality_report.json
```

قفل محلی مانع اجرای هم‌زمان دو تلاش برای یک dataset/run_id در همان report_root می‌شود. فایل قفل عمداً باقی می‌ماند؛ وجود فایل به معنی فعال‌بودن قفل نیست. با پایان/قطع فرایند، OS قفل را آزاد می‌کند. attempt رزروشده دوباره مصرف نمی‌شود؛ تلاش بعدی شناسه جدید می‌گیرد.

گزارش تلاش قبلی حفظ می‌شود. Quarantine قبلی تنها پس از تطابق schema، تعداد و محتوا استفاده مجدد می‌شود. خروجی تولیدشده با APIهای قدیمی بدون `run.json` به‌صورت حدسی پذیرفته نمی‌شود؛ run_id جدید لازم است.

اتمیک‌بودن انتشار یک فایل/دایرکتوری محلی، تراکنش سراسری بین Quarantine و گزارش نیست. خروجی تأییدشده پیش از شکست گزارش نگه داشته می‌شود تا تلاش بعدی استفاده کند. خطاهای معمول staging را پاک می‌کنند؛ قطع سخت فرایند ممکن است staging پنهان باقی بگذارد که خروجی نهایی محسوب نمی‌شود. تضمین اجرای مجدد کامل مربوط به `run_batch`/CLI است، نه توابع جزئی `prepare_batch_inputs`، `classify_batch_cdr` و `quarantine_batch_cdr`.

## ۱۰. فرمان اجرا و Exit Code

از ریشه پروژه با محیط مجازی فعال:

```bash
python -m batch.cli \
  --input-dir data/raw/dev \
  --dataset cdr_dev \
  --run-id dev-my-run-001 \
  --attempt-id attempt-001 \
  --scope-start-utc 2026-01-01T00:00:00Z \
  --scope-end-utc 2026-01-01T00:20:00Z
```

برای تلاش بعدی همین run فقط attempt_id را، مثلاً به `attempt-002`، تغییر بده. برای Fixture از `--cdr-file quality_fixture.jsonl` و dataset/run_id جدا استفاده کن:

```bash
python -m batch.cli \
  --input-dir data/raw/dev --cdr-file quality_fixture.jsonl \
  --dataset cdr_dev_fixture --run-id fixture-my-run-001 --attempt-id attempt-001 \
  --scope-start-utc 2026-01-01T00:00:00Z --scope-end-utc 2026-01-01T00:20:00Z
```

گزینه‌های مسیر: `--report-root`, `--inventory-quarantine-root`, `--cdr-quarantine-root`. سه ریشه باید مستقل باشند و داخل یکدیگر نباشند. پیش‌فرض Spark: `--master local[2]` و `--shuffle-partitions 4`. Inventory پیش‌فرض `cell_inventory.csv` و CDR پیش‌فرض `cdr.jsonl.gz` است.

| Exit code | معنی |
|---|---|
| 0 | execution_status=SUCCESS و quality_verdict=PASS |
| 3 | execution_status=SUCCESS و quality_verdict=FAIL |
| 1 | خطای snapshot، تنظیمات معنایی، run/attempt، Spark یا اجرای Batch |
| 2 | خطای syntax آرگومان‌های CLI |

CLI یک خلاصه JSON شامل مسیر گزارش و Quarantine، آمار، کیفیت و وضعیت استفاده مجدد روی stdout می‌نویسد. پیام‌های Spark ممکن است روی stderr باشند. خطای cleanup نشست، خطای اصلی اجرا را جایگزین نمی‌کند. API به‌جای exit code، `BatchRunResult` یا استثنای مشتق از `BatchInputError` برمی‌گرداند؛ خطاهای preflight مستقیماً بالا می‌آیند.

## ۱۱. معیار پذیرش و مسئولیت مصرف‌کننده

- صرف وجود Parquet کافی نیست؛ گزارش attempt را بخوان و execution_status را بررسی کن.
- برای استفاده از شمارش‌های منتشرشدنی، quality_verdict، Accounting و NULL بودن pipeline_metrics را هم بررسی کن.
- برای تحلیل Rejectها از Quarantine و reason_codes استفاده کن؛ exact duplicate در آن نیست.
- داده ورودی در طول run نباید تغییر کند. مسیر source_file بخشی از هویت record و retry است.
- خروجی schema نسخه ناشناخته را بدون بررسی مصرف نکن.
- انتشار ClickHouse، تبدیل به Silver/Gold و Reconciliation/Backfill وظیفه این runner نیستند.
- نشانه پایان فاز دو: فرمان قابل اجرا، اجرای Fixture و Dev با شواهد، تست‌های regression و failure/retry، و همین قرارداد Markdown.

## ۱۲. شواهد پذیرش نهایی

مبنای پذیرش، اجراهای دارای پسوند `-final` و پوشه `reports/phase2-evidence-final/` است. در بررسی مستقل اجرای اولیه، جابه‌جایی `observed_at` به دلیل حذف timezone از datetime کشف شد. کد با حفظ UTC اصلاح و تست خواندن Parquet در timezoneهای `America/New_York` و `Asia/Tehran` اضافه شد. خروجی‌ها و logهای اجرای اولیه برای سابقه نگه داشته شده‌اند و مبنای تحویل نیستند؛ پس از این اصلاح از run_id جدید استفاده شود.

اجراهای زیر با فرمان واقعی CLI روی snapshot موجود انجام شدند؛ داده خام دوباره تولید یا اصلاح نشد:

| اجرا | ورودی CDR | پذیرفته‌شده | تکراری دقیق | ردشده | Conflict | Quarantine | نتیجه |
|---|---:|---:|---:|---:|---:|---:|---|
| Dev / attempt-001 | 10000 | 10000 | 0 | 0 | 0 | 0 | SUCCESS / PASS |
| Fixture / attempt-001 | 5 | 1 | 1 | 3 | 0 | 3 | SUCCESS / PASS |
| Fixture / attempt-002 | 5 | 1 | 1 | 3 | 0 | 3 | SUCCESS / PASS؛ reuse=true |

Inventory هر سه اجرا شامل ۲۰ رکورد معتبر و صفر Reject است. دلایل سه رکورد Fixture: یک `UNKNOWN_CELL`، یک `INVALID_TIME_ORDER` و یک `UNSUPPORTED_SCHEMA`.

شناسه‌های پذیرش:

```text
dataset=cdr_dev
run_id=phase2-dev-acceptance-20261209-final
attempt_id=attempt-001

dataset=cdr_dev_fixture
run_id=phase2-fixture-acceptance-20261209-final
attempt_id=attempt-001 / attempt-002
```

SHA-256های مرجع:

```text
MANIFEST.json:
3c16d5934621d14397704d76011cf38812999870ef88ca9089da5347faed3a74
cdr.jsonl.gz:
cf028c4161b470942f8aac9c1c6e467ed7ac49f52790188addf39ba581fb9dff
cell_inventory.csv:
6d7c1acddf382f606207920ce26bb12d4ca2994d00901fd2038854851608eeeb
quality_fixture.jsonl:
31ba6f62e7d8ce5a189aca8c1b938c566d0ffdeb76a873e895d82a5b04813d4a
```

شواهد اجرایی در `reports/phase2-evidence-final/` و گزارش‌های ماشین‌خوان در `reports/batch/` هستند:

- `integrity-before.log`, `integrity-after.log`: بررسی hash همه فایل‌های Manifest پیش و پس از اجراها.
- `dev-attempt-001.log`, `fixture-attempt-001.log`, `fixture-attempt-002.log`: خروجی فرمان واقعی.
- `fixture-before-retry.json`: hash و زمان تغییر فایل‌های Quarantine و hash گزارش تلاش اول پیش از retry.
- `tests.log`: نتیجه مجموعه کامل تست‌ها.
- `acceptance.json`: تطبیق گزارش‌ها، خواندن مجدد Parquet، reason codeها، حفظ گزارش اول و تغییرنکردن فایل‌های Quarantine در retry.

مجموعه کامل تست‌ها با فرمان `python -m pytest -q` اجرا شد: **193 passed in 403.86s (0:06:43)**؛ شامل تست‌های واقعی Spark، قطع فرایند و آزادشدن قفل، failure/retry و دو تست timezone. تطبیق مستقل خروجی‌ها با نتیجه **PASS** در `2026-12-09T14:13:33.864674+00:00` پایان یافت: شمارش Parquet، متن خام، شناسه‌ها، reason codeها و زمان دقیق UTC تأیید شدند؛ گزارش تلاش اول و hash، اندازه و زمان تغییر فایل‌های Quarantine در retry بدون تغییر ماندند؛ همه فایل‌های Manifest پس از اجرا دوباره تأیید شدند. جزئیات ماشین‌خوان در `reports/phase2-evidence-final/acceptance.json` ثبت شده است.
