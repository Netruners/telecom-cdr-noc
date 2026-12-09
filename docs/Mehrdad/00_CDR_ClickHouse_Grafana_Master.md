# مرجع جامع پروژه پایش کیفیت شبکه مخابراتی CDR

**نسخه 1.7 — Simplified MVP | پیشنهاد فنی برای تأیید تیم و آزمون عملی | ClickHouse-only | 2026-12-10**

این نسخه بر پایه ۱.۶.۱ است؛ آن نسخه و ZIP آن برای بازگشت دست‌نخورده‌اند. در ۱.۷ هر دو مسیر Spark رخداد معتبر یکتا تحویل می‌دهند و تمام محاسبات KPI، نرخ، Roll-up و هشدار در ClickHouse انجام می‌شود. شمارش‌های Data Quality در Spark و بافر stateful پنجره در Streaming، محاسبه KPI نیستند. فقط سه سند Markdown تغییر کرده‌اند؛ SQL اجرایی، Compose، اسکریپت‌ها و Runbook هنوز ۱.۴ هستند. PostgreSQL، CDC، Debezium و Kafka Connect در معماری هدف وجود ندارند.

قرارداد Streaming با ۱۱ ستون حفظ شده؛ قرارداد نوشتن Batch به ۹ ستون رخداد تغییر کرده است. هشت ستون KPI همچنان schema منطقی مشترک و schema جدول‌های KPI Batch/Final است. سه داشبورد، مالکیت و دسته‌بندی Reconciliation، اعداد مرجع و الزامات رسمی نسخه قبل حفظ می‌شوند. استقلال منابع و پاک‌سازی دو مسیر حفظ شده است، اما دیگر دو موتور مستقل Aggregation نداریم؛ خطای مشترک SQL ممکن است در Reconciliation آشکار نشود. برای کنترل، fixture و اعداد مرجع مستقل قبلی را بررسی می‌کنیم؛ PDF و داده‌ها در این بازنویسی مجدداً تحلیل نشده‌اند و نمونه‌های SQL/Spark تست اجرایی نشده‌اند.


## تغییرات معماری ۱.۷

Spark در هر دو مسیر مالک validation، deduplication، enrichment و تعیین window_start است؛ فقط Streaming مالک Watermark، بافر پنجره و checkpoint است. ClickHouse مالک تمام Aggregationهای KPI، محاسبه نرخ، تطبیق و تشخیص اختلال است. Batch از Raw Archive مستقل، تمام رخدادهای معتبر یکتا را به `cdr_clean_batch_stage` تحویل می‌دهد. مالک DB با SQL آن را به KPI stage تجمیع و Batch معتبر را منتشر می‌کند. `v_kpi_stream` نیز از رخدادهای منتشرشده با FINAL و GROUP BY محاسبه می‌شود. تاریخچه هشدار View روی Final است. هیچ فناوری جدیدی اضافه نمی‌شود؛ یک جدول staging رخداد Batch اضافه شده است. هزینه انتقال Batch و بار DB افزایش می‌یابد؛ برتری عملکرد هنوز اندازه‌گیری نشده است. محل Aggregation با منتور قبل از freeze تأیید شود.

## ۱. دامنه و منابع

هدف رسمی: یک مهندس داده در NOC باید افت کیفیت سلول‌ها و مناطق را تشخیص دهد، سابقه رخداد را نگه دارد و ثابت کند نتیجه Replay و Batch پس از تطبیق درست است. داده کاملاً مصنوعی و آفلاین است؛ ML، اتصال به شبکه واقعی، کشف علت واقعی قطعی از تله‌متری و کلاستر HA خارج از الزام‌اند. صحت مقدم بر سرعت و تعداد نود است. PDF رسمی دو هفته برای ۳ تا ۵ نفر تعیین کرده، PDF برنامه‌ریزی بازه فشرده ۱۰ روزه برای ۵ نفر پیشنهاد داده است.

### ۱.۱. ردگیری همه منابع بسته

| فایل | نقش در این سند |
|---|---|
| `پروژه اول/پروژه اول/داکیومنت پروژه اول .pdf` (۹ صفحه، صفحه پایانی نشان آکادمی) | مرجع اصلی؛ مسیر داده، قوانین، شش آزمون، عملیات و خروجی‌ها |
| `DATA_README.txt` | نسخه بسته v2.0، جداسازی داده، روش تولید و بررسی، بنچمارک |
| `generate.py` | الگوریتم تولید، قالب واقعی، Seed، اختلال و Fixture |
| `verify_integrity.py` | مقایسه SHA-256، نه شمارش مستقل رکورد |
| `dev/MANIFEST.json` و `standard/MANIFEST.json` | seed=42، ابعاد و SHA-256 چهار فایل هر مجموعه |
| `dev/` و `standard/`؛ هرکدام `cdr.jsonl.gz`، `cell_inventory.csv`، `quality_fixture.jsonl`، `telemetry_optional.csv.gz` | شمارش مستقل، کنترل نمونه‌ها، بررسی دیررسی و KPI |
| `00_clickhouse_grafana_cdr (Gemini).md` | ReplacingMergeTree، FINAL، سه دیتابیس، Compose، KPI و داشبورد |
| `00_clickhouse_grafana_cdr_v2 (Claude).md` | اصلاحات v1، شش جدول، چهار ویو، امنیت، Reconciliation، هشدار، provisioning، عملیات |
| `kafka-spark-streaming-rnd-fa(1).md` | گزارش R&D جدید: Kafka KRaft ۶ نودی، Spark 3.5.6، Append، Watermark، checkpoint، Prometheus و امنیت؛ تصمیمات پیشنهادی |
| `01_init.sql` | DDL اولیه بسته؛ نسخه ۱.۴ موجود ۸ جدول و ۱۰ View در هر DB دارد؛ DDL ۱.۷ هنوز تهیه نشده |
| `01_init_sql_clickhouse (Gemini).md` | تشریح اولیه اسکیما؛ برخی موارد قدیمی و ناسازگار با SQL فعلی |
| `01_init_sql_clickhouse_v2 (Claude).md` | تشریح دقیق‌تر اسکیما، ویو اختلاف و راه‌اندازی |
| `03_clickhouse_ram_vps_backup_restore.md` | پین نسخه، RAM، UFW/شبکه، Native و BACKUP/RESTORE |
| `گزارش_جامع_و_نقشه_راه_۱۰_روزه_پروژه_پایش_شبکه_مخابراتی_CDR_1.pdf` (۷ صفحه) | تقسیم کار، چهار Sync Point، تله‌ها، HDFS/K8s/CI و ارتقا |

طبق مستندات بررسی نسخه‌های قبلی، دو PDF از متن استخراج و صفحاتشان به‌صورت تصویری بررسی شده‌اند و تحلیل Python روی داده اصلی انجام شده است. در این بازنویسی PDF و داده خام دوباره تحلیل نشده‌اند و کد SQL/Compose/Spark اجرا نشده است. اعداد مصرف RAM، زمان Backup و سازگاری تگ‌ها از مستندات اولیه ادعا شده‌اند، نه اندازه‌گیری این بررسی.

### ۱.۲. معماری پیشنهادی

```mermaid
flowchart TD
  Raw[Immutable raw archive + manifest] --> P[Python Producer]
  P --> K[Kafka raw topic]
  K --> S[Spark validation dedup watermark window buffer]
  S --> Q[Rejected events log]
  S --> C[(cdr_clean_stream - ReplacingMergeTree)]
  S --> MC[Published batch marker - stream_progress]
  C --> V[FINAL + published gate + GROUP BY]
  MC --> V
  V --> ST[v_kpi_stream]
  Raw --> B[Spark SQL independent validation dedup enrichment]
  B --> BE[(cdr_clean_batch_stage)]
  BE --> BA[ClickHouse GROUP BY countIf]
  BA --> BS[(Batch KPI staging)]
  BS --> BT[(Batch KPI)]
  ST --> D[Diff before]
  BT --> D
  D --> R[Reconciliation]
  BT --> R
  R --> F[(Final KPI)]
  ST --> L[v_active_alerts]
  F --> H[v_alert_history]
  L --> G[Grafana Live Alerting]
  H --> GF[Grafana Final and API]
  F --> GF
  K --> PM[Monitoring]
  S --> PM
  PM --> PQ[Pipeline Quality]
```

یک ClickHouse غیر replicated، سه DB منطقی `telecom_dev`, `telecom_standard`, `telecom_fixture`، topic/checkpoint/run/staging مستقل. Kafka تک‌نود KRaft combined برای MVP؛ HA آزمایش جدا در صورت منابع. HDFS/Parquet آزمایشگاه مستقل. Raw اصلی immutable است و با داده پذیرفته‌شده Stream یکی نیست. dev و standard شناسه‌های رخداد مشترک دارند ولی dataset مستقل‌اند.

## ۲. داده و کنترل کیفیت

### ۲.۱. فایل ورودی واقعی

هر خط `cdr.jsonl.gz` یک تلاش تماس است. داده را خط‌به‌خط با gzip بخوانید؛ JSON Lines است نه JSON array. مثال واقعی از Fixture standard (اولین رخداد، نه اولین خط فایل مرتب‌نشده):

```json
{"event_id":"C000000001","subscriber_id":"S000006556","cell_id":"CELL0001","start_ts":"2025-12-31T23:58:49Z","end_ts":"2026-01-01T00:00:00Z","outcome":"COMPLETED","schema_version":1}
```

| فیلد | نوع Spark | قاعده |
|---|---|---|
| event_id | String | غیرخالی؛ کلید dedup در همان dataset |
| subscriber_id | String | غیرخالی، مصنوعی |
| cell_id | String | باید در inventory همان مجموعه باشد |
| start_ts | Timestamp | parse معتبر UTC، <= end_ts |
| end_ts | Timestamp | زمان رویداد و پنجره UTC |
| outcome | String | COMPLETED / DROPPED / FAILED |
| schema_version | Integer | فقط ۱ (نسخه بسته v2.0 با schema_version=1 تناقض ندارد) |

نوع‌های ورودی را صریح تعریف کنید؛ ابتدا payload خام و خطای parse را حفظ کنید. برای timestamp رشته ISO را به UTC تبدیل کنید. همه FAILEDها در مولد `start_ts=end_ts` دارند. شروع برخی تماس‌ها در ۳۱ دسامبر است؛ فیلتر روی start_ts اشتباه است. برای محیط ثابت این پروژه پیشنهاد می‌شود end_ts خارج از بازه Manifest (روز 2026-01-01 و مدت مشخص مجموعه) quarantine شود؛ برای آزمون کنترل‌شده پیشروی watermark روی Topic/محیط جدا یا سیاست صریح control record استفاده کنید. زمان دیواری امروز مبنای تشخیص دیررسی نیست.

Inventory: `cell_id String, region_id String, technology String, capacity_mbps UInt32, active Bool`. چهار منطقه R1..R4؛ سلول‌ها رشته‌ای و فناوری 4G/5G با ظرفیت ۲۰۰/۵۰۰ هستند. همه سلول‌های تحویلی active=true. وجود سلول شرط اجباری قرارداد پیشنهادی است؛ طبق پیشنهاد ۱.۷، active=false به‌تنهایی موجب رد تماس معتبر نیست؛ تغییر نیازمند توافق تیم است. `LEFT JOIN` با inventory یکتاشده، نه INNER JOIN که UNKNOWN را گم می‌کند. ClickHouse FK را enforce نمی‌کند.

Telemetry اختیاری: CSV دارای `cell_id,event_ts,latency_ms,dl_mbps,utilization_pct,rsrp_dbm` است. PDF نام‌های `pct_utilization,dbm_rsrp` را آورده؛ قرارداد واقعی از header فایل پیروی کند. ۴۰۰/۲۰۰۰۰ ردیف؛ مستقل از CDR، فقط نمودار زمینه‌ای، نه استنباط علت. فعلاً در KPI اجباری دخالت ندهید. اگر بعداً ذخیره می‌شود، جدول جدا با کلید cell/time و انواع عددی (RSRP علامت‌دار) اضافه کنید.

### ۲.۲. تولید و یکپارچگی

```bash
# از پوشه داخلی پروژه اول
python verify_integrity.py dev
python verify_integrity.py standard
python generate.py telecom --rows 1000000 --seed 42 --out generated_standard
```

مولد Python 3.10+ فقط کتابخانه استاندارد؛ مسیر خروجی باید خالی باشد. تولید ۱۰M/۱۰۰M اختیاری است و برای نمره لازم نیست. فایل تحویلی را بازتولید یا تغییر ندهید؛ SHA فایل فشرده به بایت‌های واقعی وابسته است. خروجی بررسی هر هشت فایل PASS بود. شمارش مستقل با خواندن gzip نیز انجام شد؛ اسکریپت verify صرفاً hash چک می‌کند. برای شمارش مستقل `gzip -dc standard/cdr.jsonl.gz | wc -l`.

مولد `cells=max(20,min(2000,20*ceil(n/100000)))` و `minutes=max(20,ceil(n/(cells*50)))` دارد. با seed=42، در ۲ سلول CELL0002 و CELL0004 احتمال DROPPED در چهار دقیقه تزریق‌شده بالا می‌رود. رکوردها در بلوک cells×100 shuffle می‌شوند. داده dev زیرمجموعه standard نیست؛ هر دو از C000000001 شروع می‌شوند.

### ۲.۳. اعداد مرجع محاسبه‌شده از فایل واقعی (UTC)

| شاخص | dev | standard |
|---|---:|---:|
| تعداد تلاش | 10,000 | 1,000,000 |
| event_id یکتا | 10,000 | 1,000,000 |
| سلول / منطقه | 20 / 4 | 200 / 4 |
| بازه end_ts روز 2026-01-01 | 00:00:00–00:19:59 | 00:00:00–01:39:59 |
| پنجره دارای داده | 400 | 20,000 |
| COMPLETED | 9,474 | 954,615 |
| DROPPED | 247 | 20,053 |
| FAILED | 279 | 25,332 |
| برقرار | 9,721 | 974,668 |
| Drop rate کل (%) | 2.540890855 | 2.057418526 |
| Fail rate کل (%) | 2.79 | 2.5332 |
| رد/تکرار در داده اصلی بر اساس قواعد بررسی‌شده | 0 / 0 | 0 / 0 |
| بیشترین max(end_ts seen)-end_ts در ترتیب فایل | 239s | 119s |
| تله‌متری | 400 | 20,000 |

دیررسی فایل، لزوماً دیررسی مشاهده‌شده در مصرف Kafka نیست. اختلاف پارتیشن‌ها و throttling می‌تواند آن را بیشتر کند. این شمارش‌ها قبل از هر تزریق late است.

| dataset | cell | region | اولین تا آخرین window_start (شامل هر دو) | پنجره هشدار |
|---|---|---|---|---:|
| dev | CELL0002 | R2 | 00:05–00:08 | 4 |
| dev | CELL0004 | R4 | 00:15–00:18 | 4 |
| standard | CELL0002 | R2 | 00:25–00:28 | 4 |
| standard | CELL0004 | R4 | 01:15–01:18 | 4 |

در داده اصلی فعلی پنجره واجد آستانه دیگری مشاهده نشد. در داده دیگر هشدار اضافه لزوماً خطا نیست؛ بررسی شود. مجموع ۸ سطر مشمول هشدار، ۲ incident، نه ۸ incident.

### ۲.۴. Fixture و دسته‌بندی خطاها

هر دو Fixture پنج خط دارند؛ محیط تمیز و inventory همان مجموعه. اول C000000001 معتبر، دوم همان رخداد duplicate، BAD1 سلول UNKNOWN، BAD2 شروع 2099 و پایان 2026، BAD3 نسخه 99. نتیجه ۱ accepted unique / ۱ duplicate / ۳ rejected. Fixture را از main topic، checkpoint و KPI جدا کنید. ترتیب کنترل: parse، اعتبار نوع/مقدار و reference، سپس dedup و watermark. تاریخ BAD2 به start_ts مربوط است؛ چون watermark روی end_ts است، خود آن تاریخ به‌تنهایی watermark را جلو نمی‌اندازد؛ اما اعتبارسنجی پیش از state همچنان لازم است. تاریخ end_ts نامعتبر/آینده می‌تواند watermark را خراب کند.

پیشنهاد کد دلیل: `MALFORMED_JSON`, `MISSING_FIELD`, `INVALID_FIELD_TYPE`, `BAD_TIMESTAMP`, `INVALID_TIME_ORDER`, `UNKNOWN_CELL`, `INVALID_OUTCOME`, `UNSUPPORTED_SCHEMA`, `OUT_OF_RANGE`. Duplicate با payload یکسان رد کیفیت نیست. گزارش شمارش بر اساس یک دلیل اصلی یا تعریف صریح چند دلیل؛ شمارش رکورد با تعداد دلایل اشتباه نشود. Quarantine حداقل raw payload، reason، event_id (nullable)، dataset، run_id، observed_at UTC و در Streaming topic/partition/offset داشته باشد. داده خیلی دیررسِ معتبر quarantine نامعتبر نیست؛ late جدا و در raw نگهداری شود.

### قرارداد مشترک کیفیت داده و هویت رخداد — نسخه ۱.۷

**هویت رخداد و کیفیت داده — MVP.** پس از validation و تبدیل نوع‌ها، `event_id` در همان dataset شناسه یکتای رخداد است. داده مصنوعی پروژه بر این فرض استوار است که ارسال مجدد یک شناسه در همان dataset همان تماس را با محتوای ثابت بازمی‌فرستد. زمان‌ها UTC با دقت حداکثر میلی‌ثانیه (دقت بیشتر بدون سیاست مصوب رد شود)، شناسه‌ها بدون تغییر پنهانی case/trim و schema_version عدد صحیح ۱. SHA-256 اجباری برای هر رخداد یا هر Micro-batch نداریم؛ SHA فایل‌های Raw و Inventory طبق Manifest همچنان حفظ می‌شود.

**Batch:** پس از validation، روی کل snapshot و پیش از فیلتر پنجره‌های هدف با `dropDuplicates(["event_id"])` فقط یک رخداد به ازای هر شناسه نگه دارید. **Streaming:** از `dropDuplicatesWithinWatermark(["event_id"])` استفاده کنید؛ دامنه state محدود است و Raw Archive برای Batch مستقل حفظ می‌شود. `ReplacingMergeTree + FINAL` تکرار یکسان Sink را حذف می‌کند؛ retry همان batch باید event_id، batch_id و payload یکسان داشته باشد. هیچ مقایسه جداگانه payload یا state سفارشی برای این کار لازم نیست.

**Reason Code مشترک:** `MALFORMED_JSON`, `MISSING_FIELD` (غایب/null یا شناسه خالی), `INVALID_FIELD_TYPE`, `BAD_TIMESTAMP`, `INVALID_TIME_ORDER`, `UNKNOWN_CELL`, `INVALID_OUTCOME`, `UNSUPPORTED_SCHEMA`, `OUT_OF_RANGE`. هر رکورد ردشده یک بار شمرده شود؛ در صورت چند دلیل، همان ترتیب برای دلیل اصلی پیشنهاد می‌شود. Late معتبر رد کیفیت نیست. `active=false` به‌تنهایی باعث حذف تماس معتبر نمی‌شود؛ UNKNOWN_CELL همچنان رد است.

آزمون کیفیت: Fixture اصلی بدون تغییر است؛ ۵ رکورد شامل ۱ معتبر یکتا، ۱ تکراری و ۳ نامعتبر. JSON با ترتیب کلید متفاوت ولی همان event_id و محتوای یکسان نیز فقط یک رخداد محسوب می‌شود.

## ۳. KPI و هشدار

grain: یک سلول، یک دقیقه بر اساس `end_ts`؛ interval `[window_start, window_start+60s)`. مثال 00:02:59 در 00:02 و 00:03:00 در 00:03. کلید `(cell_id, window_start)` در هر دیتابیس. `region_id` از inventory همان dataset؛ برای داده ثابت denormalization مفید است.

```
C = completed_cnt
D = dropped_cnt
F = failed_cnt
established_cnt = C + D
total_attempts = C + D + F
drop_rate = 100 * D / (C+D)     -- NULL if denominator=0
fail_rate = 100 * F / (C+D+F)   -- NULL if denominator=0
```

COMPLETED فقط موفق کامل است؛ تماس برقرار شامل DROPPED نیز هست. شمارنده‌ها عدد صحیح نامنفی؛ درصد 0..100 نه 0..1. کل/منطقه/بازه بلندتر: ابتدا SUM شمارنده‌ها و سپس تقسیم؛ `AVG(drop_rate)` ممنوع. مثال یک سلول ۱ از ۱ و دیگری ۰ از ۱۰۰؛ نرخ منطقه ۰.۹۹٪ نه ۵۰٪. پنجره بدون رخداد را در fact نسازید، نبود داده به معنی صفر نرخ نیست. اگر نمودار نیاز به grid دارد در خواندن بسازید؛ شمارنده ۰ و نرخ NULL، برای هشدار gap محسوب شود.

هشدار: `established_cnt >= 15 AND 5*dropped_cnt > established_cnt` در حداقل دو دقیقه متوالی برای یک cell؛ آستانه دقیقاً ۲۰٪ هشدار نیست. برای تاریخچه هر پنجره از run دارای طول >=2 نمایش داده شود (از جمله پنجره اول بعد از تأیید دوم). هشدار live پس از انتشار دومین پنجره بسته‌شده قابل تشخیص است و هنوز نسبت به Batch قابل اصلاح است؛ هشدار final از داده تطبیق‌یافته. هر gap یا پنجره غیر واجد شرط run را قطع می‌کند. برای منطقه KPI وزنی و سلول‌های هشداردهنده همان منطقه را نمایش دهید؛ هشدار مستقل منطقه با آستانه یکسان فقط به عنوان معیار اضافی با توافق تیم، چون PDF تعریف grain سلولی دارد.

**اختلاف مهم با گزارش جدید، §۲.۱ بند ۴:** گزارش هم‌تیمی شرط حداقل ۱۵ `COMPLETED` نوشته است. PDF رسمی بخش «قانون هشدار» می‌گوید حداقل ۱۵ تماس برقرار؛ طبق مخرج drop_rate و شمارنده established، یعنی `COMPLETED + DROPPED >= 15`. در بازشماری مستقیم هر دو JSONL، قانون فعلی ۸ پنجره (۲ run) در هر dataset می‌دهد. شرط اشتباه C>=15 در dev فقط ۵ پنجره متوالی واجد هشدار را نگه می‌دارد (CELL0002: 00:05–00:06، CELL0004: 00:15–00:17)؛ در standard هر ۸ پنجره باقی می‌ماند، پس تست صرفاً standard خطا را آشکار نمی‌کند. مثال dev CELL0002 00:07: C=11,D=13,F=1، established=24، drop=54.1667%، هشدار صحیح است. قانون دقیق فوق را در SQL ۱.۷ حفظ کنید؛ مسئول Streaming هشدار مستقل نسازد.

## ۴. تصمیم اسکیما و قرارداد نوشتن

### ۴.۱. اشیای فیزیکی و منطقی هدف

| Object | Engine/type | مسئولیت |
|---|---|---|
| dim_cells | MergeTree | inventory ثابت و یکتا |
| cdr_clean_stream | ReplacingMergeTree | رخدادهای بسته‌شده؛ کلید (run_id,event_id) |
| cdr_clean_batch_stage | MergeTree | رخدادهای معتبر یکتای Batch؛ stage قفل‌شده |
| kpi_cell_minute_batch | MergeTree | مرجع Batch منتشرشده |
| kpi_cell_minute_batch_stage | MergeTree | staging اختصاصی و کنترل‌شده |
| kpi_cell_minute_final | MergeTree | snapshot نهایی با source |
| pipeline_metrics | MergeTree | خلاصه پایانی اجرا |
| stream_progress | MergeTree | marker انتشار batch |
| v_alert_run_state | View | Run جاری و max(published_batch_id) |
| v_kpi_stream | View | رخداد منتشرشده یکتا → KPI |
| v_kpi_final | View | Final snapshot یکتا؛ بدون FINAL |
| v_reconciliation_diff | View | اختلاف کامل Stream/Batch |
| v_final_diff | View | اختلاف Final/Batch |
| v_active_alerts | View | یک تصمیم برای هر cell inventory |
| v_alert_history | View | پنجره‌های مشمول incident نهایی |

هدف ۸ جدول و ۷ View در هر DB (۲۴ جدول و ۲۱ View در سه DB)، بدون staging موقت. `v_kpi_stream_published` قبلی در v_kpi_stream ادغام می‌شود؛ `v_alerts_stream` و `v_alerts_final` مستقل حذف/ادغام می‌شوند. اگر برای reuse لازم شد helper View غیر فیزیکی افزوده شود، تعداد در SQL نهایی اصلاح شود. `cell_alerts` و `threshold_breach_flag` جزء schema هدف نیستند. نرخ‌ها در Batch/Stage/Final همچنان MATERIALIZED، در Stream به‌صورت expression در View. هیچ reader جدید به `kpi_cell_minute_stream` فیزیکی یا `cdr_clean_batch_stage` وابسته نشود. برای API قدیمی compatibility alias فقط با توافق، نه جدول duplicate.

**ساده‌سازی Engine:** `dim_cells` با `MergeTree ORDER BY cell_id`، inventory فقط یک‌بار پیش از اجرا بارگذاری و count/unique کنترل شود. `kpi_cell_minute_final` با `MergeTree ORDER BY (cell_id,window_start)` و full snapshot + stage/EXCHANGE منتشر شود؛ هیچ append مستقیم یا replacement version برای Final نداریم. `v_kpi_final` یک SELECT صریح (۸ ستون، rateها، source و updated_at) بدون FINAL است. `updated_at` فقط زمان درج DB است. پیش از publish یکتایی کلید و exact diff الزامی است؛ MergeTree قید unique ندارد.

### ۴.۲. قرارداد رخدادهای بسته‌شده (Streaming → ClickHouse)

هر سطر یک تلاش تماس معتبر است، نه KPI. `run_id` و `batch_id` برای جداسازی و انتشار کنترل‌شده افزوده شده‌اند؛ قرارداد هشت ستون KPI دیگر قرارداد writer مسیر Streaming نیست، بلکه schema مشترک KPI محاسبه‌شده در ClickHouse است. هیچ نرخ، شمارنده یا Flag هشدار از Streaming ارسال نمی‌شود. نام outcome دقیقاً مطابق فایل واقعی و بدون کوتاه‌سازی است.

| ستون اجباری | Spark | ClickHouse | منشأ و قاعده |
|---|---|---|---|
| run_id | String | String | شناسه اجرای منطقی، ثابت هنگام restart؛ Replay مستقل |
| batch_id | Long | UInt64 | شناسه Micro-batch در checkpoint همان query؛ نامنفی |
| event_id | String | String | شناسه یکتای تلاش در dataset؛ immutable |
| subscriber_id | String | String | شناسه مصنوعی؛ فقط برای trace و validation |
| cell_id | String | String | شناسه inventory ثابت |
| region_id | String | LowCardinality(String) | از inventory یکتا و freeze شده |
| start_ts | Timestamp | DateTime64(3,'UTC') | شروع تماس؛ <= end_ts |
| end_ts | Timestamp | DateTime64(3,'UTC') | زمان رویداد؛ نه زمان ورود |
| window_start | Timestamp | DateTime('UTC') | floor دقیقه end_ts |
| outcome | String | LowCardinality(String) | COMPLETED / DROPPED / FAILED |
| schema_version | Integer | UInt32 | مقدار ۱ |

`window_end = window_start + 60s` در Spark برای finalization استفاده می‌شود و در مقصد از start قابل محاسبه است؛ ارسال نمی‌شود. `inserted_at` را DB تولید می‌کند. ترتیب ستون‌ها صریح؛ همه non-null؛ هیچ تبدیل timezone محلی یا truncate زیرثانیه‌ای بدون سیاست پذیرفته نیست (داده فعلی دقت ثانیه دارد). Raw Archive و offsetهای Run حفظ شوند؛ فقط رکوردهای ردشده و نمونه Trace به payload/offset در evidence نیاز دارند، نه audit جداگانه همه رخدادها. فایل‌ها و log حاوی subscriber_id فقط در محیط مجاز؛ API عمومی و Grafana آن را نمایش ندهند.

### ۴.۳. DDL نمونه رخداد و کنترل (فقط dev؛ پیشنهادی و تست‌نشده)

```sql
CREATE TABLE telecom_dev.cdr_clean_stream
(
    run_id String,
    batch_id UInt64,
    event_id String,
    subscriber_id String,
    cell_id String,
    region_id LowCardinality(String),
    start_ts DateTime64(3,'UTC'),
    end_ts DateTime64(3,'UTC'),
    window_start DateTime('UTC'),
    outcome LowCardinality(String),
    schema_version UInt32,
    inserted_at DateTime64(3,'UTC') DEFAULT now64(3),
    CONSTRAINT nonempty CHECK notEmpty(run_id) AND notEmpty(event_id)
       AND notEmpty(subscriber_id) AND notEmpty(cell_id) AND notEmpty(region_id),
    CONSTRAINT valid_time CHECK start_ts <= end_ts
       AND window_start = toStartOfMinute(end_ts),
    CONSTRAINT valid_outcome CHECK outcome IN ('COMPLETED','DROPPED','FAILED'),
    CONSTRAINT valid_schema CHECK schema_version = 1
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id,event_id);

CREATE TABLE telecom_dev.stream_progress
(
    run_id String,
    published_batch_id UInt64,
    published_at DateTime64(3,'UTC') DEFAULT now64(3),
    CONSTRAINT nonempty_run CHECK notEmpty(run_id)
)
ENGINE = MergeTree ORDER BY (run_id,published_batch_id);

CREATE VIEW telecom_dev.v_alert_run_state AS
SELECT any(p.run_id) AS run_id, max(p.published_batch_id) AS published_batch_id,
       max(p.published_at) AS published_at
FROM telecom_dev.stream_progress AS p
HAVING uniqExact(p.run_id)=1;

```

`ORDER BY (run_id,event_id)` عمداً کلید immutable است؛ اگر فقط `(cell_id,window_start)` باشد تماس‌های متفاوت از بین می‌روند. برای MVP partition زمانی اضافه نکرده‌ایم تا رخداد یکسان در partition متفاوت قرار نگیرد. درج تکراری identical منطقی با FINAL یک‌بار شمرده می‌شود؛ `ReplacingMergeTree` uniqueness constraint نیست. هیچ `OPTIMIZE ... FINAL` دائمی لازم نیست. CHECKها فقط اعتبار درون سطر را می‌سنجند؛ inventory و commit را اثبات نمی‌کنند.

### ۴.۴. Aggregation View (بدون Incremental MV)

```sql
CREATE VIEW telecom_dev.v_kpi_stream AS
SELECT cell_id, window_start, region_id,
       countIf(outcome='COMPLETED') AS completed_cnt,
       countIf(outcome='DROPPED') AS dropped_cnt,
       countIf(outcome='FAILED') AS failed_cnt,
       completed_cnt + dropped_cnt AS established_cnt,
       count() AS total_attempts,
       100.0*dropped_cnt/nullIf(established_cnt,0) AS drop_rate,
       100.0*failed_cnt/nullIf(total_attempts,0) AS fail_rate
FROM
(
    SELECT run_id,batch_id,event_id,cell_id,region_id,window_start,outcome
    FROM telecom_dev.cdr_clean_stream FINAL
) AS e
CROSS JOIN telecom_dev.v_alert_run_state AS r
WHERE e.run_id=r.run_id
  AND e.batch_id <= r.published_batch_id
GROUP BY cell_id,window_start,region_id;
```

این View فقط داده منتشرشده را برمی‌گرداند؛ Run جاری تنها یک شناسه دارد. قبل از Reconciliation writerها را متوقف و snapshot/marker را freeze کنید. برای Live از یک اجرای Query روی KPI منتشرشده استفاده کنید؛ تغییر همزمان marker نباید مبنای ادعای snapshot تراکنشی باشد. SQL نمونه است؛ FINAL، join، retry و concurrency روی ClickHouse واقعی تست شود. grain یک cell/minute و region ثابت است؛ duplicate logical key در KPI به معنی FAIL.

چرا Incremental MV نه؟ فقط روی insert block اجرا می‌شود؛ اگر duplicate در source درج و شمرده شود، merge بعدی source شمارنده مقصد را اصلاح نمی‌کند. Normal View پس از FINAL این ریسک را ندارد. Refreshable MV با recompute کامل یک گزینه آتی بعد از benchmark است. منبع: https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree و https://clickhouse.com/docs/materialized-view/incremental-materialized-view .

### ۴.۴.۱. قرارداد و Aggregation مسیر Batch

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

### ۴.۵. پروتکل ساده Published Batch Metadata

مثال: batch 8 کامل نوشته شده و marker 8 دارد؛ از batch 9 فقط ۳۰ رخداد از ۵۰ رخداد به مقصد رسیده و marker ندارد. View تا batch 8 می‌خواند. بعد از retry موفق batch 9، marker 9 درج و تمام ۵۰ رخداد منطقی قابل خواندن می‌شوند. این رفتار به ثبات payload و عدم اجرای موازی Runها وابسته است.

`stream_progress` جایگزین `live_alert_control` است؛ یک جدول کوچک append-only برای علامت‌گذاری batchهای موفق در ClickHouse، نه Commit داخلی Spark. `pipeline_metrics` همچنان خلاصه پایان Run است. `v_alert_run_state` نام View سابق را برای مصرف‌کنندگان حفظ می‌کند ولی اکنون فقط Run جاری و آخرین batch منتشرشده را نشان می‌دهد.

| فیلد | نوع | معنی |
|---|---|---|
| run_id | String | اجرای منطقی فعال، ثابت در restart |
| published_batch_id | UInt64 | batch_id که همه writeهای synchronous آن موفق شده‌اند |
| published_at | DateTime64(3,'UTC') | زمان ثبت marker در DB؛ پیش‌فرض DB |

در هر DB فقط یک Run Live و یک writer سریالی داریم. DB owner قبل از **Run تازه**، با توقف writer و mute هشدار، evidence قبلی را ثبت و `stream_progress` را خالی می‌کند؛ run_id/checkpoint تازه و داده immutable. برای restart همان Run، جدول و checkpoint را به هیچ وجه reset نکنید. Replay مستقل و ایزوله است. تا اولین marker، View هیچ داده‌ای منتشر نمی‌کند. Writer اجازه TRUNCATE/DELETE ندارد. هیچ marker برای Run دیگر در جدول جاری مجاز نیست. رکوردهای رخداد Runهای قبلی با run_id جدا باقی می‌مانند؛ برای بررسی Run قبلی از evidence و query پارامتری روی Run و آخرین marker ثبت‌شده استفاده شود.

در `foreachBatch`: (۱) خروجی پنجره بسته‌شده با ۱۱ ستون و run_id/batch_id ثابت را به شکل synchronous append کنید؛ write باید تمام DataFrame را مصرف کند. (۲) فقط بعد از برگشت موفق تمام writeها، همان writer یک marker را در `stream_progress` درج کند؛ batch خالی نیز marker دارد. (۳) callback موفق برگردد؛ Exception در هر مرحله propagate شود. هیچ publisher مستقل، manifest/hash مخصوص batch، read-back کامل هر INSERT یا خواندن فایل commit Spark در callback لازم نیست. تنظیم `async_insert=0` برای writer؛ در صورت استفاده از async فقط با wait و تأیید نهایی معتبر. `published_batch_id` به معنی write/publish موفق است، نه commit Spark.

Retry: شکست وسط write → marker جدید نداریم و batch نیمه‌کاره دیده نمی‌شود؛ شکست بعد از write قبل از marker → همان batch دوباره نوشته می‌شود؛ شکست بعد از marker قبل از commit داخلی Spark → ممکن است همان batch دوباره نوشته و marker تکراری شود. `ReplacingMergeTree + FINAL` رخدادهای یکسان را dedup می‌کند و `max(published_batch_id)` marker تکراری را بی‌اثر می‌کند. `max` فقط با یک query ترتیبی، عدم skip batch ناموفق، checkpoint پایدار و همان payload/batch_id در retry معتبر است. کلید `(run_id,event_id)` و immutable بودن batch_id ضروری است؛ اگر یک event_id در batch دیگری ظاهر شود، ممکن است نسخه قبلی زیر FINAL پنهان شود؛ این نقض قرارداد است، Run را ایزوله و در تست dev/late/restart بررسی کنید. read-back کامل هر write لازم نیست. هیچ تضمین exactly-once یا تراکنش مشترک Spark/CH ادعا نمی‌شود.

خواندن Live: فقط `run_id` فعال و `batch_id <= published_batch_id` با FINAL. چون خروجی Spark در Append فقط پنجره بسته‌شده است، marker برای gate کردن write کافی است؛ `max(window_start)` از KPI منتشرشده فقط anchor نمایش/هشدار است، نه Watermark و نه اثبات پوشش همه پنجره‌ها. برای Reconciliation در پایان drain موفق، target/processed offsets، آخرین marker، Watermark **اعمال‌شده** و progress موفق Spark را freeze کنید. cutoff زمانی exclusive را از شواهد بسته‌شدن و emit/انتشار موفق تعیین کنید؛ اگر همه batchهای مربوط به Watermark اعمال‌شده کامل منتشر شده‌اند، cutoff مرز دقیقه پایین Watermark است. اگر انتشار عقب افتاده، فقط مرز تأییدشده را استفاده کنید؛ اگر معلوم نیست، UNKNOWN و عدم PASS پوشش. بیشترین window_start به‌تنهایی cutoff قطعی نیست. طبقه‌بندی قبلی pending watermark / pending publication / missing closed / mismatch حفظ می‌شود. کنترل صحت کامل هنگام تست پذیرش و پایان Run انجام می‌شود، نه بعد از هر INSERT.

## ۵. فرهنگ داده KPI و متریک‌ها

قرارداد هشت ستون خروجی منطقی `v_kpi_stream` و جدول KPI Batch محاسبه‌شده در ClickHouse است؛ هیچ Spark writer آن را نمی‌فرستد. جزئیات دقیق فرهنگ KPI در قرارداد 02 حفظ شده است. شمارنده‌ها در هر دو مسیر با countIf در ClickHouse از ورودی‌های مستقل محاسبه می‌شوند؛ نرخ‌ها درصد و NULL-safe. `updated_at` قبلی Stream به KPI منطقی تعلق ندارد؛ برای سلامت از Progress Log و published_at (زمان انتشار، نه heartbeat مستقل) و برای trace از inserted_at رخداد استفاده شود.

### ۵.۱. فرهنگ داده کامل KPI و مثال از خام تا مقصد — نسخه ۱.۷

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

### ۵.۲. کنترل snapshot KPI (Batch و خروجی منطقی Stream)

برای هر سطر schema، ۸ ستون و نوع، non-null، nonempty IDs، دقیقه UTC aligned، counts نامنفی، `C+D=established`، `C+D+F=attempts`، `attempts>0` و lookup inventory را بررسی کن. برای هر snapshot KPI خروجی کلید تکراری ممنوع؛ در Streaming قرارداد رخداد و نشانگر انتشار قرارداد 01 قبل از JDBC اجرا می‌شود. KPI پس از Aggregation در ClickHouse کنترل می‌شود. اگر مقدار نادرست دیدی fail کن، با cast خاموش، `fillna(0)` یا ساخت region فرضی آن را پنهان نکن. 

نمونه validator اختیاری روی DataFrame KPI خوانده‌شده از ClickHouse (پس از cast کنترل‌شده) برای آزمون هر دو مسیر است؛ نه قبل از ارسال رخداد و نه داخل foreachBatch. کنترل اصلی در DB با SQL قرارداد 02 انجام می‌شود:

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

این تابع صرفاً کنترل محلی grain و schema است؛ عضویت و region را با inventory و scope را با run metadata جدا کنترل کن. برای Streaming از validator رخداد قرارداد 01 استفاده شود؛ هر micro-batch stateful به‌طور کامل consume شود. این تابع KPI نباید روی payload رخداد فراخوانی شود. validator و JDBC این نسخه هنوز در محیط Spark اجرا نشده‌اند.


### فرهنگ داده inventory و Viewهای اختلاف

**dim_cells**: یک سطر منطقی در هر cell_id؛ بارگذاری inventory پیش از Spark؛ MergeTree؛ lookup معمولی بدون FINAL پس از کنترل یکتایی بارگذاری. اطلاعات cell ثابت و hash inventory ثبت شود. 

| ستون | ClickHouse | منشأ و تعریف | مثال / کنترل |
|---|---|---|---|
| `cell_id` | String | inventory CSV، کلید سلول | CELL0001؛ nonempty و unique در snapshot |
| `region_id` | LowCardinality(String) | inventory CSV، منطقه سلول | R1؛ nonempty، یک منطقه برای cell |
| `technology` | LowCardinality(String) | inventory CSV، فناوری | 4G/5G؛ مقادیر baseline؛ نه KPI outcome |
| `capacity_mbps` | UInt32 | inventory CSV، ظرفیت اسمی به Mbps | 200؛ ظرفیت نه نرخ مصرف لحظه‌ای؛ unsigned و schema درست |
| `active` | Bool | inventory CSV، پرچم فعال بودن | true؛ در baseline همه true؛ فیلتر تماس نیست |
| `updated_at` | DateTime64(3,'UTC') | DB default زمان درج inventory | timestamp UTC؛ Spark ارسال نمی‌کند |


`v_kpi_stream` شامل هشت ستون منطقی و دو نرخ است؛ timestamp درج ندارد. `v_kpi_final` علاوه بر آن `source` و `updated_at` را دارد. `v_reconciliation_diff` و `v_final_diff` هر کلید اختلاف را با تعداد ردیف هر طرف (`in_stream` یا `in_final` و `in_batch`) و شمارنده‌های طرف‌ها نشان می‌دهند. غیبت طرف با count=0 مشخص می‌شود، نه مجموع صفر. الگوی UNION ALL و `uniqExact(tuple(region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts))` به همراه شمارش هر طرف، اختلاف exact را پیدا می‌کند. قرارداد ستون‌های View اختلاف موجود حفظ شود. قبل از publish Batch معتبر، diff معیار پذیرش نیست.

### ۵.۳. فرهنگ داده و اندازه‌گیری `pipeline_metrics` — نسخه ۱.۷ (summary بدون تغییر)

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

چهار count در طراحی پایه nullable شده‌اند تا داده اندازه‌گیری‌نشده یا اجرای ناقص با صفر اشتباه نشود. مقدار صفر فقط در صورت مشاهده و اندازه‌گیری واقعی؛ NULL=unknown. هر چهار count دقیق و مربوط به scope یکسان باشند: `input_rows = valid_rows + duplicate_rows + rejected_rows`. برای job reconciliation این چهار count تنها اگر معنای یکسان raw audit دارند ثبت شوند؛ در غیر این صورت NULL. late و watermark در evidence و کنترل انتشار جدا هستند؛ summary پایانی تغییر نکرده است. `valid_rows - late_rows` فقط اگر late تعداد دقیق رخداد یکتای حذف‌شده است معنی دارد؛ در Append هنوز tail منتشرنشده را هم باید در نظر بگیری.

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

### Output Hash اختیاری برای Batch

برای اثبات Replay، اصل کار مقایسه دقیق هشت ستون KPI، یکتایی کلید و جمع شمارنده‌ها در snapshot یکسان است. **Output Hash اختیاری** است و نبود آن مانع publish یا پذیرش نیست. در صورت نیاز می‌توان SHA-256 یک artifact مرتب‌شده بر اساس `(cell_id,window_start)` و با UTC/serialization ثابت را ثبت کرد؛ timestamp درج، rate و source را وارد نکنید. اختلاف hash باید با exact diff بررسی شود، نه اینکه hash جایگزین diff شود. SHA-256 فایل‌های Raw و Inventory مطابق Manifest همچنان الزامی‌اند.

## ۶. سیستم هشدار نسخه ۱.۷

منطق هشدار در View معمولی و مشترک برای Grafana/API؛ قانون یک دقیقه `established_cnt>=15 AND toUInt128(dropped_cnt)*5>toUInt128(established_cnt)`، و حداقل دو دقیقه متوالی. هیچ Flag فیزیکی لازم نیست. دو مسیر Live و Final مستقل. `v_alert_history` یک سطر به ازای هر دقیقه مشمول incident با run_start/run_windows؛ API می‌تواند GROUP BY cell_id,region_id,run_start کند تا یک سطر به ازای incident داشته باشد. تاریخچه نهایی از Final محاسبه می‌شود و پس از تغییر قانون به‌صورت retroactive تغییر می‌کند؛ snapshot و نسخه قانون در evidence حفظ شود اگر audit تاریخی لازم است. Notification history با incident history یکی نیست.

```sql
CREATE VIEW telecom_dev.v_alert_history AS
WITH bad AS
(
 SELECT cell_id,region_id,window_start,drop_rate,established_cnt,
        toInt64(toUnixTimestamp(window_start)) - 60 * toInt64(row_number() OVER
            (PARTITION BY cell_id ORDER BY window_start)) AS island
 FROM telecom_dev.v_kpi_final
 WHERE established_cnt>=15 AND toUInt128(dropped_cnt)*5>toUInt128(established_cnt)
), grouped AS
(
 SELECT cell_id,region_id,window_start,drop_rate,established_cnt,
        min(window_start) OVER (PARTITION BY cell_id,island) AS run_start,
        count() OVER (PARTITION BY cell_id,island) AS run_windows
 FROM bad
)
SELECT cell_id,region_id,window_start,drop_rate,established_cnt,run_start,run_windows
FROM grouped WHERE run_windows>=2;
```

Gap یا دقیقه سالم رشته را قطع می‌کند. Live Alert در MVP ماشین حالت یا حافظه اختصاصی تصمیم قبلی ندارد. برای هر ارزیابی یک snapshot از KPI منتشرشده بگیرید؛ anchor مشترک شبکه = بیشترین `window_start` منتشرشده (نه ساعت واقعی و نه اثبات Watermark). برای هر cell دو دقیقه دقیقاً anchor و anchor-1 minute را بررسی کنید. این anchor سراسری مانع هشدار از پنجره قدیمی یک cell بی‌داده می‌شود. دو پنجره باید یکتا و متعلق به همان Run باشند. اگر هر دو واجد شرط‌اند `network_value=1`، اگر هر دو موجود ولی شرط برقرار نیست `0`، و اگر داده ناکافی است `NULL`/`UNKNOWN`. از `dim_cells` ثابت برای لیست سلول‌ها استفاده کنید. این فقط وضعیت داده منتشرشده است؛ سلامت واقعی Pipeline از Progress و Log جدا مشخص می‌شود.

نمونه SQL پیشنهادی برای View زنده (در محیط واقعی تست شود):

```sql
CREATE VIEW telecom_dev.v_active_alerts AS
SELECT d.cell_id,d.region_id,
       if(ifNull(a.n,0)=2 AND ifNull(a.distinct_minutes,0)=2,
          toNullable(toFloat64(ifNull(a.bad,0)=2)),
          CAST(NULL,'Nullable(Float64)')) AS network_value,
       if(isNull(network_value),'UNKNOWN','KNOWN') AS data_state,
       if(ifNull(a.n,0)=0,NULL,a.latest_minute) AS last_observed_window
FROM telecom_dev.dim_cells AS d
LEFT JOIN
(
    SELECT cell_id, count() AS n, uniqExact(window_start) AS distinct_minutes,
           max(window_start) AS latest_minute,
           countIf(established_cnt>=15 AND
                   toUInt128(dropped_cnt)*5>toUInt128(established_cnt)) AS bad
    FROM
    (
        SELECT *, max(window_start) OVER () AS anchor
        FROM telecom_dev.v_kpi_stream
    )
    WHERE window_start=anchor OR window_start=anchor-INTERVAL 1 MINUTE
    GROUP BY cell_id
) AS a ON d.cell_id=a.cell_id;
```

در این طرح anchor از همان مجموعه KPI با window function محاسبه می‌شود و CTE تکراری ندارد. با این حال خواندن دو جدول marker و event یک snapshot تراکنشی چندجدولی نیست؛ در آزمون درج همزمان، تغییر marker و قطع اتصال بررسی کنید که داده ناقص برای هشدار دیده نشود. اگر آزمون شکست خورد، ابتدا marker را در یک query کوتاه بخوانید و سپس query داده را با run_id/batch cutoff ثابت اجرا کنید (یا تا حل مشکل notification زنده را در demo کنترل‌شده محدود کنید). این یک شرط پذیرش طرح است، نه ادعای اثبات‌شده. Grafana Rule فقط `cell_id,region_id,network_value` را بگیرد؛ label زمان یا run_id اضافه نشود:

```sql
SELECT cell_id,region_id,toFloat64(network_value) AS value
FROM telecom_dev.v_active_alerts;
```

Evaluation هر ۱۰s، threshold >0.5، Pending=0، Error/No Data = Keep last state و یک Contact Point. NULL نباید به صفر تبدیل شود. MissingSeries در Grafana می‌تواند حتی با Keep last state به Resolved منجر شود؛ قبل از فعال‌سازی notification رفتار NULL/missing instance را در plugin تست کنید. اگر تضمین رفتار مطلوب ممکن نبود، پنل UNKNOWN را حفظ و notification را فقط در demo کنترل‌شده و با پوشش کامل فعال کنید؛ در توقف/پایان Run، تغییر Run، gap یا خطای Sink، Rule را mute/pause کنید تا نتیجه اشتباه به‌عنوان recovery گزارش نشود. این نسخه NOC ۲۴ ساعته نیست و تضمین عدم از دست رفتن notification یا recovery خودکار در UNKNOWN ندارد. Ruleهای مستقل stale/missing data و escalation اختیاری‌اند؛ وضعیت اجرا و freshness را از progress/log نشان دهید.

Pending دو دقیقه معادل دو Event-time Window نیست. داده تاریخی Jan 1 2026 است، پس `now()-2m` بر event time اشتباه است. Replay سریع ممکن است incident را بین دو evaluation رد کند؛ demo را pace کنید و همه اختلال‌های نهایی را از `v_alert_history` (دو incident، ۸ دقیقه baseline) به‌طور مستقل بررسی کنید. برای تاریخچه هشدار جدول یا Job جدید لازم نیست.

## ۷. Reconciliation، Backfill و انتشار Final

مسئول پیشنهادی اجرا DB، با هماهنگی Batch (اسکریپت Bash یا Airflow از نظر PDF هر دو مجاز). برای حجم کوچک فعلی بازسازی کامل یک dataset ساده‌تر از اصلاح جزئی است. Backfill محدود در آینده باید همه پنجره‌های خارج scope را بدون تغییر نگه دارد؛ scope به دقیقه کامل aligned باشد و هشدار نزدیک مرز با همسایه‌ها recompute شود. اکنون فقط full dataset publish. ترتیب:

1. قفل run و توقف writerهای متداخل؛ raw snapshot id/sha، offset پایان، stream drain، batch success را ثبت کنید. اطمینان از اینکه هر دو روی یک scope هستند.
2. ابتدا stage رخداد Batch را با count=uniqExact(event_id)=valid_rows، scope و inventory کنترل کنید؛ سپس Aggregation SQL بخش ۴.۴.۱ را اجرا و staging KPI Batch را validate کنید: count برابر تعداد logical windows (برای baseline مقادیر مرجع)، count=uniqExact(tuple(cell_id,window_start))، SUM attempts برابر accepted raw و شمارنده‌های outcome، region درست، timestamp در scope. هیچ duplicate logical، missing key یا out-of-range. تنها count>0 کافی نیست؛ برای آزمایش dataset خالی تصمیم صریح بگیرید. publish Batch بعد از validation.
3. `SELECT * FROM db.v_reconciliation_diff` را با نام run export کنید؛ missing/extra/count mismatch را جدا گزارش دهید. query invariants بخش ۵ و exact equality denominators را نیز اجرا کنید. در baseline انتظار صفر در scope بسته‌شده است؛ tail باز را جدا گزارش کنید. در late انتظار یک اختلاف عمدی در scope بسته‌شده و tail احتمالی است. export خام diff را هم حفظ کنید.
4. `final_new` از Batch ساخته شود و با LEFT JOIN Stream منطقی source تعیین گردد. پنجره stream-only در final نمی‌ماند. بررسی exact diff روی staging و batch قبل از publish؛ count و مجموع‌ها و key uniqueness. الگوریتم تاریخچه را روی final_new پیش از swap نیز با داده مرجع بررسی کنید.
5. تنها Final را با EXCHANGE در maintenance gate منتشر کنید؛ تاریخچه View از همان Final خوانده می‌شود و swap جدا ندارد. Batch و Final دو انتشار مستقل‌اند؛ وضعیت در حال تطبیق را برای reader مشخص کنید. نسخه قبلی Final تا verification برای rollback حفظ شود.
6. `v_final_diff` صفر و invariants صفر، اعتبارسنجی v_alert_history؛ `v_reconciliation_diff` لزوماً صفر نمی‌شود. اختلاف قبل و بعد در evidence جدا بماند. برای اجرای دوباره، تعداد پنجره و جمع‌ها ثابت، نه اینکه timestamp audit حتماً یکسان باشد.

نمونه طبقه‌بندی diff با ویوی فعلی؛ مقدار پارامتر `cutoff` را از شواهد پوشش انتشار پس از drain و Watermark اعمال‌شده (cutoff exclusive، در صورت known) بگیرید؛ این کوئری صرفاً گزارش است و جدول را تغییر نمی‌دهد. اگر cutoff نامعلوم است گزارش PASS ممنوع. موارد closed اختلاف region/counters را هم شامل می‌شوند (ویو فعلی این اختلاف را تشخیص می‌دهد). مقدار `PENDING_WATERMARK` فقط وقتی Batch یک سطر دارد، Stream سطر ندارد و window_end بعد از watermark مؤثر است. اگر window_end در watermark بسته شده ولی بعد از frontier تأییدشده باشد `PENDING_PUBLICATION` است و بعد از drain موفق باید بررسی شود. این دو یکی نیستند. پارامتر watermark از progress و cutoff از مرز زمانی انتشار تأییدشده طبق بخش ۴.۵؛ هر دو باید مربوط به run و snapshot ثابت باشند.

```sql
WITH {cutoff:DateTime('UTC')} AS cutoff_utc,
     {watermark:DateTime('UTC')} AS effective_wm
SELECT multiIf(
    in_stream = 0 AND in_batch = 1 AND window_start + INTERVAL 1 MINUTE > effective_wm,
    'PENDING_WATERMARK',
    in_stream = 0 AND in_batch = 1 AND window_start + INTERVAL 1 MINUTE > cutoff_utc,
    'PENDING_PUBLICATION',
    in_batch = 0, 'EXTRA_STREAM',
    in_stream = 0 AND in_batch = 1, 'MISSING_CLOSED',
    in_batch != 1 OR in_stream != 1, 'INVALID_KEY_COUNT',
    'VALUE_MISMATCH') AS diff_class,
    count() AS windows
FROM telecom_dev.v_reconciliation_diff
GROUP BY diff_class ORDER BY diff_class;
```

نمونه invocation با `clickhouse-client --param_cutoff='2026-01-01 00:15:00' --param_watermark='2026-01-01 00:15:23' --query ...` صرفاً مثال پارامتر است؛ از timestamp واقعی run استفاده کنید. در تست late، `VALUE_MISMATCH` مورد انتظار برای LATE0001 جدا مستند شود. علاوه بر diff، پوشش همه کلیدهای Batch را در محدوده بسته‌شده چک کنید و وجود هر سطر Stream خارج cutoff را نیز با progress بررسی کنید. SQL در محیط CH هنوز اجرا نشده است.

نمونه SQL برای dev، اسکلت اصلاح‌شده (فرض: staging از run قبلی وجود ندارد و Batch از قبل تأیید/منتشر شده، نام ثابت تنها با قفل. اجرای کامل در محیط تست لازم است):

```sql
CREATE TABLE telecom_dev.final_new AS telecom_dev.kpi_cell_minute_final;
INSERT INTO telecom_dev.final_new
(cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts,source)
SELECT b.cell_id,b.window_start,b.region_id,b.completed_cnt,b.dropped_cnt,b.failed_cnt,
       b.established_cnt,b.total_attempts,
       if(ifNull(b.region_id=s.region_id AND b.completed_cnt=s.completed_cnt
                 AND b.dropped_cnt=s.dropped_cnt AND b.failed_cnt=s.failed_cnt
                 AND b.established_cnt=s.established_cnt AND b.total_attempts=s.total_attempts,0),
          'streaming','reconciled')
FROM telecom_dev.kpi_cell_minute_batch AS b
LEFT JOIN telecom_dev.v_kpi_stream AS s
ON b.cell_id=s.cell_id AND b.window_start=s.window_start
SETTINGS join_use_nulls=1;

-- پس از verify دقیق final_new و ثبت evidence:
EXCHANGE TABLES telecom_dev.final_new AND telecom_dev.kpi_cell_minute_final;
SELECT count() FROM telecom_dev.v_final_diff;
-- سپس تاریخچه از View خوانده می‌شود؛ هیچ job انتشار alert جدا نیست.
SELECT count(),uniqExact(tuple(cell_id,run_start)) FROM telecom_dev.v_alert_history;
```


برای diff staging exact از الگوی UNION ALL و count هر طرف و uniqExact tuple(region_id,همه شمارنده‌ها) استفاده کنید؛ sum تنها کافی نیست. قبل/بعد diff و snapshot id و run metadata را نگه دارید. اگر cutoff نامعلوم است PASS ندهید؛ پنجره خارج cutoff با Stream موجود هم خطای انتشار است. قفل run، allowlist DB، `set -euo pipefail` و rollback تست‌شده ضروری‌اند.

## ۸. راه‌اندازی ClickHouse و Grafana، امنیت و منابع

### ۸.۱. ساختار repo

```
.env.example           # فقط placeholder
.gitignore             # .env, data/, backups/, checkpoints/
.gitattributes         # *.sh text eol=lf
compose.yaml
clickhouse/init/01_init.sql
clickhouse/init/02_users.sh
clickhouse/config.d/memory_limits.xml
scripts/{load_cells,check,reconcile,backup_restore}.sh
grafana/provisioning/datasources/clickhouse.yml
grafana/provisioning/dashboards/dashboards.yml
grafana/dashboards/{noc_live,noc_final,pipeline_quality}.json
contracts/{streaming,batch}.md
evidence/{dev,standard,fixture}/
```

این ساختار هدف است؛ SQL و بسته Phase 1 موجود هنوز نسخه ۱.۴ هستند. ابتدا DDL و اسکریپت‌ها با ۱.۷ هماهنگ شوند. DDL init در image official برای initialization اجرا می‌شود؛ روی volume موجود migration لازم است، `IF NOT EXISTS` ساختار موجود را عوض نمی‌کند. رفتار entrypoint نسخه انتخابی را آزمایش کنید. `docker compose down -v` داده‌ها، checkpoint و تنظیمات نام‌گذاری شده را نابود می‌کند؛ فقط محیط تست disposable یا پس از backup و تأیید صریح.

### ۸.۲. Compose پیشنهادی با نسخه‌های قابل تنظیم

نسخه‌های ذکر شده در v1 (`24.8`,`11.3.0`) و v2 (`26.8.55.16`,`13.3.1`,`4.25.0`) صرفاً نقطه بررسی‌اند. قبل از قفل نسخه، `docker pull` و plugin compatibility و JDBC را روی میزبان واقعی آزمایش کنید. Compose زیر template است، متغیر image باید به تگ دقیق تأییدشده (یا digest) تنظیم شود؛ با تگ ناموجود ادعای اجرای آماده نکنید. اگر در stack تیم network از قبل وجود دارد، `external: true` و `name: telecom-net`؛ در حالت compose مشترک network زیر را همان یک بار تعریف کنید.

```yaml
services:
  clickhouse:
    image: ${CLICKHOUSE_IMAGE:?set tested pinned image}
    restart: unless-stopped
    environment:
      CLICKHOUSE_USER: ${CLICKHOUSE_USER:?required}
      CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD:?required}
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: 1
    ports: ['127.0.0.1:8123:8123']
    volumes:
      - clickhouse_data:/var/lib/clickhouse
      - ./clickhouse/init:/docker-entrypoint-initdb.d:ro
    cpus: 2
    mem_limit: 4g
    ulimits:
      nofile: {soft: 262144, hard: 262144}
    healthcheck:
      test: ['CMD-SHELL', 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -q "SELECT 1"']
      interval: 10s
      timeout: 5s
      retries: 10
    networks: [telecom-net]
  grafana:
    image: ${GRAFANA_IMAGE:?set tested pinned image}
    restart: unless-stopped
    environment:
      GF_SECURITY_ADMIN_USER: ${GRAFANA_USER:?required}
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_PASSWORD:?required}
      GF_USERS_ALLOW_SIGN_UP: 'false'
      GF_PLUGINS_PREINSTALL_SYNC: grafana-clickhouse-datasource@${CLICKHOUSE_PLUGIN_VERSION:?required}
      GRAFANA_CH_PASSWORD: ${GRAFANA_CH_PASSWORD:?required}
    ports: ['127.0.0.1:3000:3000']
    volumes:
      - grafana_data:/var/lib/grafana
      - ./grafana/provisioning:/etc/grafana/provisioning:ro
      - ./grafana/dashboards:/var/lib/grafana/dashboards:ro
    depends_on:
      clickhouse: {condition: service_healthy}
    healthcheck:
      test: ['CMD-SHELL', 'wget -q --spider http://127.0.0.1:3000/api/health || exit 1']
      interval: 15s
      timeout: 5s
      retries: 10
    networks: [telecom-net]
volumes:
  clickhouse_data:
  grafana_data:
networks:
  telecom-net: {name: telecom-net}
```

در نسخه‌ای که GF_PLUGINS_PREINSTALL_SYNC ندارد، روش نصب رسمی همان نسخه یا Dockerfile پیش‌ساخته با plugin نسخه‌دار؛ حتماً ابزار wget/healthcheck موجود در image بررسی شود. `.env.example`: CLICKHOUSE_IMAGE, GRAFANA_IMAGE, CLICKHOUSE_PLUGIN_VERSION, CLICKHOUSE_USER=noc_admin, CLICKHOUSE_PASSWORD, GRAFANA_USER, GRAFANA_PASSWORD, GRAFANA_CH_PASSWORD, STREAM_CH_PASSWORD, BATCH_CH_PASSWORD (همه رمزها placeholder). برای `02_users.sh` متغیرهای رمز writer/reader را باید به سرویس ClickHouse یا provisioning امن مستقل بدهید؛ Compose بالا عمداً فقط admin را initialize می‌کند و مرحله ایجاد کاربران جداست؛ پیش از start Grafana datasource، userها ساخته شوند. در Compose واقعی readiness schema/user را در healthcheck یا job init با dependency لحاظ کنید. رمز در SQL با escaping درست یا provisioning امن؛ رمز raw داخل heredoc/لاگ/گیت نریزید. برای MVP دستورات زیر را از session admin با مقادیر واقعی امن اجرا کنید، `PASSWORD_PLACEHOLDER` رمز واقعی نیست.

```sql
CREATE SETTINGS PROFILE IF NOT EXISTS grafana_profile
 SETTINGS readonly=1, max_execution_time CHANGEABLE_IN_READONLY;
CREATE USER IF NOT EXISTS grafana_reader IDENTIFIED BY 'PASSWORD_PLACEHOLDER' SETTINGS PROFILE 'grafana_profile';
CREATE USER IF NOT EXISTS stream_writer IDENTIFIED BY 'PASSWORD_PLACEHOLDER';
CREATE USER IF NOT EXISTS batch_writer IDENTIFIED BY 'PASSWORD_PLACEHOLDER';
GRANT SELECT ON telecom_dev.dim_cells TO stream_writer;
GRANT INSERT, SELECT ON telecom_dev.cdr_clean_stream TO stream_writer;
-- همان writer، ثبت marker فقط پس از write موفق:
GRANT INSERT, SELECT ON telecom_dev.stream_progress TO stream_writer;
ALTER USER stream_writer SETTINGS async_insert=0;
GRANT INSERT ON telecom_dev.pipeline_metrics TO stream_writer;
GRANT SELECT ON telecom_dev.dim_cells TO batch_writer;
GRANT INSERT ON telecom_dev.pipeline_metrics TO batch_writer;
-- stage رخداد جدید ۱.۷؛ تولید KPI stage فقط DB owner
GRANT INSERT ON telecom_dev.cdr_clean_batch_stage TO batch_writer;
ALTER USER batch_writer SETTINGS async_insert=0;
GRANT SELECT ON telecom_dev.dim_cells TO grafana_reader;
GRANT SELECT ON telecom_dev.v_kpi_stream TO grafana_reader;
GRANT SELECT ON telecom_dev.v_kpi_final TO grafana_reader;
GRANT SELECT ON telecom_dev.v_alert_history TO grafana_reader;
GRANT SELECT ON telecom_dev.v_active_alerts TO grafana_reader;
GRANT SELECT ON telecom_dev.v_alert_run_state TO grafana_reader;
GRANT SELECT ON telecom_dev.pipeline_metrics TO grafana_reader;
GRANT SELECT ON telecom_dev.v_reconciliation_diff TO grafana_reader;
GRANT SELECT ON telecom_dev.v_final_diff TO grafana_reader;
```

برای standard و fixture مجوزهای لازم را متناسب با نقش تکرار کنید؛ Grafana اصلی fixture را نمایش ندهد. مجوز خواندن underlying table برای VIEW بسته به SQL SECURITY و نسخه نیاز به آزمون دارد؛ در صورت نیاز view با definer مجاز یا SELECT محدود روی base table بدهید، نه ادمین. API read-only جدا. نام قبلی `spark_writer` اگر هنوز در تیم استفاده می‌شود، موقت و محدود؛ پیش از integration credentials هماهنگ کنید. برای writer با SELECT لازم connector schema introspection را هم smoke-test کنید و فقط مجوز موردنیاز اضافه کنید.

بارگذاری inventory توسط مالک DB و پیش از writer؛ مثال:

```bash
#!/usr/bin/env bash
set -euo pipefail
db=${1:?db}; csv=${2:?csv}
case "$db" in telecom_dev|telecom_standard|telecom_fixture) ;; *) exit 2;; esac
[[ -r "$csv" ]] || exit 2
ch(){ docker compose exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "$1"' _ "$1"; }
# فقط قبل از شروع pipeline یا در maintenance:
ch "TRUNCATE TABLE $db.dim_cells"
ch "INSERT INTO $db.dim_cells (cell_id,region_id,technology,capacity_mbps,active) FORMAT CSVWithNames" < "$csv"
ch "SELECT count(),uniqExact(cell_id) FROM $db.dim_cells"
```

مقادیر انتظار 20/200. برای production staging inventory بهتر است؛ داده ثابت پروژه load یک‌باره کافی. نام دیتابیس را allowlist کنید. تست `SELECT version(),timezone()` و `SHOW CREATE TABLE` پس از init. از میزبان: `curl -fsS http://127.0.0.1:8123/ping`، Grafana `/api/health`، `docker compose ps`، `docker compose logs`.

### ۸.۳. پورت و دسترسی چند ماشین

| مبدأ | مقصد |
|---|---|
| در همان Docker network | `clickhouse:8123` HTTP / `clickhouse:9000` Native در صورت نیاز داخلی |
| host همان ماشین | `127.0.0.1:8123` |
| مرورگر روی host | `http://127.0.0.1:3000` |
| VM/کامپیوتر هم‌تیمی دور | SSH tunnel/VPN شبکه خصوصی با auth، نه نام DNS داخلی Docker |

پورت 9000 را publish نکنید (داخل کانتینر همچنان قابل استفاده)، ممکن است با HDFS تداخل داشته باشد. `localhost` در کانتینر Spark به خودش اشاره می‌کند. اگر همه روی VPS واحد و Compose مشترک کار می‌کنند، network یکسان کافی است؛ اگر روی لپ‌تاپ‌های جدا هستند، تونل SSH فقط برای کلاینتی که روی میزبان تونل اجرا می‌شود (در Docker جدا نیاز به route/host access امن) یا VPN خصوصی. مثال host: `ssh -N -L 18123:127.0.0.1:8123 -L 13000:127.0.0.1:3000 user@vps`؛ host JDBC روی 18123 و مرورگر 13000. رمز، URL و روش دسترسی خصوصی را جدا از repo بدهید. TLS/VPN در چند میزبان توصیه می‌شود. از اینترنت پورت DB عمومی نباشد. UFW `deny 8123/tcp` و `deny 9000/tcp` دفاع تکمیلی است؛ Docker ممکن است قوانین UFW را bypass کند. بررسی `ss -tulpn`, `docker compose port clickhouse 8123`، اتصال از بیرون VPS (باید fail)، اتصال داخلی باید موفق. تنظیم UFW را بدون اطمینان از SSH انجام ندهید.

### ۸.۴. RAM / VPS

تا ۱M رخداد در ClickHouse ذخیره می‌شود و View حدود ۲۰k KPI منطقی تولید می‌کند؛ DB single-node نقطه شروع است. 4GB/2 CPU برای ClickHouse نقطه شروع، در ماشین کم‌رم 2GB پس از اندازه‌گیری. مقدار 0.85 نسبت memory و mark cache 512MB در یادداشت عملیاتی آمده، تضمین OOM نیست. server memory tracker همه overhead و مصرف سیستم را پوشش نمی‌دهد؛ cgroup limit، concurrency، max_memory_usage و cache را با headroom تنظیم کنید. مثال اختیاری برای 4GB:

```xml
<clickhouse>
  <max_server_memory_usage>3000000000</max_server_memory_usage>
  <mark_cache_size>268435456</mark_cache_size>
</clickhouse>
```

برای 2GB سقف پایین‌تر و smoke test؛ از حد ثابت نامناسب اجتناب کنید. RAM گزارش اولیه 300–600MB idle و 1–2.5GB peak تخمین است نه عدد این اجرا. همزمان Kafka، Spark، HDFS و K8s منابع زیادی دارند؛ Compose profiles برای HDFS/K8s lab و اجرای جدا، نه کل سیستم روی یک ماشین کوچک همزمان. ClickHouse و Grafana لازم است مشترک و قابل دسترس باشند، نه کلاستر HA. `docker stats` نمونه‌برداری دوره‌ای برای peak و CPU، system.query_log برای حافظه query؛ `system.asynchronous_metrics` MemoryResident برای process. قبل از ارزیابی، benchmark با resource limit یکسان و داده یکسان ثبت شود.

### ۸.۵. اثر Kafka HA و Spark Standalone بر استقرار

برآورد گزارش هم‌تیمی §۴.۱ برای ۳ controller، ۳ broker، ۱ Master، ۱ Driver، ۲ Worker روی هم ۱۴.۵ تا ۲۵.۵ GB RAM، پیش از ClickHouse، Grafana، Prometheus، HDFS و OS است (جمع رنج‌های سند، نه benchmark). ClickHouse 2–4GB نقطه شروع؛ اگر منابع محدودند MVP ابتدا Kafka تک‌نود یا سه نود combined در profile جدا و Spark dev، سپس HA شش‌نودی در صورت ظرفیت و زمان؛ PDF صحت را شرط می‌داند نه تعداد نود. HA واقعی failure domain مستقل، نه شش کانتینر روی یک ماشین. Kafka HA: ۳ Broker + ۳ Controller، RF=3، minISR=2، acks=all، idempotent producer، ۱۲ partition اولیه، retention ۷ روز موقت. Failover ممکن است وقفه کوتاه داشته باشد؛ با خرابی دو Broker write طبق minISR متوقف می‌شود. Kafka HA به معنای HA ClickHouse یا Spark Master نیست؛ single-node CH برای این KPI کافی است. شبکه خصوصی، DNS واقعی بین میزبان‌ها، پورت 8123 فقط شبکه/تونل مجاز، Secret خارج Git؛ مالک Kafka مسئول TLS/SASL/ACL و exporter است. TLS Kafka الزام نمی‌کند CH همان تنظیم TLS را داشته باشد؛ برای اتصال بین ماشین‌ها شبکه خصوصی امن یا TLS مناسب و تست گواهی ضروری است. همه نسخه‌ها و topology پیش از freeze smoke test شوند.

## ۹. Grafana و API

### ۹.۱. Data Source و provisioning

```yaml
# grafana/provisioning/datasources/clickhouse.yml
apiVersion: 1
datasources:
  - name: ClickHouse-Telecom
    uid: ch-telecom
    type: grafana-clickhouse-datasource
    access: proxy
    isDefault: true
    editable: false
    jsonData:
      host: clickhouse
      port: 8123
      protocol: http
      username: grafana_reader
      defaultDatabase: telecom_dev
    secureJsonData:
      password: ${GRAFANA_CH_PASSWORD}
```

```yaml
# grafana/provisioning/dashboards/dashboards.yml
apiVersion: 1
providers:
  - name: telecom-noc
    folder: Telecom NOC
    type: file
    updateIntervalSeconds: 15
    options:
      path: /var/lib/grafana/dashboards
```

پلاگین رسمی را قبل از ارائه cache/pull کنید. تنظیمات version-specific را smoke-test و Save & Test کنید. `readonly=1` همراه max_execution_time قابل تغییر، مطابق مستند Grafana. UID ثابت، Export JSON بدون external sharing substitution، فایل provisioning در Git؛ datasource secrets هرگز export نشوند. پنل‌ها read-only هستند. Grafana Data Source از HTTP داخلی وصل است، نه پورت host.

### ۹.۲. سه داشبورد پیشنهادی

| Dashboard | منبع | هدف |
|---|---|---|
| NOC Live | v_kpi_stream, v_active_alerts | پنجره‌های بسته‌شده با Watermark؛ هنوز قابل اصلاح با Batch؛ refresh 5s اختیاری |
| NOC Final | v_kpi_final, v_alert_history | تحلیل تاریخی تطبیق‌یافته و API؛ snapshot stable |
| Pipeline Quality | pipeline_metrics، diff views، evidence logs؛ Prometheus اختیاری | کیفیت، late، lag، قبل/بعد، وضعیت run |

PDF حداقل سه نمودار (تعداد تماس، drop rate، هشدار) می‌خواهد. پیشنهاد: ۶ پنل Final شامل Stat attempts/established، series شمارنده outcome، drop/fail per cell، weighted region، هشدار table، timeline هشدار (state timeline یا bar). Live تعداد/نرخ پنجره منتشرشده، آخرین published_batch_id و anchor زمانی؛ coverage از progress پایان Run؛ pipeline پنل diff قبل و بعد، rejected/duplicate، duration/lag و وضعیت زیرساخت. از ارائه ۲۰۰ خط هم‌زمان پرهیز؛ region و cell فیلتر. `db` single-value custom فقط `telecom_dev,telecom_standard`؛ fixture در داشبورد آزمون جدا. متغیر region/cell Multi + Include All با custom All خالی تا همه valueها expand شوند (فیلتر SQL quoted). `SELECT DISTINCT region_id FROM ${db}.dim_cells ORDER BY region_id` و `SELECT DISTINCT cell_id FROM ${db}.dim_cells WHERE region_id IN (${region:sqlstring}) ORDER BY cell_id`. DB فقط allowlist؛ arbitrary input به identifier نه. اگر پنل API یا frontend جدا دارد پارامترها bind شود.

بازه absolute UTC در داده تاریخی: dev 2026-01-01 00:00 تا 00:20، standard تا 01:40 (exclusive end در query SQL API). Auto-refresh زمان واقعی داده را تغییر نمی‌دهد. برای No Data ابتدا `SELECT min(window_start),max(window_start),count() FROM telecom_dev.v_kpi_stream`، سپس Final، موجود بودن inventory، time filter، database و user privileges. اگر final هنوز publish نشده پیغام واضح، نه صفر ساختگی. Grafana timezone UTC و درصد unit Percent(0–100)، threshold 20؛ null gap (connect null off). برای نمایش دقیقه‌ای time series `time` و order by time؛ بعد از انتخاب format Time series، column string مثل cell_id label است (نسخه plugin را تست کنید).

### ۹.۳. کوئری‌های قابل استفاده در پنل‌ها (Final)

```sql
-- ۱. تماس‌ها (Time series)
SELECT window_start AS time,sum(completed_cnt) AS completed,sum(dropped_cnt) AS dropped,
       sum(failed_cnt) AS failed,sum(established_cnt) AS established,sum(total_attempts) AS attempts
FROM ${db}.v_kpi_final
WHERE $__timeFilter(window_start)
 AND region_id IN (${region:sqlstring}) AND cell_id IN (${cell:sqlstring})
GROUP BY time ORDER BY time;

-- ۲. نرخ سلول (Time series، یک خط برای هر cell)
SELECT window_start AS time,cell_id,
  100.0*sum(dropped_cnt)/nullIf(sum(established_cnt),0) AS drop_rate
FROM ${db}.v_kpi_final
WHERE $__timeFilter(window_start)
 AND region_id IN (${region:sqlstring}) AND cell_id IN (${cell:sqlstring})
GROUP BY time,cell_id ORDER BY time,cell_id;

-- ۳. هشدارهای نهایی (Table)
SELECT window_start,region_id,cell_id,round(drop_rate,2) AS drop_rate_pct,
       established_cnt,run_start,run_windows
FROM ${db}.v_alert_history
WHERE $__timeFilter(window_start)
 AND region_id IN (${region:sqlstring}) AND cell_id IN (${cell:sqlstring})
ORDER BY window_start DESC,cell_id;

-- ۴. منطقه (همه سلول‌های منطقه، عمداً مستقل از فیلتر cell)
SELECT window_start AS time,region_id,
  100.0*sum(dropped_cnt)/nullIf(sum(established_cnt),0) AS drop_rate,
  100.0*sum(failed_cnt)/nullIf(sum(total_attempts),0) AS fail_rate
FROM ${db}.v_kpi_final
WHERE $__timeFilter(window_start) AND region_id IN (${region:sqlstring})
GROUP BY time,region_id ORDER BY time,region_id;

-- ۵. وضعیت تطبیق (بعد از تکمیل هر دو job)
SELECT count() AS mismatched_windows FROM ${db}.v_reconciliation_diff;
SELECT count() AS remaining_diff FROM ${db}.v_final_diff;

-- ۶. Observability (زمان اجرا، نه event time تاریخی)
SELECT recorded_at,run_id,pipeline_type,input_rows,valid_rows,duplicate_rows,rejected_rows,
       duration_sec,status,kafka_lag
FROM ${db}.pipeline_metrics ORDER BY recorded_at DESC LIMIT 50;
```

Live همان Query ۱ و ۲ با `v_kpi_stream` و عنوان Watermark-closed / Not reconciled؛ نبود پنجره باز No data نه صفر، آخرین window و watermark و وضعیت ingest نمایش داده شود؛ لاگ‌های زمان اجرا در dashboard جدا، چون recorded_at تاریخ اجرای فعلی است نه 2026-01-01. برای alert live از `v_active_alerts`، نتیجه tentative؛ alert final از `v_alert_history`. Grafana-managed notification rule از `network_value` استفاده می‌کند و هر ۱۰ ثانیه (پیشنهادی) با Pending=0 ارزیابی می‌شود. Rule سلامت جدا؛ data_state نامعلوم/قدیمی را به عنوان healthy نمایش نده. پنل تاریخچه را با Rule جایگزین نکن. Drill-down منطقه به cell و trace link در صورت آماده بودن API. Export JSON و test با volume جدید Grafana، نه حذف volume DB.

API هم‌تیمی: `GET /health` (health حقیقی DB با timeout) و `GET /api/v1/kpi?dataset=dev&region_id=R1&cell_id=CELL0001&from=...&to=...`؛ مسیر/نام پارامتر پیشنهاد است. allowlist dataset، UTC ISO، [from,to)، region/cell optional و paginated محدود. منبع نهایی view؛ درخواست live explicit و response status watermark_closed/reconciled (نام status پیشنهادی؛ زمان cutoff/coverage در metadata)، rate NULL به JSON null نه NaN. endpoint اضافی alerts/trace اختیاری. برای aggregation منطقه همان query weighted و بدون avg. احراز هویت برای دسترسی شبکه بیرونی. عدم final آماده → status مشخص و عدم نمایش نتیجه به‌عنوان قطعی.

### ۹.۴. Monitoring حداقلی (Prometheus اختیاری)

سه داشبورد Live، Final و Pipeline Quality حفظ می‌شوند. ClickHouse datasource برای KPI/diff/summary لازم است؛ Prometheus و exporter آماده فقط در صورت نیاز و منابع موجود استفاده شوند. هیچ custom exporter یا endpoint اختصاصی Spark/Kafka/ClickHouse در MVP الزامی نیست. JSONL از Spark Progress، log سرویس و `docker stats` برای runtime evidence کافی است. پنل Quality از داده واقعی در ClickHouse استفاده کند؛ متریک‌های موجود در log را در گزارش عملیات ارائه کنید، نه عدد ساختگی در Grafana.

| داده | روش حداقلی |
|---|---|
| Spark | `lastProgress` یا progress JSONL: batchId، numInputRows، مدت/rate، eventTime.watermark، stateOperator dropped، status write |
| Lag | LEO هر partition منهای processed next offset آخرین batch موفق؛ sum و timestamp در log، خلاصه پایانی در pipeline_metrics |
| Kafka / CH | log سرویس، `docker stats` و `system.parts`؛ healthcheck و disk usage |
| Data Quality / Coverage | pipeline_metrics + summary.json، target/processed offsets، Watermark و marker انتشار |

Lag = sum(max(0,LEO_p - processed_next_offset_p)) با semantics یکسان و timestamp نزدیک. Consumer-group lag معمولی Spark کافی نیست؛ offset distance لزوماً تعداد دقیق پیام نیست. مقدار نامعلوم NULL، نه صفر. `numRowsDroppedByWatermark` را کور جمع نکنید. از metrics آماده در صورت وجود استفاده کنید؛ Prometheus scrape/label و شبکه خصوصی فقط وقتی استفاده می‌شود که exporter آماده و معتبر باشد. هیچ پورت عمومی جدید باز نکنید.

## ۱۰. عملیات، تست، بنچمارک و برنامه تیم

### ۱۰.۱. Backup/Restore و RCA

برای تحویل حداقل backup منطقی Native از جدول Final و DDL؛ فایل جدا از volume اصلی، SHA-256 و تاریخ/نسخه را ثبت کنید. از `FINAL` برای backup logical استفاده می‌شود، نه merge فیزیکی. از حذف جدول اصلی برای آزمایش اجتناب کنید. مثال با helper `ch` مشابه load_cells:

```bash
set -euo pipefail
mkdir -p backups
T=telecom_dev.kpi_cell_minute_final
ch "SHOW CREATE TABLE $T" > backups/final.ddl
COLS=cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts,source,updated_at
ch "SELECT $COLS FROM $T FINAL FORMAT Native" > backups/final.native
sha256sum backups/final.native > backups/final.sha256
ch "CREATE TABLE telecom_dev.final_restored AS $T"
ch "INSERT INTO telecom_dev.final_restored ($COLS) FORMAT Native" < backups/final.native
ch "SELECT count(),sum(completed_cnt),sum(dropped_cnt),sum(failed_cnt) FROM $T FINAL"
ch "SELECT count(),sum(completed_cnt),sum(dropped_cnt),sum(failed_cnt) FROM telecom_dev.final_restored FINAL"
```

علاوه بر جمع، مقایسه exact per-key (UNION ALL، count هر side و uniqExact tuple با region و همه counts، rate/source به‌صورت null-safe)؛ جمع مساوی تضمین برابری تک‌تک پنجره‌ها نیست. در اسکریپت واقعی نتیجه mismatch غیرصفر → exit 1. restore target تازه؛ فایل DDL برای بازیابی روی سرور دیگر، raw archive و Grafana JSON و config جداگانه backup شود؛ بکاپ کوچک یک جدول جایگزین backup کل پروژه نیست. مدت اجرا اندازه‌گیری شود، ادعای زیر یک ثانیه قطعی نیست.

گزینه پیشرفته native BACKUP/RESTORE: دیسک مجاز تعریف شود و ترجیحاً mount جدا، نه تنها در volume اصلی:

```xml
<clickhouse>
  <storage_configuration><disks><backups_disk><type>local</type><path>/backups/</path></backups_disk></disks></storage_configuration>
  <backups><allowed_disk>backups_disk</allowed_disk></backups>
</clickhouse>
```

```sql
BACKUP TABLE telecom_standard.kpi_cell_minute_final TO Disk('backups_disk','final_20260101.zip');
RESTORE TABLE telecom_standard.kpi_cell_minute_final AS telecom_standard.final_restored
FROM Disk('backups_disk','final_20260101.zip');
```

بکاپ بومی ساختار و partها را حفظ می‌کند؛ خواندن restored با FINAL. اگر target موجود است حذف خودکار نکنید؛ نام تازه یا بررسی دستی. دستورات/مجوز backup در نسخه منتخب تست شوند. فایل فشرده روی همان دیسک تنها backup در برابر خرابی دیسک نیست؛ کپی بیرون میزبان.

RCA پیشنهادی: در محیط تست SELECT کاربر read-only را موقتاً revoke کنید. نشانه: Grafana error; log: docker compose logs grafana و system.query_log؛ علت: missing grant؛ اصلاح: grant محدود؛ retest: Save & Test و اجرای query واقعی و ۳ پنل. تست منفی TRUNCATE با grafana_reader باید fail، هرگز روی داده اصلی با ادمین تست نکنید. اسکریپت health با exit status (`set -uo pipefail`, جمع failure و exit 1)؛ curl /ping و /api/health، DNS داخلی، SELECT 1 با writer و reader و query از view، schema count و readiness. نتیجه health HTTP به‌تنهایی دسترسی Grafana به DB را ثابت نمی‌کند.

### ۱۰.۲. شش آزمون رسمی و آزمون‌های تکمیلی

| آزمون | روش | معیار PASS | شواهد |
|---|---|---|---|
| Integrity | verify SHA + شمارش مستقل standard | ۱M و ۴ hash صحیح | stdout + manifest |
| Fixture | isolated topic/db/checkpoint، ۵ پیام | ۱ valid، ۱ duplicate، ۳ rejected؛ Batch/Final KPI ۱ تلاش؛ Append ممکن است هنوز row ندهد | quarantine + metrics + query |
| Incident | alert algorithm روی final | دو run مشخص، baseline ۸ سطر | SQL export، screenshot |
| Reconciliation | exact key compare قبل/بعد، invariants | final diff=0، counts و denominators دقیقاً برابر | diff CSV و run id |
| Restart/Replay | توقف در ingest؛ restart همان checkpoint؛ replay تازه جدا | قبل از reconcile closed scope دقیق و unique، tail جدا؛ Final کامل مطابق baseline | offsets و logs و comparison |
| Late | dev ایزوله، watermark progress + LATE0001 | سیاست late قابل مشاهده و Batch اصلاح می‌کند | progress + raw derived + before/after |

تکمیلی: مرز دقیقه، FAILED مساوی start/end، صفر مخرج → NULL، exactly 20% بدون هشدار، 14 established بدون هشدار، دو دقیقه qualified با gap هشدار نیست؛ ۲ دقیقه متوالی هست. retry همان snapshot، retry batch failure، staging ناقص نباید publish شود، پنجره اضافه stream در final حذف، missing stream اصلاح، restore exact diff، negative permissions، Grafana UTC filters، API weighted totals. شواهد هر تست `evidence/<dataset>/<run_id>/`، نه فایل اصلی یا secrets. `make verify-all` پیشنهاد برای یک فرمان و CI. گزارش PASS فقط بعد از اجرای واقعی.

### ۱۰.۳. بنچمارک و گزارش نهایی

روی dev و standard با منابع ثابت، نسخه image/Spark، تنظیم trigger/Watermark/partition و زمان اجرا را ثبت کنید. حداقل یک اجرای معتبر هر variant؛ در صورت نویز تکرار اختیاری. اندازه‌گیری ضروری: تعداد ورودی، زمان کل، throughput (`input_rows/duration_sec` با scope یکسان)، CPU و peak RAM از sampling `docker stats`، فضای disk و صحت خروجی. JSONL.gz و Parquet روی داده/schema یکسان مقایسه شوند؛ زمان تبدیل جدا از زمان read. برای ریسک collect_list اندازه state/peak RAM را در dev و standard بررسی کنید. یک زمان نمونه Query KPI برای اطمینان از interval Grafana مفید است؛ P50/P95، warm/cold matrix و مقایسه کامل ۱.۴/۱.۷ اختیاری و فقط در صورت نیاز. برای Batch زمان end-to-end شامل آماده‌سازی Spark، انتقال رخداد، Aggregation ClickHouse و انتشار KPI باشد؛ زمان هر مرحله را نیز ساده ثبت کنید. مقایسه اختیاری ۱.۶.۱ با ۱.۷ باید همین scope را داشته باشد. اعداد پایین TBD هستند؛ هیچ ادعای برتری سرعت وجود ندارد.

```sql
SELECT database,table,sum(rows) AS physical_rows,formatReadableSize(sum(bytes_on_disk)) AS disk
FROM system.parts WHERE active AND database LIKE 'telecom_%' GROUP BY database,table;
SELECT query_duration_ms,memory_usage,read_rows,query FROM system.query_log
WHERE type='QueryFinish' AND (query ILIKE '%v_kpi_stream%' OR query ILIKE '%cdr_clean_stream%' OR query ILIKE '%cdr_clean_batch_stage%' OR query ILIKE '%kpi_cell_minute%') ORDER BY event_time DESC LIMIT 20;
```

| dataset / variant | total sec | rows/sec | CPU | peak RAM | disk | correctness |
|---|---|---|---|---|---|---|
| dev JSONL.gz | TBD | TBD | TBD | TBD | TBD | TBD |
| dev Parquet | TBD | TBD | TBD | TBD | TBD | TBD |
| standard JSONL.gz | TBD | TBD | TBD | TBD | TBD | TBD |
| standard Parquet | TBD | TBD | TBD | TBD | TBD | TBD |

CI: validate Compose، build image ثابت، smoke test، dev+fixture در صورت ظرفیت، check logs، teardown فقط project/volume CI مجزا. فایل حجیم و secrets در Git نه. K8s lab فقط API stateless یا Job کوچک با manifest/pod/log، نه کل stack. HDFS lab مستقل تک‌نود، raw/Parquet بارگذاری و Spark SQL/Hive read و نتیجه، HA لازم نیست. Dockerfile حداقل سرویس‌های custom مانند producer/API، Compose کل سیستم، volumes, healthcheck, network. RCA اتصال و permission و Bash exit status مستند شود.

### ۱۰.۴. نقش‌ها و زمان‌بندی ۱۰ روزه (تغییر نسبت به PDF roadmap)

PDF اولیه storage+batch را یک نقش و API+BI را یک نقش می‌دانست. بنا به تقسیم واقعی اعلام‌شده، مسئول ClickHouse+Grafana جدا و مسئول Spark SQL جدا است. پیشنهاد تقسیم ۵ نفر به شرح زیر؛ مالکیت API/DevOps را تیم نهایی کند (نه تصمیم قطعی):

| نقش | مسئولیت اصلی | رابط تحویل |
|---|---|---|
| Ingestion/HDFS | Producer, Kafka, raw, integrity, lab و Parquet؛ مالک Kafka طبق توافق جدید تیم | topics/manifest/offset + شواهد lag مشترک با Streaming |
| Streaming | validation/dedup/window/watermark/replay/quality + progress log و batch marker | قرارداد 01 + closed-event table + coverage/metrics |
| Batch | Spark SQL مستقل: validation/dedup/enrichment، رخداد معتبر و evidence | قرارداد 02 + stage رخداد |
| شما (DB + Grafana) | schema, network/users, KPI Aggregation هر دو مسیر، stage publish/reconciliation/alert, dashboard, backup | views + Grafana JSON + run evidence |
| API/DevOps/QA | API, Compose integration, CI/K8s, acceptance هماهنگ با همه | health/endpoint/evidence |

نقش پنجم پرحجم است؛ CI/K8s را کوچک نگه دارید، QA مسئولیت مشترک. تقسیم RCA/benchmark بین اعضا؛ هر کس سهم خود را گزارش کند. مالک Reconciliation در این سند DB پیشنهاد شده، چون stage/swap و alerts در DB هستند؛ Batch مسئول صحت ورودی و رخداد خروجی و اجرای دوباره job است؛ DB مسئول صحت KPI محاسبه‌شده است. توافق روز اول ضروری.

| زمان | کار شما | وابستگی/خروجی Sync |
|---|---|---|
| روز ۱ — Sync 1 | DDL و contracts، pin image smoke، Compose و users، mock data | نام topics, DB, JDBC, checkpoints, staging, API، Append/coverage، progress/lag evidence و منابع توافق شود |
| روز ۲–۴ | inventory، سه پنل اجباری با mock، SQL alert و diff، backup اولیه | کار موازی، هیچ انتظار برای Spark کامل |
| روز ۵ — Sync 2 | اتصال stream dev، Batch staging dev، Fixture و نخستین publish | dev end-to-end و evidence |
| روز ۶–۷ — Sync 3 | standard، ۲۰k windows، ۲ incident، late/reconcile، backup | exact diff و benchmark اولیه |
| روز ۸–۹ | restart/replay قبل از reconcile، permission RCA، dashboard/JSON، trace و benchmark | تکمیل آزمون‌ها و گزارش |
| روز ۱۰ — Sync 4 | clean deployment تست‌شده، evidence، دفاع | تمرین demo؛ ۲ هفته رسمی حاشیه اطمینان |

Daily sync 15min، تغییر schema فقط با version و اعلام به همه. روز اول تعیین کنید همه روی یک میزبان هستند یا VPN/SSH، نسخه‌ها، checkpoint persistence، مکان raw و stage publish، مالک alert/reconcile و API. Prometheus/exporter آماده اختیاری؛ progress JSONL و lag evidence ضروری. ارتقاهای optional: cAdvisor، trace endpoint، quarantine/diff dashboard، drill-down و make verify-all؛ به جای صحت اجباری وقت صرف K8s بزرگ یا telemetry نکنید. نقش Streaming قرارداد رخداد و marker در همان foreachBatch را تحویل می‌دهد؛ مالک DB DDL، Aggregation View مسیر Stream، SQL Aggregation مسیر Batch و query benchmark را می‌سازد.

### ۱۰.۵. چک‌لیست تحویل سهم شما

- [ ] قراردادهای 01/02 توسط تیم تأیید و نسخه‌گذاری شده‌اند.
- [ ] Compose ثابت، health و DNS، password خارج Git، DB غیرعمومی، data volume پایدار.
- [ ] هر سه DB و ۸ جدول / ۷ ویو هدف؛ inventory درست؛ stage lifecycle و grantها.
- [ ] stream logical counts و restart/replay بدون duplicate قبل از reconcile.
- [ ] batch snapshot مستقل، verify+publish، diff final صفر، ۲ incident و ۸ پنجره baseline.
- [ ] live و final و quality dashboard + JSON، فیلتر UTC تاریخی، ۳ نمودار اجباری.
- [ ] fixture و late test ایزوله، backup/restore exact comparison و RCA؛ بنچمارک اندازه‌گیری شده.
- [ ] API health/filter، HDFS/Parquet، CI/K8s lab و trace توسط تیم تکمیل.

### منابع خارجی برای موارد اصلاحی و چک نسخه

- Spark 3.5.6 Structured Streaming (Unsupported Operations، foreachBatch، watermark): https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html
- Grafana ClickHouse data source configuration (HTTP و readonly): https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/
- Grafana troubleshooting: https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/troubleshooting/
- بررسی رفتار FINAL و partها: https://clickhouse.com/resources/engineering/clickhouse-optimize-table-final
- برای بررسی تگ نسخه قبل از pull: https://hub.docker.com/r/clickhouse/clickhouse-server/tags و https://github.com/grafana/grafana/releases و https://grafana.com/grafana/plugins/grafana-clickhouse-datasource/

منابع جدید: گزارش هم‌تیمی `kafka-spark-streaming-rnd-fa(1).md`؛ Spark 3.5.6 https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html و https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html و https://spark.apache.org/docs/3.5.6/api/java/org/apache/spark/sql/streaming/StreamingQueryProgress.html. منابع خارجی برای تکمیل نقاط فنی استفاده شده‌اند. هیچ تست اجرایی Spark/ClickHouse/Grafana، سازگاری تگ خاص، دسترسی VPS یا اندازه‌گیری کارایی انجام نشده است. ابتدا یک dev smoke test واقعی انجام دهید و سپس قرارداد را freeze کنید.


## ۱۱. گیت‌های پذیرش ویژه ۱.۷ و تغییر فایل‌های اجرایی

- Spark 3.5.6: chain dedup + collect_list + explode در Append، مرز event time، late، restart همان checkpoint، tail؛ تست dev سپس standard، بازنگری طرح و امکان بازگشت به ۱.۶.۱ برای Batch یا نسخه ۱.۴ برای chain Streaming در صورت شکست تست.
- ClickHouse: تکرار یکسان → یک رخداد منطقی، marker تکراری بی‌اثر، batch نیمه‌نوشته بدون marker نامرئی، شکست وسط write / بعد از write قبل marker / بعد marker قبل بازگشت callback یا commit، restart بدون double count؛ Run تازه ایزوله و یک writer. در تست پذیرش exact event/KPI comparison انجام شود، نه read-back هر batch.
- Alert: ۲۰٪ دقیق، established=14، gap، دو دقیقه متوالی، نبود یکی از دو دقیقه → UNKNOWN؛ تست NULL/MissingSeries قبل از notification، pause در توقف/پایان Run؛ تاریخچه Final dev و standard هرکدام ۸ دقیقه و ۲ incident و fixture صفر incident.
- Benchmark حداقلی بخش ۱۰.۳: زمان، throughput، CPU، peak RAM، disk، JSONL.gz/Parquet و صحت؛ ظرفیت state در Dev/Standard، benchmark معماری موازی و p95 اختیاری.
- Batch: load کامل رخداد، یکتایی event_id، جلوگیری از publish در failure/duplicate، Aggregation در ClickHouse، کنترل fixture و اعداد مرجع مستقل و آزمون retry کامل stage؛ هیچ Watermark در Batch.
- Inventory و Final با MergeTree و key uniqueness پیش از مصرف؛ EXCHANGE Batch/Final، exact diff قبل/بعد، backup/restore و RCA؛ گیت‌های رسمی بخش ۱۰.۲ دست‌نخورده‌اند.
- DDL تازه یا migration کنترل‌شده، backup اول، checkpoint قدیمی با query plan جدید reuse نشود. `01_init.sql`، grants، smoke tests، check.sh، Compose provisioning، Runbook و Phase 1 هنوز ۱.۴ هستند؛ ناشر مستقل و Job تاریخچه Alert در ۱.۷ لازم نیستند. هیچ دستور مخرب روی محیط فعلی اجرا نشود.

منابع تکمیلی: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html ، https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.dropDuplicatesWithinWatermark.html ، https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree ، https://clickhouse.com/docs/materialized-view/incremental-materialized-view ، https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/alerting/ .
