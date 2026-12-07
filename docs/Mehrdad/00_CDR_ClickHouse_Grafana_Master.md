# مرجع جامع پروژه پایش کیفیت شبکه مخابراتی CDR

**نسخه پیشنهادی قرارداد: 1.4-alerting-review-draft | مخاطب: تیم پنج‌نفره، به‌ویژه مسئول ClickHouse و Grafana | تاریخ: 2026-12-06**

این سند تلفیق مستندات تحویلی، بررسی فایل‌های واقعی و پیشنهادهای اصلاح معماری است؛ گزارش اجرای موفق کل استک نیست. اولویت اعتبار: PDF رسمی برای الزامات، فایل‌های واقعی/Manifest برای قرارداد ورودی، `01_init.sql` اولیه برای تاریخچه و فایل همراه نسخه ۱.۴ برای طرح جدید، مستندات v2 برای طرح اولیه اجرا و این سند برای پیشنهادهای جدید. هر تغییر پیشنهادی قبل از اجرا باید با تیم توافق شود. دو قرارداد مستقل همراه این سند، `01_Streaming_Data_Contract.md` و `02_Batch_Data_Contract.md`، با اسکیما نسخه ۱.۴ تطبیق داده شده‌اند. فایل‌های اصلی دست‌نخورده هستند؛ نسخه اصلاح‌شده SQL در کنار این گزارش قرار دارد.

## تغییرات اجرایی نسخه ۱.۴ — هشدار زنده و Final

این نسخه جایگزین ۱.۳ است؛ سند و SQL همراه مرجع جدید و تصمیم معماری مورد تأیید مالک ClickHouse/Grafana است (تست محیط واقعی هنوز باقی است). **هشت ستون KPI ورودی Spark بدون تغییر است.** `threshold_breach_flag UInt8 MATERIALIZED` در هر چهار جدول فیزیکی KPI (Stream، Batch، Batch stage، Final) اضافه شد. Flag فقط شرط یک دقیقه است، نه هشدار قطعی. ClickHouse با شرط established>=15 و dropped*5>established و حداقل دو پنجره دقیقاً متوالی برای هر سلول، هشدار Live و Final را محاسبه می‌کند. هیچ‌یک از نرخ‌ها، flag یا alert_flag را Spark ارسال نمی‌کند. `cell_alerts` فقط تاریخچه Final؛ Grafana-managed rule از `v_active_alerts` در زمان اجرا ارزیابی و notification ارسال می‌کند. زمان‌بندی داخلی Grafana، نه حلقه مستقل SQL/Python. `03_Alerting_Runbook.md` جزئیات کامل، تنظیمات، آزمون‌ها و lifecycle را دارد. `alert_run_control.py` helper انتشار کنترل و `publish_final_alerts.sh` task تاریخچه بعد از Reconciliation است. در این نسخه هیچ‌یک از این سرویس‌ها در محیط واقعی اجرا نشده‌اند.

## تغییرات نسخه ۱.۳ — فرهنگ داده و SQL هم‌راستا (تاریخچه)

این نسخه جایگزین کامل ۱.۲ است؛ بخش‌های تاریخچه، معماری، گیت‌های پذیرش و اعداد مرجع حفظ شده‌اند. مرجع اجرایی جدید فایل `01_init.sql` کنار این سند است. هر هشت ستون KPI ورودی Spark بدون تغییر. نرخ‌ها اکنون MATERIALIZED، CHECKها اضافه، Batch stage از پیش ساخته و چهار count کیفیت در `pipeline_metrics` nullable هستند. `pipeline_type` در DB fixture همچنان streaming/batch است. `source` نهایی را DB owner صریحاً تعیین می‌کند. فایل SQL صرفاً fresh init است، migration حجم موجود نیست. این تصمیمات پیشنهادی برای توافق و smoke-test هستند؛ کد Spark/SQL در محیط سرویس واقعی اجرا نشده است.

## بازبینی مستقل فنی — نسخه ۱.۲ (تاریخچه تصمیم‌ها) (تصمیم پیشنهادی، نه تأیید اجرای موفق)

مبنای داوری: PDF رسمی پروژه، داده و Manifest، سپس مستندات رسمی و آزمون عملی؛ گزارش R&D هم‌تیمی و پیشنهادهای قبلی خودمان هر دو ورودی قابل نقد هستند. بخش تغییرات ۱.۱ در ادامه صرفاً تاریخچه است. هیچ‌یک از انتخاب‌های مشروط این نسخه بدون آزمون PASS قطعی نیست.

| موضوع | رأی مستقل و شرط تصویب |
|---|---|
| Append تک‌Query KPI | گزینه اول MVP، نه الزام PDF. در Spark 3.5.6 ترکیب stateful در Update/Complete پشتیبانی نمی‌شود؛ Append به معنای تضمین صحت تمام زنجیره‌ها نیست. تست دقیق query با correctness check فعال و مقایسه per-key الزامی است. اگر نیاز به KPI پنجره باز یا شکست تست وجود دارد، دو Query با واسط durable و checkpoint مستقل را آزمایش کنید. |
| Watermark 5m | مقدار شروع؛ 239s و 119s مربوط به ترتیب فایل هستند، نه ترتیب خواندن واقعی بین پارتیشن‌های Kafka. ثبت watermark/offset و مقایسه بسته‌شده‌ها با Batch، در نرخ و partition واقعی. داده قدیمی‌تر از threshold الزاماً همیشه drop نمی‌شود؛ آزمون بر بسته‌شدن واقعی پنجره و اختلاف خروجی متکی باشد. |
| Kafka شش‌نودی | معماری مناسب برای تمرین production در صورت منابع کافی؛ الزام پروژه نیست. یک broker/controller ترکیبی برای dev، سه نود ترکیبی روی failure domain مستقل برای آزمون HA آموزشی، و 3+3 نقش مجزا برای profile پیشرفته. خرابی leader می‌تواند وقفه موقت ایجاد کند؛ عبارت «بدون توقف» تضمین نیست. |
| 12 Kafka partition / 8 shuffle | فرض اولیه؛ مقایسه 3/6/12 پارتیشن و 4/8 shuffle با نرخ ثابت و CPU/RAM/lag. توزیع یکنواخت cell_id به معنی توزیع یکنواخت hash در partition نیست. در confluent-kafka/librdkafka پیش‌فرض consistent_random (CRC32) است؛ برای Murmur2 صریحاً partitioner=murmur2_random تنظیم شود. ترتیب offset به معنای ترتیب event-time نیست. |
| Spark Standalone | PySpark با --deploy-mode client و Driver پایدار/قابل دسترس از Workerها؛ Standalone cluster deploy mode برای Python پشتیبانی نمی‌شود. یک Master/Driver بدون HA مستقل است. |
| ClickHouse | تک‌نودی، ReplacingMergeTree، FINAL در خواندن، هشت ستون KPI حفظ شود. updated_at زمان ورود است نه تضمین نسخه منطقی؛ writer همزمان ممنوع، retry یک snapshot ثابت و replay در staging مجزا. برای migration نسخه منطقی قطعی/monotonic با epoch و batch_id در صورت نیاز. |
| Monitoring | اول evidence قابل بازتولید (progress JSONL، lag واقعی، وضعیت run)؛ Prometheus مرحله بعد یا موازی در صورت منابع. Exporter عادی Kafka بدون offsetهای Spark کافی نیست. |
| امنیت/نسخه | شبکه خصوصی و credential جدا ضروری؛ TLS/SASL/ACL عملیاتی پس از تست profile پایه و در صورت نیاز محیط. نمونه properties گزارش R&D کامل و آماده اجرا نیست. تگ و سازگاری Kafka/Spark/JDBC پس از smoke test تثبیت شود. |
| هشدار | established_cnt = completed_cnt + dropped_cnt >= 15 و drop_rate > 20، حداقل دو دقیقه متوالی. شرط completed_cnt >= 15 رد می‌شود. |

**گیت‌های پذیرش قبل از انتشار:**

- dev/standard/fixture در topic/DB/checkpoint جدا. برای Restart همان checkpoint و برای Replay کامل مقصد staging، checkpoint تازه و raw snapshot ثابت؛ `earliest` به تنهایی replay دقیق نیست (ممکن است offset قبلی expire شده یا runهای دیگر در topic باشند). پایان producer، target offsets، آخرین offsets موفق، cutoff و drain ثبت شود.
- تست تکرار event_id در دو micro-batch، تست fixture، late عمدی، و قطع پس از درج جزئی/کامل sink پیش از commit Spark؛ عدم تکثیر منطقی و برابری شمارنده‌ها قبل از Reconciliation. هیچ `FINAL` یا Batch اصلاحی جای این اثبات را نمی‌گیرد. خطای write نباید بلعیده شود. `foreachBatch` ذاتاً at-least-once است.
- Batch مستقل همان snapshot؛ closed scope و پوشش هر replay را جدا مقایسه کنید؛ اگر cutoff نامعلوم است PASS ندهید. برای اثبات کامل خروجی streaming در پایان محدود، یک تست ایزوله با پیام‌های معتبر جلوبرنده و مرجع متناظر (نه پیام ساختگی در داده اصلی) انجام دهید. Final برابر Batch به تنهایی آزمون صحت Streaming نیست.
- NOC Live: برچسب watermark-closed/not reconciled، زمان آخرین پنجره و freshness واقعی. در Append نرخ refresh معادل latency نیست. نمایش فوری پنجره باز نیاز جداگانه است و باید با تیم توافق شود.

منابع داوری: [Spark 3.5.6 Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)، [Kafka integration](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html)، [Spark submit](https://spark.apache.org/docs/3.5.6/submitting-applications.html)، [Kafka 3.9 KRaft](https://kafka.apache.org/39/operations/kraft/)، [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)، [ClickHouse ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree). این بازبینی مستندمحور است؛ اجرای واقعی سرویس‌ها یا آزمون crash در این مرحله انجام نشده است.


## تغییرات نسخه ۱.۱ — هم‌راستاسازی با R&D هم‌تیمی Streaming

منبع جدید: `kafka-spark-streaming-rnd-fa(1).md` (۳۸۷ خط، به‌ویژه §۲.۱، §۲.۲، §۳.۲، §۳.۵–۳.۶، §۴.۱–۴.۵ و §۶). این گزارش طراحی پیش از پیاده‌سازی است، نه نتیجه آزمون. الزامات PDF رسمی همچنان اولویت دارند. پیشنهاد جدید برای توافق تیم: Append در یک query اصلی به‌جای Update دو مرحله‌ای، با Quarantine مستقل؛ Update دو مرحله‌ای تنها گزینه جایگزین در صورت نیاز به پنجره باز یا شکست تست Append. قرارداد هشت ستون، سه DB، شش جدول و کلیدها بدون تغییر است. Kafka HA و Prometheus زیرساخت پیشنهادی‌اند، نه الزام نمره. در نسخه ۱.۱ هیچ DDL یا فایل اصلی تغییر نکرده بود؛ DDL همراه نسخه ۱.۳ اصلاح شده است.

| تغییر | تصمیم پیشنهادی | اثر |
|---|---|---|
| Append + dedup + window | یک query اصلی، smoke test اجباری | پنجره باز در CH نیست؛ پایان محدود Replay tail دارد |
| Topic | `cdr.raw.v1.dev`, `cdr.raw.v1.standard`, `cdr.raw.v1.fixture` | نام پایه گزارش حفظ و dataset ایزوله شود؛ توافق Ingestion/Streaming |
| Reconciliation | پوشش بسته‌شده جدا از کل snapshot | tail مورد انتظار جدا از خطای واقعی؛ Final=Batch کامل |
| Replay | staging مستقل + checkpoint جدید | جلوگیری از انتشار ناقص یا stale |
| Alert | established=C+D >=15، نه C>=15 | جلوگیری از حذف هشدارهای صحیح dev |
| Monitoring | CH run evidence + Prometheus operational metrics | reuse همان Grafana؛ مالک exporter هم‌تیمی سرویس |
| نسخه | Spark/PySpark 3.5.6، Java 17 و Scala 2.12 پیشنهادی | smoke test کانکتور Kafka و CH؛ Kafka 3.9.0 کاندید و نه نهایی |

## فهرست

1. دامنه، منابع و معماری
2. داده، کیفیت و اعداد مرجع
3. KPI و هشدار
4. بررسی انتقادی طراحی
5. اسکیما و قرارداد نوشتن
6. Streaming، Replay و Batch
7. Reconciliation و Backfill
8. استقرار، امنیت و منابع
9. Grafana و API
10. عملیات، تست، بنچمارک و برنامه تیم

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
| `01_init.sql` | DDL واقعی فعلی: ۳ دیتابیس × ۶ جدول × ۴ ویو |
| `01_init_sql_clickhouse (Gemini).md` | تشریح اولیه اسکیما؛ برخی موارد قدیمی و ناسازگار با SQL فعلی |
| `01_init_sql_clickhouse_v2 (Claude).md` | تشریح دقیق‌تر اسکیما، ویو اختلاف و راه‌اندازی |
| `03_clickhouse_ram_vps_backup_restore.md` | پین نسخه، RAM، UFW/شبکه، Native و BACKUP/RESTORE |
| `گزارش_جامع_و_نقشه_راه_۱۰_روزه_پروژه_پایش_شبکه_مخابراتی_CDR_1.pdf` (۷ صفحه) | تقسیم کار، چهار Sync Point، تله‌ها، HDFS/K8s/CI و ارتقا |

دو PDF از متن استخراج و صفحاتشان به‌صورت تصویری بررسی شدند. کد SQL/Compose/Spark در این محیط اجرا نشده‌اند. تحلیل Python روی داده اصلی اجرا شده است. اعداد مصرف RAM، زمان Backup و سازگاری تگ‌ها از مستندات اولیه ادعا شده‌اند، نه اندازه‌گیری این بررسی.

### ۱.۲. معماری پیشنهادی (یک ClickHouse کافی است)

```mermaid
flowchart TD
  Raw[Immutable raw archive + manifest] --> P[Python Producer]
  P --> K[Kafka: key=cell_id]
  K --> Q[Independent quarantine query]
  K --> S[Spark validation + dedup + minute aggregation / Append]
  S --> ST[(kpi_cell_minute_stream)]
  Raw --> B[Spark SQL independent Batch]
  B --> BS[(Batch staging)]
  BS --> BT[(kpi_cell_minute_batch)]
  ST --> D[Diff before]
  BT --> D
  D --> R[Reconciliation]
  BT --> R
  R --> F[(kpi_cell_minute_final)]
  F --> A[(cell_alerts)]
  ST --> L[Grafana Live - closed windows]
  K --> M[JMX / lag exporter]
  S --> M
  M --> PM[Prometheus]
  PM --> PQ[Grafana Pipeline Quality]
  F --> G[Grafana Final + API]
  A --> G
```

یک کانتینر ClickHouse، سه دیتابیس منطقی `telecom_dev`، `telecom_standard`، `telecom_fixture`. تفکیک فقط نام دیتابیس نیست: Topic، checkpoint، آرشیو، staging، run ID و آزمون‌ها نیز جدا باشند. فایل late و replay آزمایشی را جدا از فایل‌های دارای SHA نگه دارید. برای late test از محیط dev اختصاصی یا reset کنترل‌شده استفاده کنید. در آزمون late، همان رخداد هم در Kafka و هم در نسخه مشتق‌شده آرشیو باشد.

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

Inventory: `cell_id String, region_id String, technology String, capacity_mbps UInt32, active Bool`. چهار منطقه R1..R4؛ سلول‌ها رشته‌ای و فناوری 4G/5G با ظرفیت ۲۰۰/۵۰۰ هستند. همه سلول‌های تحویلی active=true. وجود سلول شرط اجباری قرارداد پیشنهادی است؛ رفتار inactive آینده باید توافق شود، نه حذف پنهانی. `LEFT JOIN` با inventory یکتاشده، نه INNER JOIN که UNKNOWN را گم می‌کند. ClickHouse FK را enforce نمی‌کند.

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

پیشنهاد کد دلیل: `MALFORMED_JSON`, `MISSING_FIELD`, `BAD_TIMESTAMP`, `INVALID_TIME_ORDER`, `UNKNOWN_CELL`, `INVALID_OUTCOME`, `UNSUPPORTED_SCHEMA`, `OUT_OF_RANGE`, `CONFLICTING_EVENT_ID`. Duplicate با payload یکسان رد کیفیت نیست؛ conflict با همان ID و payload متفاوت باید جدا quarantine و بررسی شود (بدون انتخاب تصادفی). گزارش شمارش بر اساس یک دلیل اصلی یا تعریف صریح چند دلیل؛ شمارش رکورد با تعداد دلایل اشتباه نشود. Quarantine حداقل raw payload، reason، event_id (nullable)، dataset، run_id، observed_at UTC و در Streaming topic/partition/offset داشته باشد. داده خیلی دیررسِ معتبر quarantine نامعتبر نیست؛ late جدا و در raw نگهداری شود.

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

**اختلاف مهم با گزارش جدید، §۲.۱ بند ۴:** گزارش هم‌تیمی شرط حداقل ۱۵ `COMPLETED` نوشته است. PDF رسمی بخش «قانون هشدار» می‌گوید حداقل ۱۵ تماس برقرار؛ طبق مخرج drop_rate و شمارنده established، یعنی `COMPLETED + DROPPED >= 15`. در بازشماری مستقیم هر دو JSONL، قانون فعلی ۸ پنجره (۲ run) در هر dataset می‌دهد. شرط اشتباه C>=15 در dev فقط ۵ پنجره متوالی واجد هشدار را نگه می‌دارد (CELL0002: 00:05–00:06، CELL0004: 00:15–00:17)؛ در standard هر ۸ پنجره باقی می‌ماند، پس تست صرفاً standard خطا را آشکار نمی‌کند. مثال dev CELL0002 00:07: C=11,D=13,F=1، established=24، drop=54.1667%، هشدار صحیح است. قانون SQL فعلی را نگه دارید؛ مسئول Streaming هشدار مستقل نسازد.

## ۴. نقد معماری اولیه و اولویت تغییر (پیش از SQL نسخه ۱.۳)

| اولویت | یافته | پیشنهاد |
|---|---|---|
| P0 | `ReplacingMergeTree(updated_at)` فقط پنجره را dedup می‌کند؛ شمارش event از قبل اشتباه باشد FINAL درستش نمی‌کند. | dedup رویداد در Spark، snapshot کامل، تست restart قبل از reconcile |
| P0 | دو stateful operator (dedup و aggregation) در یک query با Update/Complete در Spark 3.5 و نسخه‌های معمول پشتیبانی نمی‌شود. | Append در یک query (پیشنهاد ۱.۱)، مشروط به smoke test؛ در صورت نیاز Update، دو query با clean durable sink. correctness check را خاموش نکنید. |
| P0 | `updated_at DEFAULT now64` نسخه ingest است؛ retry دیرهنگام می‌تواند snapshot قدیمی را برنده کند. | در v1 فعلی یک writer، اجرای ترتیبی، retry همان batch، replay کامل در staging و swap؛ پیشنهاد ارتقا revision UInt64 پایدار بر اساس epoch/run. |
| P0 | replay از ابتدا با checkpoint تازه روی مقصد زنده می‌تواند شمارش‌ها را موقتاً کم/کهنه کند یا پنجره حذف‌شده باقی بماند. | replay در staging یا محیط ایزوله، بعد از drain و اعتبارسنجی publish؛ checkpoint و raw snapshot ثبت شود. |
| P0 | batch MergeTree + TRUNCATE + append، هنگام شکست یا retry مقصد ناقص یا تکراری می‌شود. | staging برای هر run، validate و Atomic EXCHANGE توسط مالک DB؛ Spark writer مجوز TRUNCATE/DROP نداشته باشد. |
| P0 | script reconcile v2 فقط `count()>0` و diff بر پایه C/D/F چک می‌کند؛ ممکن است batch ناقص ولی ناتهی باشد و نتیجه غلط publish شود. | verify manifest/raw count + job success + uniqueness + invariants + exact key diff و پوشش دامنه قبل از swap. |
| P0 | SQL فعلی نرخ و denominators را DEFAULT/ستون عادی دارد؛ Spark می‌تواند مقدار نادرست بفرستد؛ diff فقط C/D/F و region است. | rate را نفرستید، هر دو denominator اجباری و validate؛ در migration ترجیحاً ALIAS/MATERIALIZED یا CHECK مناسب با هماهنگی JDBC. diff را به denominator و نرخ NULL-safe گسترش دهید. |
| P1 | `dim_cells` insert CSV بدون لیست ستون و timestamp خودکار ممکن است به پیش‌فرض‌ها/تنظیمات format وابسته شود؛ تکرار فیزیکی دارد. | explicit column list + verify unique FINAL؛ inventory ثابت و load پیش از jobs. |
| P1 | v1: ۵ جدول، نسخه دیگر ۶ جدول/۳ view، SQL واقعی ۶ جدول/۴ view. | SQL فعلی + اصلاحات توافقی تنها مرجع DDL باشد. |
| P1 | `source='streaming'` در final v2 حتی در صورت کپی از batch به معنی «تطابق با stream» است نه منبع فیزیکی. | معنا را مستند کنید؛ ترجیحاً `matched_stream` / `reconciled` بعد از توافق؛ فعلاً همان مقادیر موجود. |
| P1 | `EXCHANGE` برای final و alert جداست؛ تراکنش چندجدولی ندارد. | قفل اجرای reconciliation، ساخت هر دو staging از یک snapshot، verify، publish و ثبت run status؛ API/BI هنگام publish وضعیت را مشخص کند. |
| P1 | `pipeline_metrics` append است و retry ممکن است تکرار بسازد؛ late ستون ندارد. | run ID ثابت + یک رکورد خلاصه نهایی، یا unique key منطقی؛ افزودن late_rows/epoch/raw hash/watermark و history diff پس از توافق. |
| P0 | Append پنجره‌های انتهایی replay محدود و Fixture را ممکن است منتشر نکند. | diff پوشش بسته‌شده و tail جدا؛ fixture quality evidence، Final کامل از Batch. |
| P1 | داشبورد Final پیش از reconcile خالی است؛ refresh 5s مسئله زمان تاریخی را حل نمی‌کند. | Live از stream، Final از final، بازه absolute UTC، برچسب وضعیت. |
| P1 | SQL اولیه GRANT همه جداول به spark_writer و Grafana گسترده است. | writer جدا برای stream/batch، reader برای view؛ مدیر DB staging/publish؛ API read-only. |
| P1 | نسخه‌های ادعایی `26.8.55.16`, Grafana `13.3.1`, plugin `4.25.0` در v2 از نظر pull و smoke test تایید نشده‌اند؛ ادعای LTS ماه‌های ۳ و ۸ هم بدون مرجع قطعی است. | پین نسخه واقعی موجود + digest/ثبت pull، تست driver و provisioning؛ تگ latest نزنید. |
| P2 | RAM/سرعت بکاپ تخمینی، مقایسه FINAL بدون FINAL ممکن است خروجی نابرابر بدهد. | اندازه‌گیری واقعی و مقایسه فقط روی خروجی معادل؛ Parquet vs JSONL.gz برای benchmark اجباری مناسب‌تر است. |

مهم: این سند قرارداد فعلی را نگه داشته تا تیم به‌سرعت کار کند؛ تغییر revision/constraint/ستون‌های اضافی migration پیشنهادی است و در SQL تحویلی وجود ندارد. پیش از تغییر اسکیما همه اعضا توافق کنند.

## ۵. اسکیما و قرارداد نوشتن

### ۵.۱. وضعیت اسکیما `01_init.sql` (نسخه ۱.۴)

در هر سه دیتابیس ساختار یکسان: ۶ جدول اصلی + ۱ جدول Batch stage + ۱ جدول live_alert_control + ۱۰ ویو (۲۴ جدول و ۳۰ ویو در کل، پیش از staging موقت). `ORDER BY` در ClickHouse کلید مرتب‌سازی و مبنای replacement است، unique constraint تراکنشی نیست. ستون‌های پر تکرار `LowCardinality(String)` دیکشنری دارند؛ کارایی بسته به workload؛ `UInt64` برای counts و `Bool` برای active. Partitioning، Distributed و Replicated برای ۲۰k KPI لازم نیست. برای توسعه طولانی می‌توان ماهانه partition کرد، اما یک کلید باید در یک partition بماند.

| جدول | موتور / کلید | مالک نوشتن | مصرف |
|---|---|---|---|
| dim_cells | ReplacingMergeTree(updated_at) / cell_id | DB | Spark/API/Grafana |
| kpi_cell_minute_stream | ReplacingMergeTree(updated_at) / cell_id, window_start | Streaming | live, diff |
| kpi_cell_minute_batch | MergeTree / cell_id, window_start | DB publish از Batch stage | مرجع |
| kpi_cell_minute_batch_stage | MergeTree / cell_id, window_start | Batch writer تحت قفل | موقت، بدون reader عمومی |
| kpi_cell_minute_final | ReplacingMergeTree(updated_at) / cell_id, window_start | DB reconciliation | final API/BI |
| cell_alerts | MergeTree / window_start, cell_id | DB | alerts |
| pipeline_metrics | MergeTree / recorded_at, pipeline_type | هر job با مجوز محدود | observability |
| live_alert_control | MergeTree / revision | ناشر واحد Driver/orchestrator | frontier تأییدشده، lifecycle، freshness |

سه جدول KPI هشت ستون مشترک اجباری برای ارسال دارند:

| ستون | Spark | ClickHouse | معنی |
|---|---|---|---|
| cell_id | StringType | String | شناسه |
| window_start | TimestampType | DateTime('UTC') | ثانیه ۰۰ |
| region_id | StringType | LowCardinality(String) | از inventory |
| completed_cnt | LongType | UInt64 | C |
| dropped_cnt | LongType | UInt64 | D |
| failed_cnt | LongType | UInt64 | F |
| established_cnt | LongType | UInt64 | C+D |
| total_attempts | LongType | UInt64 | C+D+F |

تمام هشت ستون non-null. Spark Long signed است؛ count منفی یا بیش از signed range پذیرفته نیست (داده پروژه بسیار کمتر است). `drop_rate,fail_rate Nullable(Float64) MATERIALIZED` و `threshold_breach_flag UInt8 MATERIALIZED` را ارسال نکنید تا ClickHouse خودش حساب کند. `updated_at DateTime64(3,'UTC') DEFAULT now64(3)` برای stream/final، `computed_at` برای batch. `source LowCardinality(String)` فقط final و مالک DB صریحاً streaming/reconciled را تعیین می‌کند (CHECK). هیچ تیم Spark به final/alerts ننویسد. در JDBC explicit select و append؛ از overwrite استفاده نکنید (ممکن است جدول Drop/Recreate شود). برای connector منتخب smoke test روی Bool، UInt64، UTC، MATERIALIZED و DEFAULT الزامی.

نمونه واقعی dev برای CELL0001 دقیقه 00:02: `C=23,D=1,F=1,established=24,total=25,drop=4.1666667%,fail=4%`:

```sql
INSERT INTO telecom_dev.kpi_cell_minute_stream
(cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts)
VALUES ('CELL0001','2026-01-01 00:02:00','R1',23,1,1,24,25);
```

این مثال را فقط در محیط تست خالی اجرا کنید؛ نباید وارد داده اصلی به‌عنوان رکورد اضافی شود.

### ۵.۲. تشریح ReplacingMergeTree و FINAL

در MergeTree هر insert یک یا چند part می‌سازد. Merge پس‌زمینه نسخه‌های هم‌کلید را در ReplacingMergeTree حذف می‌کند؛ زمان آن تضمین نشده. `SELECT ... FINAL` در خواندن جایگزینی منطقی انجام می‌دهد و داده دیسک را الزاماً بازنویسی نمی‌کند. از `OPTIMIZE FINAL` در هر batch استفاده نکنید. مثال فرضی Update: snapshot اول C20,D5,F1 و دوم C30,D15,F2؛ خروجی منطقی C30,D15,F2 است نه جمع C50,D20,F3. در Append عادی، retry همان پنجره باید snapshot یکسان بدهد، نه شمارنده متفاوت. `FINAL` فقط جدیدترین نسخه بر اساس version را انتخاب می‌کند؛ timestamp هم‌ارزش/نسخه قدیمی با زمان درج جدید مشکل‌ساز است. برای اجرای فعلی ترتیبی و تک‌نویسنده، retry همان snapshot و عدم replay همزمان شرط قرارداد است. پیشنهاد قوی‌تر برای migration: `revision UInt64` یکتا/monotonic در هر کلید و در retry ثابت، با epoch namespace و batch_id؛ replay جدید در staging از صفر، نه reset revision روی مقصد قبلی. `updated_at` همچنان برای audit بماند. این migration نیازمند DDL جدید و هماهنگی تیم است.

### ۵.۳. ویوها

ویوهای افزوده ۱.۴: `v_alert_run_state` (آخرین revision)، `v_kpi_stream_published` (تا cutoff تأییدشده)، `v_alerts_stream` و `v_alerts_final` (دقایق run متوالی)، `v_active_alerts` (وضعیت هر cell و آخرین تصمیم شناخته‌شده)، `v_alert_history` (یک سطر در هر incident نهایی). Live dashboard از published view و Alert Rule از network_value در active view می‌خواند؛ audit از v_kpi_stream بدون محدودیت cutoff. فرهنگ داده metadata و state در runbook آمده است.

`v_kpi_stream` و `v_kpi_final` با FINAL؛ `v_reconciliation_diff` اختلاف پیش از اصلاح stream/batch؛ `v_final_diff` اختلاف final/batch پس از اصلاح. در SQL نسخه ۱.۳ `UNION ALL` + GROUP BY + `countIf` + `uniqExact` برای شناسایی missing/extra/duplicate logical و اختلاف C/D/F/region و denominators استفاده شده و به `join_use_nulls` وابسته نیست. ویوهای diff نسخه ۱.۳ denominatorها را هم می‌سنجند؛ نرخ‌ها materialized تابع قطعی شمارنده‌ها هستند؛ کنترل زیر برای اطمینان همچنان لازم است. در زمانی که Batch منتشر نشده diff معنا ندارد. پس از اصلاح، v_final_diff باید خالی باشد اما v_reconciliation_diff ممکن است عمداً ناتهی باقی بماند (مدرک داده دیررس و tail طبیعی Append).

```sql
-- روی هر جدول منطقی قبل از publish، {db/table} جایگزین واقعی شود
SELECT count() AS bad_rows FROM telecom_dev.v_kpi_stream
WHERE established_cnt != completed_cnt + dropped_cnt
   OR total_attempts != completed_cnt + dropped_cnt + failed_cnt
   OR toUnixTimestamp(window_start) % 60 != 0
   OR total_attempts = 0
   OR (isNull(drop_rate) != (established_cnt = 0))
   OR (established_cnt > 0 AND abs(drop_rate - 100.0*dropped_cnt/established_cnt) > 1e-9)
   OR (isNull(fail_rate) != (total_attempts = 0))
   OR (total_attempts > 0 AND abs(fail_rate - 100.0*failed_cnt/total_attempts) > 1e-9);
```

### ۵.۴. متریک‌ها و Trace

`pipeline_metrics` فعلی: run_id String، pipeline_type LowCardinality(String)، input_rows/valid_rows/duplicate_rows/rejected_rows Nullable(UInt64)، duration_sec Float64، status LowCardinality(String)، kafka_lag Nullable(UInt64)، recorded_at DateTime64(3,UTC) default. یک رکورد خلاصه برای هر اجرای منطقی، نوع streaming/batch/reconciliation (fixture با DB جدا) و status SUCCESS/FAILED؛ در جریان طولانی progress log جدا. `valid_rows` را unique accepted تعریف کنید (قبل از حذف late) و `input=valid+duplicate+rejected` در شرایط تک‌دلیل. `late_rows` زیرمجموعه معتبر و جدا در evidence JSON؛ `accepted_for_kpi=valid-late` فقط وقتی late شمارش دقیق رویداد یکتا ثبت شده؛ در Append این عدد لزوماً با SUM attempts منتشرشده برابر نیست، چون tail هنوز pending است. lag backlog offset نه delay زمانی؛ batch lag=NULL. برای state operator droppedRows metrics به تنهایی شمارنده یکتای کل late فرض نشود. اگر شمارش قطعی نیست DB مقدار NULL و در log دلیل ثبت شود. run metrics با retry نباید SUM خام شود. برای ردیابی event، raw file/line یا topic-partition-offset، event_id، outcome، window key، وضعیت validation و sink snapshot ثبت یا قابل بازسازی باشد. جدول raw در ClickHouse اجباری نیست؛ آرشیو خارجی کافی و سبک‌تر است.

### ۵.۵. تکمیل فرهنگ داده کل دیتابیس و SQL v1.3

### تغییرات اجرایی نسبت به 01_init.sql اولیه

در نسخه ۱.۴ کنار این سند، `01_init.sql` آمادهٔ **راه‌اندازی تازه** است. ۳ دیتابیس با ENGINE=Atomic، ۸ جدول فیزیکی + ۱۰ view برای هر DB. شرح تغییرات نسخه ۱.۳ در ادامه همچنان معتبر است مگر صراحتاً در ۱.۴ اصلاح شده باشد. سایر stagingها (Replay/Final/Alerts) به درخواست مالک DB ساخته می‌شوند. کلید و موتور اصلی جدول‌ها حفظ شده‌اند. این تغییرات هنوز مصوب تیم یا تست end-to-end نیستند.

| تغییر | علت / اثر |
|---|---|
| `COMMENT` برای تمام ستون‌های جدول‌ها | Data dictionary داخل DB (`system.columns.comment` و `DESCRIBE TABLE`)؛ متن انگلیسی فنی، توضیح فارسی در MD. |
| `MATERIALIZED` به جای DEFAULT در `drop_rate` و `fail_rate` | فقط DB نرخ را محاسبه کند؛ هشت ستون اجباری بدون تغییر. viewهای Stream و Final projection صریح دارند. |
| `CHECK` روی کلید nonempty، alignment دقیقه، دو denominator و total مثبت | کنترل سریع invariant؛ جایگزین کنترل dedup، uniqueness، inventory و scope نیست. |
| `kpi_cell_minute_batch_stage` | جدول واقعاً ایجاد می‌شود؛ مالک DB stage خالی و قفل را تضمین، کنترل و EXCHANGE می‌کند. |
| `source` نهایی بدون DEFAULT و با CHECK | DB owner باید منشأ را صریحاً تعیین کند؛ جلوگیری از برچسب streaming پیش‌فرض اشتباه. |
| `pipeline_metrics` چهار count nullable، نوع/status با CHECK | unknown با صفر جایگزین نشود؛ در fixture همان نوع streaming/batch، جداسازی در DB. counts قابل مقایسه باید جمع صحیح داشته باشند. |
| diff views | denominatorها در comparison، ستون‌های جمع آنها و region_variants؛ نرخ‌ها تابع قطعی counts هستند و جدا در invariants بررسی می‌شوند. |
| alert CHECK | threshold و حداقل طول run بررسی می‌شود؛ SQL ایجاد alert مسئول اثبات adjacency است. |

`CREATE TABLE IF NOT EXISTS` migration نیست و `CREATE OR REPLACE VIEW` ممکن است view موجود را عوض کند. **روی volume موجود بی‌محابا اجرا نکن**؛ ابتدا backup و restore آزمایشی، سپس migration کنترل‌شده یا volume جدید و انتقال داده با لیست explicit و validation. از `docker compose down -v` برای اعمال تغییرات استفاده نکن؛ داده را پاک می‌کند. در fresh init، SQL بدون credential است و کاربران/GRANTها از اسکریپت جدا تنظیم می‌شوند. Spark writers فقط INSERT در مقصد خود و metrics و SELECT لازم دارند. `insert_allow_materialized_columns` خاموش بماند. 

### فرهنگ ستون‌های غیر KPI (مالک DB)

**dim_cells**: یک سطر منطقی در هر cell_id؛ بارگذاری inventory پیش از Spark؛ ReplacingMergeTree(updated_at)، برای lookup منطقی FINAL. اطلاعات cell ثابت و hash inventory ثبت شود. 

| ستون | ClickHouse | منشأ و تعریف | مثال / کنترل |
|---|---|---|---|
| `cell_id` | String | inventory CSV، کلید سلول | CELL0001؛ nonempty و unique در snapshot |
| `region_id` | LowCardinality(String) | inventory CSV، منطقه سلول | R1؛ nonempty، یک منطقه برای cell |
| `technology` | LowCardinality(String) | inventory CSV، فناوری | 4G/5G؛ مقادیر baseline؛ نه KPI outcome |
| `capacity_mbps` | UInt32 | inventory CSV، ظرفیت اسمی به Mbps | 200؛ ظرفیت نه نرخ مصرف لحظه‌ای؛ unsigned و schema درست |
| `active` | Bool | inventory CSV، پرچم فعال بودن | true؛ در baseline همه true؛ فیلتر تماس نیست |
| `updated_at` | DateTime64(3,'UTC') | DB default زمان درج و نسخه replacement | timestamp UTC؛ Spark ارسال نمی‌کند |

**cell_alerts**: یک ردیف به ازای هر دقیقه qualifying در یک run متوالی حداقل دو دقیقه‌ای؛ نه یک ردیف برای کل incident. مالک DB از Final می‌سازد، Spark نباید بنویسد. کلید مرتب‌سازی `(window_start,cell_id)`، MergeTree؛ publish snapshot با stage و کنترل uniqueness. 

| ستون | نوع | نحوه تولید و کنترل | مثال |
|---|---|---|---|
| `cell_id` | String | از Final، سلول اختلال | CELL0002 |
| `region_id` | LowCardinality(String) | از Final همان پنجره | R2 |
| `window_start` | DateTime('UTC') | ابتدای دقیقه qualifying | 2026-01-01 00:07:00 |
| `drop_rate` | Float64 | نرخ همان پنجره در Final؛ `established>=15` و `5*D>established`؛ nonnull >20 | dev 13/24×100≈54.1667 |
| `established_cnt` | UInt64 | C+D از Final؛ حداقل 15 | dev 24 |
| `run_start` | DateTime('UTC') | اولین دقیقه run متوالی همان سلول؛ gap run را قطع می‌کند | dev 00:05 |
| `run_windows` | UInt64 | تعداد کل دقیقه‌های run، یکسان در همه ردیف‌های همان run، نه شمارنده تجمعی | 4 |
| `detected_at` | DateTime64(3,'UTC') | DB default زمان تولید snapshot هشدار؛ نه زمان رخداد | زمان درج UTC |

فقط runهای با حداقل ۲ دقیقه متوالی وارد جدول شوند. incident count = `uniqExact(tuple(cell_id,run_start))`، تعداد سطرها = alert windows. داده dev و standard هرکدام ۸ پنجره و ۲ incident. مثال سلول CELL0002 در dev چهار دقیقه 00:05–00:08؛ زمان‌های فوق UTC. `source` در Final فقط منشأ تطبیق است، نه اثبات اجرای موفق Stream. 

**ویوها**: `v_kpi_stream` و `v_kpi_final` شامل ۸ ستون اصلی، دو نرخ و timestamp؛ Final علاوه بر آن `source`. viewهای diff هر سطر یک کلید اختلاف (`cell_id`,`window_start`)؛ `in_stream`/`in_final` و `in_batch` تعداد سطر منطقی در طرف‌ها (۰ یعنی absent، ۱ انتظار عادی)؛ `stream_completed`/`final_completed`, `batch_completed` و مشابه `*_dropped`, `*_failed`, `*_established`, `*_attempts` مجموع شمارنده‌های طرف مربوط؛ absence با count side معلوم می‌شود نه با صفر sum؛ `region_variants` تعداد regionهای distinct بین سطرهای موجود. `uniqExact` روی tuple region و counts اختلاف را تشخیص می‌دهد، حتی اگر مجموع جهانی برابر باشد. Diff قبل از publish Batch معتبر نیست، و after Final باید صفر باشد. اختلاف raw Stream را با نوشتن Batch در Stream پنهان نکن.

### Smoke-test الزامی SQL تازه و قرارداد

1. روی volume/ClickHouse تازه، نسخه pinned را اجرا و `01_init.sql` را apply کن. `SELECT version(),timezone()`، `SHOW CREATE TABLE` برای هر جدول و `SELECT database,name,engine FROM system.tables WHERE database IN (...)`؛ در هر DB باید ۸ جدول و ۱۰ View باشد (قبل از ساخت stagingهای اضافی). در `system.columns` comment، type، default_kind و default_expression را بررسی کن؛ نرخ‌ها و threshold_breach_flag MATERIALIZED، timestampها DEFAULT، source بدون DEFAULT.
2. با داده آموزشی در محیط ایزوله (fixture آزمایشی تازه، نه DB اصلی) درج ۸ ستون نمونه زیر و خواندن `v_kpi_stream`. سپس درج duplicate عیناً و انتظار یک سطر منطقی؛ invalid denominator/دقیقه/total صفر باید خطا بدهند. درج مستقیم rate با materialized flag خاموش باید رد شود. این آزمون‌ها را جدا اجرا کن، خطای مورد انتظار را PASS ثبت کن؛ در یک multiquery که با خطا متوقف می‌شود همه تست‌ها اجرا نمی‌شوند.
3. Batch stage: درج دو سطر نمونه، شمارش و unique keys و rate explicit؛ EXCHANGE در DB Atomic فقط با تأیید owner؛ stage قدیمی را تا verification حفظ کن. با تغییر یک شمارنده و denominator در نمونه Batch، diff view باید یک کلید اختلاف بدهد؛ با Final بازسازی‌شده مطابق Batch، `v_final_diff` صفر. Fixture واقعی سپس در محیط پاک اجرا شود.
4. آزمون JDBC با نسخه connector انتخابی، UTC، UInt64، String/LowCardinality، NULL metric و MATERIALIZED، explicit column list؛ همان کاربر محدود، نه admin. در Spark قبل از write، schema validator قرارداد را فراخوانی کن. اگر JDBC با materialized metadata مشکل داشت، کانکتور سازگار یا HTTP با لیست ستون explicit انتخاب و دوباره تست کن؛ نرخ‌ها را به خروجی Spark اضافه نکن.
5. تست Backup Native با explicit columns بدون materialized؛ نرخ‌ها هنگام restore دوباره محاسبه می‌شوند؛ compare منطقی per-key، rates و source. آزمون کنترل ACL/GRANT روی stage و viewها بعد از EXCHANGE هم لازم است؛ مجوزها را بعد از swap بررسی کن. این فایل SQL در محیط فعلی server اجرا نشده است؛ نتیجه PASS را بعد از اجرای واقعی ثبت کن.

```sql
-- Only in a fresh disposable fixture database
INSERT INTO telecom_fixture.kpi_cell_minute_stream
(cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts)
VALUES ('CELL0001','2026-01-01 00:02:00','R1',1,1,1,2,3),
       ('CELL0001','2026-01-01 00:03:00','R1',0,0,1,0,1);
SELECT cell_id,window_start,drop_rate,fail_rate
FROM telecom_fixture.v_kpi_stream ORDER BY window_start;
-- expected: 50 / 33.3333; NULL / 100
-- Run independently: expected error (established count mismatch)
INSERT INTO telecom_fixture.kpi_cell_minute_stream
(cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts)
VALUES ('CELL0001','2026-01-01 00:04:00','R1',1,1,1,3,3);
```

مرجع رسمی SQL: [CREATE TABLE / column definitions](https://clickhouse.com/docs/sql-reference/statements/create/table)، [EXCHANGE](https://clickhouse.com/docs/sql-reference/statements/exchange)، [ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree). اصلاحات فوق پیشنهاد مهندسی ما هستند، نه الزامات اضافه PDF. 

### ۵.۶. فرهنگ داده کامل KPI و مثال از خام تا مقصد — نسخه ۱.۳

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

#### ستون‌هایی که Spark نباید ارسال کند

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

### ۵.۷. فرهنگ داده و اندازه‌گیری `pipeline_metrics` — نسخه ۱.۳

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

برای ثبت run summary، پس از failure درج مبهم ابتدا DB owner وجود `(pipeline_type,run_id)` را بررسی کند؛ اگر همان payload ثبت شده دوباره insert نکند. اگر payload متفاوت یا چند سطر موجود است، reconcile دستی و evidence؛ `ReplacingMergeTree` روی metrics نداریم، MergeTree تاریخچه را نگه می‌دارد. پنل Grafana جمع retryهای فیزیکی را به عنوان تعداد اجرا نشان ندهد؛ duplicate run را جدا flag کند.

```sql
SELECT pipeline_type,run_id,count() AS copies
FROM telecom_fixture.pipeline_metrics
GROUP BY pipeline_type,run_id HAVING copies > 1;
```

اقلام evidence غیرستونی: `dataset`, `raw_snapshot_id`, `inventory_hash`, scope start/end UTC، زمان واقعی شروع/پایان، `run_id`, job attempt/restart IDs، `input/output` hash، validation counts و reason، Spark version/config، خروجی per-key، status و PASS/FAIL مستقل، برای Streaming target/processed offsets, watermark, progress, late/coverage؛ برای Batch مسیر staging، count/sums/unique keys و نتیجه publish. CSV/JSONL/Parquet نام‌گذاری شده با run_id حفظ شود؛ اطلاعات شخصی/رمز در log ممنوع. 

## ۶. قرارداد جریان، Replay و Batch

### ۶.۱. Streaming (جزئیات در سند 01)

نام‌های پیشنهادی نسخه ۱.۱: `cdr.raw.v1.dev`, `cdr.raw.v1.standard`, `cdr.raw.v1.fixture` (در گزارش جدید فقط نام پایه `cdr.raw.v1` آمده؛ suffix برای جداسازی داده است و باید توافق شود). key=cell_id؛ Kafka ترتیب offset در هر partition را نگه می‌دارد نه event-time. نرخ Producer و محدوده offset و hash raw snapshot را ثبت کنید. Spark/PySpark 3.5.6 + Java 17 + Scala 2.12 و `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6` کاندید تیم. `startingOffsets=earliest` فقط هنگام checkpoint جدید اثر دارد؛ `failOnDataLoss=true`، `maxOffsetsPerTrigger=50000` نقطه شروع، ۸ shuffle partition و ۱۲ Kafka partition نقطه شروع بنچمارک. Checkpoint durable مستقل برای KPI و quarantine و dataset/run؛ در محیط چند Worker مسیر مشترک و قابل دسترس لازم است، volume محلی یک ماشین لزوماً کافی نیست.

مسیر اصلی پیشنهادی جدید: explicit parse/validation + lookup ثابت region → `withWatermark('end_ts','5 minutes')` → `dropDuplicatesWithinWatermark(['event_id'])` → `groupBy(cell_id, region_id, window(end_ts,'1 minute'))` → `outputMode('append')` → synchronous `foreachBatch` → ClickHouse JDBC یا connector سازگار. Quarantine از مسیر مستقل با checkpoint مستقل، ثبت topic/partition/offset و retry-safe. Spark 3.5.6 chaining چند stateful operator را در Update/Complete پشتیبانی نمی‌کند؛ Append آن محدودیت خاص را ندارد، اما اجرای query دقیق، watermark propagation، late و restart باید تست شود. correctness check را خاموش نکنید. Dedup bounded است، نه تضمین سراسری برای duplicate بعد از eviction؛ raw archive و Batch مرجع مستقل‌اند. اگر نیاز قطعی به KPI پنجره باز یا query Append ناموفق بود، گزینه جایگزین: query A dedup → append به clean Parquet durable → query B watermark+aggregation Update، checkpoint جدا و drain هر دو؛ نیاز به کنترل ترتیب file arrival و منابع اضافی. دو مسیر را همزمان به یک جدول ننویسید.

۵ دقیقه Watermark نقطه شروع مشترک است (dev 239s و standard 119s دیررسی در فایل؛ Kafka multi-partition و trigger می‌تواند توزیع واقعی را تغییر دهد). زمان رویداد نه wall clock. Append تنها snapshot کامل پنجره بسته‌شده را می‌فرستد؛ برای 00:10–00:11، event-time باید تقریباً به 00:16 برسد و Spark watermark را در trigger مناسب اعمال کند. `foreachBatch` at-least-once است؛ synchronous write، propagate error، یک writer، retry همان snapshot و عدم replay همزمان. `FINAL` فقط نسخه منطقی کلید را برمی‌گرداند و event dedup نیست. هیچ delta نفرستید.

**پایان Replay و معیار صحت:** Producer پایان و offset نهایی هر partition را ثبت کند؛ drain یعنی query موفق offsetهای هدف را پردازش کرده، sink موفق و آخرین watermark مؤثر/closed cutoff ثبت شده است. `Trigger.AvailableNow` در صورت تست می‌تواند drain ورودی محدود را کمک کند ولی ساعت event-time را جلو نمی‌برد. با توقف event-time، آخرین حدود ۵–۶ دقیقه (ممکن است با trigger/watermark متفاوت باشد) در Append خارج نمی‌شود؛ sleep یا lag صفر آن را حل نمی‌کند. در baseline dev 400 و standard 20000 پنجره تعداد مرجع Batch/Final کامل‌اند، نه الزام Stream خام. برای پنجره‌هایی که end <= watermark مؤثر و فرصت emit دارند، exact key/counters/region با Batch همان raw snapshot مقایسه شود؛ missing tail خارج cutoff به عنوان `PENDING_WATERMARK` جدا، نه فقدان داده. missing closed، extra key، mismatch closed باید توضیح/رفع شود؛ برای late عمدی تنها اختلاف مورد انتظار را ثبت کنید. گزارش closed cutoff از progress+drain به دست آید و اگر نامعلوم است تست PASS اعلام نشود. پس از Reconciliation Final تمام پنجره‌ها و شمارنده‌ها را دقیقاً از Batch پوشش دهد، بدون دستکاری جدول Stream. Replay مجدد از raw در staging/DB ایزوله با checkpoint تازه، همان input order/offset policy، منابع و trigger ثابت؛ exact comparison روی scope مشترک بسته‌شده و گزارش tail، سپس publish کنترل‌شده. اگر پوشش لازم در دو replay متفاوت است آن را جدا گزارش کنید، نه صرفاً مقایسه intersection و اعلام PASS.

Fixture: ۵ input، ۱ unique valid، ۱ duplicate، ۳ rejected. تنها یک رخداد معتبر معمولاً پنجره را در Append نمی‌بندد؛ صفر سطر Stream در این تست failure نیست اگر progress/validation تأیید و Batch/Final یک تلاش را نشان دهد. برای اثبات sink با داده test-only کافی، آزمون جدا با رخدادهای معتبر جلوبرنده و reference متناظر؛ هرگز sentinel نامعتبر، timestamp ساختگی در baseline یا پیام افزودنی بدون raw متناظر وارد main نکنید.

Late test: dev ایزوله، پس از بسته‌شدن و emit پنجره 00:02 و مشاهده watermark مؤثر از 00:03، رکورد `LATE0001` CELL0001 end_ts=00:02:30، start_ts=00:02:00، DROPPED را در Kafka و raw مشتق‌شده اضافه کنید. Stream پنجره بسته‌شده C23,D1,F1، Batch C23,D2,F1، established=25,total=26,drop=8%,fail≈3.8461538%. کل dev Batch/Final attempts=10001، D=248. انتظار یک mismatch عمدی **در بخش بسته‌شده** به‌علاوه tail مورد انتظار، Final diff=0. progress و state operator metrics و actual diff لازم؛ صرف sleep تضمین drop نیست. baseline دست‌نخورده. Restart همان checkpoint با کرش controlled و replay تازه جدا، uniqueness و equality scope بسته‌شده قبل از reconcile اجباری. در نبود شواهد، خطا را Batch پوشانده و PASS اعلام نکنید.

### ۶.۲. Batch مستقل (جزئیات در سند 02)

از raw archive یا Parquet مشتق‌شده همان snapshot بخواند، نه KPI Stream یا clean stream؛ explicit schema/validation/dedup یکسان، بدون Watermark؛ همه رخداد معتبر یکتا از جمله late محاسبه می‌شوند. در Spark SQL: `date_trunc('minute', end_ts)`, `GROUP BY cell_id, region_id, window_start`, `SUM(CASE WHEN outcome=... THEN 1 ELSE 0 END)`؛ شمارنده‌ها Long. قبل از publish خروجی محلی/PARQUET و run metadata حفظ شود. DB مسئول تضمین staging خالی و قفل (`kpi_cell_minute_batch_stage` از پیش ایجاد شده)، grant INSERT روی آن؛ Batch writer فقط append. هر retry کل run را با staging تازه آغاز کند، نه append به run ناقص. هیچ writer دیگری نباید staging را همزمان استفاده کند. نام staging ثابت با قفل اجرا یا suffix run ID کنترل‌شده. موفقیت job، تعداد، unique key، محاسبات و region check پس از نوشتن بررسی و سپس در DB Atomic `EXCHANGE TABLES` اجرا شود. خطای میانه به جدول منتشرشده آسیب نمی‌زند. در نبود staging، `TRUNCATE + append` فقط در تست اختصاصی، با مجوز DB و بدون reader در زمان اجرا؛ نه راه اصلی.

## ۷. Reconciliation، Backfill و Alert

مسئول پیشنهادی اجرا DB، با هماهنگی Batch (اسکریپت Bash یا Airflow از نظر PDF هر دو مجاز). برای حجم کوچک فعلی بازسازی کامل یک dataset ساده‌تر از اصلاح جزئی است. Backfill محدود در آینده باید همه پنجره‌های خارج scope را بدون تغییر نگه دارد؛ scope به دقیقه کامل aligned باشد و هشدار نزدیک مرز با همسایه‌ها recompute شود. اکنون فقط full dataset publish. ترتیب:

1. قفل run و توقف writerهای متداخل؛ raw snapshot id/sha، offset پایان، stream drain، batch success را ثبت کنید. اطمینان از اینکه هر دو روی یک scope هستند.
2. staging Batch را validate کنید: count برابر تعداد logical windows (برای baseline مقادیر مرجع)، count=uniqExact(tuple(cell_id,window_start))، SUM attempts برابر accepted raw و شمارنده‌های outcome، region درست، timestamp در scope. هیچ duplicate logical، missing key یا out-of-range. تنها count>0 کافی نیست؛ برای آزمایش dataset خالی تصمیم صریح بگیرید. publish Batch بعد از validation.
3. `SELECT * FROM db.v_reconciliation_diff` را با نام run export کنید؛ missing/extra/count mismatch را جدا گزارش دهید. query invariants بخش ۵ و exact equality denominators را نیز اجرا کنید. در baseline انتظار صفر در scope بسته‌شده است؛ tail باز را جدا گزارش کنید. در late انتظار یک اختلاف عمدی در scope بسته‌شده و tail احتمالی است. export خام diff را هم حفظ کنید.
4. `final_new` از Batch ساخته شود و با LEFT JOIN Stream منطقی source تعیین گردد. پنجره stream-only در final نمی‌ماند. بررسی exact diff روی staging و batch قبل از publish؛ count و مجموع‌ها و key uniqueness. سپس در همان maintenance gate، بعد از انتشار و بررسی Final، اسکریپت publish_final_alerts.sh را برای ساخت alerts_new از v_alerts_final اجرا کنید (یا قبل از swap با الگوریتم یکسان از final_new بسازید).
5. publish هر دو با EXCHANGE (Atomic DB) در critical section؛ ابتدا Final سپس Job تاریخچه هشدار در ۱.۴؛ ثبت run status. چون هر swap اتمیک فقط در سطح همان جدول است، دو جدول باهم اتمیک نیستند؛ reader در فاصله publish باید وضعیت «در حال تطبیق» یا خواندن snapshot قبلی داشته باشد. در MVP اجرای reconciliation در maintenance window قابل قبول است. جدول قبلی تا verification برای rollback نگه داشته شود.
6. `v_final_diff` صفر و invariants صفر، alerts verify؛ `v_reconciliation_diff` لزوماً صفر نمی‌شود. اختلاف قبل و بعد در evidence جدا بماند. برای اجرای دوباره، تعداد پنجره و جمع‌ها ثابت، نه اینکه timestamp audit حتماً یکسان باشد.

نمونه طبقه‌بندی diff با ویوی فعلی؛ مقدار پارامتر `cutoff` را از metadata run واقعی (watermark مؤثر پس از drain) بگیرید؛ این کوئری صرفاً گزارش است و جدول را تغییر نمی‌دهد. اگر cutoff نامعلوم است گزارش PASS ممنوع. موارد closed اختلاف region/counters را هم شامل می‌شوند (ویو فعلی این اختلاف را تشخیص می‌دهد). مقدار `PENDING_WATERMARK` فقط وقتی Batch دقیقاً یک سطر دارد و Stream هیچ سطری ندارد و انتهای پنجره بعد از cutoff است؛ سایر اختلاف‌ها جدا بررسی شوند.

```sql
WITH {cutoff:DateTime('UTC')} AS cutoff_utc
SELECT multiIf(
    in_stream = 0 AND in_batch = 1 AND window_start + INTERVAL 1 MINUTE > cutoff_utc,
    'PENDING_WATERMARK',
    in_batch = 0, 'EXTRA_STREAM',
    in_stream = 0 AND in_batch = 1, 'MISSING_CLOSED',
    in_batch != 1 OR in_stream != 1, 'INVALID_KEY_COUNT',
    'VALUE_MISMATCH') AS diff_class,
    count() AS windows
FROM telecom_dev.v_reconciliation_diff
GROUP BY diff_class ORDER BY diff_class;
```

نمونه invocation با `clickhouse-client --param_cutoff='2026-01-01 00:14:59' --query ...` صرفاً مثال پارامتر است؛ از timestamp واقعی run استفاده کنید. در تست late، `VALUE_MISMATCH` مورد انتظار برای LATE0001 جدا مستند شود. علاوه بر diff، پوشش همه کلیدهای Batch را در محدوده بسته‌شده چک کنید و وجود هر سطر Stream خارج cutoff را نیز با progress بررسی کنید. SQL در محیط CH هنوز اجرا نشده است.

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
-- در همان maintenance gate از Bash task زیر استفاده کن، نه swap دستی بدون validate.
```

```bash
# فقط بعد از انتشار Final معتبر، با قفل reconciliation و توقف writerها:
CH_CONFIG=/secure/client.xml bash publish_final_alerts.sh telecom_dev 400 10000
```

اسکریپت alert stage را می‌سازد، از `v_alerts_final` درج و verify می‌کند و EXCHANGE انجام می‌دهد؛ snapshot قبلی در `alerts_new` باقی می‌ماند. rollback هر دو جدول و gate reader مطابق runbook است. Job با هر Reconciliation اجرا می‌شود؛ لازم نیست همیشه running باشد. برای تولید alert زنده اصلاً این Job اجرا نمی‌شود.

برای diff دقیق staging به‌جای اتکا به sum، از الگوی `UNION ALL` در DDL موجود استفاده کنید، نام final را به final_new تغییر دهید؛ `established_cnt,total_attempts` از نسخه ۱.۳ در `uniqExact` لحاظ شده‌اند. نرخ‌ها را با invariants NULL-safe مقایسه کنید. در SQL `FROM t AS alias FINAL` نه `FROM t FINAL AS alias`. برای نام DB ورودی Bash فقط allowlist `telecom_dev|telecom_standard|telecom_fixture`؛ هیچ نام arbitrary از user input وارد SQL نشود. اسکریپت `set -euo pipefail`، lock (flock)، exit غیرصفر در failure، و نام‌گذاری/پاکسازی staging با سیاست روشن؛ پس از swap rollback table را بلافاصله drop نکنید.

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

فایل SQL اصلی واقعاً داخل بسته وجود دارد؛ سایر اسکریپت‌ها و Compose در Markdown پیشنهاد شده‌اند نه فایل اجرایی تحویل‌شده. DDL init در image official برای initialization اجرا می‌شود؛ روی volume موجود migration لازم است، `IF NOT EXISTS` ساختار موجود را عوض نمی‌کند. رفتار entrypoint نسخه انتخابی را آزمایش کنید. `docker compose down -v` داده‌ها، checkpoint و تنظیمات نام‌گذاری شده را نابود می‌کند؛ فقط محیط تست disposable یا پس از backup و تأیید صریح.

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
GRANT INSERT ON telecom_dev.kpi_cell_minute_stream TO stream_writer;
GRANT INSERT ON telecom_dev.pipeline_metrics TO stream_writer;
GRANT SELECT ON telecom_dev.dim_cells TO batch_writer;
GRANT INSERT ON telecom_dev.pipeline_metrics TO batch_writer;
-- stage از نسخه ۱.۳ در init موجود است:
GRANT INSERT ON telecom_dev.kpi_cell_minute_batch_stage TO batch_writer;
GRANT SELECT ON telecom_dev.dim_cells TO grafana_reader;
GRANT SELECT ON telecom_dev.v_kpi_stream TO grafana_reader;
GRANT SELECT ON telecom_dev.v_kpi_final TO grafana_reader;
GRANT SELECT ON telecom_dev.cell_alerts TO grafana_reader;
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
ch "SELECT count(),uniqExact(cell_id) FROM $db.dim_cells FINAL"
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

۱M raw به حدود ۲۰k KPI تبدیل می‌شود؛ DB single-node کافی. 4GB/2 CPU برای ClickHouse نقطه شروع، در ماشین کم‌رم 2GB پس از اندازه‌گیری. مقدار 0.85 نسبت memory و mark cache 512MB در یادداشت عملیاتی آمده، تضمین OOM نیست. server memory tracker همه overhead و مصرف سیستم را پوشش نمی‌دهد؛ cgroup limit، concurrency، max_memory_usage و cache را با headroom تنظیم کنید. مثال اختیاری برای 4GB:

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
| NOC Live | v_kpi_stream_published, v_active_alerts, v_alerts_stream | پنجره‌های بسته‌شده با Watermark؛ هنوز قابل اصلاح با Batch؛ refresh 5s اختیاری |
| NOC Final | v_kpi_final, cell_alerts, v_alert_history | تحلیل تاریخی تطبیق‌یافته و API؛ snapshot stable |
| Pipeline Quality | pipeline_metrics، diff views، evidence logs، Prometheus | کیفیت، late، lag، قبل/بعد، وضعیت run |

PDF حداقل سه نمودار (تعداد تماس، drop rate، هشدار) می‌خواهد. پیشنهاد: ۶ پنل Final شامل Stat attempts/established، series شمارنده outcome، drop/fail per cell، weighted region، هشدار table، timeline هشدار (state timeline یا bar). Live تعداد/نرخ پنجره بسته‌شده و آخرین closed cutoff/coverage؛ pipeline پنل diff قبل و بعد، rejected/duplicate، duration/lag و وضعیت زیرساخت. از ارائه ۲۰۰ خط هم‌زمان پرهیز؛ region و cell فیلتر. `db` single-value custom فقط `telecom_dev,telecom_standard`؛ fixture در داشبورد آزمون جدا. متغیر region/cell Multi + Include All با custom All خالی تا همه valueها expand شوند (فیلتر SQL quoted). `SELECT DISTINCT region_id FROM ${db}.dim_cells FINAL ORDER BY region_id` و `SELECT DISTINCT cell_id FROM ${db}.dim_cells FINAL WHERE region_id IN (${region:sqlstring}) ORDER BY cell_id`. DB فقط allowlist؛ arbitrary input به identifier نه. اگر پنل API یا frontend جدا دارد پارامترها bind شود.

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
       established_cnt,run_start,run_windows,detected_at
FROM ${db}.cell_alerts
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

Live همان Query ۱ و ۲ با `v_kpi_stream_published` و عنوان Watermark-closed / Not reconciled؛ نبود پنجره باز No data نه صفر، آخرین window و watermark و وضعیت ingest نمایش داده شود؛ لاگ‌های زمان اجرا در dashboard جدا، چون recorded_at تاریخ اجرای فعلی است نه 2026-01-01. برای alert live از `v_active_alerts` و `v_alerts_stream`، نتیجه tentative؛ alert final از `cell_alerts`/`v_alert_history`. Grafana-managed notification rule از `network_value` استفاده می‌کند و هر ۱۰ ثانیه (پیشنهادی) با Pending=0 ارزیابی می‌شود. Rule سلامت جدا؛ data_state نامعلوم/قدیمی را به عنوان healthy نمایش نده. پنل تاریخچه را با Rule جایگزین نکن. Drill-down منطقه به cell و trace link در صورت آماده بودن API. Export JSON و test با volume جدید Grafana، نه حذف volume DB.

API هم‌تیمی: `GET /health` (health حقیقی DB با timeout) و `GET /api/v1/kpi?dataset=dev&region_id=R1&cell_id=CELL0001&from=...&to=...`؛ مسیر/نام پارامتر پیشنهاد است. allowlist dataset، UTC ISO، [from,to)، region/cell optional و paginated محدود. منبع نهایی view؛ درخواست live explicit و response status watermark_closed/reconciled (نام status پیشنهادی؛ زمان cutoff/coverage در metadata)، rate NULL به JSON null نه NaN. endpoint اضافی alerts/trace اختیاری. برای aggregation منطقه همان query weighted و بدون avg. احراز هویت برای دسترسی شبکه بیرونی. عدم final آماده → status مشخص و عدم نمایش نتیجه به‌عنوان قطعی.

### ۹.۴. Prometheus و قرارداد Monitoring با هم‌تیمی

همان Grafana با دو datasource: ClickHouse برای KPI شبکه و run summary/diff، Prometheus برای Kafka/Spark operational time-series. یک Pipeline Quality dashboard با بخش‌های Data Quality و Infrastructure؛ dashboard چهارم اختیاری، نه الزام. Prometheus در profile جدا و شبکه خصوصی؛ datasource URL داخلی مانند `http://prometheus:9090` فقط پس از توافق deployment. پورت exporterها public نشود. از گزارش §۴.۳ این متریک‌ها لازم است؛ نام‌های Prometheus نهایی بسته به JMX exporter/rules هستند، فعلاً معنای metric را قرارداد کنید نه PromQL ساختگی.

| داده | تولیدکننده/مالک | انتظار Grafana |
|---|---|---|
| UnderReplicatedPartitions، OfflinePartitionsCount، ActiveControllerCount، ISR/throughput/request errors، disk usage | Kafka owner، JMX exporter و disk exporter | سلامت broker/controller، under-replicated=0 و active controller=1 در حالت سالم؛ alert disk 70/85% پیشنهادی |
| Kafka backlog واقعی | Streaming/Kafka owner، مقایسه LogEndOffset با end offset آخرین batch موفق برای هر topic/partition | lag per partition و sum، last update، unknown در restart/no progress؛ نه lag consumer group معمولی |
| Spark progress | Streaming owner، StreamingQueryListener + exporter یا JSONL durable | batchId، query name/id، input/processed rate، duration، watermark/max event time، stateOperators.numRowsDroppedByWatermark، sink success |
| Data quality | Streaming/Batch owners → CH run summary و evidence | raw input، accepted unique، duplicate، rejected، late evidence، status، run_id |
| Replay coverage | Streaming owner → DB owner، run metadata | dataset, raw_snapshot_id, run_id, output_mode, end offsets، effective watermark/closed cutoff، sink success، closed/pending/mismatch counts |
| ClickHouse | DB owner، query_log/system.parts و exporter اختیاری | storage/parts، query duration و write errors |

Lag = sum(max(0, LEO_p - processed_next_offset_p)) روی partitionهای یکسان؛ endOffset بعد از batch موفق (exclusive next offset)، نه offset batch در حال اجرا. LEO باید با isolation/read semantics هم‌خوان باشد؛ اگر transaction استفاده شود تفاوت visible end بررسی شود. Spark Kafka source commit استاندارد consumer group ندارد؛ exporter عادی group lag به تنهایی معتبر نیست. داده timestamp UTC، scrape 15s نقطه شروع، labelهای محدود dataset/query/topic/partition/broker؛ event_id یا run_id متغیر را label پرکاردینالیتی نکنید. Spark مالک endpoint/metric mapping و نمونه خروجی و اتصال Prometheus را تحویل دهد؛ DB/Grafana مالک datasource/panel است. ثبت raw progress و timestampها برای replay دفاع لازم است. `numRowsDroppedByWatermark` در operatorها ممکن است دقیقاً برابر تعداد event یکتای دیررس نباشد؛ جمع کور ممنوع. اگر Prometheus به دلیل منابع عقب افتاد، evidence progress JSONL + run summary CH و گزارش lag واقعی باید باقی بماند؛ metric missing را صفر نشان ندهید. DDL فعلی pipeline_metrics بدون ستون watermark و late است؛ فعلاً evidence JSON + Prometheus، migration جدا با توافق (نه تغییر قرارداد ۸ ستون KPI).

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

تکمیلی: مرز دقیقه، FAILED مساوی start/end، صفر مخرج → NULL، exactly 20% بدون هشدار، 14 established بدون هشدار، دو دقیقه qualified با gap هشدار نیست؛ ۲ دقیقه متوالی هست. retry همان snapshot، retry batch failure، staging ناقص نباید publish شود، duplicate با payload متناقض، پنجره اضافه stream در final حذف، missing stream اصلاح، restore exact diff، negative permissions، Grafana UTC filters، API weighted totals. شواهد هر تست `evidence/<dataset>/<run_id>/`، نه فایل اصلی یا secrets. `make verify-all` پیشنهاد برای یک فرمان و CI. گزارش PASS فقط بعد از اجرای واقعی.

### ۱۰.۳. بنچمارک و گزارش نهایی

روی هر دو dataset و منابع ثابت، تگ image/digest، CPU limit/RAM، نوع storage، partition count، rate limit، batch size/trigger، watermark، warm/cold cache، نسخه Spark/JDBC/Java، seed، تعداد دفعات اجرا و زمان شروع/پایان ثبت. نرخ `input_rows / duration_sec` با تعریف دقیق محدوده ingest/processing/end-to-end. CPU و RSS/cgroup peak از sampling دوره‌ای `docker stats` (یک snapshot peak نیست)، فضای disk از volume/files و `system.parts`، query duration و memory از system.query_log. `SYSTEM FLUSH LOGS` در صورت نیاز با admin. داده خام و Parquet را با schema و داده یکسان مقایسه؛ زمان تبدیل را جدا از زمان read ثبت کنید. مقایسه query with FINAL vs without فقط برای نمایش خطر correctness یا زمانی که خروجی دقیقاً برابر است، نه به‌عنوان بهینه‌سازی قابل استفاده. حداقل سه تکرار پیشنهادی، median و range؛ اعداد زیر جای خالی‌اند، نه داده ساختگی.

```sql
SELECT database,table,sum(rows) AS physical_rows,formatReadableSize(sum(bytes_on_disk)) AS disk
FROM system.parts WHERE active AND database LIKE 'telecom_%' GROUP BY database,table;
SELECT query_duration_ms,memory_usage,read_rows,query FROM system.query_log
WHERE type='QueryFinish' AND query ILIKE '%kpi_cell_minute%' ORDER BY event_time DESC LIMIT 20;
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
| Ingestion/HDFS | Producer, Kafka, raw, integrity, lab و Parquet؛ مالک Kafka طبق توافق جدید تیم | topics/manifest/offset + JMX/lag exporter مشترک با Streaming |
| Streaming | validation/dedup/window/watermark/replay/quality + progress exporter | قرارداد 01 + stream table + coverage/metrics |
| Batch | Spark SQL مستقل، reference و evidence | قرارداد 02 + batch stage |
| شما (DB + Grafana) | schema, network/users, stage publish/reconciliation/alert, dashboard, backup | views + Grafana JSON + run evidence |
| API/DevOps/QA | API, Compose integration, CI/K8s, acceptance هماهنگ با همه | health/endpoint/evidence |

نقش پنجم پرحجم است؛ CI/K8s را کوچک نگه دارید، QA مسئولیت مشترک. تقسیم RCA/benchmark بین اعضا؛ هر کس سهم خود را گزارش کند. مالک Reconciliation در این سند DB پیشنهاد شده، چون stage/swap و alerts در DB هستند؛ Batch مسئول صحت input/output و اجرای دوباره job است. توافق روز اول ضروری.

| زمان | کار شما | وابستگی/خروجی Sync |
|---|---|---|
| روز ۱ — Sync 1 | DDL و contracts، pin image smoke، Compose و users، mock data | نام topics, DB, JDBC, checkpoints, staging, API، Append/coverage، exporter ownership و منابع توافق شود |
| روز ۲–۴ | inventory، سه پنل اجباری با mock، SQL alert و diff، backup اولیه | کار موازی، هیچ انتظار برای Spark کامل |
| روز ۵ — Sync 2 | اتصال stream dev، Batch staging dev، Fixture و نخستین publish | dev end-to-end و evidence |
| روز ۶–۷ — Sync 3 | standard، ۲۰k windows، ۲ incident، late/reconcile، backup | exact diff و benchmark اولیه |
| روز ۸–۹ | restart/replay قبل از reconcile، permission RCA، dashboard/JSON، trace و benchmark | تکمیل آزمون‌ها و گزارش |
| روز ۱۰ — Sync 4 | clean deployment تست‌شده، evidence، دفاع | تمرین demo؛ ۲ هفته رسمی حاشیه اطمینان |

Daily sync 15min، تغییر schema فقط با version و اعلام به همه. روز اول تعیین کنید همه روی یک میزبان هستند یا VPN/SSH، نسخه‌ها، checkpoint persistence، مکان raw و stage publish، مالک alert/reconcile و API. Prometheus عملیاتی پیشنهاد نسخه ۱.۱ با مالکیت exporter توسط مسئول هر سرویس؛ در کمبود منابع evidence جایگزین. ارتقاهای optional: cAdvisor، trace endpoint، quarantine/diff dashboard، drill-down و make verify-all؛ به جای صحت اجباری وقت صرف K8s بزرگ یا telemetry نکنید.

### ۱۰.۵. چک‌لیست تحویل سهم شما

- [ ] قراردادهای 01/02 توسط تیم تأیید و نسخه‌گذاری شده‌اند.
- [ ] Compose ثابت، health و DNS، password خارج Git، DB غیرعمومی، data volume پایدار.
- [ ] هر سه DB و ۸ جدول / ۱۰ ویو؛ inventory درست؛ stage lifecycle و grantها.
- [ ] stream logical counts و restart/replay بدون duplicate قبل از reconcile.
- [ ] batch snapshot مستقل، verify+publish، diff final صفر، ۲ incident و ۸ پنجره baseline.
- [ ] live و final و quality dashboard + JSON، فیلتر UTC تاریخی، ۳ نمودار اجباری.
- [ ] fixture و late test ایزوله، backup/restore exact comparison و RCA؛ بنچمارک اندازه‌گیری شده.
- [ ] API health/filter، HDFS/Parquet، CI/K8s lab و trace توسط تیم تکمیل.

### منابع خارجی برای موارد اصلاحی و چک نسخه

- Spark 3.5.8 Structured Streaming (Unsupported Operations، foreachBatch، watermark): https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html
- Grafana ClickHouse data source configuration (HTTP و readonly): https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/
- Grafana troubleshooting: https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/troubleshooting/
- بررسی رفتار FINAL و partها: https://clickhouse.com/resources/engineering/clickhouse-optimize-table-final
- برای بررسی تگ نسخه قبل از pull: https://hub.docker.com/r/clickhouse/clickhouse-server/tags و https://github.com/grafana/grafana/releases و https://grafana.com/grafana/plugins/grafana-clickhouse-datasource/

منابع جدید: گزارش هم‌تیمی `kafka-spark-streaming-rnd-fa(1).md`؛ Spark 3.5.6 https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html و https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html و https://spark.apache.org/docs/3.5.6/api/java/org/apache/spark/sql/streaming/StreamingQueryProgress.html. منابع خارجی برای تکمیل نقاط فنی استفاده شده‌اند. هیچ تست اجرایی Spark/ClickHouse/Grafana، سازگاری تگ خاص، دسترسی VPS یا اندازه‌گیری کارایی انجام نشده است. ابتدا یک dev smoke test واقعی انجام دهید و سپس قرارداد را freeze کنید.

## ۱۱. Runbook هشدار نسخه ۱.۴ (مرجع اجرایی)

- اجرا: Spark در طول Run فعال؛ ClickHouse view معمولی هنگام SELECT محاسبه؛ Grafana server هر ۱۰ ثانیه مستقل از مرورگر ارزیابی می‌کند؛ helper کنترل از progress موفق فراخوانی می‌شود، نه loop جدا؛ Job Final یک بار پس از Reconciliation اجرا می‌شود.
- وضعیت فعلی `alert_value=-1/0/1` در کنار `data_state`؛ Rule شبکه از `network_value` (آخرین تصمیم معلوم) استفاده می‌کند تا stale/gap به recovery کاذب تبدیل نشود. Rule سلامت جدا. Live به Batch وابسته نیست. Replay جدید در مقصد مجزا؛ notificationها در reset اداری pause/mute شوند. برای سرعت Replay تضمین تحویل تک‌تک notificationها نداریم؛ تاریخچه Final کامل حفظ می‌شود.
- **راهنمای کامل**: `03_Alerting_Runbook.md` بخش‌های ۱ تا ۸ شامل SQL کوئری Rule، فیلدهای control، دستور اجرای helper و Job، معماری، تنظیمات contact point و notification policy، state، آزمون‌ها و ترتیب migration. این راهنما بخشی از قرارداد اجرایی ۱.۴ است. `01_init.sql` به تنهایی فقط schema را ایجاد می‌کند؛ نه Spark publisher را اجرا می‌کند و نه Grafana Rule را نصب یا job را schedule می‌کند.
