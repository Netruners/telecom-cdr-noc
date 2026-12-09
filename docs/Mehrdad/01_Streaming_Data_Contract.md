# قرارداد خروجی Spark Structured Streaming برای ClickHouse و Grafana

**نسخه 1.7 — Simplified MVP | پیشنهاد فنی برای تأیید تیم و آزمون عملی | ClickHouse-only | 2026-12-10**

این نسخه بر پایه ۱.۶.۱ است؛ آن نسخه و ZIP آن برای بازگشت دست‌نخورده‌اند. در ۱.۷ هر دو مسیر Spark رخداد معتبر یکتا تحویل می‌دهند و تمام محاسبات KPI، نرخ، Roll-up و هشدار در ClickHouse انجام می‌شود. شمارش‌های Data Quality در Spark و بافر stateful پنجره در Streaming، محاسبه KPI نیستند. فقط سه سند Markdown تغییر کرده‌اند؛ SQL اجرایی، Compose، اسکریپت‌ها و Runbook هنوز ۱.۴ هستند. PostgreSQL، CDC، Debezium و Kafka Connect در معماری هدف وجود ندارند.

قرارداد Streaming با ۱۱ ستون حفظ شده؛ قرارداد نوشتن Batch به ۹ ستون رخداد تغییر کرده است. هشت ستون KPI همچنان schema منطقی مشترک و schema جدول‌های KPI Batch/Final است. سه داشبورد، مالکیت و دسته‌بندی Reconciliation، اعداد مرجع و الزامات رسمی نسخه قبل حفظ می‌شوند. استقلال منابع و پاک‌سازی دو مسیر حفظ شده است، اما دیگر دو موتور مستقل Aggregation نداریم؛ خطای مشترک SQL ممکن است در Reconciliation آشکار نشود. برای کنترل، fixture و اعداد مرجع مستقل قبلی را بررسی می‌کنیم؛ PDF و داده‌ها در این بازنویسی مجدداً تحلیل نشده‌اند و نمونه‌های SQL/Spark تست اجرایی نشده‌اند.


## ۱. تحویل سریع در یک نگاه

| موضوع | قرارداد ۱.۷ |
|---|---|
| Input | Kafka raw CDR، inventory متناظر |
| Spark | validation، dedup، watermark 5m، window 1m، buffer و Append |
| Output | یک سطر به ازای هر رخداد پذیرفته‌شده در پنجره بسته‌شده |
| Sink | `telecom_dev.cdr_clean_stream` یا standard/fixture متناظر |
| Grain | `(run_id,event_id)`؛ payload و batch_id ثابت |
| KPI | ClickHouse `v_kpi_stream` پس از FINAL و gate |
| Metadata | stream_progress (marker در foreachBatch) + progress log + pipeline_metrics terminal |
| Writer | stream_writer، INSERT در رخداد و marker؛ SELECT فقط در صورت نیاز connector |
| Restart | همان checkpoint/run_id؛ replay مستقل |
| ممنوع | ارسال شمارنده KPI، overwrite، نوشتن Batch/Final یا محاسبه alert |

تغییر مهم نسبت به ۱.۴: مقصد و grain عوض شده‌اند؛ هماهنگی با DB owner پیش از integration الزامی است. هشت ستون KPI دیگر خروجی مستقیم Streaming نیست. برای JDBC همان شبکه خصوصی و credential خارج Git، `jdbc:clickhouse://clickhouse:8123/telecom_dev` در شبکه مشترک؛ از host localhost و از ماشین جدا VPN/SSH. از نام DNS داخلی روی میزبان متفاوت استفاده نکن.

مسیر Batch نیز در ۱.۷ خروجی سطح رخداد دارد (۹ ستون، بدون run_id/batch_id در stage قفل‌شده)؛ هیچ تغییر اجرایی در قرارداد Streaming و marker سه‌ستونی به این دلیل لازم نیست. مرجع مقایسه KPI Batch در ClickHouse از Raw مستقل ساخته می‌شود، نه از clean stream.

## ۲. ورودی و کیفیت

Topic پیشنهادی ۱.۱ `cdr.raw.v1.dev`, `cdr.raw.v1.standard`, `cdr.raw.v1.fixture` (نام پایه گزارش تو `cdr.raw.v1`، suffix پیشنهادی برای جداسازی؛ با Producer توافق کن). هر dataset/topic/checkpoint و DB جدا؛ fixture قبل از تست clean، inventory متناظر. Schema واقعی JSON:

```json
{"event_id":"C000000001","subscriber_id":"S000006556","cell_id":"CELL0001","start_ts":"2025-12-31T23:58:49Z","end_ts":"2026-01-01T00:00:00Z","outcome":"COMPLETED","schema_version":1}
```

سه شناسه String غیرخالی، start/end timestamp UTC معتبر، outcome فقط سه مقدار COMPLETED/DROPPED/FAILED، schema_version integer=1، cell_id در inventory همان dataset. شرط `start_ts <= end_ts` (FAILED مساوی است). BAD timestamp، NULL، JSON خراب یا UNKNOWN به quarantine؛ Inner Join نکن، Left Join و کنترل unmatched. `region_id` را از CSV inventory یا `dim_cells` snapshot ثابت و یکتا بگیر. `active` فعلاً همه true؛ طبق پیشنهاد ۱.۷ inactive به‌تنهایی سبب حذف نیست؛ تغییر نیازمند توافق تیم است. به زمان دیواری اعتبارسنجی نکن؛ داده مربوط به 2026-01-01 است. scope end_ts baseline: dev [00:00,00:20)، standard [00:00,01:40)، UTC. شروع تماس قبل از روز مجاز است. کنترل محدوده end_ts پیشنهاد برای جلوگیری از آلودگی state؛ قبل از watermark اجرا شود. برای late test کنترل‌شده دامنه همان snapshot مشتق‌شده.

قبل از dedup همه validation انجام شود. dedup event_id در محدوده watermark. برای fixture، ورودی ۵: C000000001 اول valid، دوم duplicate؛ BAD1 UNKNOWN، BAD2 start>end، BAD3 schema_version=99. خروجی مرجع Batch/Final فقط یک تلاش (C1,D0,F0)، `input=5,valid=1,duplicate=1,rejected=3`. در Append ممکن است هنوز صفر ردیف Stream باشد؛ تست sink با ورودی معتبر جلوبرنده در محیط مجزا و reference متناظر. هیچ رکورد fixture وارد main نشود.

Quarantine ترجیحاً Parquet/JSONL پایدار: dataset, run_id, raw_payload, event_id nullable, reason_code, observed_at UTC, topic, partition, offset؛ شناسه offset برای retry. مسیر پیشنهادی `quarantine/<dataset>/<run_id>/`. کدهای مشترک MALFORMED_JSON, MISSING_FIELD, INVALID_FIELD_TYPE, BAD_TIMESTAMP, INVALID_TIME_ORDER, UNKNOWN_CELL, INVALID_OUTCOME, UNSUPPORTED_SCHEMA, OUT_OF_RANGE. late معتبر با invalid فرق دارد؛ raw و evidence حفظ و Batch آن را می‌شمارد.


### قرارداد مشترک کیفیت داده و هویت رخداد — نسخه ۱.۷

**هویت رخداد و کیفیت داده — MVP.** پس از validation و تبدیل نوع‌ها، `event_id` در همان dataset شناسه یکتای رخداد است. داده مصنوعی پروژه بر این فرض استوار است که ارسال مجدد یک شناسه در همان dataset همان تماس را با محتوای ثابت بازمی‌فرستد. زمان‌ها UTC با دقت حداکثر میلی‌ثانیه (دقت بیشتر بدون سیاست مصوب رد شود)، شناسه‌ها بدون تغییر پنهانی case/trim و schema_version عدد صحیح ۱. SHA-256 اجباری برای هر رخداد یا هر Micro-batch نداریم؛ SHA فایل‌های Raw و Inventory طبق Manifest همچنان حفظ می‌شود.

**Batch:** پس از validation، روی کل snapshot و پیش از فیلتر پنجره‌های هدف با `dropDuplicates(["event_id"])` فقط یک رخداد به ازای هر شناسه نگه دارید. **Streaming:** از `dropDuplicatesWithinWatermark(["event_id"])` استفاده کنید؛ دامنه state محدود است و Raw Archive برای Batch مستقل حفظ می‌شود. `ReplacingMergeTree + FINAL` تکرار یکسان Sink را حذف می‌کند؛ retry همان batch باید event_id، batch_id و payload یکسان داشته باشد. هیچ مقایسه جداگانه payload یا state سفارشی برای این کار لازم نیست.

**Reason Code مشترک:** `MALFORMED_JSON`, `MISSING_FIELD` (غایب/null یا شناسه خالی), `INVALID_FIELD_TYPE`, `BAD_TIMESTAMP`, `INVALID_TIME_ORDER`, `UNKNOWN_CELL`, `INVALID_OUTCOME`, `UNSUPPORTED_SCHEMA`, `OUT_OF_RANGE`. هر رکورد ردشده یک بار شمرده شود؛ در صورت چند دلیل، همان ترتیب برای دلیل اصلی پیشنهاد می‌شود. Late معتبر رد کیفیت نیست. `active=false` به‌تنهایی باعث حذف تماس معتبر نمی‌شود؛ UNKNOWN_CELL همچنان رد است.

آزمون کیفیت: Fixture اصلی بدون تغییر است؛ ۵ رکورد شامل ۱ معتبر یکتا، ۱ تکراری و ۳ نامعتبر. JSON با ترتیب کلید متفاوت ولی همان event_id و محتوای یکسان نیز فقط یک رخداد محسوب می‌شود.

## ۳. اسکیما دقیق خروجی

### قرارداد رخدادهای بسته‌شده (Streaming → ClickHouse)

هر سطر یک تلاش تماس معتبر است، نه KPI. `run_id` و `batch_id` برای جداسازی و انتشار کنترل‌شده افزوده شده‌اند؛ قرارداد هشت ستون KPI دیگر قرارداد writer مسیر Streaming نیست، بلکه خروجی منطقی KPI هر دو مسیر در ClickHouse است. هیچ نرخ، شمارنده یا Flag هشدار از Streaming ارسال نمی‌شود. نام outcome دقیقاً مطابق فایل واقعی و بدون کوتاه‌سازی است.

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

## ۴. پیاده‌سازی پیشنهادی PySpark 3.5.6

نسخه کاندید Spark 3.5.6 و Java 17؛ Trigger پردازشی ۱۰ ثانیه، Watermark پنج دقیقه و Tumbling Window یک دقیقه Event Time. Trigger برابر طول پنجره نیست. `collect_list` در Spark از نظر فنی aggregation است ولی فقط بافر رخدادهاست؛ KPI تجاری در ClickHouse محاسبه می‌شود. از Update/Complete برای زنجیره stateful استفاده نکن. Append با دو operator کاندید است، نه تضمین سازگاری. قبل از freeze، analyzer و آزمون late/restart/خروجی واقعی الزامی است؛ correctness check را خاموش نکن.

```python
import os
from pyspark.sql import functions as F
spark.conf.set('spark.sql.session.timeZone', 'UTC')
# clean_df: validated and enriched streaming DataFrame
EVENT_COLS = ['event_id','subscriber_id','cell_id','region_id',
              'start_ts','end_ts','outcome','schema_version']
unique = (clean_df.withWatermark('end_ts','5 minutes')
          .dropDuplicatesWithinWatermark(['event_id']))
closed = (unique.groupBy(F.window('end_ts','1 minute'), 'cell_id')
          .agg(F.collect_list(F.struct(*EVENT_COLS)).alias('events')))
output = (closed.select(F.col('window.start').alias('window_start'),
                        F.explode('events').alias('event'))
          .select('window_start','event.*'))
RUN_ID = os.environ['CDR_RUN_ID']
DB = os.environ['CDR_DB']
assert DB in {'telecom_dev','telecom_standard','telecom_fixture'}
COLS = ['run_id','batch_id','event_id','subscriber_id','cell_id','region_id',
        'start_ts','end_ts','window_start','outcome','schema_version']

def append_to_ch(frame, table):
    (frame.write.format('jdbc')
        .option('url',f"jdbc:clickhouse://{os.environ.get('CH_HOST','clickhouse:8123')}/{DB}")
        .option('driver','com.clickhouse.jdbc.ClickHouseDriver')
        .option('dbtable',table)
        .option('user',os.environ['CH_USER'])
        .option('password',os.environ['CH_PASSWORD'])
        .option('batchsize','5000').mode('append').save())

def write_to_clickhouse(df, batch_id):
    payload = (df.withColumn('run_id', F.lit(RUN_ID))
                 .withColumn('batch_id', F.lit(batch_id).cast('long'))
                 .select(*COLS))
    # All rows, including an empty batch, are consumed by the synchronous write.
    # DB writer setting: async_insert=0. Any failure must propagate.
    append_to_ch(payload.coalesce(2), 'cdr_clean_stream')
    # No separate publisher; marker means sink published, not Spark commit.
    marker = spark.createDataFrame([(RUN_ID, int(batch_id))],
                                   'run_id string, published_batch_id long')
    append_to_ch(marker.coalesce(1), 'stream_progress')

query = (output.writeStream.outputMode('append')
         .foreachBatch(write_to_clickhouse)
         .option('checkpointLocation',os.environ['CDR_CHECKPOINT'])
         .trigger(processingTime='10 seconds').start())
```

این نمونه فقط اسکلت sink است و `clean_df` و Spark session و connector و DB آماده لازم دارد. `foreachBatch` at-least-once است؛ marker پس از write موفق عمداً در همان callback و قبل از Commit داخلی Spark ثبت می‌شود. هر Exception باید به Spark برسد؛ skip/retry دستی با batch_id جدید ممنوع. write synchronous و مصرف کامل DataFrame (حتی batch خالی)، mapping UInt64/UInt32 و DateTime64 در نسخه JDBC واقعی تست شود. Manifest، hash و read-back کامل هر batch لازم نیست. مالک DB به همان writer دسترسی INSERT برای هر دو جدول می‌دهد؛ TRUNCATE فقط DB owner.

اگر single query با Spark 3.5.6 رد شد یا داده معتبر را از دست داد، راه جایگزین دو query با durable intermediate (مثلاً Parquet در checkpoint مستقل؛ schema و event time حفظ شود) فقط گزینه آتی در صورت شکست و نیاز واقعی است، نه الزام MVP: Q1 validation/dedup، Q2 watermark/window buffer/Append. Watermark و late در هر stage جدا اندازه‌گیری می‌شوند و یک watermark دوباره اعمال‌شده لزوماً همان semantics قبلی نیست؛ فقط در صورت برابری per-event و per-window روی dev/late/restart پذیرفته شود. در صورت شکست این گیت، معماری ۱.۴ (KPI در Spark) fallback معتبر است؛ انتقال مسئولیت به DB بدون اثبات درستی ممنوع.

`collect_list` تمام رخدادها را در State نگه می‌دارد؛ برخلاف countهای قبلی حجم با تعداد تماس‌های پنجره باز افزایش می‌یابد. مصرف state memory/disk، shuffle، peak RSS، GC و حجم خروجی را ثبت کن؛ در standard حداکثر ۱M رخداد به‌جای ۲۰k KPI، نه الزاماً ۵۰ برابر بایت. در صورت فشار حافظه، RocksDB state store و کنترل input rate را با تست checkpoint تازه بررسی کن؛ گزینه آینده ارسال فوری رخدادها و انتشار پس از watermark است، نه تصمیم این نسخه.

### ۴.۱. کنترل حداقلی خروجی

Validation ورودی، نوع ۱۱ ستون، window alignment و region از inventory در مسیر اصلی انجام شود. ClickHouse CHECKهای درون سطر را کنترل می‌کند. در Dev/Fixture و گیت‌های acceptance، تعداد و exact event IDs و KPI per-key را بررسی کن؛ این read-back یک تست و کنترل پایان Run است، نه hook اجباری بعد از هر INSERT. برای output غیر deterministic یا جابه‌جایی event_id به batch دیگر Run را متوقف و بررسی کن؛ Spark dedup و late policy باید invariant را در عمل حفظ کنند. هیچ hook تعریف‌نشده، فایل manifest در sink MVP لازم نیست.

## ۵. Idempotency، restart و replay

### پروتکل ساده Published Batch Metadata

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

## ۶. Watermark و آزمون late

۵ دقیقه شروع: دیررسی واقعی فایل dev=239s، standard=119s، اما Kafka partitions ممکن است بیشتر شود. ثبت `StreamingQueryProgress` برای هر query: batchId, inputRowsPerSecond, processedRowsPerSecond, numInputRows, durationMs, eventTime.max/watermark, stateOperators.numRowsDroppedByWatermark و offsets. Watermark بر اساس event time است؛ `start_ts` غلط BAD2 را قبل از state رد کن، end_ts غلط نیز کنترل شود. اگر بدون تزریق late drop دیده شد علت و تنظیم را بررسی کن؛ نتیجه را با Batch مقایسه کن.

تست late در dev ایزوله، پس از جلو رفتن watermark مؤثر از 00:03 و emit واقعی پنجره 00:02 و drain baseline:

```json
{"event_id":"LATE0001","subscriber_id":"S000000001","cell_id":"CELL0001","start_ts":"2026-01-01T00:02:00Z","end_ts":"2026-01-01T00:02:30Z","outcome":"DROPPED","schema_version":1}
```

همان پیام به Kafka و آرشیو مشتق‌شده Batch؛ فایل اصلی و Manifest دست‌نخورده. انتظار با late drop واقعی: Stream آن پنجره 23/1/1، Batch 23/2/1، پس از reconcile Final=Batch. `numRowsDroppedByWatermark`/evidence و actual window diff را تحویل بده. علاوه بر یک mismatch عمدی در closed scope، tail طبیعی را جدا گزارش کن. اگر drop نشد بررسی کن watermark مؤثر و وضعیت بسته‌شدن پنجره؛ صرفاً اضافه کردن پیام پس از sleep کافی نیست. baseline جدا اجرا شود.

## ۷. متریک‌ها و تحویل

جدول `pipeline_metrics` همان DB: run_id String ثابت، pipeline_type='streaming' (حتی در fixture)، input_rows,valid_rows,duplicate_rows,rejected_rows Nullable(UInt64)، duration_sec Float64، status='SUCCESS'/'FAILED'، kafka_lag Nullable UInt64 (backlog offsets). recorded_at default. یک رکورد خلاصه منطقی؛ برای progress JSONL جدا. valid_rows = unique valid قبل از late؛ `input=valid+duplicate+rejected` در صورت شمارش دقیق و یک دسته. late جدا در evidence (DDL فعلی late_rows ندارد)، شمارش دقیق ناموجود را در DB به صورت NULL و دلیل را در evidence بنویس، نه صفر ساختگی. retry metrics را دوباره sum نکن. ثبت trace برای یک event_id (raw payload/offset، outcome، window key، وضعیت accepted و سهم در counters). مسئول DB رخدادهای معتبر پنجره بسته‌شده را دریافت می‌کند؛ trace اصلی و raw quarantine همچنان در evidence هستند.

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

### Run Summary و Quality Gate — MVP

`pipeline_metrics.status` نتیجه فنی `SUCCESS/FAILED` است؛ در یک فایل ساده `evidence/<dataset>/<run_id>/summary.json` یا log پایدار، `quality_status=PASS/FAIL/UNKNOWN` و دلیل کوتاه ثبت شود. PASS فنی به‌تنهایی مجوز انتشار Final نیست؛ گیت‌های کیفیت و stage باید پاس شوند. Fixture با reject مورد انتظار می‌تواند PASS باشد. Streaming و Batch هرکدام گیت‌های کیفیت مسیر خود را ارزیابی می‌کنند.

حداقل evidence: dataset/run_id، raw manifest/hash و inventory hash، scope UTC، زمان شروع/پایان، شمارش input/valid/duplicate/rejected، status و quality_status، و مسیر artifact/log. Streaming: target/processed offsets، آخرین progress، watermark مؤثر، late/tail و آخرین batch منتشرشده؛ Batch: count/unique event_id و stage رخداد؛ DB: sums/unique KPI keys و نتیجه publish. گزارش اختلاف و تست‌ها جدا و ساده حفظ شوند. نه framework Audit، نه versioning وضعیت و نه جدول جدید لازم است.

برای شمارش دقیق و غیرهم‌پوشان `input_rows = valid_rows + duplicate_rows + rejected_rows`. اگر مقدار دقیق در Stream مشخص نیست، NULL و دلیل، نه صفر؛ audit مستقل کل raw در Streaming لازم نیست. Late معتبر جدا از rejected است. نمونه فرضی summary:

```json
{"dataset":"dev","run_id":"dev-batch-example","status":"SUCCESS","quality_status":"FAIL","reason":"UNEXPECTED_REJECT_COUNT","input_rows":1000,"valid_rows":950,"duplicate_rows":30,"rejected_rows":20}
```

این اطلاعات تکمیلی در فایل/log هستند؛ ستون‌های `pipeline_metrics` بدون تغییر می‌مانند. در مثال، تعداد ردشده بیشتر از مقدار مورد انتظار Run فرضی است.

## ۸. تحویل Monitoring به مسئول Grafana — MVP

`pipeline_metrics` خلاصه پایان Run است؛ برای runtime و Replay، log/JSONL ساده از `StreamingQueryProgress` ثبت کن. endpoint/exporter سفارشی الزامی نیست. Prometheus با exporter آماده در صورت نیاز و توافق تیم اختیاری است.

| دسته | داده ضروری |
|---|---|
| Spark | batchId، numInputRows، input/processed rates، duration، eventTime.max/watermark، numRowsDroppedByWatermark per operator و وضعیت write |
| Lag | LEO و processed next offset آخرین batch موفق per topic/partition، مجموع فاصله offset و زمان اندازه‌گیری؛ unknown=NULL |
| Coverage | dataset/run_id، snapshot/manifest و inventory hash، target/processed offsets، effective watermark، آخرین published_batch_id، progress log و status |
| Quality | input/valid/duplicate/rejected در حد شمارش دقیق، late evidence و summary.json |

Spark Kafka source از checkpoint خودش استفاده می‌کند؛ consumer-group lag معمولی معیار قطعی drain نیست. lag را از offsetهای موفق با semantics یکسان محاسبه کن. `numRowsDroppedByWatermark` به‌تنهایی شمارش دقیق رخداد دیررس نیست. پس از drain، cutoff تأییدشده از progress و marker مطابق بخش ۵ تعیین شود؛ پنجره باز missing یا zero نیست. Grafana Live فقط خروجی منتشرشده و Final پس از reconcile را نشان می‌دهد.

مرجع R&D: `kafka-spark-streaming-rnd-fa(1).md` §۳.۲، §۳.۵، §۳.۶، §۴.۳ و §۶؛ Spark 3.5.6: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html و https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html .

## ۸.۱. نمونه خروجی و آزمون پذیرش

نمونه یک سطر خروجی ساختگی (UTC، نه رکورد واقعی دیتاست):

```json
{"run_id":"dev-stream-test","batch_id":7,"event_id":"E001","subscriber_id":"S001","cell_id":"CELL0001","region_id":"R1","start_ts":"2026-01-01T00:00:58Z","end_ts":"2026-01-01T00:01:05Z","window_start":"2026-01-01T00:01:00Z","outcome":"COMPLETED","schema_version":1}
```

در JDBC زمان‌ها Timestamp هستند، نه JSON String؛ این JSON صرفاً نمایش قرارداد است.

مثال ساختگی: E001 COMPLETED، E002 DROPPED و E003 FAILED در CELL0001/R1 و 00:01. پس از بسته‌شدن پنجره، سه سطر با run_id یکسان و batch_id خروجی ارسال می‌شوند؛ تکرار عین E002 در retry همان batch نباید KPI را تغییر دهد. انتظار View: C=1,D=1,F=1,established=2,attempts=3,drop=50%,fail≈33.333%؛ هشدار ندارد چون established<15. outcome کوتاه C/D/F فقط نماد توضیح است، در payload ممنوع.

گیت تحویل: schema و UTC، fixture ۱/۱/۳، late test، مرز دقیقه، tail، retry identical، crash وسط sink و بعد write قبل marker و بعد marker قبل Commit داخلی Spark، restart همان checkpoint و replay مستقل، تست invariant batch_id ثابت، بررسی NULL/MissingSeries در alert و مصرف state/peak RAM در dev/standard. exact event/KPI comparison فقط در تست و پایان Run. برای dev و standard انتظار کامل Batch 400/20000 KPI است، نه الزاماً Stream تا پایان watermark. هیچ control record آینده به KPI وارد نشود؛ flush مصنوعی فقط در تست ایزوله با سیاست صریح و reference متناظر؛ sleep یا trigger خالی Watermark را تضمینی جلو نمی‌برد. بازنگری chain یا نسخه ۱.۴ در صورت شکست gate؛ بازگشت به ۱.۶.۱ برای Aggregation Batch نیز ممکن است؛ هیچ تست Spark/ClickHouse واقعی این سند انجام نشده است.
