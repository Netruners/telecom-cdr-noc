# قرارداد تحویل Silver به مسئول ClickHouse

تاریخ: 2026-12-10  
نسخه قرارداد Batch: 1.7 — نسخه قالب Silver/Manifest: 2  
وضعیت: قرارداد فنی تولیدکننده؛ تأیید مصرف‌کننده و اتصال مشترک هنوز انجام نشده است.

## مرز مسئولیت

Batch مسئول اعتبارسنجی Raw و Inventory، dedup در snapshot، enrichment، تولید Silver، انتشار کامل روی HDFS و ارائه Manifest و شواهد پذیرش است.
برای مرزبندی این تحویل، ساخت جدول، Loader، ثبت وضعیت بارگذاری، جلوگیری از درج تکراری در مقصد و aggregation بر عهده بخش ClickHouse در نظر گرفته می‌شود؛ این سند ادعای تأیید این تقسیم کار توسط هم‌تیمی نیست.
هیچ کد، جدول یا اتصال ClickHouse در این کار پیاده‌سازی نشده است.
Reconciliation و Backfill موضوع این سند نیستند.

## مسیر و قالب تحویل

```text
<silver-root>/dataset=<dataset>/run_id=<run_id>/
    _silver_manifest.json
    events/
        part-*.parquet
        ... Spark metadata ...
```

فقط فایل‌های Parquet داخل events دادهٔ مصرفی‌اند. پوشه‌های مخفی .silver-stage-* نباید مصرف شوند.
CLI با --silver-root یک مسیر محلی یا URI مطلق hdfs:// می‌پذیرد.
خروجی فعلی کل snapshot معتبر dataset را منتشر می‌کند؛ فایل‌ها به‌صورت روزانه partition نشده‌اند.
run_id و dataset در مسیر و Manifest قرار دارند و جزو نه ستون payload نیستند.

## Schema دقیق

| ستون | نوع Spark/Parquet منطقی | قرارداد |
|---|---|---|
| event_id | string | غیرخالی؛ یکتا در snapshot همین dataset |
| subscriber_id | string | غیرخالی |
| cell_id | string | مرجع معتبر Inventory |
| region_id | string | مقدار گرفته‌شده از Trusted Inventory |
| start_ts | timestamp | UTC، دقت حداکثر میلی‌ثانیه |
| end_ts | timestamp | UTC، بزرگ‌تر یا مساوی start_ts |
| window_start | timestamp | ابتدای دقیقه end_ts در UTC |
| outcome | string | COMPLETED یا DROPPED یا FAILED |
| schema_version | int | نسخه رخداد؛ مقدار 1 |

ترتیب ستون‌ها مطابق جدول است. مقدار تمام ستون‌ها non-null کنترل می‌شود؛ metadata فیزیکی Parquet ممکن است nullable باشد.
schema_version=2 در Manifest نسخه قالب Silver است و با schema_version=1 داخل رخداد تفاوت دارد.
هیچ KPI یا خروجی aggregation در Silver نیست.
نگاشت نوع‌ها در مقصد باید دقت میلی‌ثانیه و معنای UTC را حفظ کند و با نمونه واقعی آزموده شود.

## Manifest

فیلدهای موجود:
schema_version، batch_contract_version، dataset، run_id، raw_snapshot_id،
raw_snapshot_sha256، inventory_sha256، scope_start_utc، scope_end_utc، accepted_unique_rows.

scope محدوده نیمه‌باز اعتبار dataset بر اساس end_ts است:
scope_start_utc <= end_ts < scope_end_utc.
هش‌های Manifest مربوط به ورودی‌ها هستند؛ این فایل فهرست checksum فایل‌های خروجی نیست.
در شواهد آزمایش HDFS، checksum خروجی‌ها جداگانه قبل و بعد از retry ذخیره می‌شود.

## چه زمانی خروجی آماده مصرف است؟

تولیدکننده ابتدا Parquet را در stage می‌نویسد، آن را بازخوانی و کنترل می‌کند، Manifest را می‌نویسد و سپس پوشه را بدون overwrite به مسیر نهایی rename می‌کند.
مصرف‌کننده فقط مسیر نهایی دارای Manifest معتبر و events را بپذیرد؛ نسخه‌های ناشناخته را رد کند.
برای اجرای هماهنگ‌شده با CLI، همه این شرایط لازم‌اند:

1. --silver-root در فرمان وجود داشته باشد.
2. exit code برابر صفر و execution_status=SUCCESS و quality_verdict=PASS در summary نهایی باشد.
3. بخش silver شامل events_path، manifest_path و accepted_unique_rows باشد.
4. مسیر نهایی و Manifest قابل‌خواندن و تعداد با خروجی سازگار باشد.

Quality Report پیش از انتشار Silver ذخیره می‌شود؛ PASS آن به‌تنهایی موفقیت انتشار نیست.
خطای انتشار در summary نهایی با failed_stage=SILVER_PUBLICATION و exit code=1 ثبت می‌شود.
summary روی stdout است؛ فراخواننده باید آن را نگهداری کند. اعلان خودکار، صف پیام یا scheduler برای تحویل پیاده‌سازی نشده است.

## Retry و جلوگیری از تکرار

برای retry تولیدکننده، dataset و run_id ثابت و attempt_id جدید است.
Manifest، schema، تعداد و محتوای کامل خروجی قبلی بررسی می‌شوند؛ خروجی متفاوت بازنویسی نمی‌شود.
run قدیمی قرارداد قبلی نباید با نسخه جدید retry شود؛ run جدید لازم است.
تولیدکننده یکتایی event_id را در همان snapshot کنترل می‌کند؛ اجرای run جدید ممکن است همان رخدادها را دوباره تحویل دهد.
بنابراین مسئول مقصد باید علاوه بر ثبت بارگذاری snapshot، سیاست هم‌پوشانی runها و event_id در هر dataset را تعیین کند.
retry امن HDFS تضمین exactly-once در ClickHouse نیست.

## دسترسی و چرخه عمر

آزمایش این پروژه تک‌گرهی، محلی و غیر HA است. آدرس 127.0.0.1 مربوط به همان WSL است و endpoint قابل تحویل به کامپیوتر یا کانتینر مستقل محسوب نمی‌شود.
اسکریپت در پایان NameNode و DataNode آزمایش را متوقف می‌کند؛ شواهد و داده‌های آزمایش در پوشه آن باقی می‌مانند.
پیش از اتصال مشترک باید آدرس‌های قابل‌دسترسی NameNode و DataNode، تنظیمات client، مجوز خواندن و روش دریافت snapshot تعیین و از محیط مصرف‌کننده آزموده شوند.
دوره نگهداری، تأیید دریافت و مجوز حذف snapshot هنوز توافق نشده‌اند؛ هیچ پاکسازی خودکار Silver در این تحویل اضافه نشده است.
پس از انتشار، snapshot باید برای مصرف‌کننده تغییرناپذیر نگه داشته شود؛ حفاظت دسترسی و نگهداری عملیاتی نیازمند تنظیم محیط مشترک است.

## تحلیل نمونه Spark SQL

این تحلیل آزمایش مستقل خواندن Silver از HDFS است و ورودی ClickHouse نیست.
تعداد رخدادها و مجموع end_ts-start_ts برای همه outcomeها، به تفکیک تاریخ UTC پایان تماس محاسبه می‌شود.
مدت به میکروثانیهٔ صحیح جمع می‌شود تا خطای floating point وارد مقایسه نشود.
نتیجه با محاسبه مستقل Python از فایل Raw مقایسه می‌شود. oracle مخصوص Dev با شناسه‌های یکتاست و جایگزین validation عمومی Batch نیست.
SQL و نتیجه ماشین‌خوان همراه شواهد آزمایش ذخیره می‌شوند.

## بازاجرای پذیرش

از ریشه پروژه در WSL با Hadoop 3.x و Java 17 موجود:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/path/to/hadoop
mkdir -p reports/silver-v2-hdfs
CDR_HDFS_LAB_PARENT="$PWD/reports/silver-v2-hdfs" \
  bash scripts/run_silver_hdfs_lab.sh
```

پورت‌های آزمایش 19000 و 19864 تا 19867 و 19870 باید آزاد باشند.
هر اجرا پوشه و run جدید می‌سازد، دو attempt اجرا می‌کند و در پایان سرویس‌های همان آزمایش را متوقف می‌کند.
این پذیرش شامل Dev است؛ Standard، کارایی توزیع‌شده و اتصال ClickHouse را تأیید نمی‌کند.

## شرط تکمیل اتصال مشترک

مسئول مقصد از محیط خودش snapshot نهایی را بخواند؛ تعداد، زمان‌ها و نمونه محتوا با Silver تطبیق یابد.
اجرای مجدد بارگذاری و حالت run جدید با داده هم‌پوشان نباید به افزایش ناخواسته رکوردها منجر شود.
تا اجرای این تست، وضعیت اتصال HDFS به ClickHouse «تأییدنشده» است.

## بررسی و اصلاح retry

در پذیرش واقعی Dev، اجرای retry در مقایسه exceptAll متوقف ماند؛ ثبت پشته Python محل انتظار را در batch/silver.py نشان داد. علت ریشه‌ای داخلی Spark اثبات نشده است. غیرفعال‌کردن AQE، شمارش کامل exceptAll و materialize آزمایشی مشکل را رفع نکردند؛ تنظیم AQE و materialize از تغییر نهایی حذف شدند.
مقایسه نهایی پس از تأیید schema، تعداد، نبود null و یکتایی event_id در هر دو طرف، از full outer join روی event_id و مقایسه null-safe تمام ستون‌ها استفاده می‌کند. بنابراین شناسه حذف‌شده/اضافه‌شده و payload تغییرکرده رد می‌شوند. هیچ اختلافی نادیده گرفته نمی‌شود.
تست‌های محلی شامل خروجی خالی، retry یکسان، نسخه Manifest ناسازگار، payload تغییرکرده و event_id تغییرکرده با تعداد ثابت هستند. تطبیق مستقل Dev با Raw/Inventory از مقایسه دقیق multiset ردیف‌ها در Python استفاده می‌کند و مخصوص حجم 10000 رکورد این پذیرش است.
اسکریپت آزمایش ابتدا آماده‌بودن DataNode/NameNode را بررسی می‌کند و سپس منتظر خروج از safe mode می‌ماند؛ بررسی زودهنگام باعث شکست راه‌اندازی مجدد شده بود.
لاگ‌های تلاش‌های ناقص و پشته‌ها در reports/silver-v2-hdfs حفظ شده‌اند؛ این تلاش‌ها PASS محسوب نمی‌شوند. نتیجه پذیرش نهایی جداگانه ثبت می‌شود.

## نتیجه تحلیل مستقل Spark SQL

تحلیل در 2026-12-10 روی Silver واقعی HDFS با run_id=silver-hdfs-BggDV8Ob اجرا شد و PASS گرفت:

| روز UTC بر اساس end_ts | تعداد رخداد | مجموع مدت تماس، ثانیه |
|---|---:|---:|
| 2026-01-01 | 10000 | 882428 |

مقدار دقیق محاسبه‌شده 882428000000 میکروثانیه است و با محاسبه مستقل Python از Raw کاملاً برابر است. داده Dev فقط همین روز را پوشش می‌دهد؛ این نتیجه آزمون مرز چند روز نیست.

- [SQL اجراشده](../reports/silver-v2-hdfs/cdr-hdfs-lab.BggDV8Ob/daily-aggregation.sql)
- [نتیجه و مقدار موردانتظار](../reports/silver-v2-hdfs/cdr-hdfs-lab.BggDV8Ob/spark-sql-analysis.json)
- اسکریپت مستقل: scripts/analyze_silver_hdfs.py؛ هنگام روشن‌بودن همان HDFS اجرا شود:

```bash
.venv/bin/python -m scripts.analyze_silver_hdfs reports/silver-v2-hdfs/cdr-hdfs-lab.BggDV8Ob
```