# پیاده‌سازی Batch مطابق قرارداد ۱.۷

این سند قواعد فعلی Batch را توضیح می‌دهد. قرارداد قدیمی فاز دو و شواهد پذیرش آن تاریخی‌اند؛ قواعد dedup و schema خروجی آن با این نسخه جایگزین شده است. اتصال ClickHouse در این تغییر پیاده‌سازی نشده است.

## قواعد کیفیت و هویت

- Raw و Inventory از snapshot مستقل و تغییرناپذیر همان dataset خوانده می‌شوند؛ بررسی SHA-256 در CLI حفظ شده است.
- validation قبل از dedup است. Inventory نامعتبر یا خالی اجرای CDR را متوقف می‌کند. `active=false` به‌تنهایی موجب رد تماس نیست.
- زمان‌ها UTC و با حداکثر سه رقم اعشار پذیرفته می‌شوند؛ دقت بالاتر، حتی اعشار اضافی صفر، بدون گردکردن با BAD_TIMESTAMP رد می‌شود. شروع تماس پیش از ابتدای dataset مجاز است و FAILED با start=end معتبر است.
- شناسه‌ها به‌طور پنهان trim یا تغییر case نمی‌شوند؛ شناسه خالی یا فقط فاصله رد می‌شود.
- هویت رخداد صرفاً event_id در همان dataset است. یک نماینده با ترتیب پایدار متن خام/مبدأ حفظ و بقیه duplicate محسوب می‌شوند. تفاوت ترتیب کلیدها، فاصله‌ها یا حتی payload برای یک شناسه، شاخه Conflict ایجاد نمی‌کند. این رفتار مانند dropDuplicates روی event_id است؛ فرض MVP، ثابت‌بودن محتوای رخداد برای شناسه تکراری است و کشف نقض این فرض در این نسخه انجام نمی‌شود.
- scope_start_utc و scope_end_utc در CLI محدوده مجاز کل dataset هستند: start <= end_ts < end. برای انتخاب بخشی از پنجره‌ها، ابتدا کل snapshot معتبر dedup و سپس `select_batch_windows` روی خروجی اجرا شود. این انتخاب شمارش کیفیت snapshot را تغییر نمی‌دهد. CLI فعلی کل snapshot را منتشر می‌کند.

## سازگاری گزارش و قرنطینه

گزارش JSON با schema 1.3 حفظ شده و `run.batch_contract_version="1.7"` رفتار را مشخص می‌کند. فیلد قدیمی `exact_duplicate_rows` اکنون تعداد وقوع اضافه event_id معتبر است، نه مقایسه بایت‌های JSON. `pipeline_metrics.duplicate_rows` همین تعداد را دارد. `conflict_rows` و `conflict_event_ids` در مسیر جدید صفرند؛ شاخه و پشتیبانی گزارش Conflict صرفاً برای سازگاری API قبلی باقی مانده است. وضعیت داخلی duplicate برابر `DUPLICATE_EVENT_ID` است.

رابطه جدید: input = accepted + duplicate + rejected. Quarantine فقط شامل rejected است؛ duplicate قرنطینه نمی‌شود. آرایه `reason_codes` و شواهد خام موجود حفظ شده‌اند؛ شمارش rejected به ازای رکورد است، نه تعداد دلیل. در این مرحله schema قدیمی Quarantine تغییر نکرده و فیلد singular جدیدی به آن افزوده نشده است.

## رخداد ۹ستونی و Silver نسخه ۲

`batch.events.build_batch_events`، Accepted را با Trusted Inventory به‌صورت Left Join غنی می‌کند. نام و ترتیب دقیق ستون‌ها:

| ستون | نوع Spark |
|---|---|
| event_id | string |
| subscriber_id | string |
| cell_id | string |
| region_id | string |
| start_ts | timestamp |
| end_ts | timestamp |
| window_start | timestamp |
| outcome | string |
| schema_version | int |

`window_start = date_trunc('minute', end_ts)` است. همه مقادیر باید non-null باشند؛ schema متادیتای Spark/Parquet ممکن است nullable باشد، اما مقدار تمام ردیف‌ها کنترل می‌شود. نوع، ترتیب، یکتایی event_id، تعداد، ترتیب زمان، دقت میلی‌ثانیه، outcome و schema_version کنترل می‌شوند. مرجع مفقود یا join چندبرابرکننده باعث شکست می‌شود.

`--silver-root` همین خروجی را به Parquet محلی یا HDFS منتشر می‌کند. Manifest دارای `schema_version=2` و `batch_contract_version=1.7` است. این schema شامل هیچ KPI، run_id یا batch_id در payload نیست. در retry علاوه بر Manifest، schema و شمارش، محتوای کامل نیز با نتیجه مورد انتظار تطبیق داده می‌شود.

هویت run نیز نسخه قرارداد را دارد؛ runهای قدیمی را با این کد retry نکنید و run_id جدید بسازید. خروجی قدیمی پنج‌ستونی بازنویسی یا به‌صورت خودکار مهاجرت نمی‌شود.

## اجرا

```bash
.venv/bin/python -m batch.cli \
  --input-dir data/raw/dev --dataset cdr_dev \
  --run-id contract17-dev-NEW --attempt-id attempt-001 \
  --scope-start-utc 2026-01-01T00:00:00Z \
  --scope-end-utc 2026-01-01T00:20:00Z \
  --silver-root data/silver
```

برای Fixture از `--cdr-file quality_fixture.jsonl` و dataset/run جدا استفاده شود. برای retry همان run، attempt جدید لازم است. موفقیت گزارش Batch مربوط به مراحل Batch است؛ انتشار Silver پس از آن انجام می‌شود و خطای آن در خروجی CLI و exit code منعکس می‌شود. در این مرحله summary نهایی دارای sink دیتابیس وجود ندارد.

## محدوده تأیید

تست‌ها در `tests/test_batch_events.py` و تست‌های validation/dedup و integration قرار دارند. شواهد اجرای واقعی نسخه جدید باید جدا از گزارش‌های تاریخی فاز دو و HDFS نگهداری شود. پذیرش قدیمی HDFS پنج‌ستونی، پذیرش schema نسخه ۲ محسوب نمی‌شود.

## نتیجه پذیرش نسخه فعلی

- مجموعه کامل تست‌ها: **197 passed in 284.35s**؛ گزارش: `reports/contract17-evidence/tests.log`.
- اجرای واقعی CLI روی Dev: 10,000 ورودی و 10,000 رخداد معتبر یکتا؛ خروجی ۹ستونی Parquet دقیقاً با Raw و Inventory تطبیق داده شد.
- Fixture: 5 ورودی، 1 معتبر یکتا، 1 تکراری و 3 ردشده؛ اجرای دوم همان خروجی Silver را استفاده کرد و بایت‌های خروجی و گزارش تلاش اول تغییر نکردند.
- بررسی Manifest پیش و پس از اجرا موفق بود؛ داده خام تغییر نکرد.
- شواهد ماشین‌خوان: `reports/contract17-evidence/231ddd5cc6/acceptance.json`؛ نمونه خروجی: `reports/contract17-evidence/231ddd5cc6/sample-10.json`.
- این پذیرش روی فایل‌سیستم محلی و Dev/Fixture انجام شده است؛ اتصال ClickHouse، اجرای Standard و پذیرش مجدد HDFS نسخه ۲ در این مرحله انجام نشده‌اند.

برای اجرای مجدد پذیرش با شناسه‌های جدید:

```bash
.venv/bin/python -m scripts.verify_contract17_acceptance
```

## قرارداد تحویل به مصرف‌کننده

مسیرها، Manifest، شرط آماده‌بودن snapshot، retry و موارد لازم برای اتصال مشترک در [قرارداد تحویل Silver به مسئول ClickHouse](silver-clickhouse-handoff.md) آمده است. نتیجه پذیرش جدید HDFS در همان سند ثبت می‌شود؛ نتیجه تاریخی بالا مربوط به پذیرش محلی اولیه است.