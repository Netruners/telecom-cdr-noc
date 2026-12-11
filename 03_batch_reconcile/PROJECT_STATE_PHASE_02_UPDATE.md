# وضعیت تحویل CDR Phase 02

> این سند وضعیت تاریخی فاز دو است. قواعد جاری dedup، زمان و خروجی ۹ستونی در [قرارداد پیاده‌سازی ۱.۷](docs/batch-contract-1.7.md) آمده است؛ شواهد قدیمی تأیید نسخه جدید نیستند.

تاریخ: 2026-12-09  
پروژه: `/home/amirsut/projects/cdr-project`  
وضعیت: **تکمیل محدوده توافق‌شده Dev/fixture — PASS**

## قابلیت‌های پیاده‌سازی‌شده

- خواندن CDR/Inventory، نرمال‌سازی UTC و validation با حفظ payload خام.
- کنترل fail-closed Inventory پیش از خواندن CDR؛ Inventory ناقص، خالی یا نامعتبر قابل استفاده نیست.
- کنترل مرجع cell_id، Deduplication دقیق متن خام و قرنطینه همه رکوردهای Conflict.
- Quarantine Parquet با تأیید schema، تعداد و محتوا و جلوگیری از بازنویسی خروجی متفاوت.
- Quality Report نسخه 1.3، تمایز execution_status و quality_verdict و حفظ NULL برای آمار نامعلوم.
- گزارش خطا پیش از آماده‌شدن Inventory و ثبت جداگانه خطای اصلی، خطای ذخیره و خطای گزارش.
- Orchestrator کامل، زمان‌بندی مراحل، materialization شاخه‌های CDR و گزارش نهایی پس از ذخیره.
- run/attempt محلی، قفل فرایندی، هویت ثابت run، attempt یک‌بارمصرف و retry با حفظ گزارش قبلی.
- CLI از مسیر `python -m batch.cli` با بررسی SHA-256 تمام اعضای Manifest و کد خروجی مشخص.
- حفظ timezone در datetime ورودی Spark؛ تست regression در نیویورک و تهران با خواندن واقعی Parquet.

## شواهد پذیرش

مجموعه کامل تست‌ها: **193 passed in 403.86s (0:06:43)**. اجرای واقعی Dev: 10000 ورودی و 10000 Accepted. Fixture در دو تلاش: 5 ورودی، 1 Accepted، 1 Exact Duplicate، 3 Reject/Quarantine و صفر Conflict. همه اجراها SUCCESS/PASS بودند. تلاش دوم Quarantine قبلی را استفاده کرد. تطبیق مستقل Parquet، زمان UTC، reason codeها، حفظ گزارش اول، عدم تغییر فایل‌های Quarantine و تمام hashهای Manifest با نتیجه PASS در `2026-12-09T14:13:33.864674+00:00` ثبت شد.

پوشه مرجع: `reports/phase2-evidence-final/`؛ اجرای اولیه در `reports/phase2-evidence/` صرفاً سابقه بررسی است و مبنای پذیرش نیست.

اسکریپت `scripts/verify_phase2_acceptance.py` برای بررسی اجراهای ثبت‌شده پذیرش است، نه ایجاد run جدید. برای اجرای Batch از CLI استفاده شود. در اجرای مجدد یک run، attempt_id جدید لازم است؛ پس از تغییر منطق پردازش run_id جدید لازم است.

## قرارداد تیم

سند تحویل: [قرارداد فاز دو](docs/phase-02-batch-contract.md).

خروجی پایدار فاز دو Quarantine، گزارش JSON و اطلاعات run/attempt است. Accepted DataFrame از API قابل دریافت است. PASS لزوماً به معنی صفر Reject نیست؛ تعریف کامل در قرارداد آمده است.

## محدوده تحویل

این تحویل برای محیط محلی Linux/WSL و داده Dev/fixture است. Standard/Production و کارایی توزیع‌شده ارزیابی نشده‌اند. Silver/Gold، HDFS، انتشار ClickHouse، Reconciliation و Backfill وارد این کار نشده‌اند.

سند تاریخی `PROJECT_STATE_PHASE_01_UPDATE.md` به قوت خود باقی است؛ این فایل وضعیت فاز دو را جداگانه ثبت می‌کند.
