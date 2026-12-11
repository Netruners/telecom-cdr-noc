# Telecom CDR NOC — ClickHouse & Grafana

**Storage & Analytics | v1.7.1 — Integration Ready**

بخش ذخیره‌سازی و تحلیل پروژه پایش کیفیت شبکه مخابراتی تیم NetRuners. این بخش رخدادهای آماده‌شده توسط تیم‌های Streaming و Batch را دریافت می‌کند و محاسبه KPI، Reconciliation، تشخیص اختلال و نمایش نتایج در Grafana را بر عهده دارد. پردازش Kafka و Spark در اختیار تیم‌های مربوطه است.

## پیش‌نیازها (Prerequisites)

- Ubuntu، Python 3، Git و curl
- Docker Engine و Docker Compose v2 با دسترسی اجرای Docker
- اینترنت برای دریافت Imageها و Plugin گرافانا

نسخه‌های پیش‌فرض: ClickHouse `26.8`، Grafana `13.3.1-ubuntu` و ClickHouse Datasource Plugin `4.25.0`؛ قابل مشاهده در `.env.example`.

## راه‌اندازی سریع (Quick Start)

```bash
git clone https://github.com/Netruners/telecom-cdr-noc.git
cd telecom-cdr-noc
# Switch to the branch containing Storage v1.7.1 if needed.
python3 scripts/create_env.py
bash scripts/up.sh
bash scripts/health.sh
```

تمام دستورات از پوشه اصلی ریپازیتوری، محل `docker-compose.yml`، اجرا می‌شوند. اگر ریپازیتوری را قبلاً Clone کرده‌اید، از همان پوشه و شاخه به‌روز استفاده کنید.

`create_env.py` فایل `.env` را بر اساس `.env.example` آماده می‌کند و رمزهای محلی را می‌سازد. اجرای جداگانه این دستور اختیاری است، چون `up.sh` خودش آن را اجرا می‌کند. مقادیر واقعی موجود در `.env` حفظ می‌شوند؛ نیازی به اجرای مستقیم یا `source` کردن فایل `.env` نیست.

`up.sh` پس از آماده‌سازی تنظیمات، ClickHouse را بالا می‌آورد، کاربران و اسکیما را ایجاد می‌کند و سپس Grafana را اجرا می‌کند. برای ساخت اولیه به Kafka، Spark، دیتاست خام یا Mock نیازی نیست.

### بررسی وضعیت

```bash
docker compose ps
bash scripts/health.sh
```

هر دو سرویس باید `healthy` باشند. در هر دیتابیس (`telecom_dev`، `telecom_standard` و `telecom_fixture`) انتظار می‌رود ۸ جدول و ۷ View وجود داشته باشد؛ در مجموع ۲۴ جدول و ۲۱ View. خالی بودن داده‌ها در نصب اولیه طبیعی است. اگر Grafana هنوز `starting` است، پس از آماده‌شدن دوباره Healthcheck را اجرا کنید. عملکرد پنل‌ها و Datasource را در خود Grafana نیز بررسی کنید.

## اطلاعات اتصال (Connection)

| سرویس / محیط | آدرس پیش‌فرض |
|---|---|
| ClickHouse — میزبان Ubuntu | `http://127.0.0.1:8123` |
| ClickHouse — شبکه Docker مشترک | `http://clickhouse:8123` |
| Grafana — مرورگر میزبان | `http://localhost:3000` |

| کاربر | کاربرد | متغیر رمز در `.env` |
|---|---|---|
| `noc_admin` | مدیریت ClickHouse | `CLICKHOUSE_PASSWORD` |
| `stream_writer` | ارسال Streaming | `STREAM_CH_PASSWORD` |
| `batch_writer` | ارسال Batch | `BATCH_CH_PASSWORD` |
| `grafana_reader` | خواندن KPI و Viewها | `GRAFANA_CH_PASSWORD` |
| `admin` | ورود به Grafana | `GRAFANA_ADMIN_PASSWORD` |

کانتینرهای دیگر روی همان میزبان باید به شبکه مشترک `noc_net` متصل باشند. پورت‌های میزبان به‌صورت پیش‌فرض فقط روی loopback در دسترس‌اند؛ اتصال از میزبان دیگر نیازمند هماهنگی Infra است.

## ساختار فایل‌ها (Project Structure)

```text
04_storage/
├── init.sql                # Generated database schema
├── config.xml              # ClickHouse configuration
├── integration/            # Network and summary examples
└── reference_data/         # Reference manifests
05_api_grafana/
├── api_queries.sql         # API query examples
└── grafana/                # Dashboards and provisioning
scripts/                    # Setup and operational tools
docs/                       # Contracts and documentation
docker-compose.yml          # Services, network and volumes
.env.example                # Environment template
```

## اسکریپت‌های مهم (Key Scripts)

| فایل | کاربرد |
|---|---|
| `scripts/up.sh` | راه‌اندازی کامل و Init اسکیما و کاربران |
| `scripts/health.sh` | بررسی SQL، دسترسی Reader و سلامت Grafana |
| `scripts/create_env.py` | تولید `.env` و حفظ تنظیمات واقعی موجود |
| `scripts/manage.py` | مدیریت Inventory، Run، Batch، Reconciliation و Backup |
| `scripts/ch.py` | رابط HTTP اسکریپت‌ها با ClickHouse |
| `scripts/reference.py` | اعتبارسنجی مستقل داده‌ها و KPIهای Batch |
| `scripts/generate_sql.py` | منبع تولید DDL و اسکیما در Init |
| `scripts/generate_dashboards.py` | تولید JSON داشبوردهای Grafana |

## اتصال تیم‌های Streaming و Batch (Integration)

| تیم | جدول مقصد در `telecom_dev` | نحوه تحویل |
|---|---|---|
| Streaming | `cdr_clean_stream` | رخدادهای ۱۱ ستونی؛ ثبت Marker در `stream_progress` فقط پس از موفقیت تمام INSERTهای Micro-batch |
| Batch | `cdr_clean_batch_stage` | رخدادهای معتبر و یکتای ۹ ستونی؛ اجرا از طریق Wrapper فعلی `manage.py batch` |

هر دو تیم Summary واقعی اجرای خود را مطابق قرارداد تحویل می‌دهند. محاسبه KPI در ClickHouse انجام می‌شود و تیم‌ها به هیچ Sink پردازشی مشترکی وابسته نیستند. پیش از دریافت داده واقعی، Inventory متناظر و Run با هماهنگی مالک Storage آماده می‌شوند. مسیر Batch باید تحت Wrapper انجام شود تا پاک‌سازی Staging، قفل اجرا، اعتبارسنجی و انتشار امن حفظ شوند.

## نکات مهم (Important Notes)

- فایل `.env`، رمزها، `raw/`، `evidence/`، `backups/` و Checkpointها را Commit نکنید. داده خام لازم برای اجرای واقعی جداگانه تهیه می‌شود.
- فایل `init.sql` خروجی Generator است؛ تغییر اسکیما باید در `generate_sql.py` نیز اعمال شود. Init جایگزین Migration اسکیما نیست.
- برای توقف سرویس‌ها از `docker compose stop` یا `docker compose down` استفاده کنید. دستور `docker compose down -v` داده‌های Volume را حذف می‌کند.
- هنگام ادغام با ریپازیتوری مشترک، تغییرات Compose و تنظیمات سایر تیم‌ها و Workflowهای Deployment را حفظ کنید؛ استقرار VPS نیازمند هماهنگی Infra است.
