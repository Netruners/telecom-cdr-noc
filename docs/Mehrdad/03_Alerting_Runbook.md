# راهنمای اجرایی هشدار زنده و تاریخی — نسخه 1.4

**مالک: ClickHouse/Grafana | وضعیت: طرح اجرایی و کد اولیه؛ نیازمند smoke-test واقعی**

## ۱. تصمیم معماری

- Spark همان هشت ستون KPI را می‌فرستد؛ grain یک Cell × یک دقیقه UTC روی `end_ts`، Append پس از بسته‌شدن Watermark. Trigger اولیه ۱۰ ثانیه و watermark پنج دقیقه، مشروط به بنچمارک. نرخ‌ها و flag در DB محاسبه می‌شوند.
- `threshold_breach_flag` یک ستون MATERIALIZED در Stream/Batch/Batch stage/Final است: `established_cnt>=15 AND 5*toUInt128(dropped_cnt)>toUInt128(established_cnt)`. صفر صرفاً یعنی این پنجره شرط اولیه را ندارد. ۲۰٪ دقیق، هشدار نیست. Missing row نه صفر و نه healthy.
- `v_alerts_stream` و `v_alerts_final` با Gaps and Islands، همه دقیقه‌های run متوالی حداقل ۲ دقیقه را برمی‌گردانند (اولین دقیقه بعد از دریافت دومین دقیقه retroactive علامت می‌خورد). `v_active_alerts` برای وضعیت فعلی، با آخرین جفت دقیقه متوالی منتشرشده کار می‌کند، نه همه رخدادهای تاریخچه.
- `cell_alerts` فقط تاریخچه Final است. Job تطبیق بعد از اعتبارسنجی Final آن را از `v_alerts_final` rebuild و publish می‌کند. `v_alert_history` یک سطر در هر incident (cell_id, region_id, run_start) ارائه می‌دهد. Run تاریخی کوتاه‌تر از دو دقیقه حذف می‌شود.
- Grafana-managed Alerting خودش SQL را هر ۱۰ ثانیه اجرا می‌کند، state/notification را مدیریت می‌کند و لازم نیست dashboard باز باشد. View معمولی در SELECT محاسبه می‌شود، timer یا INSERT trigger نیست. نه Python loop لازم است نه Prometheus برای هشدار CDR. برای مانیتورینگ عملیاتی Prometheus اختیاری است.

## ۲. ساختار تازه و امنیت

`01_init.sql` روی محیط خالی: هر DB شامل ۸ جدول فیزیکی و ۱۰ view (در مجموع ۲۴ و ۳۰)، علاوه بر staging موقت هنگام replay/publish. جدول جدید `live_alert_control` دفترچه append-only وضعیت Run است، نه جدول دوم هشدار. این تصمیم برای جلوگیری از تشخیص نادرست بعد از write جزئی/stall ضروری است. `v_alert_run_state`, `v_kpi_stream_published`, `v_alerts_stream`, `v_alerts_final`, `v_active_alerts`, `v_alert_history` شش view جدید هستند. `v_kpi_stream` خام منطقی با FINAL برای reconciliation و audit باقی می‌ماند؛ Live dashboard باید `v_kpi_stream_published` را بخواند.

کاربر Grafana فقط SELECT ویوها/جداول موردنیاز، کاربر Spark فقط INSERT KPI/metrics مقصد خود؛ ناشر control مجوز INSERT کنترل و SELECT view وضعیت دارد. کاربر DB admin فقط publish/EXCHANGE و مدیریت scope. مجوزهای لازم برای خواندن view با SQL SECURITY/نسخه انتخابی بررسی شود؛ SELECT پایه را در صورت نیاز محدود بدهید. private HTTP/native و secret جدا؛ credentials در Git/SQL ذخیره نشود. `CREATE IF NOT EXISTS` migration نیست. قبل از مهاجرت backup/restore، توقف writers و Alert Rules، اضافه کردن MATERIALIZED flag در هر چهار جدول (Batch stage نیز)، `MATERIALIZE COLUMN threshold_breach_flag` در صورت نیاز و انتظار تکمیل mutation، ساخت جدول کنترل و replace viewها به ترتیب وابستگی، smoke-test و فعال‌سازی. گزینه امن‌تر برای پروژه هنوز راه‌اندازی volume جدید و انتقال explicit/validated است. حذف volume قدیمی ممنوع.

## ۳. قرارداد کنترل انتشار (جدید؛ جدا از هشت ستون)

| فیلد | نوع | مسئول/معنی |
|---|---|---|
| revision | UInt64 | ناشر واحد Driver/orchestrator؛ افزایش سراسری در همان DB، نه batchId مستقل پس از reset |
| run_id | String | شناسه اجرای منطقی، restart همان run؛ replay جدا |
| status | LowCardinality(String) | RUNNING/DRAINING/COMPLETED/FAILED/IDLE |
| scope_start | DateTime('UTC') | ابتدای اولین دقیقه snapshot، ثابت در run |
| closed_through | Nullable(DateTime('UTC')) | **شروع** آخرین دقیقه‌ای که بسته‌شدن و انتشار موفق آن تا این مرز تأیید شده، inclusive؛ NULL یعنی هنوز هیچ دقیقه‌ای تأیید نشده |
| heartbeat_at | DateTime64(3,'UTC') DEFAULT now64(3) | ساعت واقعی سرور در لحظه انتشار وضعیت معتبر، برای stale؛ Spark ارسال نکند |

مالک DB جدول و مجوز را آماده می‌کند؛ هم‌تیمی Spark یا orchestrator باید publisher را به progress موفق متصل کند. تنها یک publisher سریالی، همان Driver/مالک lifecycle؛ executorها و چند job همزمان ننویسند. بعد از هر micro-batch موفق و تأیید commit/emit، snapshot وضعیت را publish کند. callback صرف شروع foreachBatch یا پس از INSERT ولی قبل از commit Spark کافی نیست. از StreamingQueryProgress پس از موفقیت batch و evidence commit استفاده شود؛ اگر Spark watermark در progress مربوط به مرحله بعد است، cutoff قبلی را حفظ کن تا بسته‌شدن/emit تأیید شود. فرمول تبدیل watermark واقعاً اعمال‌شده: بزرگ‌ترین شروع دقیقه aligned که `window_start + 60s <= applied_watermark`، با scope و drain معتبر. مثال watermark=00:14:59 → 00:13:00؛ 00:14 هنوز بسته نیست. هرگز `max(window_start)`، آخرین heartbeat یا clock فعلی را به جای cutoff نگذار. اگر یک key واقعاً غایب است، missing state نمایش داده شود، نه ایجاد KPI مصنوعی. در baseline کامل، missing بسته‌شده خطای آزمون است؛ sparse واقعی عدم مشاهده است.

`alert_run_control.py` یک helper استاندارد Python بدون dependency اضافی است. آن را import کنید؛ خودش loop/daemon ندارد و watermark را حدس نمی‌زند. `CH_HTTP_URL`, `CH_DATABASE`, `CH_USER`, `CH_PASSWORD` از محیط امن؛ HTTP فقط شبکه خصوصی/HTTPS مناسب. دسترسی SELECT/INSERT کنترل و timeout لازم. انتشار callbackها به صورت سریالی و بدون reorder؛ revision زیر قفل lifecycle خوانده/افزایش داده می‌شود. در timeout ممکن است insert انجام شده باشد؛ وضعیت فعلی را بازخوانی و همان snapshot را retry کن، failure را پنهان نکن. هیچ تضمین compare-and-swap در MergeTree نیست؛ single writer و قفل ضروری‌اند. در اولین راه‌اندازی:

```python
from alert_run_control import publish
# only after maintenance gate, empty isolated live table and fixed inventory
publish('dev-stream-001', 'RUNNING', '2026-01-01T00:00:00Z', new_run=True)
# after confirmed completed micro-batch (illustrative, not hardcoded in real job)
publish('dev-stream-001', 'RUNNING', '2026-01-01T00:00:00Z', '2026-01-01T00:05:00Z')
# successful progress without a new closed minute: keep cutoff, refresh heartbeat
# end only after producer finished, target offsets consumed and drain completed
publish('dev-stream-001', 'DRAINING', '2026-01-01T00:00:00Z', '2026-01-01T00:05:00Z')
publish('dev-stream-001', 'COMPLETED', '2026-01-01T00:00:00Z', '2026-01-01T00:05:00Z')
```

این مثال اعداد فرضی دارد و کد integration کامل Spark نیست. در عمل `cutoff` از progress معتبر گرفته می‌شود، نه literal بالا. SQL معادل برای اولین Run خالی:

```sql
INSERT INTO telecom_dev.live_alert_control (revision,run_id,status,scope_start,closed_through)
VALUES (1,'dev-stream-001','RUNNING','2026-01-01 00:00:00',NULL);
```

Heartbeat پیش‌فرض stale بعد از ۱۲۰ ثانیه بدون progress معتبر؛ این عدد پیشنهادی برای trigger ده‌ثانیه‌ای است و باید بعد از تست latency تنظیم شود. اگر job واقعاً healthy ولی idle است، publisher می‌تواند فقط با health تأییدشده heartbeat بدون advance بدهد؛ تولید heartbeat کور با timer ممنوع. در finite replay، پایان drain را صریحاً ثبت کن؛ در شکست `FAILED` با cutoff قبلی. عدم امکان نوشتن control → heartbeat قدیمی می‌ماند، rule سلامت فعال می‌شود. علاوه بر heartbeat، offset/lag و عدم پیشرفت watermark با وجود backlog باید در داشبورد عملیاتی بررسی شوند؛ heartbeat به تنهایی اثبات پیشرفت داده نیست.

## ۴. معنای وضعیت زنده و جلوگیری از رفع هشدار اشتباه

`v_active_alerts` هر سلول inventory را با یک label پایدار برمی‌گرداند. از تمام جفت‌های متوالی تا cutoff، آخرین تصمیم معتبر را می‌گیرد؛ pair باید اختلاف دقیق ۶۰ ثانیه داشته باشد. پنجره‌های درج‌شده پس از cutoff در تصمیم وارد نمی‌شوند. `network_value` (0/1) آخرین تصمیم **شناخته‌شده** است؛ اگر هیچ جفتی وجود ندارد 0 اولیه، نه اثبات سلامت. `alert_value` (0/1/-1) نمایش فعلی است و در وضعیت غیر CURRENT مقدار -1 دارد. `data_state`:

| وضعیت | معنی |
|---|---|
| CURRENT | جفت متوالی دقیقاً تا cutoff موجود و Run تازه/فعال |
| WAITING_WATERMARK | هنوز دو دقیقه از scope تأیید نشده |
| UNKNOWN | cutoff پیش رفته ولی آخرین جفت کامل نیست |
| STALE | Run فعال است اما heartbeat بیش از ۱۲۰ ثانیه قدیمی است |
| INACTIVE | Run تکمیل/شکست/idle شده، وضعیت زنده قابل قضاوت نیست |

در UNKNOWN/STALE/INACTIVE، `network_value` آخرین تصمیم را نگه می‌دارد (یک latch محاسباتی بر اساس تاریخچه موجود، نه state ذخیره‌شده Grafana). به این ترتیب یک gap، توقف یا پایان run به تنهایی recovery کاذب نمی‌دهد. Rule شبکه عمداً از `network_value`، نه `alert_value` استفاده می‌کند. Rule کیفیت جداست. پنل باید مقدار -1 را خاکستری/Unknown نشان دهد و Firing قدیمی را با برچسب last known/stale تفسیر کند. در این پیاده‌سازی تا جفت متوالی جدید و معتبر، resolve قطعی نمی‌شود؛ ممکن است محافظه‌کارانه دیرتر resolve شود. این انتخاب مهندسی برای داده کنترل‌شده پروژه است. هرگونه بازنویسی داده committed یا تغییر inventory در همان run ممنوع است. کنترل snapshot در یک query با یک مرجع ctl خوانده می‌شود؛ cutoff فقط بعد از commit منتشر می‌شود. ClickHouse snapshot چندجدولی تراکنشی نیست؛ عدم بازنویسی و publisher سریالی پیش‌شرط است.

هنگام run جدید، maintenance gate: pause/mute rules، توقف writer قدیمی، ثبت terminal state و archive، reset/تعویض کنترل‌شده stream مقصد (یا DB جدا)، بارگذاری inventory ثابت، شروع run_id جدید با cutoff NULL، سپس reset/بررسی Alert instances و unpause در زمان مناسب. Notification ناشی از reset/پایان اداری recovery شبکه نیست. Replay همیشه staging/DB ایزوله، به Rule اصلی وصل نیست. اگر نیاز به ضبط همه notificationها یا تضمین delivery هر incident سریع دارید outbox durable و dispatcher/alert event queue جدا لازم است؛ MVP polling Grafana چنین تضمینی ندارد. تاریخچه Final همه incidentهای snapshot را ثبت می‌کند. در demo replay را طوری pace کن که هر تغییر معتبر حداقل چند evaluation باقی بماند؛ صرف ۱۰ ثانیه ارزیابی، تحویل هر رخداد را تضمین نمی‌کند.

## ۵. تنظیم Grafana (یک بار؛ بعد خودکار)

۱. Grafana + plugin رسمی `grafana-clickhouse-datasource` را با نسخه pinned آماده کن. Data source را با حساب read-only backend و آدرس خصوصی CH تعریف، Save & test و Explore را اجرا کن. Rule از سرور Grafana اجرا می‌شود، نه مرورگر. 

۲. Alerting → Alert rules → New alert rule (Grafana-managed). نام `CDR Dev - Cell Drop Incident`، Data source ClickHouse، Format **Table**، Query A:

```sql
SELECT cell_id, region_id, toFloat64(network_value) AS value
FROM telecom_dev.v_active_alerts;
```

هر سطر یک instance با labels ثابت cell_id/region_id و دقیقاً یک عدد. در Advanced، B=Reduce Last روی A (اگر numeric table مستقیم قابل threshold است می‌توان حذف کرد؛ preview تأیید شود)، C=Threshold IS ABOVE 0.5 روی B، Set as alert condition. Classic condition استفاده نکن چون multi-dimensional labels لازم‌اند. Evaluation group مثلاً 10s (اگر min interval نسخه اجازه می‌دهد؛ در غیر این صورت 30s)، Pending=0s، Keep firing for=0s. Pending دو دقیقه غلط است: دو evaluation روی همان دقیقه دو پنجره event-time نیستند. No Data و Error برای rule شبکه=Keep last state؛ عدم query/ردیف را recovery ندان. MissingSeries در Grafana می‌تواند eviction/Resolved تولید کند؛ inventory پایدار، no row deletion در Run، test reset/DB failure و در صورت وقوع به `grafana_state_reason` توجه شود. Rule سلامت جدا لازم است. Query variables dashboard و `$__timeFilter(window_start)` را در rule استفاده نکن؛ تاریخ داده 2026-01-01 است و rule مستقل از range داشبورد/clock فعلی query می‌کند.

۳. Rule `CDR Dev - Pipeline health`، Format Table، یک عدد، IS ABOVE 0.5، interval 10s و Pending 0/30s بنا بر تست:

```sql
SELECT 'pipeline' AS component,
       toFloat64(countIf(status = 'FAILED' OR (is_running = 1 AND is_stale = 1)) > 0) AS value
FROM telecom_dev.v_alert_run_state;
```

این rule وقتی عمداً هیچ Run تعریف نشده 0 (idle) دارد؛ اگر deployment باید active باشد کنترل not initialized را نیز جدا alarm کنید. No Data/Error را در rule سلامت به No Data/Error (یا Alerting طبق سیاست) تنظیم و route کنید؛ در دسترس نبودن CH باید خودش alarm عملیاتی باشد. برای هر سلول missing بسته‌شده rule `CDR Dev - Missing KPI`:

```sql
SELECT cell_id, region_id, toFloat64(data_state = 'UNKNOWN') AS value
FROM telecom_dev.v_active_alerts;
```

Pending اولیه 30s برای جلوگیری از نویز، شرط above 0.5؛ در صورت توقف pipeline rule سلامت مسئول STALE/FAILED است. در دیتاست sparse، unknown الزاماً خطا نیست؛ این rule ویژه baseline متراکم پروژه است، قبل از generalization تنظیم شود. `WAITING_WATERMARK` طبیعی است، نیازمند alarm شبکه نیست. Rule را برای DB standard با SQL ثابت و label dataset=standard جدا بساز؛ fixture پیش‌فرض mute.

۴. Contact points → Create contact point، Telegram/Email/Webhook، Test. Telegram نیاز به bot token و chat ID و شبکه قابل دسترس دارد؛ ایمیل SMTP فعال. Secret را در config امن ذخیره کن. Notification policies: route با `dataset=dev`, `kind=network` یا `kind=pipeline`; Group by `alertname, dataset, cell_id` برای network، group wait مثلاً 0–10s، group interval 30s، repeat interval 1h (با محدودیت/نسخه و duration replay تست شود). Resolved notification را برای network فعال کن، متنش به «شرط آخرین جفت معتبر دیگر برقرار نیست» محدود باشد. از تعبیر recovery قطعی برای MissingSeries یا administrative reset پرهیز. برای demo کوتاه، group wait طولانی ممکن است قبل از ارسال resolved شود؛ تست واقعی contact point مهم است.

نمونه annotation Summary: `High drop rate on {{ $labels.cell_id }}`، Description: `Two consecutive committed one-minute windows breached the CDR threshold. Check freshness and last decision in NOC Live.`. static labels: dataset=dev, kind=network, severity=warning (severity پیشنهادی نه الزام PDF). Dashboard link به پنل Active Alerts و last known state.

۵. Rule preview: یک alert instance برای هر cell؛ با یک جفت بد firing، جفت سالم بعدی resolved، تکرار همان evaluation notification جديد نمی‌سازد مگر repeat policy. مرورگر را ببند و دریافت Notification را بررسی کن. Grafana server/DB باید روشن باشند؛ اگر خود Grafana خاموش باشد alert اجرا نمی‌شود. Prometheus مستقل از این مسیر است. provisioning JSON/YAML را بعد از تست و تثبیت نسخه از UI export و در repo بدون secret commit کن؛ این بسته provisioning نسخه‌خاص آماده نصب ندارد.

## ۶. پنل‌ها و کوئری‌ها

Live KPI: `v_kpi_stream_published` با time range absolute 2026-01-01 UTC، refresh 10s. Active status Table: `SELECT cell_id,region_id,alert_value,data_state,network_value,last_decision_window,closed_through,heartbeat_at FROM telecom_dev.v_active_alerts ORDER BY cell_id`؛ value mapping -1 Unknown, 0 Normal condition, 1 Firing condition. شمارش current incidents (تعداد سلول نه تعداد پنجره):

```sql
SELECT countIf(alert_value=1) AS firing_cells,
       countIf(alert_value=0) AS normal_condition_cells,
       countIf(alert_value=-1) AS unknown_cells
FROM telecom_dev.v_active_alerts;
```

صفر normal در view خالی را به معنی سلامت ندان؛ ابتدا وجود run/inventory بررسی شود. Pending single bad minute را جدا با `threshold_breach_flag` نشان بده. تاریخچه Live tentative از `v_alerts_stream`; برای alert timeline تمام KPI منتشرشده با LEFT JOIN روی `(cell_id,window_start)` با v_alerts_stream؛ 1 فقط در confirmed run، gaps به NULL/Unknown، non-alert present=0. Final incident Table از `v_alert_history` و minute details از `cell_alerts`، time axis تاریخی، نه alert rule. `run_windows` تعداد دقیقه در snapshot نهایی است نه مدت wall-clock Notification. Incident پایان آخرین window+60s.

## ۷. Final: Job اجرای یک‌باره در هر Reconciliation

پس از توقف/قفل writerها، تطبیق raw snapshot و scope، validate Batch stage و publish Batch، export اختلاف‌های Stream با Batch، ساخت Final stage و verify دقیق، Final را با EXCHANGE منتشر کن. در همان maintenance gate (reader باید old snapshot یا maintenance ببیند) Job هشدار را اجرا کن:

```bash
# on DB admin host, private client config, after Final has been verified
CH_CONFIG=/secure/client.xml bash publish_final_alerts.sh telecom_dev 400 10000
# standard: 20000 1000000; use actual expected counts for modified datasets
```

اسکریپت `publish_final_alerts.sh` پس از تأیید `v_final_diff=0` و تعداد کلیدها/attempts موردانتظار، `alerts_new` را از `cell_alerts` clone، از `v_alerts_final` insert، exact per-row equality و uniqueness را check و EXCHANGE می‌کند. snapshot قبلی در `alerts_new` باقی می‌ماند. قبل از run بعدی با مالک DB archive/drop فقط stage قدیمی پس از verification؛ اگر stage موجود باشد script عمداً abort می‌کند. lock محلی flock فقط همان host؛ قفل خارجی مشترک reconciliation، توقف writerها و کنترل readerها بر عهده orchestration است. دو EXCHANGE تراکنش چندجدولی نیستند؛ در failure gate را باز نکن و با rollback هر دو snapshot سازگار برگردان. اسکریپت فقط بخش alerts از Job است، Batch/Final را خودش نمی‌سازد و scheduler نیست. در MVP یک بار بعد از هر Batch/Final اجرا (حتی دستی برای اولین تست)؛ پس از تثبیت، یک task در Bash/Airflow DAG پس از موفقیت reconciliation. اجرای دائمی اسکریپت لازم نیست.

## ۸. تست پذیرش

| تست | انتظار |
|---|---|
| 20% دقیق / established=14 | flag=0 حتی اگر نرخ بالا باشد |
| یک دقیقه بد منفرد | flag=1، incident=0 |
| ۲ دقیقه بد پشت سر هم | firing در دومین دقیقه، تاریخچه هر دو دقیقه |
| دقیقه بد سوم | یک incident ادامه‌دار، ۳ سطر تاریخی |
| gap 60s واقعی (مثلاً 00:02 و 00:04) | دو دقیقه غیرمتوالی؛ incident جدید نیست؛ unknown اگر latest pair ناقص |
| جفت بعدی معتبر با یک دقیقه سالم | network_value=0 و Resolved |
| write جزئی بعد از cutoff | در live query وارد نشود؛ control فقط پس از موفقیت |
| توقف Driver / heartbeat قدیمی | وضعیت STALE، rule سلامت firing، آخرین network_value حفظ شود |
| query error / حذف label | rule شبکه keep last؛ بررسی رفتار MissingSeries و notification عملی |
| پایان Replay | INACTIVE/آخرین state معلوم؛ maintenance reset، نه recovery کاذب |
| Replay سریع | تاریخچه Final کامل؛ delivery همه live incidentها تضمین نمی‌شود |
| dev/standard baseline | هرکدام ۸ دقیقه هشدار، ۲ incident؛ dev 00:05–08 و 00:15–18؛ standard 00:25–28 و 01:15–18 |
| fixture و late | fixture مستقل؛ tail طبیعی Append؛ بعد از reconcile final مطابق batch |

`test_alert_reference.py` مرجع مستقل Python برای الگوریتم، داده واقعی و edge case است؛ اجرای آن اثبات اجرای SQL/Grafana نیست. بعد از fresh init، `04_alerts_smoke_test.sql` را فقط روی یک سرور disposable با telecom_fixture خالی اجرا کن (داده آزمایشی باقی می‌ماند؛ با fixture واقعی مخلوط نشود). سپس preview و ارسال واقعی Grafana را تست کن. از `SELECT * FROM telecom_dev.v_alerts_final` و `SELECT * FROM telecom_dev.v_active_alerts` برای بررسی per-key استفاده کنید. در همین محیط بسته حاضر ClickHouse server و Grafana اجرا نشده‌اند.

## منابع رسمی

- https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/alerting/
- https://grafana.com/docs/grafana/latest/alerting/examples/table-data/
- https://grafana.com/docs/grafana/latest/alerting/alerting-rules/create-grafana-managed-rule/
- https://grafana.com/docs/grafana/latest/alerting/guides/missing-data/
- https://grafana.com/docs/grafana/latest/alerting/fundamentals/alert-rule-evaluation/
- https://clickhouse.com/docs/sql-reference/statements/create/view
- https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html
