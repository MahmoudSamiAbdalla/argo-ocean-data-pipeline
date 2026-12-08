# Ocean Data Engineering Pipeline (ARGO)

> **Quick start (English).** ARGO float data (NetCDF from the Ifremer GDAC) is cleaned and loaded into a
> star schema on SQL Server, with dbt marts, an Airflow DAG and a Streamlit/Folium dashboard.
> The rest of this README is in Arabic; the commands below are everything needed to run it.
>
> 1. `export MSSQL_SA_PASSWORD='<a strong password>'` (or put `MSSQL_SA_PASSWORD=...` in a `.env` file next to
>    `docker-compose.yml`). No password is stored in the repo; `docker compose` stops and asks for one if it is unset.
> 2. `docker compose up -d sqlserver`
> 3. `docker compose run --rm pipeline`  (extract -> clean -> star schema -> load)
> 4. `docker compose up dashboard`  -> http://localhost:8501
>
> Without Docker: `pip install -r requirements.txt`, then `python argo_phase1.py` and `python argo_phase2.py`
> (`--sqlite` for a local SQLite test file, `--overwrite` to skip the confirmation prompt), then
> `streamlit run argo_dashboard.py`. Optional dbt marts: `pip install dbt-sqlserver`, set `DBT_PASSWORD`,
> then `cd dbt_ocean && dbt run --profiles-dir . && dbt test --profiles-dir .`.
>
> **Warning:** `argo_phase2.py` drops and recreates the five warehouse tables in `OceanDB` (it asks for the
> database name to confirm on SQL Server unless `--overwrite` / `ARGO_OVERWRITE=1` is set). Back up first.
> Airflow and dbt details are in the Arabic sections below; `data/` and `*.nc` files are git-ignored.

## الفكرة
منصة هندسة بيانات: بتسحب بيانات عوامات ARGO (حرارة/ملوحة/ضغط) بصيغة NetCDF من Ifremer، تنضّفها، وتحطها في Star Schema على SQL Server (OceanDB)، وبعدها داشبورد Streamlit + Folium.

## المعمارية
```
Ifremer GDAC (NetCDF)
   -> argo_phase1.py   extract + clean (xarray/pandas, QC filter, vectorised)
   -> argo_phase2.py   star schema + bulk load (SQLAlchemy + pyodbc fast_executemany)
        DimFloat, DimTime, DimLocation, DimDepthLayer, FactOceanReadings
   -> dbt_ocean/       marts (SQL versioned + tests)
   -> argo_dashboard.py  Streamlit + Folium (filters: Float, Year)
Airflow DAG (airflow/dags) بيشغّل الخطوات بالترتيب weekly + retries + quality check
Docker Compose: sqlserver + pipeline + dashboard
```

## ليه كل خطوة (Why)
- **Star Schema**: الـFact فيها أرقام ومفاتيح بس، والوصف في الـDimensions، فالـJoins والتجميعات أسرع والتخزين أقل.
- **Bulk load**: `to_sql` + `fast_executemany` بدل loop صف-صف.
- **QC filter**: بنستبعد قياسات ARGO اللي علامة جودتها مش 1 أو 2، ونفضّل القيم المعايَرة `_ADJUSTED`.
- **Docker**: نفس البيئة على أي جهاز. **Airflow**: ترتيب + إعادة محاولة + سجل. **dbt**: التحويلات كـSQL بإصدارات واختبارات.

## بيانات جاهزة عندك
لو عندك ملفات ARGO (`*_prof.nc`) حطها في فولدر `data/floats/` جنب السكريبتات، والـpipeline هيستخدمها بدل التحميل (من غير نت). لو مفيش، بيحمّل العوامة الموجودة في FLOATS.
الملف اللي بيفشل في القراءة بيتخطّى مع تحذير ومش بيوقف التشغيل.

## تشغيل بـ Docker (الأسهل)
```
docker compose up -d sqlserver
docker compose run --rm pipeline
docker compose up dashboard      # http://localhost:8501
```
**الباسورد مطلوب قبل أي أمر** (مفيش باسورد مكتوب في الملف): `set MSSQL_SA_PASSWORD=<باسورد قوي>` على ويندوز، أو حطه في ملف `.env` جنب `docker-compose.yml`. لو مش محدد، `docker compose` هيقف ويقولك تحطه. منفذ SQL Server مربوط بـ `127.0.0.1:1433` بس (مش مفتوح على الشبكة)، والـdashboard على `8501`.

## تحذير مهم: التحميل بيمسح الجداول
`argo_phase2.py` بيعمل DROP وإعادة إنشاء لـ 5 جداول (DimFloat, DimTime, DimLocation, DimDepthLayer, FactOceanReadings) في قاعدة OceanDB. على SQL Server بيطبع تحذير بالقاعدة والجداول وبيطلب منك تكتب اسم القاعدة، او تشغّل بـ `--overwrite` (او `ARGO_OVERWRITE=1` في Airflow). مع SQLite مفيش تأكيد. ملف docker-compose بيستخدم `--overwrite` للـpipeline عشان القاعدة جوه الكونتينر. لو في جداول مهمة بنفس الأسماء، اعمل Backup الأول.

## مشكلة SSL عند التحميل
ماتوقفش التحقق من الشهادة. استخدم ملفات `data/floats/*_prof.nc` المحلية (من غير نت)، او أصلح الثقة: حدّث Windows/Python (`pip install -U certifi`)، او لو الشبكة بتستخدم بروكسي/شهادة شركة اضبط `REQUESTS_CA_BUNDLE` على ملف الشهادة.

## معالجة الأخطاء والـLogging
- كل سكريبت بيعمل log لكل خطوة: `STEP start: <اسم الخطوة>` و`STEP done: <اسم الخطوة>`، ولو خطوة فشلت بيطبع `STEP failed: <اسم الخطوة> -> <السبب>`.
- `argo_phase2.py` فيه `try/except` حوالين كل خطوة (تكوين الـengine، الاتصال، إنشاء القاعدة، الاستخراج، بناء الـstar schema، إنشاء الجداول، تحميل كل جدول لوحده، واستعلامات التحقق). الفشل بيتحوّل لـ`StepError` فيها اسم الخطوة ورسالة مفهومة، وبيترمي تاني (مش بيتخفي) عشان Airflow يعلّم الـtask فاشلة.
- رسائل الأعطال الشائعة بتتترجم لسبب واضح: مش لاقي ODBC driver، login failed، القاعدة مش موجودة، السيرفر مش راد، أو pyodbc مش متثبت.
- `argo_phase1.py`: بيسجّل كل ملف بيقراه وعدد الصفوف النضيفة، ولو ملف فشل بيتخطّى بتحذير من غير ما يوقف التشغيل، ولو مفيش ولا صف نضيف بيرمي خطأ واضح.

## تشغيل Airflow UI (ويندوز)
```
pip install "apache-airflow==3.3.2"
set AIRFLOW_HOME=%USERPROFILE%\airflow
set AIRFLOW__CORE__DAGS_FOLDER=C:\path\to\ocean-argo-project\airflow\dags
set ARGO_HOME=C:\path\to\ocean-argo-project
set ARGO_DB_URL=sqlite:///%ARGO_HOME%\ocean_test.db      (تجربة محلية)  أو  mssql+pyodbc://... للـSQL Server
set ARGO_SKIP_DBT=1        (لو مش مثبت dbt-sqlserver، الـtask تبقى skipped مش success)
airflow db migrate
airflow standalone
```
بعد كده افتح `http://localhost:8080`، فعّل الـDAG `argo_ocean_pipeline` وشغّله (Trigger)، وتابع الحالة في Grid view والـLog من صفحة الـtask. على SQL Server حط `ARGO_OVERWRITE=1` للـworker عشان الـDAG يقدر يعيد بناء الجداول.

## تشغيل بدون Docker (ويندوز)
```
pip install -r requirements.txt
python argo_phase2.py            # على SQL Server: هيحذّر وتكتب اسم القاعدة (OceanDB) للتأكيد
python argo_phase2.py --overwrite  # من غير سؤال (للاستخدام الآلي)
python argo_phase2.py --sqlite   # للتجربة (ملف ocean_test.db، من غير تأكيد)
streamlit run argo_dashboard.py
```

## Airflow / dbt
- ضع المشروع في `/opt/argo` على Airflow وحط الـDAG في فولدر dags. الـDAG: extract -> load -> dbt -> quality_check.
- dbt: `pip install dbt-sqlserver`، اضبط DBT_PASSWORD، ثم `cd dbt_ocean && dbt run --profiles-dir . && dbt test --profiles-dir .`

## حالة الاختبار
مختبر فعليًا هنا (لينكس): المراحل 1-2 على SQLite بالداتا الحقيقية (17 عوامة، 1,311,907 صف في الـFact، 0 orphans)، وAirflow 3.3.2 اشتغل كـscheduler + api-server + dag-processor وتم تشغيل الـDAG من الـUI: `extract_and_clean` و`build_and_load_star_schema` و`quality_check` نجحوا، و`dbt_run_and_test` اتعلمت skipped (ARGO_SKIP_DBT=1).

مختبر فعليًا على ويندوز (7 ديسمبر 2026، جهازك): SQL Server 2022 حقيقي، تحميل OceanDB (18 عوامة، 1,322,206 صف)، الداشبورد قارئ من القاعدة، والـDAG اشتغل من واجهة Airflow 2.9 جوه Docker (extract وload نجحوا، dbt skipped).
**لسه غير متجرب:** `dbt` على SQL Server (dbt-sqlserver + DBT_PASSWORD) و`dbt_run_and_test` جوه Airflow.

## أفكار للعرض التقديمي
المشكلة (أيام تنضيف) -> الحل (pipeline) -> الـStar Schema -> demo للداشبورد -> الـscale (Docker/Airflow/dbt) -> الأرقام (عدد الصفوف، زمن التحميل).
