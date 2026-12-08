"""GA4 sample ecommerce -> два CSV для Tableau Public: metrics.csv та funnel.csv.

metrics.csv — сесії, замовлення, виручка за днями та зрізами (KPI, тренд, діаграми зрізів).
funnel.csv  — воронки Observed / Ordered у "довгому" форматі (1 рядок = 1 крок).
              Колонки зрізів ті самі, що в metrics.csv, тому фільтри Tableau працюють для обох файлів.

Уся бізнес-логіка (сесії, замовлення, джерела трафіку, landing page, кроки воронки)
міститься в SQL: sql/ga4_sessions.sql.
Python лише запускає SQL, перевіряє цілісність даних, агрегує сесії до рядків
"день × зрізи" (щоб файл був меншим) і зберігає CSV.
"""
from __future__ import annotations

from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import re

import pandas as pd


# ========================== НАЛАШТУВАННЯ ==========================
PROJECT_ID = "your-gcp-project-id"  # ваш Google Cloud project ID
LOCATION = "US"
SESSION_DATE_FROM = "2020-11-01"
SESSION_DATE_TO = "2021-01-31"  # включно; фільтр за стартом сесії (UTC)

# Порожньо = читання сесій напряму з BigQuery.
# Можна вказати збережений CSV сесій (результат sql/ga4_sessions.sql), щоб працювати без BigQuery.
LOCAL_SESSIONS = ""
USE_STORAGE_API = True
RESUME_JOB_ID = ""  # повторне завантаження результату вже виконаного запиту
MAX_BYTES_BILLED = 10 * 1024**3
INCLUDE_EXACT_LANDING = False  # True: додати колонку з конкретною landing page (файли будуть більшими)

OUTPUT_ROOT = Path("/content") if Path("/content").is_dir() else Path.cwd()


def default_sql_path():
    """sql/ga4_sessions.sql поруч із папкою src/ (або в поточній папці, якщо код вставлено в комірку)."""
    try:
        return Path(__file__).resolve().parent.parent / "sql" / "ga4_sessions.sql"
    except NameError:
        return Path.cwd() / "sql" / "ga4_sessions.sql"


@dataclass
class Config:
    project: str = PROJECT_ID
    location: str = LOCATION
    date_from: str = SESSION_DATE_FROM
    date_to: str = SESSION_DATE_TO
    local_sessions: str = LOCAL_SESSIONS
    use_storage_api: bool = USE_STORAGE_API
    resume_job_id: str = RESUME_JOB_ID
    max_bytes_billed: int = MAX_BYTES_BILLED
    exact_landing: bool = INCLUDE_EXACT_LANDING
    sql_path: Path = field(default_factory=default_sql_path)
    output: Path = field(default_factory=lambda: OUTPUT_ROOT / (
        "ga4_dashboard_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")))


def log(message):
    print(message, flush=True)


NANO = Decimal("1000000000")
STEP_NAMES = ("Session Start", "View Item", "Add to Cart", "Begin Checkout",
              "Add Shipping Info", "Add Payment Info", "Purchase")
STEP_COLUMNS = [f"step_{kind}_{i}" for kind in ("observed", "ordered") for i in range(1, 8)]
COUNT_COLUMNS = ("sessions", "orders", "purchasing_session", "session_with_identified_order",
                 "event_count", "purchase_event_count", "purchase_events_missing_order_id",
                 "orders_missing_revenue", "is_start_inferred", "unidentified_purchases_with_revenue")
MONEY_COLUMNS = ("revenue_usd_known", "unidentified_revenue_usd")
# Зрізи дашборду. Усі вони вже пораховані в SQL (крім session_date — день старту в UTC).
DIMENSIONS = ["session_date", "channel_grouping", "session_source_group", "session_medium",
              "campaign_family", "device_category", "operating_system", "device_language",
              "country", "landing_page_category"]


# ============================ ДОПОМІЖНЕ ============================
def validate_config(cfg):
    start, end = pd.Timestamp(cfg.date_from), pd.Timestamp(cfg.date_to)
    if start != start.normalize() or end != end.normalize() or start > end:
        raise ValueError("Дати задавайте як YYYY-MM-DD; початок не пізніше кінця.")
    if start < pd.Timestamp("2020-11-01") or end > pd.Timestamp("2021-01-31"):
        raise ValueError("Цей sample містить лише 2020-11-01 — 2021-01-31.")
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,61}[a-z0-9]", cfg.project):
        raise ValueError("Некоректний project ID (приклад формату: my-project-123456).")


def authenticated_bigquery_client(cfg):
    """Авторизація в Colab, оновлення токена, клієнт BigQuery."""
    import google.auth
    from google.auth.exceptions import DefaultCredentialsError, RefreshError, TransportError
    from google.auth.transport.requests import Request
    from google.cloud import bigquery

    try:
        from google.colab import auth as colab_auth
    except ImportError:
        colab_auth = None
    if colab_auth is not None:
        log("Colab: підтвердіть Google-акаунт, якщо з'явиться запит.")
        colab_auth.authenticate_user(project_id=cfg.project)
    try:
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        credentials.refresh(Request())
    except (DefaultCredentialsError, RefreshError, TransportError) as exc:
        raise RuntimeError(
            "Авторизація Google не готова. У Colab виконайте auth.authenticate_user() "
            "в окремій комірці і повторіть. Дані ще не завантажувались.") from exc
    log("Авторизація успішна.")
    return bigquery.Client(project=cfg.project, location=cfg.location, credentials=credentials)


def to_nanos(value):
    """Гроші -> ціле число мільярдних долар. Цілі числа сумуються без похибок округлення."""
    if value is None or pd.isna(value) or str(value).strip() == "":
        raise ValueError("Порожня сума грошей у даних сесій.")
    exact = Decimal(str(value)) * NANO
    if not exact.is_finite() or exact != exact.to_integral_value():
        raise ValueError(f"Некоректна сума NUMERIC(…,9): {value}")
    return int(exact)


def format_nanos(value):
    number = int(value)
    sign = "-" if number < 0 else ""
    number = abs(number)
    return f"{sign}{number // 10**9}.{number % 10**9:09d}"


def integer_column(frame, key):
    values = pd.to_numeric(frame[key], errors="raise")
    if values.isna().any() or ((values % 1) != 0).any():
        raise ValueError(f"Неціле / пропущене значення в {key}")
    return values.astype("int64")


def load_sql(cfg):
    path = Path(cfg.sql_path)
    if not path.is_file():
        raise FileNotFoundError(f"Не знайдено SQL-файл: {path}. Запускайте скрипт з кореня репозиторію.")
    return path.read_text(encoding="utf-8")


def fetch_sessions(cfg):
    if cfg.project == "your-gcp-project-id":
        raise ValueError("Вкажіть свій PROJECT_ID у налаштуваннях скрипта.")
    session_sql = load_sql(cfg)

    from google.api_core.exceptions import Forbidden
    from google.cloud import bigquery

    client = authenticated_bigquery_client(cfg)
    if cfg.resume_job_id:
        job = client.get_job(cfg.resume_job_id, location=cfg.location)
        if (job.query or "").strip() != session_sql.strip():
            raise ValueError("RESUME_JOB_ID належить іншому SQL. Очистіть його для нового запиту.")
    else:
        dry = client.query(session_sql, location=cfg.location,
                           job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
        estimated = int(dry.total_bytes_processed or 0)
        log(f"Dry run: буде прочитано {estimated / 1024**3:.3f} GiB.")
        if estimated > cfg.max_bytes_billed:
            raise RuntimeError("Оцінка читання перевищує MAX_BYTES_BILLED.")
        job = client.query(session_sql, location=cfg.location, job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=cfg.max_bytes_billed, use_query_cache=True))
    log(f"BigQuery Job ID: {job.job_id}")
    try:
        while True:
            try:
                rows = job.result(timeout=30)
                break
            except FutureTimeoutError:
                log("Запит ще виконується…")
    except KeyboardInterrupt:
        if not job.done():
            job.cancel()
        raise
    if not rows.total_rows:
        raise RuntimeError("Запит повернув 0 сесій. CSV не створено.")
    log(f"Готово до завантаження: {rows.total_rows:,} сесій.")
    try:
        return rows.to_dataframe(create_bqstorage_client=cfg.use_storage_api, progress_bar_type="tqdm")
    except Forbidden as exc:
        raise RuntimeError(
            "Немає доступу до BigQuery Storage Read API. Повторіть з "
            f"USE_STORAGE_API=False, RESUME_JOB_ID='{job.job_id}'.") from exc


# ========================= ПЕРЕВІРКИ ДАНИХ =========================
def prepare_sessions(raw, cfg):
    """Перевіряє логіку даних. Якщо щось не так — зупиняється з помилкою, а не мовчки рахує."""
    df = raw.copy()
    required = (set(COUNT_COLUMNS) | set(MONEY_COLUMNS) | set(STEP_COLUMNS)
                | (set(DIMENSIONS) - {"session_date"})
                | {"session_key", "stream_id", "user_pseudo_id", "ga_session_id",
                   "session_start_ts", "order_key_policy", "landing_page"})
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"У таблиці бракує колонок: {missing}. Використайте sql/ga4_sessions.sql з цього репозиторію.")
    if df.empty or df.session_key.isna().any() or df.session_key.eq("").any() or df.session_key.duplicated().any():
        raise ValueError("Таблиця сесій порожня або має порожній / повторний ключ сесії.")
    if not df.order_key_policy.eq("stream_id+user_pseudo_id+transaction_id").all():
        raise ValueError("Інша політика замовлень. Не використовуйте старий CSV.")
    if pd.api.types.is_numeric_dtype(df.user_pseudo_id.dtype):
        raise ValueError("user_pseudo_id перетворився на число. Читайте CSV з dtype='string'.")
    for key in ("session_key", "stream_id", "user_pseudo_id", "ga_session_id"):
        df[key] = df[key].astype("string")
    df["user_key"] = "u_" + df.stream_id + "_" + df.user_pseudo_id

    # Відбір періоду за часом старту сесії (UTC).
    df["session_start_ts"] = pd.to_datetime(df.session_start_ts, utc=True, format="mixed", errors="raise")
    begin = pd.Timestamp(cfg.date_from, tz="UTC")
    end_exclusive = pd.Timestamp(cfg.date_to, tz="UTC") + pd.Timedelta(days=1)
    df = df.loc[df.session_start_ts.ge(begin) & df.session_start_ts.lt(end_exclusive)].copy()
    if df.empty:
        raise ValueError("Немає сесій у вибраному періоді.")

    for key in list(COUNT_COLUMNS) + STEP_COLUMNS:
        df[key] = integer_column(df, key)
    if not df.sessions.eq(1).all():
        raise ValueError("sessions має дорівнювати 1 у кожному рядку.")

    # Воронка: крок 1 = кожна сесія; прапорці 0/1; послідовна <= відкритої; кроки вкладені.
    if not (df.step_observed_1.eq(1).all() and df.step_ordered_1.eq(1).all()):
        raise ValueError("Крок 1 воронки має дорівнювати 1 для кожної сесії.")
    for i in range(1, 8):
        obs, ordered = df[f"step_observed_{i}"], df[f"step_ordered_{i}"]
        if not obs.isin([0, 1]).all() or not ordered.isin([0, 1]).all():
            raise ValueError(f"Прапорці кроку {i} мають бути 0 або 1.")
        if (ordered > obs).any():
            raise ValueError(f"Крок {i}: послідовна воронка більша за відкриту.")
        if i > 1 and (ordered > df[f"step_ordered_{i-1}"]).any():
            raise ValueError(f"Крок {i}: послідовна воронка не вкладена.")

    # Покупки та замовлення узгоджені між собою.
    if not df.purchasing_session.eq(df.step_observed_7).all():
        raise ValueError("Прапорець покупки суперечить кроку Purchase.")
    if not df.purchase_event_count.gt(0).astype(int).eq(df.purchasing_session).all():
        raise ValueError("purchase_event_count суперечить purchasing_session.")
    if (df.orders < 0).any() or (df.orders > df.purchase_event_count - df.purchase_events_missing_order_id).any():
        raise ValueError("Замовлень більше, ніж подій purchase з ID.")
    if not df.orders.gt(0).astype(int).eq(df.session_with_identified_order).all():
        raise ValueError("session_with_identified_order суперечить orders.")
    if (df.purchase_events_missing_order_id > df.purchase_event_count).any():
        raise ValueError("Покупок без ID більше, ніж покупок.")
    if (df.unidentified_purchases_with_revenue > df.purchase_events_missing_order_id).any():
        raise ValueError("Покупок без ID з сумою більше, ніж усіх покупок без ID.")
    if (df.orders_missing_revenue > df.orders).any() or int(df.orders_missing_revenue.sum()) > 0:
        raise ValueError("Є замовлення без виручки — експорт зупинено, щоб не приховати неповні суми.")

    # Гроші -> цілі числа для точного сумування.
    df["_revenue_nanos"] = df.revenue_usd_known.map(to_nanos).astype("int64")
    df["_unidentified_nanos"] = df.unidentified_revenue_usd.map(to_nanos).astype("int64")
    for key in ("_revenue_nanos", "_unidentified_nanos"):
        if sum(abs(int(n)) for n in df[key]) > 2**63 - 1:
            raise OverflowError("Суми перевищують місткість int64.")
    return df


# ============================== ЕКСПОРТ ==============================
def money_2dp(value):
    """'308.000000000' -> '308.00' (точне округлення до центів)."""
    return f"{Decimal(str(value)).quantize(Decimal('0.01')):.2f}"


def split_tables(table, dims):
    """Розділяє агреговану таблицю на два файли з ОДНАКОВИМИ колонками зрізів.

    metrics.csv: 1 рядок = комбінація зрізів (день × канал × ... × landing page).
                 Метрики: sessions, users, purchase_sessions, orders, revenue_usd, покупки без ID.
    funnel.csv:  1 рядок = комбінація зрізів × тип воронки × крок.
                 Колонки: funnel_kind (Observed/Ordered), step_order (1..7), step_name, step_sessions.
                 Рядки з 0 сесій не записуються: файл у рази менший, суми не змінюються.
    """
    metric_cols = ["sessions", "users", "purchase_sessions", "orders", "revenue_usd",
                   "unidentified_purchase_events", "unidentified_purchases_with_revenue",
                   "unidentified_revenue_usd"]
    metrics = table[dims + metric_cols].copy()
    for key in ("revenue_usd", "unidentified_revenue_usd"):
        metrics[key] = metrics[key].map(money_2dp)

    parts = []
    for kind, label in (("observed", "Observed"), ("ordered", "Ordered")):
        for i, name in enumerate(STEP_NAMES, 1):
            values = table[f"step_{kind}_{i}"]
            rows = values > 0
            part = table.loc[rows, dims].copy()
            part["funnel_kind"] = label           # Observed / Ordered
            part["step_order"] = i                # 1..7 для сортування
            part["step_name"] = f"{i}. {name}"    # номер у назві = правильний порядок
            part["step_sessions"] = values[rows].astype("int64")
            parts.append(part)
    funnel = pd.concat(parts, ignore_index=True)

    # Контроль: кожен крок воронки після перетворення має ту саму суму.
    for kind, label in (("observed", "Observed"), ("ordered", "Ordered")):
        for i in range(1, 8):
            got = int(funnel.loc[funnel.funnel_kind.eq(label) & funnel.step_order.eq(i), "step_sessions"].sum())
            if got != int(table[f"step_{kind}_{i}"].sum()):
                raise AssertionError(f"Воронка {label}, крок {i}: суми не збігаються")
    first = int(funnel.loc[funnel.funnel_kind.eq("Observed") & funnel.step_order.eq(1), "step_sessions"].sum())
    if first != int(metrics.sessions.sum()):
        raise AssertionError("Крок 1 воронки не дорівнює Sessions")
    return metrics, funnel


def save_two_csv(metrics, funnel, output_dir):
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    metrics_path, funnel_path = out / "metrics.csv", out / "funnel.csv"
    metrics.to_csv(metrics_path, index=False, encoding="utf-8-sig", date_format="%Y-%m-%d")
    funnel.to_csv(funnel_path, index=False, encoding="utf-8-sig", date_format="%Y-%m-%d")
    log(f"Створено: {metrics_path} ({len(metrics):,} рядків)")
    log(f"Створено: {funnel_path} ({len(funnel):,} рядків)")
    return metrics_path, funnel_path


def log_summary(metrics, funnel):
    """Підсумки для звірки з дашбордом."""
    sessions = int(metrics.sessions.sum())
    purchase_sessions = int(metrics.purchase_sessions.sum())
    orders = int(metrics.orders.sum())
    revenue = sum(Decimal(v) for v in metrics.revenue_usd)
    unidentified = sum(Decimal(v) for v in metrics.unidentified_revenue_usd)
    log(f"Sessions: {sessions:,} | Сесії з покупкою: {purchase_sessions:,} | Orders: {orders:,}")
    log(f"Revenue: ${revenue:,.2f} | AOV: ${revenue / orders:,.2f} | CR: {purchase_sessions / sessions:.2%}")
    log(f"Покупки без transaction_id: {int(metrics.unidentified_purchase_events.sum()):,} подій "
        f"на ${unidentified:,.2f} (не входять у Revenue)")
    with_revenue = int(metrics.unidentified_purchases_with_revenue.sum())
    all_orders, all_revenue = orders + int(metrics.unidentified_purchase_events.sum()), revenue + unidentified
    log(f"Разом з покупками без ID: Orders {all_orders:,} | Revenue ${all_revenue:,.2f} | "
        f"AOV ${all_revenue / (orders + with_revenue):,.2f} (знаменник: замовлення з сумою, {orders + with_revenue:,})")
    for label in ("Observed", "Ordered"):
        values = [int(funnel.loc[funnel.funnel_kind.eq(label) & funnel.step_order.eq(i), "step_sessions"].sum())
                  for i in range(1, 8)]
        log(f"Воронка {label}:")
        for i, (name, value) in enumerate(zip(STEP_NAMES, values)):
            prev = f" | від попереднього {value / values[i-1]:.1%}" if i and values[i-1] else ""
            log(f"  {i+1}. {name:<18} {value:>8,}  {value / values[0]:>7.2%}{prev}")
    log("Users — унікальні в межах рядка. Не використовуйте SUM(Users) для загальної картки.")


def build_two_csv(cfg=None, input_sessions=None):
    """Повний шлях: BigQuery -> сесії -> перевірки -> metrics.csv + funnel.csv."""
    cfg = cfg or Config()
    validate_config(cfg)
    if cfg.local_sessions:
        raw = pd.read_csv(cfg.local_sessions, dtype="string", keep_default_na=False, encoding="utf-8-sig")
    elif input_sessions is not None:
        raw = input_sessions
    else:
        raw = fetch_sessions(cfg)

    df = prepare_sessions(raw, cfg)
    df["session_date"] = df.session_start_ts.dt.floor("D").dt.tz_localize(None)

    # Групуємо сесії з однаковими значеннями всіх зрізів і сумуємо метрики.
    dims = DIMENSIONS + (["landing_page"] if cfg.exact_landing else [])
    sums = ["sessions", "orders", "purchasing_session", "purchase_events_missing_order_id",
            "unidentified_purchases_with_revenue", "_revenue_nanos", "_unidentified_nanos"] + STEP_COLUMNS
    work = df[dims + sums + ["user_key"]].copy()
    for key in dims:
        if key != "session_date":
            work[key] = (work[key].astype("string").fillna("Unknown")
                         .replace("", "Unknown").astype("category"))
    operations = {key: "sum" for key in sums}
    operations["user_key"] = "nunique"
    grouped = work.groupby(dims, observed=True, dropna=False, sort=True).agg(operations).reset_index()
    for key in sums:  # агрегація не повинна змінювати жодної суми
        if int(grouped[key].sum()) != int(df[key].sum()):
            raise AssertionError(f"Агрегація змінила {key}")

    table = grouped.rename(columns={
        "user_key": "users",
        "purchasing_session": "purchase_sessions",
        "purchase_events_missing_order_id": "unidentified_purchase_events"})
    table["revenue_usd"] = table.pop("_revenue_nanos").map(format_nanos)
    table["unidentified_revenue_usd"] = table.pop("_unidentified_nanos").map(format_nanos)

    metrics, funnel = split_tables(table, dims)
    log(f"Сесій без події session_start: {int(df.is_start_inferred.sum()):,}")
    log_summary(metrics, funnel)
    metrics_path, funnel_path = save_two_csv(metrics, funnel, cfg.output)
    return {"metrics": metrics, "funnel": funnel, "metrics_path": metrics_path, "funnel_path": funnel_path}


def download_two_csv(result):
    from google.colab import files
    files.download(str(result["metrics_path"]))
    files.download(str(result["funnel_path"]))


if __name__ == "__main__":
    RESULT = build_two_csv()
    try:
        import google.colab  # noqa: F401
    except ImportError:
        pass
    else:
        download_two_csv(RESULT)
