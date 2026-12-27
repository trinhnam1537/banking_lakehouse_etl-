"""Truy vấn và logic của portal (tách khỏi UI để test); chạy dưới persona, không tự lọc/che, phân quyền do Lake Formation."""

from __future__ import annotations

import os
import re
from pathlib import Path
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence

REGION = os.environ.get("AWS_REGION", "ap-southeast-1")
ENV = os.environ.get("FINGRAPH_ENV", "dev")
PREFIX = f"fingraph-{ENV}"


@dataclass(frozen=True)
class Persona:
    key: str
    label: str
    profile: str          # profile AWS (credential của role persona)
    workgroup: str        # workgroup Athena của persona
    graph: bool = False   # được gọi Lambda neptune-ops
    ops: bool = False     # được xem Glue job / vận hành
    customer: bool = False


def personas() -> Dict[str, Persona]:
    """Profile đổi được bằng biến môi trường (scripts/assume-all.ps1 của repo hạ tầng sinh *-mcp)."""
    e = os.environ.get
    allowed = [x for x in e("FINGRAPH_PERSONAS", "").split(",") if x]   # máy chủ: khoá persona khi deploy (vd "analyst")
    every = {
        "analyst": Persona("analyst", "Chuyên viên phân tích / RM / AML (DA-BA)",
                           e("FINGRAPH_PROFILE_ANALYST", "fg-analyst-mcp"), f"{PREFIX}-analyst"),
        "de": Persona("de", "Data engineer", e("FINGRAPH_PROFILE_DE", "fg-de-mcp"),
                      f"{PREFIX}-data-engineer", graph=True, ops=True),
        "customer": Persona("customer", "Khách hàng (client 2)", e("FINGRAPH_PROFILE_CUSTOMER", "fg-client2-mcp"),
                            f"{PREFIX}-customer-client-2", customer=True),
    }
    return {k: v for k, v in every.items() if not allowed or k in allowed}


def ops_persona() -> Persona:
    """Quyền đọc số liệu vận hành (trang Vận hành): trên máy chủ là role ops-viewer, máy cá nhân dùng Data engineer."""
    e = os.environ.get
    return Persona("ops", "Vận hành", e("FINGRAPH_PROFILE_OPS", "fg-de-mcp"), e("FINGRAPH_OPS_WORKGROUP", f"{PREFIX}-data-engineer"))


# ------------------------------------------------------------------ chạy Athena

class QueryError(RuntimeError):
    pass


USD_PER_TB, MIN_BILLED = 5.0, 10 * 1024 * 1024      # Athena: 5 USD/TB quét, mỗi câu tính tối thiểu 10 MB
_INT = ("tinyint", "smallint", "integer", "int", "bigint")
_FLOAT = ("double", "float", "real", "decimal")


def typed(v: Optional[str], t: str) -> Any:
    """Athena trả mọi giá trị là chuỗi: đổi lại theo kiểu cột để sắp xếp số, tổng, biểu đồ đúng."""
    if v is None:
        return None
    t = (t or "").lower()
    try:
        if t in _INT:
            return int(v)
        if t.startswith(_FLOAT):
            return float(v)
    except ValueError:
        return v
    if t == "boolean":
        return v.lower() == "true"
    return v


def start_sql(session, workgroup: str, sql: str) -> str:
    return session.client("athena", region_name=REGION).start_query_execution(QueryString=sql, WorkGroup=workgroup)["QueryExecutionId"]


def sql_status(session, qid: str) -> Dict[str, Any]:
    """Trạng thái + dung lượng quét + chi phí ước tính của một câu (không chờ)."""
    q = session.client("athena", region_name=REGION).get_query_execution(QueryExecutionId=qid)["QueryExecution"]
    st, stats = q["Status"], q.get("Statistics") or {}
    scanned = int(stats.get("DataScannedInBytes") or 0)
    done = st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED")
    return {"state": st["State"], "statement_type": q.get("StatementType"),
            "error": explain_error(st.get("StateChangeReason", "")) if st["State"] == "FAILED" else None,
            "scanned_bytes": scanned, "engine_ms": stats.get("EngineExecutionTimeInMillis"),
            "queue_ms": stats.get("QueryQueueTimeInMillis"), "total_ms": stats.get("TotalExecutionTimeInMillis"),
            "usd": round(max(scanned, MIN_BILLED) / 1e12 * USD_PER_TB, 6) if done and st["State"] == "SUCCEEDED" else None}


def sql_page(session, qid: str, token: Optional[str] = None, max_rows: int = 1000,
             header: bool = True) -> Dict[str, Any]:
    """Một trang kết quả đã đổi kiểu. header=False cho câu DDL (SHOW/DESCRIBE): Athena không trả dòng tiêu đề."""
    athena = session.client("athena", region_name=REGION)
    kw: Dict[str, Any] = {"QueryExecutionId": qid, "MaxResults": min(1000, max_rows)}
    if token:
        kw["NextToken"] = token
    page = athena.get_query_results(**kw)
    info = page["ResultSet"].get("ResultSetMetadata", {}).get("ColumnInfo", [])
    cols = [{"name": c["Name"], "type": c.get("Type", "varchar")} for c in info]
    rows = page["ResultSet"]["Rows"]
    if header and not token and rows:
        rows = rows[1:]
    return {"columns": cols, "rows": [[typed(c.get("VarCharValue"), cols[i]["type"] if i < len(cols) else "")
                                       for i, c in enumerate(r["Data"])] for r in rows],
            "next": page.get("NextToken")}


def run_sql(session, workgroup: str, sql: str, timeout_s: int = 90, max_rows: int = 1000) -> List[Dict[str, Any]]:
    athena = session.client("athena", region_name=REGION)
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=workgroup)["QueryExecutionId"]
    deadline = time.monotonic() + timeout_s
    wait = 0.15                                  # truy vấn nhỏ xong trong ~0,7 s: hỏi dày lúc đầu rồi giãn dần (tối đa 1 s)
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.monotonic() > deadline:
            athena.stop_query_execution(QueryExecutionId=qid)
            raise QueryError(f"Truy vấn quá {timeout_s}s")
        time.sleep(wait)
        wait = min(1.0, wait * 1.5)
    if st["State"] != "SUCCEEDED":
        raise QueryError(explain_error(st.get("StateChangeReason", "")))
    out: List[Dict[str, Any]] = []
    head: List[str] = []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        for i, r in enumerate(page["ResultSet"]["Rows"]):
            vals = [c.get("VarCharValue") for c in r["Data"]]
            if not head:
                head = vals
                continue
            out.append(dict(zip(head, vals)))
            if len(out) >= max_rows:
                return out
    return out


# Cột của bảng metadata Iceberg ("<db>"."<bảng>$snapshots" / $history / $files), không có trong bảng dữ liệu
ICEBERG_META_COLS = {"committed_at", "snapshot_id", "parent_id", "operation", "manifest_list", "summary",
                     "made_current_at", "is_current_ancestor", "file_path", "file_format", "record_count", "file_size_in_bytes"}


def explain_error(reason: str) -> str:
    """Dịch lỗi quyền của Lake Formation sang câu người dùng hiểu."""
    r = reason or ""
    if "COLUMN_NOT_FOUND" in r and "not authorized" in r:
        # Athena gộp hai trường hợp vào một lỗi: cột không có trong bảng, hoặc Lake Formation che cột (12-27: hỏi
        # committed_at của stg_stream.card_events bị báo là "bị che", thật ra cột nằm ở bảng $snapshots)
        m = re.search(r"Column '([^']+)'", r)
        col = m.group(1) if m else ""
        if col.lower() in ICEBERG_META_COLS:
            return (f"Bảng không có cột {col}: đây là cột metadata của Iceberg. Truy vấn bảng "
                    f"\"<db>\".\"<bảng>$snapshots\" (hoặc $history, $files), ví dụ "
                    f"SELECT {col} FROM \"stg_stream\".\"card_events$snapshots\".")
        return (f"Không đọc được cột {col}: bảng không có cột này, hoặc cột chứa dữ liệu cá nhân bị che theo vai trò "
                "của bạn. Xem các cột bạn được đọc bằng DESCRIBE <bảng>, rồi bỏ cột đó khỏi câu truy vấn.")
    if "CREATE TABLE statement cannot be generated" in r:
        return ("Athena không sinh được SHOW CREATE TABLE cho bảng Iceberg này. Dùng DESCRIBE <bảng>, "
                "hoặc SELECT * FROM \"<db>\".\"<bảng>$properties\" để xem thuộc tính.")
    if "Insufficient permissions" in r or "AccessDenied" in r or "not authorized" in r:
        return "Vai trò hiện tại không được đọc bảng này (Lake Formation từ chối)."
    return r[:400]


# ------------------------------------------------------------------ SQL tự phục vụ

_FORBIDDEN = re.compile(r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|msck|unload|"
                        r"optimize|vacuum|call|prepare|execute|set|reset|use)\b", re.IGNORECASE)
_START = re.compile(r"^(select|with)\b", re.IGNORECASE)
_LIMIT = re.compile(r"\blimit\s+\d+\s*$", re.IGNORECASE)


_META = re.compile(r"^(explain|describe|desc|show)\b", re.IGNORECASE)
_SHOW_OK = re.compile(r"^show\s+(create\s+(table|view)|tables|columns|partitions|databases|schemas|tblproperties|views|functions)\b",
                      re.IGNORECASE)


def meta_sql(sql: str) -> Optional[str]:
    """EXPLAIN / DESCRIBE / SHOW (kể cả SHOW CREATE TABLE): chỉ đọc catalog hoặc kế hoạch; không thêm LIMIT.
    None nếu câu không phải loại này. EXPLAIN ANALYZE chạy câu bên trong nên câu đó phải qua readonly_sql."""
    s = (sql or "").strip().rstrip(";").strip()
    if not _META.match(s):
        return None
    if ";" in s:
        raise ValueError("Chỉ một câu lệnh")
    word = s.split(None, 1)[0].lower()
    if word == "explain":
        rest = re.sub(r"^explain\s+(analyze\s+)?(\([^)]*\)\s*)?", "", s, flags=re.IGNORECASE)
        readonly_sql(rest)
        return s
    if word == "show" and not _SHOW_OK.match(s):
        raise ValueError("Chỉ cho SHOW CREATE TABLE/VIEW, TABLES, COLUMNS, PARTITIONS, DATABASES, TBLPROPERTIES, VIEWS")
    body = re.sub(r"'(?:[^']|'')*'", "''", s)
    body = re.sub(r"^show\s+create\b", "show", body, flags=re.IGNORECASE)
    if _FORBIDDEN.search(body):
        raise ValueError("Câu lệnh có từ khoá ghi / DDL")
    return s


def statement(sql: str, max_rows: int = 1000) -> str:
    """Câu được chạy ở trang Dữ liệu (chế độ đọc): SELECT/WITH có LIMIT, hoặc EXPLAIN/DESCRIBE/SHOW."""
    return meta_sql(sql) or readonly_sql(sql, max_rows)


def readonly_sql(sql: str, max_rows: int = 1000) -> str:
    """Một câu SELECT/WITH, không từ khoá ghi/DDL, tự thêm LIMIT. KHÔNG giới hạn database: đọc được bảng
    nào là việc của Lake Formation (khác agent, vốn chỉ được đọc tầng onto/gold)."""
    s = (sql or "").strip().rstrip(";").strip()
    if not s:
        raise ValueError("Câu truy vấn trống")
    if ";" in s:
        raise ValueError("Chỉ một câu lệnh")
    if not _START.match(s):
        raise ValueError("Chỉ cho SELECT / WITH")
    body = re.sub(r"'(?:[^']|'')*'", "''", s)          # bỏ chuỗi literal trước khi tìm từ khoá
    if _FORBIDDEN.search(body):
        raise ValueError("Câu lệnh có từ khoá ghi / DDL")
    if not _LIMIT.search(s):
        s += f" LIMIT {max_rows}"
    return s


# ------------------------------------------------------------------ SQL dùng chung

_ID = re.compile(r"^\d{1,9}$")


def _int(v: Any, name: str) -> int:
    s = str(v).strip()
    if not _ID.match(s):
        raise ValueError(f"{name} phải là số nguyên dương")
    return int(s)


def sql_client_history(client_id: Any) -> str:
    c = _int(client_id, "client_id")
    return ("SELECT month, gender, age, region, tenure_months, end_balance, inflow, outflow, has_loan, has_card_classic, "
            "has_card_junior, has_card_gold, has_insurance, has_household FROM track_a_gold.corebank_client_month "
            f"WHERE client_id = {c} ORDER BY month")


# Thẻ nhận diện: tên đã che ở pipeline (transforms/gold/corebank_customer_card.py), không phải che ở giao diện
SQL_CUSTOMER_CARDS = ("SELECT client_id, display_name, account_no, account_opened, district_name, region "
                      "FROM track_a_gold.corebank_customer_card ORDER BY client_id")


def customer_label(card: Optional[Dict[str, Any]], client_id: Any) -> str:
    """'Denisa D. · TK 0000000002 · Prague · KH 2': gõ tên, số tài khoản hay mã khách đều tìm thấy."""
    c = card or {}
    parts = [c.get("display_name"), f"TK {c['account_no']}" if c.get("account_no") else None, c.get("region"), f"KH {client_id}"]
    return " · ".join(str(p) for p in parts if p)


def sql_customer_uid(client_id: Any) -> str:
    c = _int(client_id, "client_id")
    return (f"SELECT uid, class_iri, label FROM track_a_onto.entity WHERE source_system = 'corebank' "
            f"AND natural_key = 'client_id={c}' AND class_iri LIKE '%Customer%' LIMIT 1")


def _offers():
    from transforms.onto import tbox as T

    return T.offers()


# Sản phẩm UC2 (track_a_pretrain.uc2_next_product.product) -> cờ đang sở hữu ở gold. Nhãn của sản phẩm CHÀO lấy từ
# ontology (danh mục duy nhất, fingraph-docs/etl/ARCHITECTURE-ROLES.md); bảo hiểm / hộ gia đình chỉ có trong dữ liệu, không chào.
PRODUCTS = {
    **{o["code"]: (f"has_{o['code']}", o["label_vi"]) for o in _offers()},
    "insurance": ("has_insurance", "Bảo hiểm"),
    "household": ("has_household", "Thanh toán hộ gia đình"),
}


def sql_segment_rates(region: str, age: Any) -> str:
    """Tỉ lệ mua sản phẩm trong HORIZON tháng tới của nhóm khách cùng vùng và cùng nhóm tuổi 10 năm,
    so với toàn bộ (lift). Chỉ dùng tập train của UC2, để không lộ nhãn tập test."""
    reg = str(region).replace("'", "''")[:60]
    a = _int(int(float(age)), "age")
    band = a // 10
    return f"""
WITH base AS (
  SELECT product, avg(CAST(label AS double)) AS rate_all FROM track_a_pretrain.uc2_next_product
  WHERE split = 'train' GROUP BY product),
seg AS (
  SELECT product, avg(CAST(label AS double)) AS rate_seg, count(*) AS n FROM track_a_pretrain.uc2_next_product
  WHERE split = 'train' AND region = '{reg}' AND CAST(floor(age / 10) AS integer) = {band}
  GROUP BY product)
SELECT s.product, s.rate_seg, b.rate_all, s.n FROM seg s JOIN base b ON b.product = s.product""".strip()


# Nhãn UC2 của insurance/household lệch do cách mở tài khoản Berka (artefact, fingraph-docs/etl/RECSYS.md mục 3.2):
# không gợi ý hai sản phẩm này cho tới khi nhãn được sửa.
RECOMMENDABLE = ("loan", "card_classic", "card_junior", "card_gold")


def recommend(profile: Dict[str, Any], rates: Sequence[Dict[str, Any]], min_n: int = 30,
              top: int = 3, allowed: Sequence[str] = RECOMMENDABLE) -> List[Dict[str, Any]]:
    """Gợi ý baseline: sản phẩm khách chưa có, xếp theo tỉ lệ mua của nhóm tương tự (nhóm < min_n dùng tỉ lệ toàn bộ)."""
    out = []
    for r in rates:
        p = r.get("product")
        if p not in PRODUCTS or p not in allowed:
            continue
        flag, name = PRODUCTS[p]
        if str(profile.get(flag, "")).lower() in ("true", "1"):
            continue
        n = int(float(r.get("n") or 0))
        all_ = float(r.get("rate_all") or 0.0)
        seg = float(r.get("rate_seg") or 0.0) if n >= min_n else all_
        out.append({"product": p, "name": name, "score": seg, "rate_all": all_,
                    "lift": (seg / all_) if all_ > 0 else None, "n_segment": n,
                    "basis": "nhóm tương tự" if n >= min_n else "toàn bộ khách (nhóm quá nhỏ)"})
    out.sort(key=lambda x: (-x["score"], x["product"]))
    return out[:top]


# ------------------------------------------------------------------ gian lận thẻ

SQL_FRAUD_SUMMARY = ("SELECT rule, severity, level, n, n_fraud, tp, fp, fn, precision, recall, f1, alert_rate, "
                     "eval_from, eval_to, universe FROM track_a_gold.card_rule_eval_summary ORDER BY level, rule")
# level: 'txn' (mỗi giao dịch) hoặc 'card_day' (gộp theo thẻ-ngày); severity: 'any' | 'high'
SQL_FRAUD_DAILY = ("SELECT txn_date, rule, precision, recall, f1, alert_rate FROM track_a_gold.card_rule_eval_daily "
                   "WHERE level = 'txn' ORDER BY txn_date")


FRAUD_VI = {"rule": "Luật", "tp": "Gian lận bắt được", "fp": "Báo nhầm", "fn": "Bỏ sót", "precision": "Báo đúng",
            "recall": "Bắt được"}
RULE_VI = {"AMOUNT_SPIKE": "Số tiền tăng vọt", "NIGHT_HIGH_RISK": "Mua đêm, nhóm rủi ro cao",
           "VELOCITY_2H": "Nhiều giao dịch trong 2 giờ", "ANY_RULE": "Dính ít nhất 1 luật",
           "MULTI_RULE_2": "Dính từ 2 luật", "MULTI_RULE_3": "Dính từ 3 luật"}


def evidence_vi(ev: str) -> str:
    """'name=fuzzy:0.94;birth=year;country=no' (transforms/onto/resolve.py) -> câu cho người duyệt."""
    d = dict(x.split("=", 1) for x in str(ev or "").split(";") if "=" in x)
    name = d.get("name", "")
    return "; ".join(("tên khớp hoàn toàn" if name == "exact" else f"tên gần giống ({name.removeprefix('fuzzy:')})",
                      {"full": "khớp ngày sinh", "year": "chỉ khớp năm sinh"}.get(d.get("birth"), "chưa khớp ngày sinh"),
                      "khớp quốc gia" if d.get("country") == "yes" else "chưa khớp quốc gia"))


def review_rows(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Hàng đợi cấm vận cho người duyệt: khách luôn ở cột đầu (cặp same_as lưu theo thứ tự uid, không theo vai)."""
    out = []
    for r in rows:
        c, s = ("b", "a") if r.get("source_a") == "opensanctions" else ("a", "b")
        out.append({"Khách": r.get(f"label_{c}"), "Trùng tên với": r.get(f"label_{s}"),
                    "Độ tin cậy": float(r.get("confidence") or 0), "Căn cứ": evidence_vi(r.get("evidence")),
                    "Nguồn khách": r.get(f"source_{c}"), "uid khách": r.get(f"uid_{c}"), "uid đối tượng": r.get(f"uid_{s}")})
    return out


# ------------------------------------------------------------------ khách hàng tự xem (LF lọc dòng)

SQL_MY_ACCOUNTS = ("SELECT account_id, district_id, opened_date, statement_frequency FROM silver_berka.account "
                   "ORDER BY account_id")
SQL_MY_TRANS = ("SELECT trans_date, account_id, direction, operation_type, amount, balance_after, purpose "
                "FROM silver_berka.trans ORDER BY trans_date DESC LIMIT 50")
SQL_MY_LOANS = ("SELECT loan_id, account_id, granted_date, amount, duration_months, monthly_payment, loan_status "
                "FROM silver_berka.loan ORDER BY granted_date")
SQL_MY_BALANCE = ("SELECT date_trunc('month', trans_date) AS month, sum(signed_amount) AS net, "
                  "max_by(balance_after, trans_date) AS end_balance FROM silver_berka.trans GROUP BY 1 ORDER BY 1")


# ------------------------------------------------------------------ vận hành (DE)

def glue_job_runs(session, prefix: str = PREFIX, per_job: int = 3) -> List[Dict[str, Any]]:
    glue = session.client("glue", region_name=REGION)
    names = [j for page in glue.get_paginator("list_jobs").paginate() for j in page["JobNames"]
             if j.startswith(prefix)]
    rows = []
    for n in sorted(names):
        runs = glue.get_job_runs(JobName=n, MaxResults=per_job).get("JobRuns", [])
        for r in runs:
            args = r.get("Arguments", {})
            rows.append({"job": n, "entry": args.get("--JOB_NAME") or args.get("--TRANSFORM", ""),
                         "state": r["JobRunState"], "started": str(r.get("StartedOn", ""))[:19],
                         "seconds": r.get("ExecutionTime"), "error": (r.get("ErrorMessage") or "")[:120]})
    rows.sort(key=lambda x: x["started"], reverse=True)
    return rows


def visible_tables(session, databases: Optional[Sequence[str]] = None) -> List[Dict[str, Any]]:
    """Bảng persona THẤY được: Glue trả metadata đã lọc theo grant DESCRIBE của Lake Formation."""
    glue = session.client("glue", region_name=REGION)
    dbs = databases or [d["Name"] for p in glue.get_paginator("get_databases").paginate() for d in p["DatabaseList"]]
    rows = []
    for db in dbs:
        try:
            for p in glue.get_paginator("get_tables").paginate(DatabaseName=db):
                for t in p["TableList"]:
                    rows.append({"database": db, "table": t["Name"],
                                 "columns": len(t.get("StorageDescriptor", {}).get("Columns", [])),
                                 "updated": str(t.get("UpdateTime", ""))[:19]})
        except Exception:  # database không có quyền DESCRIBE
            continue
    return rows


# ------------------------------------------------------------------ hệ gợi ý v2 (recsys/v2, fingraph-docs/etl/RECSYS-V2.md)
# Một bộ gợi ý chung (recsys.v2.refresh publish); khách đọc qua filter dòng Lake Formation, reco_score không cấp cho khách.
RECO_DOMAIN = "corebank"
RECO_TABLE = "track_a_gold.reco_topk"
RECO_REASON_TABLE = "track_a_gold.reco_reason"
RECO_SCORE_TABLE = "track_a_gold.reco_score"
RECO_PRODUCTS = tuple(o["code"] for o in _offers())     # danh mục chào, thứ tự fin:offerRank
RECO_COLS = ("rank, product, product_label, p_calibrated, expected_value, headline_vi, reasons, pitch, variant, "
             "model_version, scored_month, rec_uid")
REASON_COLS = "product, rec_uid, status, reason_type, ordinal, text_vi, evidence_uid"
_DOM = f"domain = '{RECO_DOMAIN}'"


def sql_reco_client(client_id: Any) -> str:
    return (f"SELECT {RECO_COLS} FROM {RECO_TABLE} WHERE {_DOM} AND client_id = '{_int(client_id, 'client_id')}' "
            f"ORDER BY rank")


def sql_reco_reasons(client_id: Any) -> str:
    return (f"SELECT {REASON_COLS} FROM {RECO_REASON_TABLE} WHERE {_DOM} "
            f"AND client_id = '{_int(client_id, 'client_id')}' ORDER BY product, ordinal")


# Khách: KHÔNG lọc theo client_id (Lake Formation chỉ trả dòng của khách đăng nhập); chỉ lọc miền
SQL_MY_RECO = f"SELECT client_id, {RECO_COLS} FROM {RECO_TABLE} WHERE {_DOM} ORDER BY rank"
SQL_MY_REASONS = f"SELECT {REASON_COLS} FROM {RECO_REASON_TABLE} WHERE {_DOM} ORDER BY product, ordinal"


def recent_feedback(events, cooldown_days: Dict[str, int], today=None) -> Dict[tuple, Dict[str, str]]:
    """(client_id, product) -> phản hồi gần nhất còn trong thời gian chờ {event_type, date}; cùng chính sách với
    recsys.v2.serve.suppression (viết riêng vì portal không có lightgbm)."""
    import datetime as _dt

    today = today or _dt.date.today()
    out: Dict[tuple, Dict[str, str]] = {}
    for e in sorted(events, key=lambda x: str(x["ts"])):
        days, day = cooldown_days.get(e.get("event_type"), 0), str(e["ts"])[:10]
        if days and (today - _dt.date.fromisoformat(day)).days < days:
            out[(str(e["client_id"]), str(e["product"]))] = {"event_type": e["event_type"], "date": day}
    return out


CAMPAIGN_MAX = 20000


def sql_campaign(product: str, limit: Any) -> str:
    if product not in RECO_PRODUCTS:
        raise ValueError(f"san pham phai thuoc {RECO_PRODUCTS}")
    n = max(1, min(_int(limit, "limit"), CAMPAIGN_MAX))
    return (f"SELECT client_id, p_calibrated, expected_value, scored_month, model_version FROM {RECO_SCORE_TABLE} "
            f"WHERE {_DOM} AND product = '{product}' ORDER BY p_calibrated DESC LIMIT {n}")


def reco_event_log(persona: Optional["Persona"] = None):
    """Nhật ký sự kiện gợi ý: qua Reco API nếu có FINGRAPH_RECO_API_URL, không thì file JSONL cục bộ; không chứa PII."""
    from recsys.v2.online import ApiEventLog, EventLog

    if persona is not None and os.environ.get("FINGRAPH_RECO_API_URL"):
        return ApiEventLog(persona.profile, persona.workgroup, os.environ["FINGRAPH_RECO_API_URL"])
    root = Path(__file__).resolve().parents[2]
    return EventLog(Path(os.environ.get("FINGRAPH_RECO_EVENTS", root / "recsys" / "v2" / "events" / "berka.jsonl")))


def reco_api(persona: "Persona"):
    """Client Reco API nếu có FINGRAPH_RECO_API_URL (máy chủ portal), không thì None (đọc bảng gold qua Athena)."""
    url = os.environ.get("FINGRAPH_RECO_API_URL")
    if not url:
        return None
    from recsys.v2.api_client import RecoAPI

    return RecoAPI(url=url, profile=persona.profile)


def locked() -> bool:
    """Chạy trên máy chủ đã khoá persona: ẩn các lựa chọn chỉ dành cho người phát triển."""
    return bool(os.environ.get("FINGRAPH_PERSONAS"))


def internal() -> bool:
    """Cổng nội bộ của máy chủ: không có đăng nhập, chỉ vào được bằng SSM port forward (IAM kiểm soát)."""
    return os.environ.get("FINGRAPH_INTERNAL") == "1"


def reco_report(name: str, domain: str = RECO_DOMAIN) -> Optional[str]:
    p = Path(__file__).resolve().parents[2] / "recsys" / "v2" / "reports" / domain / f"{name}.md"
    return p.read_text(encoding="utf-8") if p.exists() else None


def reco_model_card(domain: str = RECO_DOMAIN) -> Optional[Dict[str, Any]]:
    import json

    reg = Path(__file__).resolve().parents[2] / "recsys" / "v2" / "registry" / domain
    champ = reg / "CHAMPION"
    if not champ.exists():
        return None
    card = reg / champ.read_text(encoding="utf-8").strip() / "model_card.json"
    return json.loads(card.read_text(encoding="utf-8")) if card.exists() else None
