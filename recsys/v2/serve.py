"""Tầng phục vụ của hệ gợi ý v2: từ xác suất mô hình -> danh sách gợi ý người dùng cuối đọc được.

Bốn bước sau mô hình (docs/RECSYS-V2.md mục 7):
  1. Đủ điều kiện: bỏ sản phẩm khách đang giữ (đã có trong dữ liệu) + luật đủ điều kiện từ ontology (domain.rules, fin:EligibilityRule).
  2. Chính sách liên hệ: không chào lại sản phẩm khách vừa bỏ qua (cool-down) hoặc vừa nhận; đọc từ nhật ký sự kiện.
  3. Xếp hạng theo GIÁ TRỊ KỲ VỌNG = p_cal x giá trị sản phẩm; bỏ gợi ý có p_cal < min_p_show ("không gợi ý còn hơn
     gợi ý tồi").
  4. Giải thích: 3 đặc trưng SHAP đóng góp lớn nhất -> câu tiếng Việt; kèm gợi ý cách nói chuyện cho RM.

Xuất: DataFrame `reco_topk` (một dòng mỗi (khách, hạng)) -> parquet + bảng Iceberg track_a_gold.reco_topk (publish).
"""

from __future__ import annotations

import datetime as dt
import json
import pathlib
from typing import Dict, Iterable, List, Optional

import numpy as np
import pandas as pd

from .config import Domain
from .data import Dataset
from .model import Ranker

REASON_VI = {
    # MBD
    "own_lag1": "đã mua sản phẩm này tháng trước", "own_cnt": "số lần đã mua sản phẩm này", "own_since":
    "số tháng từ lần mua cuối", "own_rate": "tần suất mua sản phẩm này", "own_ever": "đã từng mua sản phẩm này",
    "own_recent3": "mua sản phẩm này trong 3 tháng gần đây", "trx_m": "số giao dịch tháng này", "trx_3m":
    "số giao dịch 3 tháng", "trx_mean6": "giao dịch trung bình 6 tháng", "trx_trend": "giao dịch tăng so với trước",
    "any_cnt": "tổng số lần mua mọi sản phẩm", "any_recent3": "vừa mua sản phẩm khác gần đây", "midx": "thâm niên quan sát",
    "zero_streak": "số tháng liên tiếp không giao dịch", "log_tc": "tổng giao dịch luỹ kế", "dtd": "khoảng ngày giao dịch",
    "n_products_ever": "số loại sản phẩm đã từng mua",
    # Berka
    "avg_balance_3m": "số dư bình quân 3 tháng", "inflow_3m": "tiền vào 3 tháng", "outflow_3m": "tiền ra 3 tháng",
    "txn_cnt_3m": "số giao dịch 3 tháng", "cash_wd_cnt_3m": "rút tiền mặt thường xuyên", "card_wd_cnt_3m":
    "rút tiền bằng thẻ", "tenure_months": "thời gian gắn bó với ngân hàng", "pension_3m": "nhận lương hưu",
    "net_flow_3m": "dòng tiền ròng 3 tháng", "inflow_trend": "tiền vào tăng", "age": "độ tuổi", "n_products":
    "số sản phẩm đang dùng", "end_balance": "số dư cuối tháng", "min_balance_3m": "số dư thấp nhất 3 tháng",
    "district_avg_salary": "lương trung bình khu vực", "has_household": "đang dùng thanh toán định kỳ",
    "has_insurance": "đang có bảo hiểm", "has_loan": "đang có khoản vay", "has_card_classic": "đang có thẻ classic",
    "avg_balance": "số dư bình quân tháng", "inflow": "tiền vào trong tháng", "outflow": "tiền ra trong tháng",
    "txn_cnt": "số giao dịch trong tháng", "cash_wd_cnt": "số lần rút tiền mặt", "card_wd_cnt": "số lần rút bằng thẻ",
    "min_balance": "số dư thấp nhất tháng", "overdraft_3m": "thấu chi 3 tháng", "n_accounts": "số tài khoản",
    "district_unemployment_96": "tỉ lệ thất nghiệp khu vực", "district_urban_ratio": "mức đô thị hoá khu vực",
    "district_inhabitants": "quy mô dân số khu vực", "district_entrepreneurs_per_1000": "mật độ doanh nghiệp khu vực",
    "is_male": "giới tính", "region_code": "vùng sinh sống", "moy": "thời điểm trong năm",
    "has_card_junior": "đang có thẻ junior", "has_card_gold": "đang có thẻ vàng",
}
# Không dùng làm lý do: 'product' chỉ là tỉ lệ nền của sản phẩm (giống nhau với mọi khách), không cá nhân hoá.
NOT_A_REASON = {"product"}


def _rec_uid(domain, client_id, product, scored_month, version):
    from .explain import rec_uid

    return rec_uid(domain, client_id, product, scored_month, version)


def _cust_uid(domain, client_id):
    from .explain import customer_uid

    return customer_uid(domain, client_id)


def _prod_uid(iri):
    from transforms.onto import ids

    return ids.product_uid(iri)


def _headline(reasons, rec, label):
    from .explain import headline

    return headline(reasons, rec, label)


def reason_text(name: str) -> str:
    return REASON_VI.get(name, name.replace("_", " "))


def rule_mask(ds: Dataset, d: pd.DataFrame) -> np.ndarray:
    """(n, K) True = qua MỌI luật đủ điều kiện của sản phẩm (luật lấy từ ontology qua domain.rules). Miền không có
    luật thì toàn True. Thiếu giá trị = 0 (như Rule.passes)."""
    M = np.ones((len(d), len(ds.domain.codes)), bool)
    for r in ds.domain.rules:
        if r.code not in ds.domain.codes:
            continue
        v = pd.to_numeric(d[r.feature], errors="coerce").fillna(0.0).to_numpy(float) if r.feature in d \
            else np.zeros(len(d))
        ok = np.ones(len(d), bool)
        if r.min is not None:
            ok &= v >= r.min
        if r.max is not None:
            ok &= v <= r.max
        M[:, ds.domain.codes.index(r.code)] &= ok
    return M


def suppression(events: Iterable[Dict], domain: Domain, today: Optional[dt.date] = None) -> Dict[tuple, str]:
    """(client_id, product) -> lý do đang bị chặn chào (cool-down sau dismiss / accept)."""
    today = today or dt.date.today()
    out = {}
    for e in events:
        days = domain.cooldown_days.get(e.get("event_type"), 0)
        if not days:
            continue
        when = dt.date.fromisoformat(str(e["ts"])[:10])
        if (today - when).days < days:
            out[(str(e["client_id"]), str(e["product"]))] = f"{e['event_type']} ngày {when}, chờ {days} ngày"
    return out


def recommend(ds: Dataset, d: pd.DataFrame, model: Ranker, k: int = 3, events: Iterable[Dict] = (),
              variant: str = "treatment", today: Optional[dt.date] = None, explain: bool = True,
              rank_by: Optional[np.ndarray] = None, policy_reason: str = "") -> pd.DataFrame:
    """rank_by: ma trận điểm thay cho giá trị kỳ vọng khi XẾP HẠNG (chính sách control của A/B, vd độ phổ biến).
    Xác suất hiển thị vẫn là p_cal của mô hình, luật / cool-down / ngưỡng như nhau: hai nhóm chỉ khác thứ tự."""
    dom = ds.domain
    P = model.predict(ds, d)
    elig = d[[f"elig_{c}" for c in dom.codes]].astype(bool).to_numpy()
    rules = rule_mask(ds, d)
    sup = suppression(events, dom, today)
    ids = d[ds.id_col].astype(str).to_numpy()
    blocked = np.array([[(ids[i], c) in sup for c in dom.codes] for i in range(len(d))]) if sup else np.zeros_like(elig)
    value = np.array([p.value for p in dom.products])
    ok = elig & rules & ~blocked & (P >= dom.min_p_show)
    # Giá trị kỳ vọng dùng p_cal (đọc được như xác suất); phá hoà bằng điểm xếp hạng của mô hình
    EV = np.where(ok, P * value[None, :] + 1e-9 * model.rank_scores(ds, d), -np.inf)
    R = EV if rank_by is None else np.where(ok, rank_by, -np.inf)
    order = np.argsort(-R, axis=1, kind="stable")[:, :k]
    picked = [[int(j) for j in order[i] if np.isfinite(EV[i, j])] for i in range(len(d))]
    version = model.meta.get("version", "")
    reasons_df = pd.DataFrame()
    sens = np.zeros(len(d))
    if explain:
        from . import explain as X

        status = {"held": ~elig, "rule_fail": elig & ~rules, "cooldown": elig & rules & blocked,
                  "low_p": elig & rules & ~blocked & (P < dom.min_p_show)}
        reasons_df = X.explain(ds, d, model, picked, P, status, profile=getattr(model, "profile", None))
        if any(picked):
            top1 = np.array([p[0] if p else 0 for p in picked])
            sens = X.sensitive_share(model.shap(ds, d, top1), model.fcols)
    rows = []
    for i in range(len(d)):
        sm = str(d[ds.month_col].iat[i])
        for r, j in enumerate(picked[i]):
            prod = dom.products[j]
            ruid = _rec_uid(dom.name, ids[i], prod.code, sm, version)
            if len(reasons_df):
                mine = reasons_df[(reasons_df.rec_uid == ruid) & (reasons_df.status == "shown")]
                why = "; ".join(mine[mine.reason_type != "rule_pass"].text_vi) or policy_reason
                head = _headline(reasons_df, ruid, prod.label_vi)
            else:
                why, head = policy_reason, prod.label_vi
            rows.append({"domain": dom.name, "client_id": ids[i], "scored_month": sm,
                         "rank": r + 1, "product": prod.code, "product_label": prod.label_vi, "product_iri": prod.iri,
                         "p_calibrated": float(P[i, j]), "expected_value": float(EV[i, j]), "reasons": why,
                         "pitch": prod.pitch, "variant": variant, "model_version": version,
                         "created_at": dt.datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
                         "rec_uid": ruid, "customer_uid": _cust_uid(dom.name, ids[i]),
                         "product_uid": _prod_uid(prod.iri), "headline_vi": head,
                         "sensitive_share": float(sens[i]) if r == 0 else None})
    out = pd.DataFrame(rows)
    if explain:
        out.attrs["reasons"] = reasons_df
    out.attrs["filtered"] = {"not_eligible": int((~elig).sum()), "rule": int((elig & ~rules).sum()),
                             "suppressed": int((elig & rules & blocked).sum()),
                             "below_min_p": int((elig & rules & ~blocked & (P < dom.min_p_show)).sum())}
    return out


def latest(ds: Dataset) -> pd.DataFrame:
    """Tháng chụp mới nhất của mỗi khách (chấm điểm để phục vụ)."""
    d = ds.df.sort_values(ds.month_col)
    return d.groupby(ds.id_col, sort=False).tail(1).reset_index(drop=True)


# ---------------------------------------------------------------------------------------------- xuất ra lake
HOLDOUT_SHARE = 0.10
OFFERS_PREFIX = "_exports/reco_offers"


def in_holdout(client_id, share: float = HOLDOUT_SHARE) -> bool:
    """Nhóm HOLDOUT (ổn định theo băm, độc lập với A/B): được chấm điểm nhưng KHÔNG được chào. So lượt mua sản phẩm
    "đáng lẽ được chào" của holdout với nhóm được chào = tác động GIA TĂNG thật của việc chào (vòng phản hồi P1-6)."""
    from .online import assign

    return assign(client_id, experiment="reco_holdout", treatment_share=share) == "treatment"


def offers_doc(topk: pd.DataFrame) -> dict:
    """Danh sách chào cho kênh liên hệ (simulator đọc như hệ thống CRM thật): mọi gợi ý trừ khách holdout."""
    hold = topk["client_id"].astype(str).map(in_holdout)
    off = topk[~hold]
    return {"domain": str(topk["domain"].iat[0]), "scored_month": str(topk["scored_month"].iat[0]),
            "model_version": str(topk["model_version"].iat[0]), "generated_at": dt.datetime.now().isoformat(timespec="seconds"),
            "holdout_share": HOLDOUT_SHARE,
            "holdout": [{"client_id": str(r.client_id), "product": r.product, "rank": int(r.rank)}
                        for r in topk[hold].itertuples()],
            "offers": [{"client_id": str(r.client_id), "product": r.product, "rank": int(r.rank), "variant": r.variant}
                       for r in off.itertuples()]}


def export_offers(topk: pd.DataFrame, profile: str = "fg-analyst-mcp", database: str = "track_a_gold",
                  region: str = "ap-southeast-1", log=print) -> str:
    """Ghi danh sách chào lên S3 dưới gold (persona analyst có quyền ghi): latest.json (simulator / CRM đọc) +
    history/ (mỗi lần chấm một file, để đánh giá vòng phản hồi về sau)."""
    import boto3

    sess = boto3.Session(profile_name=profile, region_name=region)
    loc = sess.client("glue").get_database(Name=database)["Database"]["LocationUri"].rstrip("/")
    bucket, _, prefix = loc.removeprefix("s3://").partition("/")
    doc = offers_doc(topk)
    body = json.dumps(doc, ensure_ascii=False).encode("utf-8")
    base = f"{prefix}/{OFFERS_PREFIX}/{doc['domain']}"
    s3 = sess.client("s3")
    stamp = doc["generated_at"].replace(":", "").replace("-", "")
    s3.put_object(Bucket=bucket, Key=f"{base}/history/{doc['scored_month']}_{doc['model_version']}_{stamp}.json", Body=body)
    s3.put_object(Bucket=bucket, Key=f"{base}/latest.json", Body=body)
    log(f"  chao: {len(doc['offers']):,} loi chao, {len(doc['holdout']):,} goi y holdout -> s3://{bucket}/{base}/latest.json")
    return f"s3://{bucket}/{base}/latest.json"


def publish(df: pd.DataFrame, table: str = "reco_topk", profile: str = "fg-analyst-mcp",
            workgroup: str = "fingraph-dev-analyst", database: str = "track_a_gold", region: str = "ap-southeast-1",
            log=print) -> str:
    """Ghi bảng gợi ý vào track_a_gold dưới persona ANALYST (quyền ghi gold đã có: IAM S3GhiGold + LF CREATE_TABLE).

    Cách làm: parquet -> s3://<gold>/_staging/<table>/<run>/ -> bảng external tạm -> lần đầu CTAS Iceberg <table>,
    các lần sau DELETE + INSERT (giữ quyền LF) -> xoá bảng tạm. Bảng do analyst tạo nên analyst có ALL trên nó,
    không đụng bảng của pipeline."""
    import io

    import boto3

    sess = boto3.Session(profile_name=profile, region_name=region)
    glue, s3 = sess.client("glue"), sess.client("s3")
    loc = glue.get_database(Name=database)["Database"]["LocationUri"].rstrip("/")
    bucket, _, prefix = loc.removeprefix("s3://").partition("/")
    run = dt.datetime.now().strftime("%Y%m%d%H%M%S")
    key = f"{prefix}/_staging/{table}/{run}/part-0.parquet"
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    log(f"  ghi s3://{bucket}/{key} ({len(df):,} dong)")
    from agent.tools import AthenaBackend

    be = AthenaBackend(workgroup, session=sess, region=region, timeout_s=300)
    stage = f"{table}_stage_{run}"
    types = {"int64": "bigint", "float64": "double", "bool": "boolean"}
    cols = ", ".join(f"`{c}` {types.get(str(t), 'string')}" for c, t in df.dtypes.items())
    be.run_sql(f"CREATE EXTERNAL TABLE {database}.{stage} ({cols}) STORED AS PARQUET "
               f"LOCATION 's3://{bucket}/{prefix}/_staging/{table}/{run}/'")
    try:
        tcols = [c["Name"] for c in glue.get_table(DatabaseName=database, Name=table)["Table"]["StorageDescriptor"]["Columns"]]
        exists = True
    except glue.exceptions.EntityNotFoundException:
        tcols, exists = [], False
    if exists and set(tcols) != set(df.columns):
        be.run_sql(f"DROP TABLE IF EXISTS {database}.{stage}")
        raise ValueError(f"{table}: cot lech bang dich (thieu {sorted(set(tcols) - set(df.columns))}, "
                         f"thua {sorted(set(df.columns) - set(tcols))}); doi schema thi tao lai bang co chu dich")
    if exists:
        # KHÔNG drop: drop bảng làm Lake Formation xoá filter dòng + quyền của persona khách trên bảng này.
        # DELETE + INSERT trên Iceberg = một snapshot mới mỗi lần chấm (time travel theo phiên bản mô hình).
        # Bảng chung nhiều miền (cột `domain`, vd reco_topk): chỉ thay dòng của miền đang ghi
        doms = sorted(df["domain"].dropna().astype(str).unique()) if "domain" in df else []
        where = (" WHERE domain IN (" + ", ".join("'" + x.replace("'", "") + "'" for x in doms) + ")") if doms else ""
        be.run_sql(f"DELETE FROM {database}.{table}{where}")
        # Chọn cột THEO TÊN, đúng thứ tự của bảng: thứ tự cột của DataFrame có thể đổi giữa các lần chấm
        # (12-06: reco_reason đổi thứ tự -> INSERT ... SELECT * ghép sai cột, TYPE_MISMATCH)
        sel = ", ".join(f'"{c}"' for c in tcols)
        be.run_sql(f"INSERT INTO {database}.{table} SELECT {sel} FROM {database}.{stage}")
    else:
        be.run_sql(f"CREATE TABLE {database}.{table} WITH (table_type = 'ICEBERG', is_external = false, "
                   f"location = 's3://{bucket}/{prefix}/{table}/', format = 'PARQUET') AS SELECT * FROM {database}.{stage}")
    be.run_sql(f"DROP TABLE IF EXISTS {database}.{stage}")
    n = be.run_sql(f"SELECT count(*) AS n FROM {database}.{table}")[0]["n"]
    log(f"  {database}.{table}: {n} dong (Iceberg)")
    return f"{database}.{table}"


def save_local(df: pd.DataFrame, out: pathlib.Path) -> pathlib.Path:
    out.parent.mkdir(parents=True, exist_ok=True)
    df = df.copy()
    df.attrs = {}          # attrs (bảng lý do, bộ đếm lọc) không ghi vào metadata parquet
    df.to_parquet(out, index=False)
    return out


# ------------------------------------------------------------------ lớp phục vụ: DynamoDB cho Reco API
SERVING_TABLE = "fingraph-dev-reco-serving"
SHOWN_REASON_KEYS = ("reason_type", "text_vi", "feature", "value", "evidence_uid", "evidence_kind")


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if f != f else round(f, 6)


def _str(v):
    return None if v is None or (isinstance(v, float) and v != v) or v == "" else str(v)


def _reason(r) -> Dict:
    return {"type": r["reason_type"], "text": r["text_vi"], "feature": _str(r.get("feature")),
            "value": _num(r.get("value")), "evidence_uid": _str(r.get("evidence_uid")),
            "evidence_kind": _str(r.get("evidence_kind"))}


def serving_docs(topk: pd.DataFrame, reasons: pd.DataFrame, catalog: List[Dict],
                 fb: Optional[pd.DataFrame] = None) -> Dict[str, Dict]:
    """client_id -> tài liệu phục vụ (cùng nội dung bảng gold reco_topk / reco_reason, gom theo khách). Kèm
    '__meta__' (phiên bản) và '__catalog__' (danh mục sản phẩm từ ontology: một nguồn duy nhất)."""
    if not len(topk):
        raise ValueError("reco_topk rong: khong day bang phuc vu rong")
    month, version = str(topk["scored_month"].iat[0]), str(topk["model_version"].iat[0])
    rs = reasons.sort_values(["client_id", "product", "ordinal"])
    shown = {k: [_reason(r) for r in g.to_dict("records")]
             for k, g in rs[rs["status"] == "shown"].groupby(["client_id", "product"])}
    why = {}
    for (cid, prod), g in rs[rs["status"] == "blocked"].groupby(["client_id", "product"]):
        why.setdefault(str(cid), {})[prod] = [_reason(r) for r in g.to_dict("records")]
    docs: Dict[str, Dict] = {}
    for cid, g in topk.sort_values(["client_id", "rank"]).groupby("client_id"):
        cid = str(cid)
        docs[cid] = {"client_id": cid, "scored_month": month, "model_version": version,
                     "variant": str(g["variant"].iat[0]), "holdout": in_holdout(cid),
                     "items": [{"rank": int(r["rank"]), "product": r["product"], "label": r["product_label"],
                                "p": _num(r["p_calibrated"]), "expected_value": _num(r["expected_value"]),
                                "headline": r["headline_vi"], "pitch": r["pitch"], "rec_uid": r["rec_uid"], "source": "model",
                                "reasons": shown.get((r["client_id"], r["product"]), [])} for r in g.to_dict("records")],
                     "why_not": why.get(cid, {})}
    for cid, w in why.items():                        # khách không có gợi ý nào vẫn có "vì sao không"
        docs.setdefault(cid, {"client_id": cid, "scored_month": month, "model_version": version, "variant": None,
                              "holdout": in_holdout(cid), "items": [], "why_not": w})
    for r in (fb.to_dict("records") if fb is not None and len(fb) else []):
        cid = str(r["client_id"])
        doc = docs.setdefault(cid, {"client_id": cid, "scored_month": month, "model_version": version, "variant": None,
                                    "holdout": in_holdout(cid), "items": [], "why_not": {}})
        if not doc["items"] and not doc["holdout"]:
            doc["fallback"] = {"product": r["product"], "label": r["product_label"], "source": r["source"],
                               "text": r["text_vi"], "fallback_uid": r["fallback_uid"]}
    docs["__meta__"] = {"scored_month": month, "model_version": version, "clients": len(docs),
                        "recommendations": int(len(topk)), "published_at": dt.datetime.now().isoformat(timespec="seconds")}
    docs["__catalog__"] = {"offers": catalog, "scored_month": month}
    return docs


def push_serving(topk: pd.DataFrame, reasons: pd.DataFrame, fb: Optional[pd.DataFrame] = None, profile: str = "fg-de-mcp",
                 table: str = SERVING_TABLE, region: str = "ap-southeast-1", log=print) -> int:
    """Ghi bảng phục vụ DynamoDB cho Reco API (persona data engineer). Xoá khách không còn trong lần chấm này để API
    không trả gợi ý cũ."""
    import boto3

    from transforms.onto import tbox as TB

    docs = serving_docs(topk, reasons, TB.offers(), fb)
    t = boto3.Session(profile_name=profile, region_name=region).resource("dynamodb").Table(table)
    old = set()
    kw: Dict = {"ProjectionExpression": "client_id"}
    while True:
        page = t.scan(**kw)
        old |= {i["client_id"] for i in page.get("Items", [])}
        if "LastEvaluatedKey" not in page:
            break
        kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    with t.batch_writer(overwrite_by_pkeys=["client_id"]) as b:
        for cid, d in docs.items():
            b.put_item(Item={"client_id": cid, "scored_month": d.get("scored_month") or "",
                             "doc": json.dumps(d, ensure_ascii=False, default=str, allow_nan=False)})
        stale = old - set(docs)
        for cid in stale:
            b.delete_item(Key={"client_id": cid})
    log(f"  phuc vu {table}: {len(docs) - 2:,} khach, xoa {len(stale):,} khach cu")
    return len(docs) - 2


# ------------------------------------------------------------------ phương án dự phòng (A6, review 12-06)
FALLBACK_SOURCES = ("kg", "popularity")


def fallback(ds: Dataset, d: pd.DataFrame, topk: pd.DataFrame, pop: np.ndarray, kg: Optional[np.ndarray] = None,
             model_version: str = "", events: Iterable[Dict] = (), today: Optional[dt.date] = None) -> pd.DataFrame:
    """Khách KHÔNG có gợi ý nào của mô hình (xác suất dưới min_p_show, không phải holdout) vẫn nhận MỘT gợi ý tham khảo,
    ghi rõ nguồn: điểm TransE trên KG (khách đã có trên đồ thị), không thì độ phổ biến. Chỉ chọn trong sản phẩm khách
    chưa giữ, qua luật đủ điều kiện của ontology và không trong cool-down. Không ghi vào reco_topk: không phải lời chào
    của chính sách, kênh tự quyết có hiển thị không (Reco API trả ở trường `fallback`)."""
    dom = ds.domain
    ids = d[ds.id_col].astype(str).to_numpy()
    have = set(topk["client_id"].astype(str)) if len(topk) else set()
    sup = suppression(events, dom, today)
    ok = d[[f"elig_{c}" for c in dom.codes]].astype(bool).to_numpy() & rule_mask(ds, d)
    month = str(d[ds.month_col].max())[:10]
    now = dt.datetime.now().isoformat(timespec="seconds")
    rows = []
    for i, cid in enumerate(ids):
        if cid in have or in_holdout(cid):
            continue
        cand = ok[i] & np.array([(cid, c) not in sup for c in dom.codes])
        if not cand.any():
            continue
        use_kg = kg is not None and not np.isnan(kg[i]).any()
        score = (kg[i] if use_kg else pop) + pop * 1e-6
        j = int(np.argmax(np.where(cand, score, -np.inf)))
        p = dom.products[j]
        src = "kg" if use_kg else "popularity"
        why = ("theo đồ thị tri thức (sản phẩm đang giữ, vị trí, tài khoản, phân loại sản phẩm trong ontology), đây là "
               "sản phẩm gần nhất với hồ sơ của khách" if src == "kg" else
               "đây là sản phẩm được nhiều khách chọn nhất trong các sản phẩm khách đủ điều kiện")
        rows.append({"domain": dom.name, "client_id": cid, "scored_month": month, "product": p.code,
                     "product_label": p.label_vi, "product_iri": p.iri, "source": src,
                     "score": float(score[j]), "text_vi": f"Chưa có lời chào đủ tin cậy cho khách tháng này (mọi sản phẩm "
                     f"dưới ngưỡng {dom.min_p_show:.1%}). Gợi ý tham khảo: {p.label_vi}; {why}.",
                     "fallback_uid": _rec_uid(dom.name, cid, p.code, month, f"fallback-{src}"),
                     "model_version": model_version, "created_at": now})
    return pd.DataFrame(rows, columns=["domain", "client_id", "scored_month", "product", "product_label", "product_iri",
                                       "source", "score", "text_vi", "fallback_uid", "model_version", "created_at"])
