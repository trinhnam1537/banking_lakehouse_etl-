"""Vòng MLOps hằng tuần của corebank. Mỗi bước là một lệnh độc lập, trạng thái nằm trên S3, nên chạy trên máy hay trên container như nhau.

    python -m recsys.v2.pipeline weekly --advance     # tua simulator 1 tháng, nạp, kiểm, chấm + publish, train nếu có nhãn mới
    python -m recsys.v2.pipeline check                # chỉ đọc: dữ liệu có ổn không, có cần train không
    python -m recsys.v2.pipeline train                # chỉ tạo ứng viên và so với champion
    python -m recsys.v2.pipeline approve --run-id X   # người duyệt: ứng viên thành champion, chấm lại
    python -m recsys.v2.pipeline rollback --version V # quay về phiên bản cũ, chấm lại
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
from typing import Dict, Optional

import lightgbm  # noqa: F401  (import trước numpy/pandas trên Windows)

from recsys.aws import session

from . import refresh as RF
from . import retrain as RT
from .run import REGISTRY, REPORTS

RUNS = "_ops/recsys/runs/corebank"
PENDING = "cho_duyet"
MIN_CLIENT_RATIO = 0.95        # tháng mới ít khách hơn mức này so với tháng trước: nghi nạp thiếu
MAX_NULL_SHARE = 0.05


# ------------------------------------------------------------------ trạng thái trên S3
def _read(key: str) -> Optional[Dict]:
    s3, bucket = RF._bucket("")
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except s3.exceptions.NoSuchKey:
        return None


def _write(key: str, doc: Dict) -> None:
    s3, bucket = RF._bucket("")
    s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(doc, ensure_ascii=False, indent=1, default=str).encode("utf-8"),
                  ContentType="application/json")


def load_state() -> Dict:
    """last_label_end: mốc nhãn của lần train gần nhất (mặc định lần chạy tay 12-06). scored_month: tháng đang phục vụ."""
    return _read(f"{RUNS}/state.json") or {"last_label_end": "2023-09-01", "scored_month": ""}


def summary(d: Dict) -> str:
    """Nội dung email tổng kết (không dấu: tiêu đề SNS chỉ nhận ASCII, giữ một kiểu cho cả thư)."""
    L = [f"Vong {d['run_id']}: {d.get('status', '')}"]
    if d.get("scored"):
        x = d["scored"]
        L.append(f"Dang phuc vu {x['version']}, thang {x['month']}, {x['clients']:,} khach co goi y.")
        if x.get("fallback") and "kg" not in x["fallback"]:
            L.append("CANH BAO: goi y du phong khong dung duoc do thi tri thuc, chi con do pho bien. Xem log buoc score.")
    if d.get("candidate"):
        m = d["map3"]
        failed = [k for k, ok in d["checks"].items() if not ok]
        L.append(f"Ung vien {d['candidate']} so voi champion {d['champion']}: MAP@3 {m[0]:+.4f} [{m[1]:+.4f}; {m[2]:+.4f}].")
        L.append(f"Khong dat: {', '.join(failed)}. Giu champion." if failed else
                 f"DAT, cho duyet. Xem bao cao roi duyet:\n  .\\scripts\\mlops.ps1 report {d['run_id']}\n"
                 f"  .\\scripts\\mlops.ps1 approve {d['run_id']}")
    elif d.get("status") == "da_cham":
        L.append("Khong co thang nhan moi: khong train.")
    return "\n".join(L)


def save_run(run_id: str, **kw) -> Dict:
    key = f"{RUNS}/{run_id}/run.json"
    doc = {**(_read(key) or {"run_id": run_id, "release": os.environ.get("FINGRAPH_RELEASE", "may ca nhan")}), **kw}
    doc["summary"] = summary(doc)
    _write(key, doc)
    return doc


# ------------------------------------------------------------------ các bước
def assess(q: Dict, state: Dict, label_end: str) -> Dict:
    """Thuần: lỗi dữ liệu (chặn chấm điểm) và có tháng nhãn mới để train hay không."""
    bad = []
    if q["duplicates"]:
        bad.append(f"{q['duplicates']} dong trung (khach, thang)")
    if q["clients"] < MIN_CLIENT_RATIO * q["prev_clients"]:
        bad.append(f"thang {q['month']} chi co {q['clients']} khach, thang truoc {q['prev_clients']}")
    if q["null_share"] > MAX_NULL_SHARE:
        bad.append(f"so du binh quan thieu {q['null_share']:.1%}")
    if state.get("scored_month") and q["month"] < state["scored_month"]:
        bad.append(f"thang moi nhat {q['month']} cu hon thang dang phuc vu {state['scored_month']}")
    return {"errors": bad, "label_end": label_end, "month": q["month"], "quality": q,
            "need_train": not bad and label_end > state["last_label_end"]}


def check(run_id: str, log=print) -> Dict:
    from recsys.data import athena_df

    d = athena_df("SELECT CAST(month AS varchar) AS month, count(*) AS n, count(DISTINCT client_id) AS clients, "
                  "avg(CASE WHEN avg_balance_3m IS NULL THEN 1.0 ELSE 0.0 END) AS null_share "
                  "FROM track_a_gold.corebank_client_month GROUP BY 1 ORDER BY 1 DESC LIMIT 2", use_cache=False)
    new, prev = d.iloc[0], d.iloc[1]
    q = {"month": str(new.month)[:10], "clients": int(new.clients), "prev_clients": int(prev.clients),
         "duplicates": int(new.n - new.clients), "null_share": float(new.null_share)}
    res = assess(q, load_state(), RT.label_end_from_data())
    save_run(run_id, check=res, status="loi_du_lieu" if res["errors"] else "du_lieu_dat")
    log(f"  kiem du lieu: {res}")
    if res["errors"]:
        raise SystemExit(f"du lieu khong dat, giu goi y cu: {res['errors']}")
    return res


def score(run_id: str, log=print) -> None:
    """Chấm bằng champion trên S3, publish gold + DynamoDB, rồi đọc lại bảng phục vụ để chắc đúng phiên bản."""
    import pandas as pd

    RF.pull_registry(log=log)
    RF.main([])
    champ = (REGISTRY / "corebank" / "CHAMPION").read_text(encoding="utf-8").strip()
    topk = pd.read_parquet(REPORTS / "corebank" / "reco_topk.parquet")
    cid, month = str(topk.client_id.iat[0]), str(topk.scored_month.iat[0])[:10]
    from . import serve as SV

    item = session(RF.OPS_PROFILE).resource("dynamodb").Table(SV.SERVING_TABLE).get_item(Key={"client_id": cid}).get("Item", {})
    if champ not in item.get("doc", "") or not str(item.get("scored_month", "")).startswith(month):
        raise SystemExit(f"bang phuc vu khong khop champion {champ} / thang {month}")
    fb = pd.read_parquet(REPORTS / "corebank" / "reco_fallback.parquet")
    sources = {str(k): int(v) for k, v in fb["source"].value_counts().items()}
    s3, bucket = RF._bucket("")
    for f in ("drift.md", "drift.json"):
        s3.upload_file(str(REPORTS / "corebank" / f), bucket, f"{RUNS}/{run_id}/{f}")
    _write(f"{RUNS}/state.json", {**load_state(), "scored_month": month, "serving_version": champ})
    status = (_read(f"{RUNS}/{run_id}/run.json") or {}).get("status")
    save_run(run_id, status="da_cham" if status in (None, "du_lieu_dat") else status, scored={"version": champ, "month": month, "clients": int(topk.client_id.nunique()),
                                                                                             "fallback": sources})
    log(f"  phuc vu dung champion {champ}, thang {month}")


def train(run_id: str, glue: bool = True, log=print) -> Dict:
    RF.pull_registry(log=log)
    res = RT.run(glue=glue, log=log)
    s3, bucket = RF._bucket("")
    for f in ("retrain.md", "retrain.json"):
        s3.upload_file(str(REPORTS / "corebank" / f), bucket, f"{RUNS}/{run_id}/{f}")
    _write(f"{RUNS}/state.json", {**load_state(), "last_label_end": res["label_end"]})
    save_run(run_id, champion=res["champion"], candidate=res["challenger"], checks=res["checks"], map3=res["diff"]["map@3"],
             status=PENDING if res["decision"] == "candidate" else "giu_champion")
    return res


def _set_champion(version: str, log=print) -> None:
    s3, bucket = RF._bucket("")
    root = f"{RF.REGISTRY_S3}/corebank"
    for f in ("model.lgb.txt", "model_card.json"):
        s3.head_object(Bucket=bucket, Key=f"{root}/{version}/{f}")     # thiếu file thì lỗi trước khi đổi con trỏ
    s3.put_object(Bucket=bucket, Key=f"{root}/CHAMPION", Body=version.encode("utf-8"))
    log(f"  CHAMPION -> {version}")


def _who() -> str:
    return session(RF.OPS_PROFILE).client("sts").get_caller_identity()["Arn"]


def approve(run_id: str, by: str = "", log=print) -> None:
    run = _read(f"{RUNS}/{run_id}/run.json") or {}
    if run.get("status") != PENDING:
        raise SystemExit(f"lan chay {run_id} khong cho duyet (trang thai {run.get('status')})")
    RF.pull_registry(log=log)
    now = (REGISTRY / "corebank" / "CHAMPION").read_text(encoding="utf-8").strip()
    if now != run["champion"]:
        raise SystemExit(f"champion da doi ({run['champion']} -> {now}) sau khi so sanh: chay lai train")
    _set_champion(run["candidate"], log)
    save_run(run_id, status="da_duyet", approved_by=by or _who(), approved_at=dt.datetime.now().isoformat(timespec="seconds"))
    score(run_id, log)


def rollback(run_id: str, version: str, by: str = "", log=print) -> None:
    _set_champion(version, log)
    save_run(run_id, status="lui_phien_ban", version=version, by=by or _who())
    score(run_id, log)


def ingest(advance: bool, log=print) -> None:
    if advance:
        from . import cycle as CY

        CY.sim_forward(CY.days_to_next_month(CY.sim_date()), RF.OPS_PROFILE, log=log)
    RF.run_sourcing(log=log)
    RF.run_glue("gold.corebank_uc2", "fingraph-dev-gold-spark", log=log)


def weekly(run_id: str, advance: bool, log=print) -> None:
    ingest(advance, log)
    c = check(run_id, log)
    score(run_id, log)            # phục vụ trước: train lỗi không làm khách mất gợi ý mới
    if c["need_train"]:
        train(run_id, log=log)


def new_run_id(kind: str = "weekly") -> str:
    return f"{kind}-{time.strftime('%Y%m%d-%H%M%S')}"


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cmd", choices=["weekly", "ingest", "check", "score", "train", "approve", "rollback"])
    ap.add_argument("--run-id", default="")
    ap.add_argument("--version", default="")
    ap.add_argument("--by", default="", help="nguoi duyet (container chay bang role cua task nen phai noi ro)")
    ap.add_argument("--advance", action="store_true", help="tua simulator toi ngay 1 thang nghiep vu ke tiep")
    ap.add_argument("--no-glue", action="store_true", help="train tren bang pre-train live da co")
    a = ap.parse_args(argv)
    if a.cmd == "approve" and not a.run_id or a.cmd == "rollback" and not a.version:
        ap.error("approve can --run-id; rollback can --version")
    run_id = a.run_id or new_run_id(a.cmd)
    print(f"run {run_id}")
    if a.cmd == "weekly":
        weekly(run_id, a.advance)
    elif a.cmd == "ingest":
        ingest(a.advance)
    elif a.cmd == "train":
        train(run_id, glue=not a.no_glue)
    elif a.cmd == "approve":
        approve(run_id, a.by)
    elif a.cmd == "rollback":
        rollback(run_id, a.version, a.by)
    else:
        {"check": check, "score": score}[a.cmd](run_id)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
