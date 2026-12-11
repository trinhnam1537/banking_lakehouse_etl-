"""Làm mới gợi ý corebank bằng một lệnh: [sourcing/gold/retrain] -> chấm tháng live -> publish -> xuất danh sách chào -> báo cáo trôi."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

import lightgbm  # noqa: F401  (import trước numpy/pandas trên Windows)
import numpy as np

from recsys.aws import session

from . import evaluate as EV
from .data import load, matrices, serving_frame
from .model import Ranker
from .run import REGISTRY, REPORTS

# Bảng core banking cần cho gợi ý (lượt mua mới nằm ở loan / card): sourcing JDBC cdc1 -> chain silver
COREBANK_JOBS = ("src.corebank_client", "src.corebank_account", "src.corebank_disp", "src.corebank_card",
                 "src.corebank_loan", "src.corebank_trans", "src.corebank_standing_order")

DRIFT_FEATURES = ("avg_balance_3m", "inflow_3m", "outflow_3m", "cash_wd_cnt_3m", "tenure_months", "n_products")


OPS_PROFILE = os.environ.get("FINGRAPH_OPS_PROFILE", "fg-de-mcp")   # vận hành là việc của data engineer (12-06)


def _fallback():
    import pandas as pd

    from .run import REPORTS

    p = REPORTS / "corebank" / "reco_fallback.parquet"
    return pd.read_parquet(p) if p.exists() else None


def run_glue(transform: str, job: str, release: str = "", profile: str = "", log=print, extra=None) -> str:
    glue = session(profile or OPS_PROFILE).client("glue")
    args = {"--TRANSFORM": transform, **(extra or {})}
    if release:
        args["--ETL_RELEASE"] = release
    rid = glue.start_job_run(JobName=job, Arguments=args)["JobRunId"]
    log(f"  glue {job} {transform}: {rid}")
    while True:
        r = glue.get_job_run(JobName=job, RunId=rid)["JobRun"]
        if r["JobRunState"] not in ("STARTING", "RUNNING", "WAITING", "STOPPING"):
            break
        time.sleep(20)
    if r["JobRunState"] != "SUCCEEDED":
        raise RuntimeError(f"{transform}: {r['JobRunState']} {r.get('ErrorMessage', '')[:300]}")
    log(f"  glue {transform}: SUCCEEDED sau {r.get('ExecutionTime')} s")
    return rid


SILVER_OF = {"src.reco_events": "slv-corebank_reco_event"}   # job sourcing -> tiền tố lần chạy silver (khi khác tên)


def run_sourcing(jobs=COREBANK_JOBS, profile: str = "", log=print) -> None:
    """Kích sourcing -> silver (chain) qua Lambda trigger, CHỜ mọi Step Functions xong (lịch tự động đang tắt để tiết
    kiệm; chạy tay khi cần dữ liệu mới). Lỗi một job thì dừng."""
    sess = session(profile or OPS_PROFILE)
    lam, sfn = sess.client("lambda"), sess.client("stepfunctions")
    started = time.time()
    arns = []
    for j in jobs:
        out = json.loads(lam.invoke(FunctionName="fingraph-dev-trigger",
                                    Payload=json.dumps({"job_id": j, "chain": True}).encode())["Payload"].read())
        if not out.get("ok"):
            raise RuntimeError(f"{j}: {out}")
        arns.append((j, out["execution_arn"]))
        log(f"  {j}: {out['status']}")
    pending = dict(arns)
    while pending:
        time.sleep(20)
        for j, arn in list(pending.items()):
            st = sfn.describe_execution(executionArn=arn)["status"]
            if st != "RUNNING":
                log(f"  {j}: {st}")
                if st != "SUCCEEDED":
                    raise RuntimeError(f"{j}: {st}")
                pending.pop(j)
    # Silver có thể chạy 2 lần mỗi bảng (chain + sự kiện S3); JobLocked là đúng thiết kế, chỉ lỗi khác mới là lỗi thật.
    machine = arns[0][1].rsplit(":", 1)[0].replace(":execution:", ":stateMachine:")
    want = {SILVER_OF.get(j, "slv-" + j.removeprefix("src.")) + "-" for j in jobs}
    t0 = time.time()                    # = lúc sourcing xong
    quiet = set()
    while time.time() - t0 < 900:
        ex = [e for e in sfn.list_executions(stateMachineArn=machine, maxResults=100)["executions"]
              if e["startDate"].timestamp() >= started - 5]
        done, bad = set(), []
        for p in want:
            mine = [e for e in ex if e["name"].startswith(p)]
            if not mine and time.time() - t0 > 180:
                # bảng CDC tăng dần không có dòng mới -> không có manifest -> không có lần chạy silver: không phải lỗi
                quiet.add(p)
                done.add(p)
                continue
            if any(e["status"] == "RUNNING" for e in mine):
                continue
            for e in mine:
                if e["status"] not in ("SUCCEEDED", "RUNNING"):
                    err = sfn.describe_execution(executionArn=e["executionArn"]).get("error", "")
                    if err != "JobLocked":
                        bad.append(f"{e['name']} ({err})")
            if any(e["status"] == "SUCCEEDED" for e in mine):
                done.add(p)
        if bad:
            raise RuntimeError(f"silver loi: {bad}")
        if done == want:
            log(f"  silver: {len(want) - len(quiet)} bang SUCCEEDED, {len(quiet)} bang khong co du lieu moi "
                f"{sorted(quiet)} (bo qua lan chay trung bi khoa JobLocked)")
            return
        time.sleep(20)
    raise RuntimeError(f"silver chua xong sau 15 phut: con {sorted(want - done)}")


REGISTRY_S3 = "_ops/recsys/registry"


def _bucket(profile: str):
    sess = session(profile or OPS_PROFILE)
    loc = sess.client("glue").get_database(Name="track_a_gold")["Database"]["LocationUri"]
    return sess.client("s3"), loc.removeprefix("s3://").split("/", 1)[0]


def push_registry(domain: str = "corebank", profile: str = "", log=print, version: str = "") -> str:
    """Đẩy registry (model.lgb.txt, model_card.json, adopter_profile.json, CHAMPION) lên S3: mô hình không chỉ nằm
    trên một máy; người khác tải về bằng pull_registry để tái lập đúng phiên bản đang phục vụ. Có `version`: chỉ đẩy
    phiên bản đó, KHÔNG đụng CHAMPION (đẩy ứng viên không được làm đổi mô hình đang phục vụ)."""
    s3, bucket = _bucket(profile)
    root = REGISTRY / domain
    n = 0
    for f in root.rglob("*"):
        if f.is_file() and (not version or f.parent.name == version):
            s3.upload_file(str(f), bucket, f"{REGISTRY_S3}/{domain}/{f.relative_to(root).as_posix()}")
            n += 1
    log(f"  registry {domain}: {n} file -> s3://{bucket}/{REGISTRY_S3}/{domain}/")
    return f"s3://{bucket}/{REGISTRY_S3}/{domain}/"


def pull_registry(domain: str = "corebank", profile: str = "", log=print) -> int:
    s3, bucket = _bucket(profile)
    pre = f"{REGISTRY_S3}/{domain}/"
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=pre):
        for o in page.get("Contents", []):
            dst = REGISTRY / domain / o["Key"][len(pre):]
            if not dst.exists() or dst.name == "CHAMPION":     # CHAMPION trên S3 là bản gốc
                dst.parent.mkdir(parents=True, exist_ok=True)
                s3.download_file(bucket, o["Key"], str(dst))
                n += 1
    log(f"  registry {domain}: tai {n} file tu s3://{bucket}/{pre}")
    return n


def drift_report(log=print) -> dict:
    """PSI lịch sử (test 2022) -> tháng live: điểm mô hình theo sản phẩm và vài đặc trưng hành vi."""
    m = Ranker.load(REGISTRY, "corebank")
    hist = load("corebank")
    te = hist.split("test")
    live = serving_frame("corebank", region_categories=m.meta.get("region_categories"))
    d = live.df
    P_h, P_l = m.predict(hist, te), m.predict(live, d)
    _, E_h = matrices(hist, te)
    _, E_l = matrices(live, d)
    res = {"model_version": m.meta.get("version"), "live_month": str(d["month"].max()), "live_clients": int(len(d)),
           "hist_months": [str(te["month"].min()), str(te["month"].max())], "score_psi": {}, "feature_psi": {},
           "score_mean": {}}
    for j, c in enumerate(live.domain.codes):
        a, b = P_h[E_h[:, j], j], P_l[E_l[:, j], j]
        if len(a) > 50 and len(b) > 50:
            res["score_psi"][c] = EV.psi(a, b)
            res["score_mean"][c] = {"hist": float(a.mean()), "live": float(b.mean())}
    for f in DRIFT_FEATURES:
        a, b = te[f].dropna().to_numpy(float), d[f].dropna().to_numpy(float)
        if len(a) > 50 and len(b) > 50:
            res["feature_psi"][f] = EV.psi(a, b)
    out = REPORTS / "corebank"
    out.mkdir(parents=True, exist_ok=True)
    (out / "drift.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    flag = lambda v: "trôi đáng kể" if v > 0.25 else ("theo dõi" if v > 0.1 else "ổn định")  # noqa: E731
    L = [f"# Trôi dữ liệu corebank: lịch sử -> tháng live ({time.strftime('%Y-%m-%d')})", "",
         f"Mô hình `{res['model_version']}`; lịch sử = tập test {res['hist_months'][0]} .. {res['hist_months'][1]}; "
         f"tháng live {res['live_month']} ({res['live_clients']:,} khách). Sinh bởi `python -m recsys.v2.refresh`.", "",
         "Tháng live do simulator sinh (từ 2023-01): không có nhãn mua, nên không đo được độ chính xác ở đây; PSI cho biết "
         "phân phối đầu vào và điểm có còn giống lúc đánh giá không.", "",
         "| Sản phẩm | Điểm TB lịch sử | Điểm TB live | PSI điểm | Đánh giá |", "|---|---:|---:|---:|---|"]
    for c, v in res["score_psi"].items():
        s = res["score_mean"][c]
        L.append(f"| {c} | {s['hist']:.4f} | {s['live']:.4f} | {v:.3f} | {flag(v)} |")
    L += ["", "| Đặc trưng | PSI | Đánh giá |", "|---|---:|---|"]
    L += [f"| `{f}` | {v:.3f} | {flag(v)} |" for f, v in res["feature_psi"].items()]
    (out / "drift.md").write_text("\n".join(L) + "\n", encoding="utf-8")
    log(f"  trôi: điểm {', '.join(f'{c} {v:.2f}' for c, v in res['score_psi'].items())} -> {out / 'drift.md'}")
    return res


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description="Lam moi goi y corebank: [gold] [retrain] score publish drift")
    ap.add_argument("--source", action="store_true", help="keo du lieu core banking moi: sourcing -> silver (chain)")
    ap.add_argument("--gold", action="store_true", help="chay Glue gold.corebank_uc2 truoc")
    ap.add_argument("--retrain", action="store_true", help="+ huan luyen ung vien va so voi champion (khong tu thay champion)")
    ap.add_argument("--release", default="", help="sha ban code cho Glue (mac dinh: con tro SSM)")
    ap.add_argument("--no-publish", action="store_true")
    ap.add_argument("--serving-only", action="store_true", help="chi day bang phuc vu DynamoDB tu ban cham cuc bo")
    ap.add_argument("--push-registry", action="store_true", help="day registry corebank len S3 (tai lap)")
    ap.add_argument("--pull-registry", action="store_true", help="tai registry corebank tu S3 ve may")
    a = ap.parse_args(argv)
    from . import run as RUN

    t0 = time.time()
    if a.serving_only:
        import pandas as pd

        from . import serve as SV

        SV.push_serving(pd.read_parquet(REPORTS / "corebank" / "reco_topk.parquet"),
                        pd.read_parquet(REPORTS / "corebank" / "reco_reason.parquet"),
                        _fallback())
        return 0
    if a.pull_registry:
        pull_registry()
    if a.source:
        run_sourcing()
    if a.gold or a.retrain:
        run_glue("gold.corebank_uc2", "fingraph-dev-gold-spark", a.release)
    if a.retrain:                  # chỉ tạo ứng viên và so với champion; thay champion: recsys.v2.pipeline approve
        from . import retrain as RT

        RT.run()
    RUN.main(["score", "--domain", "corebank"])
    if not a.no_publish:
        import pandas as pd

        from . import serve as SV

        RUN.main(["publish", "--domain", "corebank"])
        topk = pd.read_parquet(REPORTS / "corebank" / "reco_topk.parquet")
        SV.export_offers(topk)
        SV.push_serving(topk, pd.read_parquet(REPORTS / "corebank" / "reco_reason.parquet"),
                        _fallback())
    drift_report()
    if a.push_registry:
        push_registry()
    print(f"refresh xong [{time.time() - t0:.0f}s]")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
