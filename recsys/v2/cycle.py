"""Vòng vận hành hằng tháng của hệ gợi ý trên thế giới giả lập core banking (R2, docs/SAN-PHAM-CUOI.md mục 7).

Mỗi vòng = một tháng nghiệp vụ, đúng thứ tự một ngân hàng chạy thật:
  1. sourcing core banking -> silver -> gold (refresh --source --gold)
  2. chấm tháng live mới nhất, publish gold, xuất danh sách chào (S3), đẩy bảng phục vụ DynamoDB (Reco API)
  3. kênh liên hệ chào khách; simulator sinh `days` ngày nghiệp vụ, khách mua theo xu hướng ẩn + hiệu ứng được chào
Sau N vòng có nhãn mua thật cho các tháng 2023 -> recsys/v2/retrain.py huấn luyện challenger và so với champion.

Chạy bằng persona data engineer (FINGRAPH_OPS_PROFILE, mặc định fg-de-mcp): chạy job Glue, gọi Lambda trigger, SSM
AWS-RunShellScript trên máy nguồn. Không cần TerraformAdmin, nên không bị giới hạn 1 giờ sau MFA.

    python -m recsys.v2.cycle --cycles 6 --days 30
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time

TIMER_UTC = (17, 0)            # timer simulator trên máy nguồn: không tua trùng giờ (script không có khoá)
SIM_CMD = "set -a; source /opt/fingraph/.env; set +a; SIM_DAYS={days} /opt/fingraph/bin/corebank-sim.sh 2>&1 | tail -3"


def wait_off_timer(log=print, margin_min: int = 10) -> None:
    while True:
        now = dt.datetime.now(dt.timezone.utc)
        t = now.replace(hour=TIMER_UTC[0], minute=TIMER_UTC[1], second=0, microsecond=0)
        if abs((now - t).total_seconds()) > margin_min * 60:
            return
        log(f"  gan gio timer simulator ({TIMER_UTC[0]}:00 UTC): cho 60 s")
        time.sleep(60)


def kafka_instance(sess) -> str:
    r = sess.client("ec2").describe_instances(Filters=[{"Name": "tag:Name", "Values": ["*kafka*"]},
                                                       {"Name": "instance-state-name", "Values": ["running"]}])
    ids = [i["InstanceId"] for x in r["Reservations"] for i in x["Instances"]]
    if len(ids) != 1:
        raise RuntimeError(f"can dung 1 may nguon dang chay, thay {ids}")
    return ids[0]


def sim_forward(days: int, profile: str, instance: str = "", log=print) -> str:
    """Tua simulator `days` ngày nghiệp vụ qua SSM; trả về dòng log cuối (ngày nghiệp vụ mới nhất)."""
    import boto3

    if not 1 <= int(days) <= 120:
        raise ValueError("days phai trong 1..120")
    sess = boto3.Session(profile_name=profile, region_name="ap-southeast-1")
    instance = instance or kafka_instance(sess)
    ssm = sess.client("ssm")
    wait_off_timer(log)
    cid = ssm.send_command(InstanceIds=[instance], DocumentName="AWS-RunShellScript", TimeoutSeconds=3600,
                           Parameters={"commands": [SIM_CMD.format(days=int(days))], "executionTimeout": ["3600"]},
                           Comment=f"recsys cycle: SIM_DAYS={days}")["Command"]["CommandId"]
    log(f"  simulator +{days} ngay: lenh {cid}")
    while True:
        time.sleep(15)
        try:
            r = ssm.get_command_invocation(CommandId=cid, InstanceId=instance)
        except ssm.exceptions.InvocationDoesNotExist:
            continue
        if r["Status"] not in ("Pending", "InProgress", "Delayed"):
            break
    if r["Status"] != "Success":
        raise RuntimeError(f"simulator: {r['Status']} {r.get('StandardErrorContent', '')[-400:]}")
    last = (r.get("StandardOutputContent") or "").strip().splitlines()
    log(f"  simulator xong: {last[-1] if last else '-'}")
    return last[-1] if last else ""


def sim_date(last_line: str = "") -> dt.date:
    """Ngày nghiệp vụ hiện tại của simulator: từ dòng log cuối ('YYYY-MM-DD trans=...') hoặc max(trans_date) ở silver."""
    if last_line[:10].count("-") == 2:
        return dt.date.fromisoformat(last_line[:10])
    from recsys.data import athena_df

    d = athena_df("SELECT CAST(max(trans_date) AS varchar) AS d FROM silver_corebank.trans", use_cache=False)
    return dt.date.fromisoformat(str(d["d"].iat[0])[:10])


def days_to_next_month(d: dt.date) -> int:
    """Số ngày để simulator sang ngày 1 của tháng kế tiếp: mỗi vòng chấm đúng một tháng mới."""
    nxt = (d.replace(day=1) + dt.timedelta(days=32)).replace(day=1)
    return max(1, (nxt - d).days)


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    from . import refresh as RF

    ap = argparse.ArgumentParser()
    ap.add_argument("--cycles", type=int, default=6)
    ap.add_argument("--days", type=int, default=0, help="so ngay moi vong; 0 = toi ngay 1 thang sau (khop ranh gioi thang)")
    ap.add_argument("--profile", default=RF.OPS_PROFILE)
    ap.add_argument("--skip-first-refresh", action="store_true", help="vong 1 dung ban cham da publish")
    a = ap.parse_args(argv)
    t0 = time.time()
    log = []
    last = ""
    for i in range(1, a.cycles + 1):
        print(f"=== vong {i}/{a.cycles} [{time.time() - t0:.0f}s]")
        if not (i == 1 and a.skip_first_refresh):
            RF.main(["--source", "--gold"])          # chấm + publish + xuất chào + DynamoDB
        days = a.days or days_to_next_month(sim_date(last if i > 1 else ""))
        last = sim_forward(days, a.profile)
        log.append({"cycle": i, "sim": last, "elapsed_s": round(time.time() - t0)})
    print("=== keo du lieu cuoi (khong publish: giu danh sach chao vong cuoi)")
    RF.main(["--source", "--gold", "--no-publish"])
    print(json.dumps(log, ensure_ascii=False, indent=1))
    print(f"cycle xong [{time.time() - t0:.0f}s]")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
