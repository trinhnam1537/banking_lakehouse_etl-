"""Vòng đời mô hình: đọc nhật ký vòng chạy trên S3 và khởi chạy duyệt / quay về bản cũ bằng Step Functions (recsys/v2/pipeline.py làm việc thật).

Profile FINGRAPH_PROFILE_MLOPS là role riêng: chỉ đọc _ops/recsys và chỉ StartExecution đúng một state machine. Ai được bấm do app kiểm
(nhóm data-platform); tên người bấm đi theo lệnh vào run.json và email."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

from botocore.exceptions import ClientError

from apps.portal import auth as A
from apps.portal import data as D

RUNS = "_ops/recsys/runs/corebank"              # khớp recsys.v2.pipeline.RUNS, recsys.v2.refresh.REGISTRY_S3 (có test)
REGISTRY = "_ops/recsys/registry/corebank"
PENDING = "cho_duyet"
NAME = re.compile(r"^[A-Za-z0-9][\w.-]{0,79}$")
STATUS_VI = {"cho_duyet": "Chờ duyệt", "da_duyet": "Đã duyệt", "giu_champion": "Giữ bản đang dùng", "da_cham": "Đã chấm điểm",
             "du_lieu_dat": "Dữ liệu đạt", "loi_du_lieu": "Dữ liệu không đạt", "lui_phien_ban": "Quay về bản cũ"}
CHECK_VI = {"map3_tot_hon": "Xếp hạng tốt hơn bản đang dùng (chắc chắn về thống kê)",
            "hieu_chinh": "Xác suất không lệch hơn", "nhom_khach": "Không nhóm khách nào bị kém đi rõ"}


class NotConfigured(RuntimeError):
    pass


class Refused(RuntimeError):
    """Yêu cầu hợp lệ về quyền nhưng không làm được lúc này (không chờ duyệt, mô hình đã đổi, đang có vòng chạy)."""


class MLOps:
    def __init__(self, svc):
        self.svc, self.lock = svc, threading.Lock()
        self.profile = os.environ.get("FINGRAPH_PROFILE_MLOPS") or (None if D.locked() else "fg-de-mcp")

    # ---------------------------------------------------------------- nền
    def _target(self) -> Dict[str, str]:
        arn, bucket = os.environ.get("FINGRAPH_MLOPS_SFN", ""), os.environ.get("FINGRAPH_LAKEHOUSE_BUCKET", "")
        if self.profile and not (arn and bucket) and not D.locked():
            acct = self.svc.cache.get(("acct",), 86400, lambda: self._client("sts").get_caller_identity()["Account"])
            arn = arn or f"arn:aws:states:{D.REGION}:{acct}:stateMachine:{D.PREFIX}-recsys-weekly"
            bucket = bucket or f"fingraph-lakehouse-{D.ENV}-{acct}"
        if not (self.profile and arn and bucket):
            raise NotConfigured("Máy chủ chưa được nối với vòng huấn luyện. Hãy báo quản trị hệ thống.")
        return {"arn": arn, "bucket": bucket}

    def _client(self, name: str):
        return self.svc.session(self.profile).client(name, region_name=D.REGION)

    def _text(self, key: str) -> Optional[str]:
        try:
            return self._client("s3").get_object(Bucket=self._target()["bucket"], Key=key)["Body"].read().decode("utf-8")
        except ClientError as e:
            # Role duyệt chỉ được liệt kê theo tiền tố, khi đó S3 trả AccessDenied cho file KHÔNG TỒN TẠI
            code = e.response["Error"]["Code"]
            if code not in ("NoSuchKey", "AccessDenied"):
                raise
            print(f"[mlops] {code}: {key}", flush=True)
            return None

    def _json(self, key: str) -> Optional[Dict[str, Any]]:
        t = self._text(key)
        return json.loads(t) if t else None

    def _keys(self, prefix: str, name: str) -> List[Dict[str, Any]]:
        pages = self._client("s3").get_paginator("list_objects_v2").paginate(Bucket=self._target()["bucket"], Prefix=prefix + "/")
        found = [o for p in pages for o in p.get("Contents", []) if o["Key"].endswith("/" + name)]
        return sorted(found, key=lambda o: o["LastModified"], reverse=True)

    def champion(self) -> Optional[str]:
        t = self._text(f"{REGISTRY}/CHAMPION")
        return t.strip() if t else None

    # ---------------------------------------------------------------- đọc
    def runs(self, limit: int = 100) -> List[Dict[str, Any]]:
        keys = self._keys(RUNS, "run.json")[:limit]
        with ThreadPoolExecutor(8) as ex:
            docs = list(ex.map(lambda o: self._json(o["Key"]), keys))
        return [self._brief(d, o["LastModified"]) for d, o in zip(docs, keys) if d]

    @staticmethod
    def _brief(d: Dict[str, Any], at: Optional[dt.datetime] = None) -> Dict[str, Any]:
        m = d.get("map3") or []
        q = (d.get("check") or {}).get("quality") or {}
        return {"run_id": d.get("run_id"), "status": d.get("status"), "status_label": STATUS_VI.get(d.get("status"), d.get("status") or "-"),
                "updated": at.isoformat() if at else None, "champion": d.get("champion"), "candidate": d.get("candidate"),
                "version": d.get("version"), "by": d.get("approved_by") or d.get("by"), "scored": d.get("scored"),
                "data": {"month": q.get("month"), "clients": q.get("clients"), "prev_clients": q.get("prev_clients"),
                         "errors": (d.get("check") or {}).get("errors") or []},
                "checks": [{"key": k, "label": CHECK_VI.get(k, k), "ok": bool(v)} for k, v in (d.get("checks") or {}).items()],
                "map3": {"diff": m[0], "low": m[1], "high": m[2]} if len(m) == 3 else None}

    def run(self, run_id: str) -> Optional[Dict[str, Any]]:
        if not NAME.match(run_id):
            return None
        self._target()
        d = self._json(f"{RUNS}/{run_id}/run.json")
        if d is None:
            return None
        return {**self._brief(d), "report": self._text(f"{RUNS}/{run_id}/retrain.md"),
                "ready": d.get("status") == PENDING and self.champion() == d.get("champion")}

    @staticmethod
    def _served(runs: List[Dict[str, Any]]) -> set:
        """Phiên bản đã từng phục vụ khách. Ứng viên chưa được duyệt không nằm ở đây: quay về bản cũ không phải đường tắt qua bước duyệt."""
        out = {r["champion"] for r in runs} | {r["version"] for r in runs} | {(r["scored"] or {}).get("version") for r in runs}
        return (out | {r["candidate"] for r in runs if r["status"] == "da_duyet"}) - {None}

    def versions(self, runs: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
        now, keys = self.champion(), self._keys(REGISTRY, "model_card.json")[:20]
        served = self._served(self.runs(100) if runs is None else runs)
        out = []
        for o in keys:
            v = o["Key"].split("/")[-2]
            c = self.svc.cache.get(("card", v), 86400, lambda k=o["Key"]: self._json(k)) or {}
            t = (c.get("metrics") or {}).get("test_ranking") or {}
            out.append({"version": v, "serving": v == now, "can_return": v != now and v in served, "trained_at": str(c.get("trained_at") or "")[:10], "rows": c.get("n_train_rows"),
                        "hit1": t.get("hit@1"), "map3": t.get("map@3")})
        return sorted(out, key=lambda x: x["version"], reverse=True)

    def executions(self, limit: int = 8) -> List[Dict[str, Any]]:
        ex = self._client("stepfunctions").list_executions(stateMachineArn=self._target()["arn"], maxResults=limit)["executions"]
        return [{"name": e["name"], "status": e["status"], "started": e["startDate"].isoformat(),
                 "stopped": e["stopDate"].isoformat() if e.get("stopDate") else None} for e in ex]

    def overview(self) -> Dict[str, Any]:
        self._target()                      # chưa cấu hình thì báo ngay, không chờ lỗi AWS
        with ThreadPoolExecutor(2) as ex:
            x = ex.submit(self.executions)
            runs = self.runs(100)
            versions, execs = self.versions(runs), x.result()
        champ = next((i["version"] for i in versions if i["serving"]), None)
        return {"champion": champ, "runs": runs[:20], "versions": versions, "executions": execs,
                "busy": next((e for e in execs if e["status"] == "RUNNING"), None),
                "pending": [i for i in runs if i["status"] == PENDING and i["champion"] == champ]}

    # ---------------------------------------------------------------- đổi mô hình
    def _start(self, action: str, payload: Dict[str, str]) -> Dict[str, Any]:
        sfn, arn = self._client("stepfunctions"), self._target()["arn"]
        if sfn.list_executions(stateMachineArn=arn, statusFilter="RUNNING", maxResults=1)["executions"]:
            raise Refused("Đang có một vòng chạy khác. Đợi vòng đó xong rồi thử lại.")
        name = f"{action}-{dt.datetime.now():%Y%m%d-%H%M%S}"
        sfn.start_execution(stateMachineArn=arn, name=name, input=json.dumps({"action": action, **payload}))
        return {"name": name}

    def approve(self, user: A.User, run_id: str) -> Dict[str, Any]:
        with self.lock:
            d = self.run(run_id)
            if d is None:
                raise LookupError("Không có vòng chạy này.")
            if d["status"] != PENDING:
                raise Refused(f"Vòng này không chờ duyệt (trạng thái: {d['status_label']}).")
            if not d["ready"]:
                raise Refused("Mô hình đang dùng đã đổi sau khi so sánh. Cần huấn luyện và so sánh lại.")
            out = self._start("approve", {"run_id": run_id, "by": user.name})
        A.audit(user, "mlops_approve", run_id=run_id, candidate=d["candidate"], replaces=d["champion"], execution=out["name"])
        return out

    def rollback(self, user: A.User, version: str) -> Dict[str, Any]:
        self._target()
        with self.lock:
            v = next((x for x in self.versions() if x["version"] == version), None)
            if v is None:
                raise LookupError("Không có phiên bản này.")
            if v["serving"]:
                raise Refused("Phiên bản này đang được dùng.")
            if not v["can_return"]:
                raise Refused("Phiên bản này chưa từng được duyệt. Chỉ quay về được bản đã từng phục vụ.")
            was = self.champion()
            out = self._start("rollback", {"version": version, "by": user.name})
        A.audit(user, "mlops_rollback", version=version, replaces=was, execution=out["name"])
        return out
