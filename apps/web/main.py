"""App FinGraph (một app cho mọi người): FastAPI phục vụ API và giao diện React đã build (uvicorn apps.web.main:app).
Ba chế độ theo nhóm Cognito: khách hàng, nhân viên, nền tảng dữ liệu. Xem apps/web/README.md."""

from __future__ import annotations

import csv
import io
import os
import threading
from pathlib import Path as FsPath
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from apps.portal import auth as A
from apps.portal import data as D
from apps.portal import ops as O
from apps.web import login as LG
from apps.web import mlops as M
from apps.web import platform as PF
from apps.web import proxy as PX
from apps.web import workspace as WS
from apps.web.assistant import Assistant
from apps.web.service import Service

DIST = FsPath(os.environ.get("FINGRAPH_WEB_DIST") or FsPath(__file__).parent / "ui" / "dist")
CSP = ("default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; "
       "frame-ancestors 'none'; form-action 'self'")
Cid = Annotated[str, Path(pattern=r"^\d{1,9}$")]
Me = Annotated[A.User, Depends(LG.current_user)]
User = Annotated[A.User, Depends(LG.staff_user)]           # nghiệp vụ + Dữ liệu: nhân viên và nhóm nền tảng
Platform = Annotated[A.User, Depends(LG.platform_user)]    # giám sát nền tảng
Customer = Annotated[A.User, Depends(LG.customer_user)]    # chế độ khách
Days = Annotated[int, Query(ge=1, le=90)]
Approver = Annotated[A.User, Depends(LG.approver)]
Operator = Annotated[A.User, Depends(LG.operator)]       # thao tác AWS: data-platform + vừa đăng nhập lại (MFA)
JobId = Annotated[str, Path(pattern=WS.JOB_ID.pattern)]
RunId = Annotated[str, Path(pattern=WS.RUN_ID.pattern)]
PROXIED = tuple(f"/{p}" for p in PX.TARGETS)
N = Annotated[int, Query(ge=10, le=5000)]
Cost = Annotated[float, Query(ge=0, le=10000)]
CONTACT_COST = 60.0                     # giả định, khớp recsys.v2.config.COREBANK.contact_cost (có test)


class FeedbackIn(BaseModel):
    product: str = Field(max_length=40)
    event: Literal["impression", "click", "accept", "dismiss"]
    event_id: str = Field(pattern=r"^[0-9a-f]{32}$")


class QuestionIn(BaseModel):
    question: str = Field(min_length=3, max_length=1000)


class SqlIn(BaseModel):
    sql: str = Field(min_length=6, max_length=20000)


class RunIn(BaseModel):
    dry_run: bool = False


class PauseIn(BaseModel):
    reason: str = Field(default="", max_length=300)


class OfferEventIn(BaseModel):
    product: str = Field(max_length=40)
    event: Literal["impression", "click", "accept", "dismiss"]
    event_id: str = Field(pattern=r"^[0-9a-f]{32}$")


def create_app(svc: Service | None = None, mlops: M.MLOps | None = None) -> FastAPI:
    app = FastAPI(title="FinGraph", docs_url=None, redoc_url=None, openapi_url=None)
    svc = svc or Service()
    ml, ai = mlops or M.MLOps(svc), Assistant(svc)
    app.state.svc, app.state.ai = svc, ai
    sessions = getattr(svc, "sessions", None) or PF.Sessions()
    app.state.sessions = sessions

    @app.middleware("http")
    async def guard(request: Request, call_next):
        # Grafana / Redpanda Console (apps/web/proxy.py) có giao diện, CSP và chống CSRF của riêng chúng;
        # cookie phiên của app là SameSite=lax nên form POST từ trang khác không mang được đăng nhập vào đây.
        if request.url.path.startswith(PROXIED):
            resp = await call_next(request)
            resp.headers["X-Content-Type-Options"] = "nosniff"
            resp.headers["Referrer-Policy"] = "same-origin"
            resp.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
            if A.required():
                resp.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
            return resp
        # Chống giả mạo yêu cầu từ trang khác: form / fetch khác nguồn không gắn được header này nếu không qua preflight (app không cho)
        if request.method not in ("GET", "HEAD") and request.headers.get("x-fingraph") != "1":
            return JSONResponse({"detail": "Yêu cầu không hợp lệ."}, 403)
        resp = await call_next(request)
        resp.headers["Content-Security-Policy"] = CSP
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["Referrer-Policy"] = "same-origin"
        resp.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
        if A.required():
            resp.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
        if not request.url.path.startswith("/static/"):
            resp.headers["Cache-Control"] = "no-store"
        return resp

    LG.setup(app)               # thêm sau nên chạy trước guard: phiên có sẵn cho mọi route
    app.include_router(LG.router)

    # ------------------------------------------------------------ lỗi: người dùng thấy một câu, chi tiết ở log
    def fail(status: int, text):
        async def handler(request: Request, e: Exception):
            print(f"[api] {request.method} {request.url.path}: {type(e).__name__}: {str(e)[:300]}", flush=True)
            return JSONResponse({"detail": text or str(e)}, status)
        return handler
    for exc, status, text in ((D.QueryError, 502, None), (LookupError, 404, None), (M.Refused, 409, None), (WS.Refused, 409, None),
                              (M.NotConfigured, 503, None),
                              (ConnectionError, 503, None), (Exception, 500, "Chưa lấy được dữ liệu. Hãy thử lại sau ít phút.")):
        app.add_exception_handler(exc, fail(status, text))
    app.add_exception_handler(KeyError, fail(500, "Chưa lấy được dữ liệu. Hãy thử lại sau ít phút."))

    # ------------------------------------------------------------ chung
    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    @app.get("/api/me")
    def me(user: Me):
        if user.mode == "customer":
            return {"id": user.id, "name": user.name, "mode": "customer", "client_id": user.client_id, "data_platform": False,
                    "can_approve": False, "signed_in": A.required(), "release": os.environ.get("FINGRAPH_RELEASE", "")[:7],
                    "ai_left": 0, "ai_limit": 0, "products": []}
        return {"id": user.id, "name": user.name, "mode": user.mode, "data_platform": user.data_platform, "can_approve": LG.may_approve(user),
                "signed_in": A.required(), "release": os.environ.get("FINGRAPH_RELEASE", "")[:7], "ai_left": ai.quota.left(user.id),
                "ai_limit": ai.quota.limit, "products": [{"code": c, "label": v} for c, v in svc.labels.items()]}

    @app.get("/api/home")
    def home(user: User):
        h = svc.health() or {}
        return {"month": str(h.get("scored_month") or "")[:7], "clients": h.get("clients"), "recommendations": h.get("recommendations"),
                "published": str(h.get("published_at") or "")[:10], "model_version": h.get("model_version")}

    # ------------------------------------------------------------ khách
    @app.get("/api/customers")
    def customers(user: User, q: Annotated[str, Query(max_length=60)] = ""):
        return svc.search(q)

    @app.get("/api/customers/{cid}")
    def customer(user: User, cid: Cid):
        c = svc.customer(str(int(cid)))
        if c is None:
            raise HTTPException(404, f"Không có khách mang mã {int(cid)}.")
        return c

    @app.get("/api/customers/{cid}/reco")
    def reco(user: User, cid: Cid):
        return svc.reco(str(int(cid)))

    @app.get("/api/customers/{cid}/graph")
    def graph(user: User, cid: Cid):
        return svc.graph(str(int(cid)))

    @app.post("/api/customers/{cid}/feedback")
    def feedback(user: User, cid: Cid, body: FeedbackIn):
        return svc.feedback(user, str(int(cid)), body.product, body.event, body.event_id)

    # ------------------------------------------------------------ kênh số (demo): mô phỏng app ngân hàng, chỉ khách mẫu
    @app.get("/api/demo/clients")
    def demo_clients(user: User):
        return svc.demo_clients()

    @app.get("/api/demo/offers/{cid}")
    def demo_offers(user: User, cid: Cid):
        return svc.demo_offers(str(int(cid)))

    @app.post("/api/demo/offers/{cid}/event")
    def demo_event(user: User, cid: Cid, body: FeedbackIn):
        return svc.demo_event(user, str(int(cid)), body.product, body.event, body.event_id)

    # ------------------------------------------------------------ chiến dịch, rủi ro
    def _campaign(product: str, n: int, cost: float):
        if product not in svc.labels:
            raise HTTPException(404, "Không có sản phẩm này trong danh mục chào.")
        return svc.campaign(product, n, cost)

    @app.get("/api/campaign/{product}")
    def campaign(user: User, product: str, n: N = 200, cost: Cost = CONTACT_COST):
        c = _campaign(product, n, cost)
        return {**c, "rows": c["rows"][:200], "selected": len(c["rows"])}         # màn hình chỉ cần phần đầu, đủ danh sách ở CSV

    @app.get("/api/campaign/{product}/csv")
    def campaign_csv(user: User, product: str, n: N = 200, cost: Cost = CONTACT_COST):
        c = _campaign(product, n, cost)
        A.audit(user, "campaign_export", product=product, rows=len(c["rows"]), app="web")
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["Mã khách", "Khách hàng", "Số tài khoản", "Vùng", "Khả năng nhận", "Giá trị kỳ vọng", "Tháng chấm", "Phiên bản mô hình"])
        for r in c["rows"]:
            acc = f"'{r['account_no']}" if r["account_no"] else ""       # dấu nháy: Excel không nuốt số 0 ở đầu
            w.writerow([r["client_id"], r["name"], acc, r["region"], f"{r['p']:.6f}", f"{r['expected_value']:.2f}", r["month"], r["model_version"]])
        return Response(buf.getvalue().encode("utf-8-sig"), media_type="text/csv",
                        headers={"Content-Disposition": f'attachment; filename="chien_dich_{product}.csv"'})

    @app.get("/api/aml/sanctions")
    def sanctions(user: User, min_confidence: Annotated[float, Query(ge=0.6, le=0.9)] = 0.7):
        return svc.sanctions(round(min_confidence, 2))

    @app.get("/api/fraud")
    def fraud(user: User):
        return svc.fraud()

    @app.get("/api/aml/alerts")
    def aml_alerts(user: User, rule: Annotated[str, Query(pattern=r"^(|FAN_OUT|FAN_IN|CYCLE|SCATTER_GATHER)$")] = "",
                   severity: Annotated[str, Query(pattern=r"^(|high|medium)$")] = ""):
        return svc.risk.alerts(rule or None, severity or None)

    @app.get("/api/aml/alerts/{alert_id}")
    def aml_alert(user: User, alert_id: Annotated[str, Path(pattern=r"^[0-9a-f]{16}$")]):
        a = svc.risk.alert(alert_id)
        if a is None:
            raise HTTPException(404, "Không có cảnh báo này, hoặc bảng cảnh báo chưa được dựng.")
        A.audit(user, "aml_alert_view", alert_id=alert_id, rule=a["rule"], app="web")       # ai đã mở hồ sơ điều tra nào
        return a

    @app.get("/api/compliance")
    def compliance(user: User):
        return svc.risk.compliance()

    @app.get("/api/santander")
    def santander(user: User):
        from apps.web import santander as ST

        return svc.cache.get(("santander",), 1800, lambda: ST.page(svc.q))

    # ------------------------------------------------------------ trợ lý
    @app.post("/api/assistant")
    async def assistant(user: User, body: QuestionIn):
        if not ai.slots.acquire(blocking=False):
            raise HTTPException(429, "Trợ lý đang trả lời nhiều người. Hãy thử lại sau một phút.")
        if A.required() and not ai.quota.take(user.id):         # đếm nguyên tử: hai tab cùng hỏi không vượt hạn mức
            ai.slots.release()
            raise HTTPException(429, f"Bạn đã dùng hết {ai.quota.limit} câu hỏi hôm nay. Hạn mức mở lại vào ngày mai.")
        return StreamingResponse(ai.stream(user, body.question), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})

    # ------------------------------------------------------------ vòng đời mô hình
    @app.get("/api/mlops")
    def mlops_overview(user: User):
        return ml.overview()

    @app.get("/api/mlops/online")
    def mlops_online(user: User):
        return svc.online()

    @app.get("/api/mlops/reports")
    def mlops_reports(user: User):
        """Báo cáo đánh giá và độ lệch của bản đang phục vụ (đi kèm image, như trang Giám sát của portal)."""
        return {"offline": D.reco_report("offline"), "drift": D.reco_report("drift")}

    @app.get("/api/mlops/runs/{run_id}")
    def mlops_run(user: User, run_id: str):
        d = ml.run(run_id)
        if d is None:
            raise HTTPException(404, "Không có vòng chạy này.")
        return d

    @app.post("/api/mlops/runs/{run_id}/approve", status_code=202)
    def mlops_approve(user: Approver, run_id: str):
        return ml.approve(user, run_id)

    @app.post("/api/mlops/versions/{version}/rollback", status_code=202)
    def mlops_rollback(user: Approver, version: str):
        return ml.rollback(user, version)

    # ------------------------------------------------------------ Dữ liệu: danh mục + SQL theo vai trò của chế độ đăng nhập
    def _data(user: A.User):
        p = PF.data_persona(user.mode)
        return p, sessions.get(p)

    @app.get("/api/data/catalog")
    def data_catalog(user: User):
        p, s = _data(user)
        return {"role": p.label, "databases": svc.cache.get(("catalog", p.key), 600, lambda: PF.catalog(s))}

    @app.post("/api/data/query")
    def data_query(user: User, body: SqlIn):
        try:                                    # kiểm câu lệnh trước khi chạm AWS
            safe = D.readonly_sql(body.sql)
        except ValueError as e:
            raise HTTPException(400, str(e))
        p, s = _data(user)
        A.audit(user, "sql", sql=safe[:500], role=p.key, app="web")
        return PF.query(s, p.workgroup, safe)

    # ------------------------------------------------------------ Giám sát nền tảng (nhóm data-platform)
    def _ops():
        p = D.ops_persona()
        return p, sessions.get(p)

    def _standing(days: int):
        p, s = _ops()
        return svc.cache.get(("standings", days), 120, lambda: PF.job_standings(s, days))

    def _machines():
        p, s = _ops()
        return svc.cache.get(("machines",), 60, lambda: [{**m, "since": str(m["since"])} for m in O.machines(s, D.PREFIX)])

    @app.get("/api/monitor/jobs")
    def monitor_jobs(user: Platform, days: Days = 30):
        return _standing(days)

    @app.get("/api/monitor/streaming")
    def monitor_streaming(user: Platform):
        import datetime as _dt
        p, s = _ops()
        now = _dt.datetime.now(_dt.timezone.utc)
        batches = svc.cache.get(("stream-batches",), 60, lambda: PF.stream_batches(s, now))
        try:
            ms = _machines()
        except Exception as e:  # noqa: BLE001
            print(f"[monitor] machines: {type(e).__name__}", flush=True)
            ms = None
        return PF.streaming_view(_standing(7), ms, now, batches)

    @app.get("/api/monitor/infra")
    def monitor_infra(user: Platform):
        p, s = _ops()
        out = {"machines": None, "alarms": None, "reco_api": None}
        for k, fn in (("machines", _machines),
                      ("alarms", lambda: svc.cache.get(("alarms",), 60, lambda: [{**a, "since": str(a["since"])} for a in O.alarms(s, D.PREFIX)])),
                      ("reco_api", lambda: (lambda h: None if h is None else bool(h.get("ok", True)))(svc.health()))):
            try:
                out[k] = fn()
            except Exception as e:  # noqa: BLE001  (một nguồn hỏng không làm mất phần còn lại)
                print(f"[monitor] {k}: {type(e).__name__}: {str(e)[:160]}", flush=True)
        return out

    @app.get("/api/monitor/cost")
    def monitor_cost(user: Platform, days: Days = 30):
        p, s = _ops()
        q = lambda sql: svc.cache.get(("ops-sql", sql), 900, lambda: D.run_sql(s, p.workgroup, sql, max_rows=5000))
        return PF.cost_view(q(O.SQL_COST_MONTH), q(O.sql_cost(days)))

    @app.get("/api/monitor/tables")
    def monitor_tables(user: Platform):
        p, s = _ops()
        q = lambda sql: svc.cache.get(("ops-sql", sql), 900, lambda: D.run_sql(s, p.workgroup, sql, max_rows=5000))
        return PF.tables_view(q(O.SQL_TABLES), q(O.sql_spark(14)))

    @app.get("/api/monitor/audit")
    def monitor_audit(user: Platform, days: Annotated[int, Query(ge=1, le=30)] = 7):
        """Nhật ký truy cập: ai đăng nhập, chạy SQL, xuất danh sách, duyệt mô hình (dòng [audit], log giữ 90 ngày)."""
        import time as _t
        p, s = _ops()
        since = int((_t.time() - days * 86400) * 1000)
        return PF.audit_view(svc.cache.get(("audit", days), 60, lambda: PF.audit_events(s, since)))

    # ------------------------------------------------------------ Workspace (kiểu Databricks): job, entry, streaming, truy cập AWS
    aws = WS.Aws(sessions)

    def _drop(*keys):
        for k in keys:
            svc.cache.items.pop(k, None)

    def _kafka():
        return svc.cache.get(("ws-kafka",), 30, lambda: WS.kafka_instance(aws.read()))

    @app.get("/api/ws/jobs")
    def ws_jobs(user: Platform):
        return svc.cache.get(("ws-jobs",), 30, lambda: WS.job_catalog(aws.read()))

    @app.get("/api/ws/jobs/{job_id}")
    def ws_job(user: Platform, job_id: JobId):
        return svc.cache.get(("ws-job", job_id), 10, lambda: WS.job_detail(aws.read(), job_id))

    @app.get("/api/ws/jobs/{job_id}/runs/{run_id}/logs")
    def ws_logs(user: Platform, job_id: JobId, run_id: RunId, stream: Literal["output", "error"] = "output"):
        s = aws.read()
        layer, _ = WS.check_job(job_id)
        if layer == "xfm":
            gid = run_id
        else:
            d = svc.cache.get(("ws-job", job_id), 10, lambda: WS.job_detail(s, job_id))
            run = next((r for r in d["runs"] if r["run_id"] == run_id), None)
            if run is None:
                raise HTTPException(404, "Không có lần chạy này.")
            gid = run.get("glue_run_id") or WS.find_glue_run(s.client("glue", region_name=D.REGION), run.get("glue_job") or "", run.get("started_at"))
            if not gid:
                return {"glue_run_id": None, "stream": stream, "lines": [], "note": "Chưa tìm thấy lần chạy Glue tương ứng (job chưa khởi động?)."}
        return svc.cache.get(("ws-log", gid, stream), 5, lambda: WS.run_logs(s, gid, stream))

    @app.post("/api/ws/jobs/{job_id}/run", status_code=202)
    def ws_run(user: Operator, job_id: JobId, body: RunIn):
        A.audit(user, "ws_job_run", job_id=job_id, dry_run=body.dry_run, app="web")
        out = WS.run_job(aws.operator(user.name), job_id, user.name, body.dry_run)
        _drop(("ws-jobs",), ("ws-job", job_id))
        return out

    @app.post("/api/ws/jobs/{job_id}/validate")
    def ws_validate(user: Operator, job_id: JobId):
        return WS.validate_job(aws.operator(user.name), job_id)

    @app.post("/api/ws/jobs/{job_id}/runs/{run_id}/stop", status_code=202)
    def ws_stop(user: Operator, job_id: JobId, run_id: RunId):
        A.audit(user, "ws_job_stop", job_id=job_id, run_id=run_id, app="web")
        out = WS.stop_run(aws.operator(user.name), aws.read(), job_id, run_id)
        _drop(("ws-jobs",), ("ws-job", job_id))
        return out

    @app.post("/api/ws/jobs/{job_id}/pause")
    def ws_pause(user: Operator, job_id: JobId, body: PauseIn):
        A.audit(user, "ws_job_pause", job_id=job_id, reason=body.reason, app="web")
        out = WS.set_paused(aws.operator(user.name), job_id, True, user.name, body.reason)
        _drop(("ws-jobs",), ("ws-job", job_id), ("ws-entries",))
        return out

    @app.post("/api/ws/jobs/{job_id}/resume")
    def ws_resume(user: Operator, job_id: JobId):
        A.audit(user, "ws_job_resume", job_id=job_id, app="web")
        out = WS.set_paused(aws.operator(user.name), job_id, False, user.name)
        _drop(("ws-jobs",), ("ws-job", job_id), ("ws-entries",))
        return out

    @app.get("/api/ws/entries")
    def ws_entries(user: Platform):
        return svc.cache.get(("ws-entries",), 60, lambda: WS.entries_view(WS.configs(aws.read())))

    @app.get("/api/ws/streaming")
    def ws_streaming(user: Platform):
        k = _kafka()
        return {"machine": k and {x: k[x] for x in ("id", "state", "type", "spot", "since")},
                "grafana": "/grafana/", "console": "/kafka-console/", "actions": list(WS.STREAM_ACTIONS)}

    @app.post("/api/ws/streaming/{action}", status_code=202)
    def ws_stream(user: Operator, action: Literal["status", "start", "stop"]):
        k = _kafka()
        if not k or k["state"] != "running":
            raise WS.Refused("Máy Kafka đang tắt. Bật máy trước (scripts\\console.ps1 hoặc runbook khởi động).")
        if action != "status":
            A.audit(user, f"ws_streaming_{action}", instance=k["id"], app="web")
        return WS.stream_command(aws.operator(user.name), k["id"], action, user.name)

    @app.get("/api/ws/streaming/commands/{command_id}")
    def ws_command(user: Platform, command_id: Annotated[str, Path(pattern=WS.COMMAND_ID.pattern)]):
        k = _kafka()
        if not k:
            raise HTTPException(404, "Không thấy máy Kafka.")
        return WS.command_result(aws.read(), k["id"], command_id)

    @app.get("/api/ws/access")
    def ws_access(user: Platform, request: Request):
        """Phiên AWS app đang dùng cho người này: role, policy theo việc, còn bao lâu được thao tác."""
        left = LG.stepup_left(request)
        return {"user": user.name, "source_identity": WS.session_name(user.name), "role": os.environ.get("DE_ROLE_ARN") or None,
                "profile": None if os.environ.get("DE_ROLE_ARN") else os.environ.get("FINGRAPH_PROFILE_DE", "fg-de-mcp"),
                "signed_in_at": LG.signed_in_at(request), "stepup_left": left, "stepup_minutes": LG.STEPUP_S // 60,
                "can_operate": left > 0 and not (not A.required() and D.locked()),
                "policies": {"read": WS.read_policy(), "operator": WS.operator_policy(), "console": WS.console_policy()}}

    @app.post("/api/ws/console")
    def ws_console(user: Operator, request: Request):
        A.audit(user, "ws_aws_console", app="web")
        issuer = f"https://{request.url.hostname}" if request.url.hostname else "FinGraph"
        return {"url": WS.console_url(aws.console_credentials(user.name), issuer), "minutes": 60}

    # ------------------------------------------------------------ chế độ khách: chỉ dữ liệu của chính mình (mã khách từ tài khoản)
    @app.get("/api/my/account")
    def my_account(user: Customer):
        p = PF.customer_persona(user.client_id)
        if p is None:
            raise HTTPException(403, "Tài khoản của bạn chưa được cấp quyền xem dữ liệu. Hãy liên hệ ngân hàng.")
        s = sessions.get(p)
        return svc.cache.get(("my", user.client_id), 300, lambda: PF.my_account(s, p.workgroup))

    @app.get("/api/my/offers")
    def my_offers(user: Customer):
        return svc.customer_offers(user.client_id)

    @app.post("/api/my/offers/event")
    def my_offer_event(user: Customer, body: OfferEventIn):
        return svc.customer_event(user, body.product, body.event, body.event_id)

    # Grafana + Redpanda Console sau đăng nhập (trước route giao diện bắt mọi đường dẫn)
    PX.mount(app, LG.platform_user, PX.Upstream(lambda: (_kafka() or {}).get("ip")), A.audit)

    @app.api_route("/api/{rest:path}", methods=["GET", "POST"])
    def unknown(rest: str):
        raise HTTPException(404, "Không có địa chỉ này.")

    # ------------------------------------------------------------ giao diện (tên file có mã băm, CloudFront cache /static/*)
    if (DIST / "static").is_dir():
        app.mount("/static", StaticFiles(directory=DIST / "static"), name="static")

    @app.get("/{page:path}")
    def spa(page: str):
        f = DIST / "index.html"
        if page.startswith((".well-known", "_stcore")) or not f.exists():
            raise HTTPException(404)
        return FileResponse(f, media_type="text/html")

    if D.locked():
        threading.Thread(target=svc.warm, daemon=True).start()
    return app


def __getattr__(name: str):
    """`uvicorn apps.web.main:app`: chỉ dựng app khi được gọi tên, để test import không chạm AWS."""
    if name == "app":
        globals()["app"] = create_app()
        return globals()["app"]
    raise AttributeError(name)
