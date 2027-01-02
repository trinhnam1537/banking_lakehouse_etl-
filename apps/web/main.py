"""App FinGraph (một app cho mọi người): FastAPI phục vụ API và giao diện React đã build (uvicorn apps.web.main:app).
Ba chế độ theo nhóm Cognito: khách hàng, nhân viên, nền tảng dữ liệu. Xem apps/web/README.md."""

from __future__ import annotations

import csv
from datetime import date as _date
import io
import json
import os
import threading
import time
from pathlib import Path as FsPath
from typing import Annotated, Dict, Literal, Optional

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from apps.portal import auth as A
from apps.portal import data as D
from apps.portal import ops as O
from apps.web import aws_links as AL
from apps.web import backfill as BK
from apps.web import checkpoints as CK
from apps.web import clickhouse as CH
from apps.web import entries as EN
from apps.web import lineage as LN
from apps.web import login as LG
from apps.web import mlops as M
from apps.web import monitor as MN
from apps.web import ops_tools as OT
from apps.web import platform as PF
from apps.web import proxy as PX
from apps.web import reports as RP
from apps.web import sqlguard as SG
from apps.web import streamjobs as SJ
from apps.web import workspace as WS
from apps.web.assistant import Assistant
from apps.web.service import Service
from streaming import config as SC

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
Qid = Annotated[str, Path(pattern=r"^[0-9a-f-]{36}$")]
JobId = Annotated[str, Path(pattern=WS.JOB_ID.pattern)]
CkJob = Annotated[str, Path(pattern=CK.CKPT_JOB.pattern)]
StmJob = Annotated[str, Path(pattern=r"^[a-z][a-z_]{2,40}$")]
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


class CkIn(BaseModel):
    action: Literal["set", "rewind", "reset"]
    watermarks: Dict[str, str] = Field(default_factory=dict, max_length=64)
    history_key: str = Field(default="", max_length=1000)
    expect_updated_at: Optional[str] = Field(default=None, max_length=40)
    only_back: bool = True


class CkAtIn(BaseModel):
    at: str = Field(min_length=10, max_length=40)


class StmControlIn(BaseModel):
    action: Literal["start", "stop", "restart", "pause", "resume", "run_once"]


class StmConfigIn(BaseModel):
    yaml: str = Field(min_length=1, max_length=20_000)
    expect_sha: str = Field(default="", max_length=64)


class StmSeekIn(BaseModel):
    offsets: Optional[Dict[str, int]] = None   # card_events_iceberg: offset kế tiếp từng partition
    at: Optional[str] = Field(default=None, max_length=40)   # hoặc thời điểm (ISO)

class ChIn(BaseModel):
    sql: str = Field(min_length=4, max_length=20000)


class SqlIn(BaseModel):
    sql: str = Field(min_length=6, max_length=20000)
    mode: Literal["read", "write"] = "read"
    confirm: str = Field(default="", max_length=200)     # tên bảng gõ lại khi DELETE / UPDATE không có WHERE


class RunIn(BaseModel):
    dry_run: bool = False


class ConfigIn(BaseModel):
    yaml: str = Field(min_length=10, max_length=60000)
    expect_sha: str = Field(default="", max_length=80)


class ResyncIn(BaseModel):
    expect_sha: str = Field(default="", max_length=80)


class BackfillIn(BaseModel):
    date_from: _date = Field(alias="from")
    date_to: _date = Field(alias="to")
    expect_runs: int = Field(default=0, ge=0, le=10000)     # số lần chạy lúc xem kế hoạch: đổi thì từ chối (dữ liệu mới đến)


class PauseIn(BaseModel):
    reason: str = Field(default="", max_length=300)


class ConsoleIn(BaseModel):
    destination: str = Field(default="", max_length=600)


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
    @app.exception_handler(EN.Invalid)
    async def invalid_entry(request: Request, e: EN.Invalid):
        text = "; ".join((f"Dòng {x['line']}: " if x.get("line") else "") + x["message"] for x in e.errors)
        return JSONResponse({"detail": f"Entry không hợp lệ: {text}"[:1500], "errors": e.errors}, 422)

    for exc, status, text in ((EN.Conflict, 409, None), (D.QueryError, 502, None), (LookupError, 404, None), (M.Refused, 409, None), (WS.Refused, 409, None), (CK.Refused, 409, None),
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

    @app.post("/api/help")
    async def help_assistant(user: User, body: QuestionIn):
        """Trợ lý sử dụng hệ thống (apps/web/help.py): tài liệu, trang app, danh mục bảng, kiểm SQL bằng EXPLAIN. Không đọc dữ liệu.
        Dùng chung hàng đợi và hạn mức câu hỏi với trợ lý dữ liệu."""
        if not ai.slots.acquire(blocking=False):
            raise HTTPException(429, "Trợ lý đang trả lời nhiều người. Hãy thử lại sau một phút.")
        if A.required() and not ai.quota.take(user.id):
            ai.slots.release()
            raise HTTPException(429, f"Bạn đã dùng hết {ai.quota.limit} câu hỏi hôm nay. Hạn mức mở lại vào ngày mai.")
        return StreamingResponse(ai.stream(user, body.question, kind="help"), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})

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

    # Câu SQL chạy bất đồng bộ: POST trả mã truy vấn ngay, giao diện hỏi trạng thái. CloudFront cắt mọi yêu cầu ở 60 giây,
    # nên không được giữ kết nối chờ Athena. Ai chạy câu nào chỉ người đó xem / huỷ / tải được (một tiến trình uvicorn).
    queries = PF.Queries()

    def _mine(user: A.User, qid: str):
        q = queries.get(qid, user.id)
        if q is None:
            raise HTTPException(404, "Không có truy vấn này (đã quá 1 giờ, app khởi động lại, hoặc không phải của bạn).")
        return q, q["session"]() if callable(q["session"]) else sessions.get(q["persona"])

    @app.get("/api/data/lineage")
    def data_lineage(user: Platform, node: Annotated[Optional[str], Query(max_length=200, pattern=r"^(src|slv|tbl|xfm|app):[\w./-]+$")] = None,
                     depth: Annotated[int, Query(ge=1, le=8)] = 6):
        """Dòng dữ liệu đầu cuối: nguồn -> landing -> silver -> transform -> gold / pre-train / ontology -> trang app.
        node = một nút (vd. tbl:silver_cards.card_authorization): chỉ trả phần đi qua nút đó."""
        g = svc.cache.get(("lineage",), 300, lambda: LN.graph(WS.entries_view(WS.configs(aws.read()))["entries"], prefix=D.PREFIX, region=D.REGION))
        try:   # lần chạy gần nhất trên từng cạnh: dùng lại danh mục job của trang Job (cache 30 giây)
            g = LN.with_runs(g, svc.cache.get(("ws-jobs",), 30, lambda: WS.job_catalog(aws.read()))["jobs"])
        except Exception as e:  # noqa: BLE001  (thiếu lần chạy không làm hỏng sơ đồ)
            print(f"[lineage] khong doc duoc lan chay: {type(e).__name__}: {e}", flush=True)
        return LN.around(g, node, depth) if node else g

    def _reports():
        """(s3, bucket, danh sách) - cache 2 phút."""
        s = RP.session(aws)
        s3 = s.client("s3", region_name=D.REGION)
        bucket = os.environ.get("FINGRAPH_LAKEHOUSE_BUCKET") or svc.cache.get(
            ("lake-bucket",), 86400, lambda: f"fingraph-lakehouse-{D.ENV}-{s.client('sts').get_caller_identity()['Account']}")
        items = svc.cache.get(("reports",), 120, lambda: RP.image_reports() + RP.s3_reports(s3, bucket))
        return s3, bucket, items

    @app.get("/api/reports")
    def reports_list(user: Platform):
        """Trung tâm báo cáo: báo cáo mô hình (trong image), vòng gợi ý tuần, benchmark, chi phí, backfill (S3)."""
        return RP.catalog(_reports()[2])

    @app.get("/api/reports/item")
    def reports_item(user: Platform, id: Annotated[str, Query(min_length=5, max_length=400, pattern=r"^(img|s3):[\w./=-]+$")]):
        s3, bucket, items = _reports()
        return RP.read(next((i for i in items if i["id"] == id), None), s3, bucket)

    @app.get("/api/data/table/{db}/{table}")
    def data_table(user: User, db: Annotated[str, Path(pattern=r"^[a-z0-9_]{1,128}$")], table: Annotated[str, Path(pattern=r"^[a-z0-9_]{1,128}$")]):
        """Trang chi tiết bảng. Nhân viên: schema (đã che cột theo vai trò). Nhóm nền tảng: thêm grant Lake Formation
        (cột bị che với ai), snapshot Iceberg (số dòng, file, dung lượng), job nào ghi bảng này."""
        p, s = _data(user)
        try:
            d = svc.cache.get(("table", p.key, db, table), 300, lambda: PF.table_detail(s, db, table))
        except Exception as e:  # noqa: BLE001
            if "EntityNotFound" in type(e).__name__ or "EntityNotFound" in str(e) or "AccessDenied" in str(e):
                raise HTTPException(404, "Không có bảng này, hoặc vai trò của bạn không được xem.") from None
            raise
        if user.mode != "platform":
            return {**d, "grants": None, "snapshots": None, "writers": None}

        def grants():
            return PF.table_grants(s.client("lakeformation", region_name=D.REGION), db, table)

        def snaps():
            if not d["iceberg"]:
                return None
            rows = D.run_sql(s, p.workgroup, PF.SQL_SNAPSHOTS.format(db=db, t=table), timeout_s=40, max_rows=20)
            return [{k: (D.typed(v, "bigint") if k in ("added_records", "deleted_records", "total_records", "data_files", "files_size") else v)
                     for k, v in r.items()} for r in rows]

        def writers():
            cfgs = WS.configs(aws.read())
            full = f"{db}.{table}"
            return [{"id": f"slv.{c['job_name']}", "name": c["job_name"], "layer": "slv"} for c in cfgs.get("slv", [])
                    if str(c.get("target_table") or "") == full]

        out = {}
        for k, fn in (("grants", grants), ("snapshots", snaps), ("writers", writers)):
            try:
                out[k] = svc.cache.get((f"table-{k}", db, table), 300, fn)
            except Exception as e:  # noqa: BLE001  (một phần hỏng thì vẫn hiện phần còn lại)
                print(f"[table] {k} {db}.{table}: {type(e).__name__}: {str(e)[:200]}", flush=True)
                out[k] = None
                out[f"{k}_error"] = str(e)[:300]
        return {**d, **out}

    @app.post("/api/data/query/classify")
    def data_query_classify(user: Platform, body: SqlIn):
        """Giao diện hỏi trước khi chạy ở chế độ ghi: loại câu, bảng đích, bị chặn hay phải gõ lại tên bảng."""
        return SG.classify(body.sql)

    @app.post("/api/data/query")
    def data_query(user: User, request: Request, body: SqlIn):
        if body.mode == "write":
            LG.operator(request, user)          # data-platform + vừa xác thực lại (403 "stepup" nếu quá FINGRAPH_STEPUP_MINUTES)
            try:
                c = SG.check(body.sql, body.confirm)
            except ValueError as e:
                raise HTTPException(400, str(e))
            if c["kind"] == "read":             # câu đọc thì chạy như chế độ đọc (có LIMIT)
                body = SqlIn(sql=body.sql)
            else:
                safe = body.sql.strip().rstrip(";").strip()
                A.audit(user, "sql_write", sql=safe[:1000], kind=c["kind"], target=c["target"], app="web")
                getter = lambda: aws.sql_writer(user.name)          # noqa: E731
                qid = D.start_sql(getter(), f"{D.PREFIX}-data-engineer", safe)
                queries.add(qid, user.id, None, safe, session=getter)
                return {"qid": qid, "sql": safe, "kind": c["kind"], "target": c["target"]}
        try:                                    # kiểm câu lệnh trước khi chạm AWS
            # LIMIT tự thêm = trần CSV: màn hình vẫn đọc từng trang 1.000 dòng, nhưng Tải CSV ra đủ kết quả
            # (trước: LIMIT 1000 nên CSV gần như luôn chỉ có 1.000 dòng). Athena tính tiền theo dữ liệu quét, không theo số dòng.
            safe = D.statement(body.sql, PF.CSV_MAX)
        except ValueError as e:
            raise HTTPException(400, str(e))
        p, s = _data(user)
        A.audit(user, "sql", sql=safe[:500], role=p.key, app="web")
        qid = D.start_sql(s, p.workgroup, safe)
        queries.add(qid, user.id, p, safe)
        return {"qid": qid, "sql": safe}

    @app.get("/api/data/query/{qid}")
    def data_query_status(user: User, qid: Qid, token: Annotated[Optional[str], Query(max_length=4096)] = None):
        q, s = _mine(user, qid)
        st = D.sql_status(s, qid)
        out = {**st, "qid": qid, "sql": q["sql"], "seconds": round(time.time() - q["t0"], 1)}
        if st["state"] == "SUCCEEDED":
            out.update(D.sql_page(s, qid, token, header=st["statement_type"] == "DML"))
        return out

    @app.post("/api/data/query/{qid}/cancel")
    def data_query_cancel(user: User, qid: Qid):
        _, s = _mine(user, qid)
        s.client("athena", region_name=D.REGION).stop_query_execution(QueryExecutionId=qid)
        return {"ok": True}

    @app.get("/api/data/query/{qid}/csv")
    def data_query_csv(user: User, qid: Qid):
        """Tải hết kết quả (tối đa PF.CSV_MAX dòng) theo từng trang 1.000 dòng của Athena."""
        q, s = _mine(user, qid)
        st = D.sql_status(s, qid)
        if st["state"] != "SUCCEEDED":
            raise HTTPException(409, "Truy vấn chưa xong.")
        A.audit(user, "sql_csv", qid=qid, app="web")
        return StreamingResponse(PF.csv_stream(s, qid, header=st["statement_type"] == "DML"), media_type="text/csv",
                                 headers={"Content-Disposition": 'attachment; filename="ket_qua.csv"'})

    # ------------------------------------------------------------ Giám sát nền tảng (nhóm data-platform)
    # Nhật ký chạy / Glue / cảnh báo watchdog đọc bằng phiên đọc của workspace (cập nhật tức thì, cache 60 giây);
    # chi phí, bảng, Spark đọc ops.* trong lake bằng persona ops (Athena, mỗi ngày một lần, cache 15 phút).
    aws = WS.Aws(sessions)

    def _ops():
        p = D.ops_persona()
        return p, sessions.get(p)

    def _sql(sql: str):
        p, s = _ops()
        return svc.cache.get(("ops-sql", sql), 900, lambda: D.run_sql(s, p.workgroup, sql, max_rows=5000))

    def _safe(name: str, fn, default=None):
        """Một nguồn hỏng (vd. Athena chưa có bảng, thiếu quyền) chỉ làm trống khối của nó, không hỏng cả trang."""
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            print(f"[monitor] {name}: {type(e).__name__}: {str(e)[:200]}", flush=True)
            return default

    def _parallel(*fns):
        """Chạy song song các nguồn của một trang (mỗi nguồn tự nhớ cache). Nguồn lỗi: lần gọi tuần tự sau báo lỗi như cũ."""
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(min(8, len(fns))) as ex:
            list(ex.map(lambda f: _safe("song-song", f), fns))

    mon_seen = {"t": 0.0}      # lần cuối có người mở Giám sát: bộ làm mới nền nghỉ khi không ai xem

    def _view(key: tuple, ttl: float, stale: float, build):
        """Cả một tab Giám sát trong cache: hết hạn (chưa quá `stale`) thì trả bản cũ ngay, làm mới ở nền.
        Người mở trang không chờ Athena / DynamoDB; `as_of` cho biết số liệu lúc nào."""
        import datetime as _dt
        mon_seen["t"] = time.monotonic()
        return svc.cache.get(key, ttl, lambda: {**build(), "as_of": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")},
                             stale=stale)

    def _expire(prefix: str):
        """Đánh dấu hết hạn (không xoá): lần mở sau vẫn có bản cũ ngay, bản mới làm ở nền."""
        old = time.monotonic() - 1
        for k in [k for k in list(svc.cache.items) if isinstance(k, tuple) and k and str(k[0]) == prefix]:
            hit = svc.cache.items.get(k)
            if hit:
                svc.cache.items[k] = (old, hit[1])

    def _alarms():
        p, s = _ops()
        return svc.cache.get(("alarms",), 60, lambda: [{**a, "since": str(a["since"])} for a in O.alarms(s, D.PREFIX)])

    def _machines():
        p, s = _ops()
        return svc.cache.get(("machines",), 60, lambda: [{**m, "since": str(m["since"])} for m in O.machines(s, D.PREFIX)])

    def _hist(days: int):
        full = lambda: svc.cache.get(("mon-hist", 30), 60, lambda: MN.history(aws.read(), 30))  # noqa: E731
        if days >= 30:
            return full()

        def cut():
            import datetime as _dt
            h = full()
            since = h["now"] - _dt.timedelta(days=days)
            return {**h, "days": days, "runs": {j: [r for r in rs if (MN._ts(r.get("started_at")) or h["now"]) >= since]
                                                 for j, rs in h["runs"].items()}}
        return svc.cache.get(("mon-hist", days), 60, cut)

    def _health(days: int):
        def build():
            h = _hist(days)
            return MN.job_health(h["cfgs"], h["runs"], h["now"])
        return svc.cache.get(("mon-health", days), 60, build)

    def _alerts():
        return _safe("alerts", lambda: svc.cache.get(("mon-alerts",), 60, lambda: MN.open_alerts(aws.read())))

    def _drop_monitor():
        for k in [k for k in list(svc.cache.items) if isinstance(k, tuple) and k and str(k[0]).startswith("mon-")
                  and k[0] != "mon-view"]:
            svc.cache.items.pop(k, None)
        _expire("mon-view")

    @app.get("/api/monitor/overview")
    def monitor_overview(user: Platform):
        """Hệ thống có ổn không, cái gì cần xử lý ngay."""
        return _view(("mon-view", "overview"), 60, 1800, _overview)

    def _overview():
        _parallel(lambda: _health(14), _alerts, lambda: _sql(O.SQL_COST_MONTH), _machines, _alarms, svc.health)
        h, health = _hist(14), _health(14)
        now, rows = h["now"], MN.flat_runs(h["runs"], h["cfgs"], 100_000)
        alerts = _alerts()
        cost = _safe("cost", lambda: PF.cost_view(_sql(O.SQL_COST_MONTH), []))
        return MN.jsonable({
            "kpi": MN.kpis(rows, health, now), "incidents": MN.incidents(alerts or [], health, now), "alerts_ok": alerts is not None,
            "layers": MN.layer_strip(health), "daily": MN.daily(rows, 14, now),
            "freshness": MN.freshness(health, h["cfgs"])["summary"],
            "cost": cost and {k: cost[k] for k in ("month", "spent", "forecast", "budget")},
            "machines": _safe("machines", _machines),
            "alarms": _safe("alarms", _alarms),
            "reco_api": _safe("reco_api", lambda: (lambda x: None if x is None else bool(x.get("ok", True)))(svc.health())),
            "now": now.isoformat(timespec="seconds")})

    @app.get("/api/monitor/runs")
    def monitor_runs(user: Platform, days: Annotated[int, Query(ge=1, le=30)] = 7):
        """Job nào lỗi, vì sao, chạy lại thế nào."""
        return _view(("mon-view", "runs", days), 60, 1800, lambda: _runs_view(days))

    def _runs_view(days: int):
        h, health = _hist(days), _health(days)
        rows = MN.flat_runs(h["runs"], h["cfgs"], 100_000)
        return MN.jsonable({"days": days, "health": health, "runs": rows[:400], "total_runs": len(rows),
                            "errors": MN.error_groups(rows), "summary": MN.kpis(rows, health, h["now"])})

    @app.get("/api/monitor/freshness")
    def monitor_freshness(user: Platform):
        """Bảng nào quá ngưỡng tươi, kẹt backlog, tăng trưởng bất thường."""
        return _view(("mon-view", "freshness"), 300, 3600, _freshness)

    def _freshness():
        _parallel(lambda: _health(30), _alerts, lambda: _sql(O.SQL_TABLES))
        h, health = _hist(30), _health(30)
        alerts = _alerts()
        backlog = [i for i in MN.incidents(alerts or [], health, h["now"]) if i["kind"] in ("backlog", "nodata")]
        return MN.jsonable({**MN.freshness(health, h["cfgs"]), "backlog": backlog, "alerts_ok": alerts is not None,
                            "tables": _safe("tables", lambda: MN.table_rows(_sql(O.SQL_TABLES), h.get("glue_jobs")))})

    @app.get("/api/monitor/streaming")
    def monitor_streaming(user: Platform):
        return _view(("mon-view", "streaming"), 30, 900, _streaming)

    def _streaming():
        import datetime as _dt
        now = _dt.datetime.now(_dt.timezone.utc)
        stage = lambda: svc.cache.get(("stage-runs",), 60, lambda: PF.stage_runs(aws.read(), now))  # noqa: E731
        _parallel(lambda: svc.cache.get(("stream-batches",), 60, lambda: PF.stream_batches(aws.read(), now)),
                  lambda: _health(7), _alerts, stage, _machines)
        batches = svc.cache.get(("stream-batches",), 60, lambda: PF.stream_batches(aws.read(), now))
        out = PF.streaming_view({"rows": []}, _safe("machines", _machines), now, batches)
        health = _health(7)
        out["jobs"] = [r for r in health if r["kind"] == "kafka" or r["id"] == "slv.cards_authorization"]
        # 12-27: bảng "Job của luồng" mở ra từng lần chạy (kèm link Glue / Step Functions); trước truyền rỗng nên luôn "không có lần chạy"
        ids = {r["id"] for r in out["jobs"]}
        h = _hist(7)
        out["runs"] = [r for r in MN.flat_runs(h["runs"], h["cfgs"], 100_000) if r["job_id"] in ids][:80]
        out["incidents"] = [i for i in MN.incidents(_alerts() or [], health, now) if i["job_id"] in {r["id"] for r in out["jobs"]}]
        out["stage"] = _safe("stage", lambda: PF.stage_view(stage(), now)) or []
        return MN.jsonable(out)

    stream_usage: dict = {}     # lần đo CPU gần nhất của máy Kafka (một tiến trình uvicorn: giữ trong bộ nhớ là đủ)
    USAGE_MAX_AGE_S, USAGE_PENDING_S = 3600, 180

    def _usage_store(output: str):
        import datetime as _dt
        u = MN.parse_usage(output)
        u["at"] = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
        stream_usage["last"] = u

    def _usage_refresh():
        """12-27: tự đo CPU máy Kafka khi chưa có lần đo / quá 1 giờ (trước chỉ đo khi bấm nút, cần xác thực lại, mất khi deploy).
        Lệnh cố định chỉ đọc (USAGE_SCRIPT) gửi bằng phiên tình trạng streaming (status_policy); lần mở sau đọc kết quả."""
        k = _safe("kafka", _kafka)
        if not k or k.get("state") != "running":
            return
        pend = stream_usage.get("pending")
        if pend:
            r = _safe("usage-result", lambda: WS.command_result(aws.status(), k["id"], pend["id"]))
            if r and r["done"]:
                stream_usage.pop("pending", None)
                if r["status"] == "Success":
                    _usage_store(r["output"])
            elif time.monotonic() - pend["t"] > USAGE_PENDING_S:
                stream_usage.pop("pending", None)
            return
        last = stream_usage.get("last")
        if last and time.time() - stream_usage.get("last_t", 0) < USAGE_MAX_AGE_S:
            return
        c = _safe("usage-send", lambda: WS.usage_command(aws.status(), k["id"], MN.USAGE_SCRIPT, "tu dong"))
        if c:
            stream_usage["pending"] = {"id": c["command_id"], "t": time.monotonic()}
            stream_usage["last_t"] = time.time()

    @app.get("/api/monitor/cost")
    def monitor_cost(user: Platform, days: Days = 30):
        """Tiền đi đâu, cái gì nên tắt; theo nhóm nguồn; tiền từng job streaming (tính lại mỗi lần mở, theo lần đo CPU mới nhất)."""
        _usage_refresh()
        res = dict(_view(("mv-cost", days), 900, 86400, lambda: _cost(days)))
        si = res.pop("_stream_in", None) or {}
        res["streams"] = {**MN.stream_tiles(stream_usage.get("last"), si.get("usd_day"), si.get("job_cost") or [], days, si.get("batch")),
                          "measuring": bool(stream_usage.get("pending"))}
        return res

    def _cost(days: int):
        # CUR cập nhật vài lần mỗi ngày: bản cũ tới 1 ngày vẫn đúng; 6 truy vấn Athena chạy cùng lúc thay vì nối đuôi
        _parallel(*[lambda q=q: _sql(q) for q in (O.sql_cost(days), O.sql_job_cost(days), O.SQL_COST_MONTH, O.SQL_COST_RESOURCE,
                                                  MN.sql_failed_cost(days), MN.sql_job_cost_daily(days))],
                  _machines, lambda: svc.cache.get(("ws-cfgs",), 300, lambda: WS.configs(aws.read())))
        daily = _sql(O.sql_cost(days))
        job_cost = _safe("job-cost", lambda: _sql(O.sql_job_cost(days)), [])
        out = MN.cost_insights(
            _sql(O.SQL_COST_MONTH), daily, _safe("cost-resource", lambda: _sql(O.SQL_COST_RESOURCE), []),
            job_cost, _safe("failed-cost", lambda: _sql(MN.sql_failed_cost(days)), []), _safe("machines", _machines))
        cfgs = _safe("configs", lambda: svc.cache.get(("ws-cfgs",), 300, lambda: WS.configs(aws.read())), {}) or {}
        out.update(MN.group_cost(job_cost, _safe("job-cost-daily", lambda: _sql(MN.sql_job_cost_daily(days)), []), cfgs))
        # ô streaming tính ở monitor_cost (lần đo CPU đổi mà không phải dựng lại cả tab); kafka-sink chạy theo lô nên ước tính
        # thêm theo thời gian chạy thật (lần đo 30 giây hay lỡ lô)
        hs = {h["id"]: h for h in (_safe("health", lambda: _health(7)) or [])}
        batch = {}
        for unit, jid in MN.STREAM_BATCH_JOBS.items():
            h = hs.get(jid)
            if h and h.get("runs") and h.get("p50_s"):
                batch[unit] = {"runs_day": h["runs"] / 7, "p50_s": h["p50_s"]}
        import datetime as _dt
        st = _safe("stage", lambda: svc.cache.get(("stage-runs",), 60, lambda: PF.stage_runs(aws.read(), _dt.datetime.now(_dt.timezone.utc)))) or {}
        for unit, jid in MN.STREAM_BATCH_STAGE.items():
            b = MN.batch_from_runs(st.get(jid) or [])
            if b:
                batch[unit] = b
        out["_stream_in"] = {"usd_day": MN.kafka_usd_day(daily), "job_cost": [r for r in job_cost if r.get("layer") == "source"], "batch": batch}
        return MN.jsonable(out)

    @app.post("/api/monitor/cost/stream-usage")
    def monitor_stream_usage(user: Platform):
        """Đo lại ngay CPU từng job streaming trên máy Kafka (30 giây, lệnh cố định chỉ đọc cgroup, phiên tình trạng streaming)."""
        k = _kafka()
        if not k or k["state"] != "running":
            raise WS.Refused("Máy Kafka đang tắt: không đo được.")
        A.audit(user, "cost_stream_usage", instance=k["id"], app="web")
        return WS.usage_command(aws.status(), k["id"], MN.USAGE_SCRIPT, user.name)

    @app.get("/api/monitor/cost/stream-usage/{command_id}")
    def monitor_stream_usage_result(user: Platform, command_id: Annotated[str, Path(pattern=WS.COMMAND_ID.pattern)]):
        k = _kafka()
        if not k:
            raise HTTPException(404, "Không thấy máy Kafka.")
        r = WS.command_result(aws.read(), k["id"], command_id)
        if r["done"] and r["status"] == "Success":
            _usage_store(r["output"])
            stream_usage["last_t"] = time.time()
        return {"status": r["status"], "done": r["done"], "output": "", "error": r["error"][-500:] if r["status"] != "Success" else ""}

    @app.get("/api/monitor/spark")
    def monitor_spark(user: Platform):
        """Job nào chậm dần, cấp máy thừa hay thiếu."""
        return _view(("mv-spark",), 900, 86400, _spark)

    def _spark():
        _parallel(*[lambda q=q: _sql(q) for q in (O.sql_spark(14), MN.sql_spark_daily(30), O.sql_job_cost(30))])
        return MN.jsonable(MN.spark_view(_sql(O.sql_spark(14)), _safe("spark-daily", lambda: _sql(MN.sql_spark_daily(30)), []),
                                         _safe("job-cost", lambda: _sql(O.sql_job_cost(30)), [])))

    @app.get("/api/monitor/audit")
    def monitor_audit(user: Platform, days: Annotated[int, Query(ge=1, le=30)] = 7):
        """Nhật ký truy cập: ai đăng nhập, chạy SQL, xuất danh sách, duyệt mô hình (dòng [audit], log giữ 90 ngày)."""
        import time as _t
        p, s = _ops()
        since = int((_t.time() - days * 86400) * 1000)
        return PF.audit_view(svc.cache.get(("audit", days), 60, lambda: PF.audit_events(s, since)))

    # ------------------------------------------------------------ Workspace (kiểu Databricks): job, entry, streaming, truy cập AWS
    def _drop(*keys):
        for k in keys:
            svc.cache.items.pop(k, None)
        _drop_monitor()   # thao tác ghi đổi trạng thái job: trang Giám sát đọc lại ngay

    def _kafka():
        return svc.cache.get(("ws-kafka",), 30, lambda: WS.kafka_instance(aws.read()))

    @app.get("/api/ws/jobs")
    def ws_jobs(user: Platform):
        return svc.cache.get(("ws-jobs",), 30, lambda: WS.job_catalog(aws.read()))

    def _lake_bucket(s) -> str:
        return os.environ.get("FINGRAPH_LAKEHOUSE_BUCKET") or svc.cache.get(
            ("lake-bucket",), 86400, lambda: f"fingraph-lakehouse-{D.ENV}-{s.client('sts').get_caller_identity()['Account']}")

    @app.get("/api/ws/jobs/{job_id}")
    def ws_job(user: Platform, job_id: JobId):
        def load():
            s = aws.read()
            return WS.job_detail(s, job_id, _lake_bucket(s))
        return svc.cache.get(("ws-job", job_id), 10, load)

    @app.get("/api/ws/jobs/{job_id}/runs/{run_id}/flow")
    def ws_run_flow(user: Platform, job_id: JobId, run_id: RunId):
        """Luồng Step Functions của một lần chạy (các bước, lỗi, link Console) + lần chạy cha / con (sourcing -> silver)."""
        s = aws.read()
        layer, _ = WS.check_job(job_id)
        if layer == "xfm":
            return {"execution": None, "children": [], "parent": None, "note": "Transform chạy thẳng Glue, không qua Step Functions."}
        d = svc.cache.get(("ws-job", job_id), 10, lambda: WS.job_detail(s, job_id, _lake_bucket(s)))
        run = next((r for r in d["runs"] if r["run_id"] == run_id), None)
        if run is None:
            raise HTTPException(404, "Không có lần chạy này.")
        arn = run.get("execution_arn")
        live = run.get("status") in ("RUNNING", "STARTED")
        ex = svc.cache.get(("ws-flow-run", arn), 5 if live else 300, lambda: WS.execution_flow(s, arn)) if arn else None
        children: list = []
        if layer == "src":
            ents = svc.cache.get(("ws-entries",), 60, lambda: WS.entries_view(WS.configs(s)))
            down = next((e.get("downstream") or [] for e in ents["entries"] if e["id"] == job_id), [])
            children = svc.cache.get(("ws-children", job_id, run_id), 10 if live or not ex or ex["status"] == "RUNNING" else 120,
                                     lambda: WS.chained_runs(s, job_id, run_id, down))
        b = d.get("paths") or {}
        man = run.get("manifest")
        bucket = (b.get("landing") or "").split("/landing/")[0] or None
        return {"execution": ex, "children": children, "parent": run.get("parent"),
                "paths": {**b, "manifest": f"{bucket}/{man}" if bucket and man else None},
                "note": None if arn else "Lần chạy này không đi qua Step Functions (chạy thẳng Glue hoặc bản ghi cũ)."}

    @app.get("/api/ws/jobs/{job_id}/flow")
    def ws_job_flow(user: Platform, job_id: JobId):
        """Các chặng dữ liệu đi qua job theo entry đang chạy (apps/web/lineage.py job_flow)."""
        def build():
            layer, name = WS.check_job(job_id)
            conf = WS._config(WS.config_item(aws.read(), job_id)[3]) if layer != "xfm" else {}
            entries = svc.cache.get(("ws-entries",), 60, lambda: WS.entries_view(WS.configs(aws.read())))["entries"]
            return LN.job_flow(layer, name, conf, entries)
        return svc.cache.get(("ws-flow", job_id), 30, build)

    backfills = BK.Runs()

    @app.post("/api/ws/jobs/{job_id}/backfill/plan")
    def ws_backfill_plan(user: Platform, job_id: JobId, body: BackfillIn):
        """Chỉ đọc: manifest nào trong khoảng ngày chưa vào silver (scripts/backfill.py plan)."""
        entry = BK.entry_name(job_id)
        BK.check_range(body.date_from, body.date_to)
        return {**BK.plan_view(BK.build(BK.reader(aws), entry, body.date_from, body.date_to)), "recent": backfills.recent(entry)[:5]}

    @app.post("/api/ws/jobs/{job_id}/backfill")
    def ws_backfill_run(user: Operator, job_id: JobId, body: BackfillIn):
        """Chạy backfill chế độ pending ở nền (mỗi manifest một lần Glue, tuần tự). Cần step-up."""
        entry = BK.entry_name(job_id)
        BK.check_range(body.date_from, body.date_to)
        if not body.expect_runs:
            raise WS.Refused("Không có manifest nào cần chạy (lập kế hoạch trước).")
        A.audit(user, "ws_backfill", job=job_id, date_from=str(body.date_from), date_to=str(body.date_to), runs=body.expect_runs, app="web")
        _drop(("ws-job", job_id))
        return backfills.start(entry, body.date_from, body.date_to, user.name, lambda: BK.runner(aws, user.name), body.expect_runs)

    @app.get("/api/ws/backfill/{bid}")
    def ws_backfill(user: Platform, bid: Annotated[str, Path(pattern=r"^[0-9a-f]{12}$")]):
        r = backfills.get(bid)
        if not r:
            raise HTTPException(404, "Không có đợt backfill này (app đã khởi động lại?).")
        return r

    @app.post("/api/ws/backfill/{bid}/cancel")
    def ws_backfill_cancel(user: Operator, bid: Annotated[str, Path(pattern=r"^[0-9a-f]{12}$")]):
        """Dừng sau manifest đang chạy (không cắt giữa chừng một lần Glue)."""
        A.audit(user, "ws_backfill_cancel", backfill=bid, app="web")
        return backfills.cancel(bid, user.name)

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
        _drop(("ws-jobs",), ("ws-job", job_id), ("ws-entries",), ("ws-flow", job_id))
        return out

    @app.post("/api/ws/jobs/{job_id}/resume")
    def ws_resume(user: Operator, job_id: JobId):
        A.audit(user, "ws_job_resume", job_id=job_id, app="web")
        out = WS.set_paused(aws.operator(user.name), job_id, False, user.name)
        _drop(("ws-jobs",), ("ws-job", job_id), ("ws-entries",), ("ws-flow", job_id))
        return out

    # ------------------------------------------------------------ sửa entry YAML: kiểm như CI, ghi hotfix, đồng bộ lại từ main
    @app.get("/api/ws/jobs/{job_id}/config")
    def ws_config(user: Platform, job_id: JobId):
        from urllib.parse import quote

        layer, name, _, item = WS.config_item(aws.read(), job_id)
        v = EN.view(layer, name, item)
        edit = f"https://github.com/{MN.GITHUB_REPO}/edit/main/{quote(v['path'])}" if v.get("path") else None
        return {**v, "layer": layer, "name": name, "github_edit": edit}

    @app.post("/api/ws/jobs/{job_id}/config/check")
    def ws_config_check(user: Platform, job_id: JobId, body: ConfigIn):
        layer, name, _, item = WS.config_item(aws.read(), job_id)
        out = EN.check(layer, name, body.yaml, item)
        out.pop("raw", None)
        return out

    @app.post("/api/ws/jobs/{job_id}/config")
    def ws_config_save(user: Operator, job_id: JobId, body: ConfigIn):
        layer, name, table, item = WS.config_item(aws.config(user.name), job_id)
        out = EN.save_hotfix(table, layer, name, body.yaml, item, user.name, body.expect_sha)
        if out.get("changed"):
            A.audit(user, "ws_config_hotfix", job_id=job_id, old_sha=out.get("old_sha"), new_sha=out["sha"], origin=out.get("origin"), app="web")
            _drop(("ws-jobs",), ("ws-job", job_id), ("ws-entries",), ("ws-flow", job_id))
        return out

    @app.post("/api/ws/jobs/{job_id}/config/resync")
    def ws_config_resync(user: Operator, job_id: JobId, body: ResyncIn):
        layer, name, table, item = WS.config_item(aws.config(user.name), job_id)
        out = EN.resync(table, layer, name, item, body.expect_sha)
        A.audit(user, "ws_config_resync", job_id=job_id, old_sha=out.get("old_sha"), new_sha=out["sha"], app="web")
        _drop(("ws-jobs",), ("ws-job", job_id), ("ws-entries",), ("ws-flow", job_id))
        return out

    # ------------------------------------------------------------ checkpoint (apps/web/checkpoints.py)
    def _ckpt(session, job_id: str):
        if not CK.CKPT_JOB.match(job_id):
            raise LookupError("Job này không có checkpoint (silver chạy theo manifest: dùng Backfill).")
        item = WS.config_item(session, job_id)[3] if job_id.startswith("src.") else None
        sp = CK.spec(job_id, item)
        log = session.resource("dynamodb", region_name=D.REGION).Table(PF.job_tables()["src"][1])
        return sp, log, item, WS._recent(log, sp["job_name"], 3)

    def _units(sp, fresh: bool):
        """Unit trên máy Kafka (None = máy tắt). Kiểm trước khi sửa: lấy mới, không dùng cache."""
        if sp["runner"] != "kafka-machine":
            return None
        k = _kafka()
        if not k or k["state"] != "running":
            return None
        if fresh:
            return WS.stream_state(aws.status(), k["id"])["units"]
        return svc.cache.get(("ws-stream-state", k["id"]), 20, lambda: {**WS.stream_state(aws.status(), k["id"]), "available": True},
                             stale=300)["units"]

    @app.get("/api/ws/jobs/{job_id}/checkpoint")
    def ws_ckpt(user: Platform, job_id: CkJob):
        sp, log, item, recent = _ckpt(aws.read(), job_id)
        v = CK.view(log, sp)
        v["blocked"] = CK.guard(sp, item, recent, _units(sp, fresh=False))
        v["paused"] = bool((item or {}).get("paused"))
        return v

    @app.post("/api/ws/jobs/{job_id}/checkpoint")
    def ws_ckpt_change(user: Operator, job_id: CkJob, body: CkIn):
        s = aws.checkpoint(user.name)
        sp, log, item, recent = _ckpt(s, job_id)
        why = CK.guard(sp, item, recent, _units(sp, fresh=True))
        if why:
            raise CK.Refused(why)
        cur = (CK.view(log, sp, limit=1)["latest"] or {}).get("watermarks") or {}
        try:
            if body.action == "reset":
                out = CK.reset(log, sp, body.expect_updated_at, user.name)
            elif body.action == "rewind":
                out = CK.write(log, sp, CK.history_marks(log, sp, body.history_key), body.expect_updated_at, user.name, "rewind")
            else:
                out = CK.write(log, sp, CK.normalize(sp, body.watermarks, cur, body.only_back), body.expect_updated_at, user.name, "set")
        except ValueError as e:
            raise HTTPException(400, str(e))
        A.audit(user, f"ws_ckpt_{body.action}", job_id=job_id, old=json.dumps(out.get("previous"))[:500],
                new=json.dumps(out.get("watermarks"))[:500], app="web")
        _drop(("ws-job", job_id))
        return out

    @app.post("/api/ws/jobs/{job_id}/checkpoint/at-time")
    def ws_ckpt_at(user: Platform, job_id: CkJob, body: CkAtIn):
        """Kafka: offset từng partition tại một thời điểm (rpk, chỉ đọc) -> mốc đề xuất, người dùng xác nhận bằng 'set'."""
        sp, log, _item, _r = _ckpt(aws.read(), job_id)
        if sp["type"] != "offset" or not sp.get("topic"):
            raise HTTPException(400, "Chỉ job đọc Kafka mới tra offset theo thời điểm; job khác nhập thẳng mốc thời gian.")
        try:
            ts = CK._parse_ts(body.at)
        except ValueError:
            raise HTTPException(400, "Thời điểm không hợp lệ (vd. 2026-12-26T10:00:00Z).")
        k = _kafka()
        if not k or k["state"] != "running":
            raise WS.Refused("Máy Kafka đang tắt: không tra được offset.")
        cur = (CK.view(log, sp, limit=1)["latest"] or {}).get("watermarks") or {}
        parts = sorted({int(p) for p in cur if p.isdigit()}) or [0, 1, 2]
        out = WS.run_script(aws.status(), k["id"], CK.offsets_script(sp["topic"], parts, int(ts.timestamp() * 1000)),
                            "fingraph app: offset theo thoi diem (chi doc)")
        found = CK.parse_offsets(out)
        return {"at": ts.isoformat(), "found": found, "watermarks": CK.marks_for_time(found, cur), "current": cur}

    # ------------------------------------------------------------ job streaming (apps/web/streamjobs.py)
    def _stm_log(session):
        return session.resource("dynamodb", region_name=D.REGION).Table(PF.job_tables()["src"][1])

    def _stm_state(fresh: bool = False):
        """Kết quả STATE_SCRIPT (None = máy Kafka tắt)."""
        k = _kafka()
        if not k or k["state"] != "running":
            return None, k
        if fresh:
            return {**WS.stream_state(aws.status(), k["id"]), "available": True}, k
        return svc.cache.get(("ws-stream-state", k["id"]), 20, lambda: {**WS.stream_state(aws.status(), k["id"]), "available": True},
                             stale=300), k

    def _stm_machine():
        k = _kafka()
        if not k or k["state"] != "running":
            raise WS.Refused("Máy Kafka đang tắt. Bật máy trước (scripts\\console.ps1 hoặc runbook khởi động).")
        return k

    @app.get("/api/ws/stream-jobs")
    def ws_stm_list(user: Platform):
        st, k = _stm_state()
        return {"machine_state": k and k["state"], "jobs": SJ.catalog(st if st is not None else ({} if k else None))}

    @app.get("/api/ws/stream-jobs/{job}")
    def ws_stm_job(user: Platform, job: StmJob):
        st, k = _stm_state()
        out = SJ.detail(job, _stm_log(aws.read()), st if st is not None else ({} if k else None))
        out["machine_state"] = k and k["state"]
        return out

    @app.post("/api/ws/stream-jobs/{job}/control")
    def ws_stm_control(user: Operator, job: StmJob, body: StmControlIn):
        script = SJ.control_script(job, body.action)
        k = _stm_machine()
        A.audit(user, f"ws_stm_{body.action}", job_id=job, instance=k["id"], app="web")
        out = WS.run_script(aws.operator(user.name), k["id"], script, f"fingraph app: {job} {body.action} ({user.name})", wait_s=40)
        _expire("ws-stream-state")
        return {"ok": True, "action": body.action, "output": out[-2000:]}

    @app.get("/api/ws/stream-jobs/{job}/config")
    def ws_stm_config(user: Platform, job: StmJob):
        v = SJ.config_view(job, _stm_log(aws.read()))
        if v is None:
            raise LookupError("Job này không có cấu hình YAML trên app.")
        return v

    @app.post("/api/ws/stream-jobs/{job}/config/check")
    def ws_stm_config_check(user: Platform, job: StmJob, body: StmConfigIn):
        try:
            r = SJ.config_check(job, body.yaml)
        except SC.ConfigError as e:
            return {"ok": False, "error": str(e)}
        return {"ok": True, "sha": r["sha"]}

    @app.post("/api/ws/stream-jobs/{job}/config")
    def ws_stm_config_save(user: Operator, job: StmJob, body: StmConfigIn):
        try:
            out = SJ.config_save(job, body.yaml, body.expect_sha, _stm_log(aws.checkpoint(user.name)), user.name)
        except SC.ConfigError as e:
            raise HTTPException(400, str(e))
        A.audit(user, "ws_stm_config", job_id=job, old=out.get("old_sha", "")[:12], new=out["sha"][:12], origin=out["origin"], app="web")
        return out

    @app.post("/api/ws/stream-jobs/{job}/config/resync")
    def ws_stm_config_resync(user: Operator, job: StmJob):
        out = SJ.config_resync(job, _stm_log(aws.checkpoint(user.name)))
        A.audit(user, "ws_stm_config_resync", job_id=job, app="web")
        return out

    @app.post("/api/ws/stream-jobs/{job}/seek")
    def ws_stm_seek(user: Operator, job: StmJob, body: StmSeekIn):
        """Kéo lại từ offset / thời điểm. Iceberg: ghi CKPT#SEEK rồi khởi động lại service. ClickHouse: seek consumer group."""
        j = SJ.check_job(job)
        ts_ms = None
        if body.at:
            try:
                ts_ms = int(CK._parse_ts(body.at).timestamp() * 1000)
            except ValueError:
                raise HTTPException(400, "Thời điểm không hợp lệ (vd. 2026-12-26T10:00:00Z).")
        if j["checkpoint"] == "seek":
            k = _stm_machine()
            try:
                req = SJ.request_seek(_stm_log(aws.checkpoint(user.name)), user.name, body.offsets, ts_ms)
            except ValueError as e:
                raise HTTPException(400, str(e))
            A.audit(user, "ws_stm_seek", job_id=job, seek=json.dumps(req)[:400], app="web")
            out = WS.run_script(aws.operator(user.name), k["id"], SJ.control_script(job, "restart"),
                                f"fingraph app: {job} seek + restart ({user.name})", wait_s=40)
        elif j["checkpoint"] == "group":
            if ts_ms is None or body.offsets:
                raise HTTPException(400, "ClickHouse ingest chỉ lùi theo thời điểm (rpk group seek --to).")
            if ts_ms > time.time() * 1000 + 60_000:
                raise HTTPException(400, "Thời điểm ở tương lai.")
            k = _stm_machine()
            req = {"timestamp_ms": ts_ms, "by": user.name}
            A.audit(user, "ws_stm_seek", job_id=job, seek=json.dumps(req), app="web")
            out = WS.run_script(aws.operator(user.name), k["id"], SJ.clickhouse_seek_script(ts_ms),
                                f"fingraph app: clickhouse seek ({user.name})", wait_s=60)
        else:
            raise HTTPException(400, "Job này lùi mốc ở panel Checkpoint (hoặc trang job sourcing).")
        _expire("ws-stream-state")
        return {"ok": True, "seek": req, "output": out[-3000:]}

    @app.get("/api/ws/entries")
    def ws_entries(user: Platform):
        return svc.cache.get(("ws-entries",), 60, lambda: WS.entries_view(WS.configs(aws.read())))

    @app.get("/api/ws/streaming")
    def ws_streaming(user: Platform):
        k = _kafka()
        return {"machine": k and {x: k[x] for x in ("id", "state", "type", "spot", "since")},
                "grafana": "/grafana/", "console": "/kafka-console/", "actions": list(WS.STREAM_ACTIONS)}

    @app.get("/api/ws/streaming/state")
    def ws_stream_state(user: Platform):
        """Job streaming nào đang bật, container, ClickHouse, consumer lag: lệnh SSM cố định chỉ đọc, nhớ 20 giây (bản cũ tới 5 phút)."""
        import datetime as _dt
        k = _kafka()
        if not k or k["state"] != "running":
            return {"available": False, "machine_state": k and k["state"]}
        build = lambda: {**WS.stream_state(aws.status(), k["id"]), "available": True,  # noqa: E731
                         "as_of": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")}
        return svc.cache.get(("ws-stream-state", k["id"]), 20, build, stale=300)

    @app.post("/api/ws/streaming/{action}", status_code=202)
    def ws_stream(user: Operator, action: Literal["status", "start", "stop"]):
        k = _kafka()
        if not k or k["state"] != "running":
            raise WS.Refused("Máy Kafka đang tắt. Bật máy trước (scripts\\console.ps1 hoặc runbook khởi động).")
        if action != "status":
            A.audit(user, f"ws_streaming_{action}", instance=k["id"], app="web")
            _expire("ws-stream-state")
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
                "policies": {"read": WS.read_policy(), "operator": WS.operator_policy(), "console": WS.console_policy(),
                             "status": WS.status_policy()}}

    @app.post("/api/ws/console")
    def ws_console(user: Operator, request: Request, body: Optional[ConsoleIn] = None):
        """Link đăng nhập AWS Console (1 giờ, chỉ xem). destination: trang Console cần mở (chỉ trong vùng của hệ thống)."""
        dest = (body.destination if body else "") or ""
        if dest and not MN.console_destination_ok(dest):
            raise HTTPException(422, "Trang Console không hợp lệ.")
        A.audit(user, "ws_aws_console", destination=dest[:200], app="web")
        issuer = f"https://{request.url.hostname}" if request.url.hostname else "FinGraph"
        return {"url": WS.console_url(aws.console_credentials(user.name), issuer, dest), "minutes": 60}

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
    upstream = PX.Upstream(lambda: (_kafka() or {}).get("ip"))
    PX.mount(app, LG.platform_user, upstream, A.audit)

    # SQL editor ClickHouse: qua API truy vấn của Grafana (datasource chỉ đọc), apps/web/clickhouse.py
    def _grafana() -> str:
        base = upstream.base("grafana")
        if not base:
            raise WS.Refused("Máy Kafka đang tắt: ClickHouse chưa truy vấn được.")
        return base

    @app.post("/api/ch/query")
    def ch_query(user: Platform, body: ChIn):
        try:
            out = CH.query(_grafana(), user.name, body.sql)
        except CH.Rejected as e:
            raise HTTPException(400, str(e))
        except WS.Refused:
            raise
        except Exception as e:  # noqa: BLE001  (Grafana / mạng)
            print(f"[clickhouse] {type(e).__name__}: {str(e)[:200]}", flush=True)
            raise HTTPException(502, "Chưa nối được tới ClickHouse qua Grafana. Thử lại sau ít phút.")
        A.audit(user, "ch_sql", sql=body.sql[:500], state=out["state"], rows=len(out.get("rows") or []), app="web")
        return out

    @app.get("/api/ch/schema")
    def ch_schema(user: Platform):
        try:
            return svc.cache.get(("ch-schema",), 300, lambda: CH.schema(_grafana(), user.name))
        except WS.Refused:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"[clickhouse] schema {type(e).__name__}: {str(e)[:200]}", flush=True)
            raise HTTPException(502, "Chưa đọc được danh mục ClickHouse.")

    # Trợ lý AI cho nhóm data-platform: tool vận hành CHỈ ĐỌC gọi đúng các loader trên (cùng cache, cùng quyền đọc của app).
    # Không có loader ghi nào ở đây: chạy / dừng / sửa checkpoint vẫn chỉ qua nút trên app (Operator, xác thực lại MFA).
    def _lake_sql(sql: str):
        p = PF.data_persona("platform")
        from agent.tools import AthenaBackend
        return {"rows": AthenaBackend(p.workgroup, session=sessions.get(p)).run_sql(D.statement(sql, OT.SQL_ROWS))}

    ai.ops = {"overview": lambda: monitor_overview(None), "jobs": lambda: ws_jobs(None), "job": lambda j: ws_job(None, j),
              "flow": lambda j: ws_job_flow(None, j), "logs": lambda j, r, s: ws_logs(None, j, r, s),
              "runs": lambda days: monitor_runs(None, days), "freshness": lambda: monitor_freshness(None),
              "checkpoint": lambda j: ws_ckpt(None, j), "lineage": lambda n: data_lineage(None, n, 3),
              "streaming": lambda: {"monitor": monitor_streaming(None), "jobs": ws_stm_list(None),
                                    "state": _safe("stream-state", lambda: ws_stream_state(None))},
              "lake_sql": _lake_sql, "clickhouse_sql": lambda sql, who: CH.query(_grafana(), who, sql)}

    # Link / ARN / lệnh CLI cho trợ lý: danh mục đọc thật từ AWS bằng phiên chỉ liệt kê (WS.inventory_policy), nhớ 10 phút
    def _aws_inventory():
        return svc.cache.get(("aws-inventory",), 600, lambda: AL.collect(aws.inventory(), D.PREFIX, D.REGION))

    def _job_aws(job_id: str):
        d = ws_job(None, job_id)
        last = (d.get("runs") or [{}])[0]
        return AL.job_resources(job_id, d, MN.links(job_id, {"config_path": d.get("config_path")}, last), D.PREFIX, D.REGION,
                                _aws_inventory()["account"], PF.job_tables(), WS.transform_job)

    ai.ops.update({"aws": _aws_inventory, "job_aws": _job_aws})

    def _explain(user: A.User, engine: str, sql: str):
        """Kiểm câu SQL cho trợ lý sử dụng mà không chạy nó: chỉ câu đọc, EXPLAIN không quét dữ liệu, không trả dòng dữ liệu."""
        if engine == "clickhouse":
            try:
                CH.check_sql(sql)
                out = CH.query(_grafana(), user.name, "EXPLAIN SYNTAX " + sql.strip().rstrip(";"))
            except (CH.Rejected, WS.Refused) as e:
                return {"ok": False, "engine": engine, "error": str(e)}
            except Exception as e:  # noqa: BLE001
                return {"ok": False, "engine": engine, "error": f"{type(e).__name__}: {str(e)[:300]}"}
            if out["state"] != "SUCCEEDED":
                return {"ok": False, "engine": engine, "error": str(out.get("error"))[:600]}
            return {"ok": True, "engine": engine, "normalized": "\n".join(str(r[0]) for r in (out.get("rows") or [])[:30])}
        try:
            safe = D.readonly_sql(sql, PF.CSV_MAX)
        except ValueError as e:
            return {"ok": False, "engine": "athena", "error": str(e)}
        p = PF.data_persona(user.mode)
        from agent.tools import AthenaBackend, ToolError
        try:
            plan = AthenaBackend(p.workgroup, session=sessions.get(p), timeout_s=30).run_sql("EXPLAIN " + safe)
        except ToolError as e:
            return {"ok": False, "engine": "athena", "error": str(e)}
        lines = [str(next(iter(r.values()), "")) for r in plan][:12]
        return {"ok": True, "engine": "athena", "sql": safe, "plan_head": lines, "role": p.label}

    ai.help = {"catalog": lambda user: data_catalog(user)["databases"], "explain": _explain}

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

    def _keep_monitor_warm():
        """Nạp sẵn các tab Giám sát lúc khởi động, rồi 2 phút một lần làm mới khi có người xem trong 2 giờ qua.
        Hết người xem thì nghỉ (không tốn Athena); lần mở sau vẫn có bản cũ ngay nhờ `stale`."""
        first = True
        while True:
            if first or time.monotonic() - mon_seen["t"] < 7200:
                seen = mon_seen["t"]
                for f in (monitor_overview, monitor_streaming, monitor_runs, monitor_freshness, monitor_cost, monitor_spark):
                    kw = {"days": 7} if f is monitor_runs else {"days": 30} if f is monitor_cost else {}
                    _safe(f"warm {f.__name__}", lambda: f(None, **kw))
                mon_seen["t"] = seen          # nạp sẵn không tính là có người xem
                first = False
            time.sleep(120)

    if D.locked():
        svc.after_warm = _keep_monitor_warm      # chạy sau phần nạp sẵn nghiệp vụ, cùng luồng nền (test thay warm thì không chạy)
        threading.Thread(target=svc.warm, daemon=True).start()
    return app


def __getattr__(name: str):
    """`uvicorn apps.web.main:app`: chỉ dựng app khi được gọi tên, để test import không chạm AWS."""
    if name == "app":
        globals()["app"] = create_app()
        return globals()["app"]
    raise AttributeError(name)
