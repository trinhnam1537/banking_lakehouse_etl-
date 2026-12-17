"""App nhân viên FinGraph: FastAPI phục vụ API và giao diện React đã build (uvicorn apps.web.main:app). Xem apps/web/README.md."""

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
from apps.web import login as LG
from apps.web import mlops as M
from apps.web.assistant import Assistant
from apps.web.service import Service

DIST = FsPath(os.environ.get("FINGRAPH_WEB_DIST") or FsPath(__file__).parent / "ui" / "dist")
CSP = ("default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; "
       "frame-ancestors 'none'; form-action 'self'")
Cid = Annotated[str, Path(pattern=r"^\d{1,9}$")]
User = Annotated[A.User, Depends(LG.current_user)]
Approver = Annotated[A.User, Depends(LG.approver)]
N = Annotated[int, Query(ge=10, le=5000)]
Cost = Annotated[float, Query(ge=0, le=10000)]
CONTACT_COST = 60.0                     # giả định, khớp recsys.v2.config.COREBANK.contact_cost (có test)


class FeedbackIn(BaseModel):
    product: str = Field(max_length=40)
    event: Literal["impression", "click", "accept", "dismiss"]
    event_id: str = Field(pattern=r"^[0-9a-f]{32}$")


class QuestionIn(BaseModel):
    question: str = Field(min_length=3, max_length=1000)


def create_app(svc: Service | None = None, mlops: M.MLOps | None = None) -> FastAPI:
    app = FastAPI(title="FinGraph", docs_url=None, redoc_url=None, openapi_url=None)
    svc = svc or Service()
    ml, ai = mlops or M.MLOps(svc), Assistant(svc)
    app.state.svc, app.state.ai = svc, ai

    @app.middleware("http")
    async def guard(request: Request, call_next):
        # Chống giả mạo yêu cầu từ trang khác: form / fetch khác nguồn không gắn được header này nếu không qua preflight (app không cho)
        if request.method not in ("GET", "HEAD") and request.headers.get("x-fingraph") != "1":
            return JSONResponse({"detail": "Yêu cầu không hợp lệ."}, 403)
        resp = await call_next(request)
        resp.headers["Content-Security-Policy"] = CSP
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
    for exc, status, text in ((D.QueryError, 502, None), (LookupError, 404, None), (M.Refused, 409, None), (M.NotConfigured, 503, None),
                              (ConnectionError, 503, None), (Exception, 500, "Chưa lấy được dữ liệu. Hãy thử lại sau ít phút.")):
        app.add_exception_handler(exc, fail(status, text))
    app.add_exception_handler(KeyError, fail(500, "Chưa lấy được dữ liệu. Hãy thử lại sau ít phút."))

    # ------------------------------------------------------------ chung
    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    @app.get("/api/me")
    def me(user: User):
        return {"id": user.id, "name": user.name, "data_platform": user.data_platform, "can_approve": LG.may_approve(user),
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

    # ------------------------------------------------------------ trợ lý
    @app.post("/api/assistant")
    async def assistant(user: User, body: QuestionIn):
        if A.required() and ai.quota.left(user.id) == 0:
            raise HTTPException(429, f"Bạn đã dùng hết {ai.quota.limit} câu hỏi hôm nay. Hạn mức mở lại vào ngày mai.")
        if not ai.slots.acquire(blocking=False):
            raise HTTPException(429, "Trợ lý đang trả lời nhiều người. Hãy thử lại sau một phút.")
        ai.quota.take(user.id)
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
