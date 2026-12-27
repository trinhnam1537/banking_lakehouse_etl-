"""Đăng nhập Cognito (OIDC, authorization code + PKCE) cho app mới; dùng chung cấu hình secrets.toml và luật phân quyền với portal."""

from __future__ import annotations

import hashlib
import os
import tomllib
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse
from starlette.middleware.sessions import SessionMiddleware

from apps.portal import auth as A
from apps.portal import data as D

AUTH_FILE = Path(os.environ.get("FINGRAPH_AUTH_FILE") or Path(__file__).resolve().parents[2] / ".streamlit" / "secrets.toml")
CLAIMS = ("sub", "email", "cognito:username", "cognito:groups", "custom:client_id", "auth_time", "iat")
router = APIRouter()


def settings(path: Path = AUTH_FILE) -> Optional[Dict[str, Any]]:
    """Khối [auth] của secrets.toml; None khi chưa cấu hình (app khi đó không phục vụ dữ liệu)."""
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))["auth"]
    except (OSError, KeyError, tomllib.TOMLDecodeError):
        return None


def issuer(cfg) -> str:
    """Issuer Cognito mà metadata phải khai. authlib >= 1.10 so issuer với tham số này; không có thì nó đòi URL metadata
    dựng từ issuer, mà URL của ta là bản sao trên CloudFront (/.well-known/portal-oidc.json) nên đăng nhập hỏng."""
    if cfg.get("issuer"):
        return str(cfg["issuer"])
    pool = os.environ.get("FINGRAPH_USER_POOL_ID", "")
    return f"https://cognito-idp.{pool.split('_')[0]}.amazonaws.com/{pool}" if "_" in pool else ""


def setup(app) -> None:
    app.state.oauth = None
    app.state.directory = A.directory() if A.required() else None
    cfg = settings() if A.required() else None
    if cfg:
        from authlib.integrations.starlette_client import OAuth

        oauth = OAuth()
        extra = {"issuer": iss} if (iss := issuer(cfg)) else {}
        oauth.register("cognito", client_id=cfg["client_id"], client_secret=cfg["client_secret"],
                       server_metadata_url=cfg["server_metadata_url"], **extra,
                       client_kwargs={**dict(cfg.get("client_kwargs") or {}), "code_challenge_method": "S256"})
        app.state.oauth, app.state.redirect_uri = oauth.cognito, cfg["redirect_uri"]
    # Khoá ký tách khỏi cookie của Streamlit. Không có cấu hình thì khoá ngẫu nhiên: không phiên nào hợp lệ qua lần khởi động sau
    key = hashlib.sha256(("fingraph-web:" + cfg["cookie_secret"]).encode()).hexdigest() if cfg else os.urandom(32).hex()
    app.add_middleware(SessionMiddleware, secret_key=key, session_cookie="__Host-fingraph" if cfg else "fingraph-local",
                       max_age=A.MAX_SESSION_S, same_site="lax", https_only=bool(cfg))


def current_user(request: Request) -> A.User:
    """Mọi API dữ liệu đi qua đây. 401 kèm lý do để giao diện hiện đúng câu."""
    if not A.required():
        return A.local_user()
    if request.app.state.oauth is None:
        raise HTTPException(503, "Cổng chưa được cấu hình đăng nhập. Hãy báo quản trị hệ thống.")
    claims = request.session.get("claims")
    if not claims:
        raise HTTPException(401, "login")
    d = request.app.state.directory
    if d is not None:            # nhóm, mã khách, trạng thái khoá lấy từ Cognito (hỏi lại mỗi 5 phút), không tin mãi token lúc đăng nhập
        st = d.status(str(claims.get("cognito:username") or claims["sub"]))
        if st is not None:
            if not st["enabled"]:
                request.session.clear()
                raise HTTPException(401, "disabled")
            claims = {**claims, "cognito:groups": st["groups"], "custom:client_id": st["client_id"]}
    user, why = A.evaluate(claims)
    if user is None:
        raise HTTPException(401, why)
    return user


def staff_user(user: A.User = Depends(current_user)) -> A.User:
    """Trang nghiệp vụ và trang Dữ liệu: nhân viên và nhóm nền tảng. Tài khoản khách không gọi được."""
    if not user.staff_like:
        raise HTTPException(403, "Tài khoản của bạn không dùng được chức năng này.")
    return user


def platform_user(user: A.User = Depends(current_user)) -> A.User:
    if user.mode != "platform":
        raise HTTPException(403, "Chỉ nhóm data-platform xem được giám sát nền tảng.")
    return user


def customer_user(user: A.User = Depends(current_user)) -> A.User:
    if user.mode != "customer" or not user.client_id:
        raise HTTPException(403, "Chỉ tài khoản khách hàng dùng được trang này.")
    return user


def may_approve(user: A.User) -> bool:
    """Đổi mô hình phải biết đích danh ai bấm: cổng nội bộ qua SSM (không đăng nhập) chỉ xem, không duyệt."""
    return user.data_platform and (A.required() or not D.locked())


def approver(user: A.User = Depends(current_user)) -> A.User:
    if not may_approve(user):
        raise HTTPException(403, "Chỉ nhóm data-platform đã đăng nhập mới được duyệt hoặc đổi mô hình.")
    return user


# 12-27: 60 phút (trước là 15): một lần xác thực lại đủ cho một buổi xử lý sự cố / demo
STEPUP_S = int(os.environ.get("FINGRAPH_STEPUP_MINUTES", "60")) * 60


def safe_next(v: Optional[str]) -> str:
    """Chỉ đường dẫn trong app (chặn chuyển hướng ra trang khác: //evil, /\\evil, https://...)."""
    v = v or "/"
    return v if v.startswith("/") and not v.startswith(("//", "/\\")) and len(v) <= 300 else "/"


def signed_in_at(request: Request) -> Optional[float]:
    try:
        return float((request.session.get("claims") or {}).get("auth_time") or 0) or None
    except (TypeError, ValueError):
        return None


def stepup_left(request: Request, now: Optional[float] = None) -> int:
    """Số giây còn được thao tác AWS trước khi phải đăng nhập lại. Máy cá nhân (không bật đăng nhập): luôn được."""
    if not A.required():
        return STEPUP_S
    import time

    t = signed_in_at(request)
    return max(0, int(t + STEPUP_S - (now or time.time()))) if t else 0


def operator(request: Request, user: A.User = Depends(current_user)) -> A.User:
    """Việc có ghi trên AWS (chạy / dừng job, tạm dừng lịch, bật tắt streaming, mở AWS Console):
    nhóm data-platform, đã đăng nhập Cognito (mật khẩu + TOTP) trong STEPUP_S giây. Quá hạn -> 403 "stepup", giao diện mời đăng nhập lại."""
    if user.mode != "platform":
        raise HTTPException(403, "Chỉ nhóm data-platform được thao tác trên hệ thống.")
    if A.required() is False and D.locked():
        raise HTTPException(403, "Cổng nội bộ không đăng nhập: chỉ xem. Hãy vào bằng link có đăng nhập.")
    if stepup_left(request) <= 0:
        raise HTTPException(403, "stepup")
    return user


@router.get("/auth/login")
async def login(request: Request, fresh: int = 0, next: str = "/"):
    """fresh=1: bắt nhập lại mật khẩu + mã TOTP dù Cognito còn phiên (prompt=login), để thao tác AWS."""
    if request.app.state.oauth is None:
        return RedirectResponse("/", 303)
    request.session["next"] = safe_next(next)
    extra = {"prompt": "login"} if fresh else {}
    return await request.app.state.oauth.authorize_redirect(request, request.app.state.redirect_uri, **extra)


@router.get("/oauth2callback")
async def callback(request: Request):
    if request.app.state.oauth is None:
        return RedirectResponse("/", 303)
    try:
        token = await request.app.state.oauth.authorize_access_token(request)      # kiểm state, nonce, chữ ký, aud, hạn
    except Exception as e:  # noqa: BLE001  (người dùng huỷ, mở lại link cũ, Cognito lỗi: quay về trang đăng nhập)
        print(f"[login] {type(e).__name__}: {str(e)[:200]}", flush=True)
        request.session.clear()
        return RedirectResponse("/?login=failed", 303)
    info = token.get("userinfo") or {}
    nxt = safe_next(request.session.get("next"))
    request.session.clear()
    request.session["claims"] = {k: info[k] for k in CLAIMS if k in info}
    user, why = A.evaluate(request.session["claims"])
    if user:
        A.audit(user, "login", app="web")
    else:
        print(f"[login] tu choi: {why}", flush=True)
    return RedirectResponse(nxt, 303)


@router.post("/api/logout")
async def logout(request: Request):
    """Xoá phiên app và trả link đăng xuất Cognito (không có bước này thì bấm Đăng nhập là vào lại ngay)."""
    request.session.clear()
    url = "/"
    if request.app.state.oauth is not None:
        try:
            meta = await request.app.state.oauth.load_server_metadata()
            end = meta.get("end_session_endpoint")
            url = f"{end}&client_id={request.app.state.oauth.client_id}" if end else "/"
        except Exception as e:  # noqa: BLE001
            print(f"[login] logout: {type(e).__name__}", flush=True)
    return {"url": url}
