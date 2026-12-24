"""Grafana và Redpanda Console sau đăng nhập của app: /grafana/... và /kafka-console/... (chỉ nhóm data-platform).

Hai dịch vụ chạy trên máy Kafka (repo hạ tầng modules/kafka/docker-compose.yml), không mở ra Internet:
security group chỉ nhận cổng 3000 / 8080 từ máy portal. App tìm máy theo tag (spot đổi IP vẫn đúng) và chuyển tiếp.
- Grafana: auth proxy. App gắn X-WEBAUTH-USER = người đã đăng nhập Cognito; Grafana chỉ tin header này từ dải IP VPC.
- Console: không có đăng nhập riêng (bản OSS), nên chỉ đi qua app; user SASL của Console chỉ đọc.
Cookie phiên của app không bao giờ được chuyển sang hai dịch vụ này.
"""


import os
import time
from typing import Callable, Dict, Optional, Tuple

TARGETS = {"grafana": 3000, "kafka-console": 8080}
ENV = {"grafana": "FINGRAPH_GRAFANA_UPSTREAM", "kafka-console": "FINGRAPH_CONSOLE_UPSTREAM"}
HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade",
       "content-length"}
# Host giữ nguyên tên miền người dùng thấy: Grafana so Origin với Host để chống CSRF, khác nhau là chặn mọi POST
APP_COOKIES = ("__Host-fingraph", "fingraph-local")
# Header người dùng tự gửi không được đi tới Grafana (giả danh): xoá rồi app gắn lại
STRIP_IN = {"x-webauth-user", "x-webauth-role", "x-webauth-email", "x-forwarded-prefix", "x-forwarded-for", "x-forwarded-host",
            "x-forwarded-proto", "authorization"}


def strip_cookies(raw: str) -> str:
    keep = [c.strip() for c in raw.split(";") if c.strip() and c.strip().split("=", 1)[0] not in APP_COOKIES]
    return "; ".join(keep)


def request_headers(headers, user_name: str, prefix: str, host: str, role: str = "Editor") -> Dict[str, str]:
    out: Dict[str, str] = {}
    for k, v in headers.items():
        lk = k.lower()
        if lk in HOP or lk in STRIP_IN:
            continue
        if lk == "cookie":
            v = strip_cookies(v)
            if not v:
                continue
        out[k] = v
    out.update({"X-Forwarded-Prefix": f"/{prefix}", "X-Forwarded-Proto": "https", "X-Forwarded-Host": host})
    if prefix == "grafana":
        out.update({"X-WEBAUTH-USER": user_name, "X-WEBAUTH-EMAIL": user_name if "@" in user_name else "", "X-WEBAUTH-ROLE": role})
    return out


def response_headers(headers) -> Dict[str, str]:
    """Bỏ header hop-by-hop. Giữ content-encoding: thân trả nguyên (aiter_raw), không giải nén."""
    return {k: v for k, v in headers.multi_items() if k.lower() not in HOP and k.lower() != "set-cookie"}


async def _once(b: bytes):
    yield b


class Upstream:
    """Địa chỉ dịch vụ trên máy Kafka. FINGRAPH_*_UPSTREAM đè (máy cá nhân: http://localhost:3000 qua SSM port forward)."""

    def __init__(self, find_ip: Callable[[], Optional[str]], ttl: float = 60):
        self.find_ip, self.ttl = find_ip, ttl
        self._hit: Tuple[float, Optional[str]] = (0.0, None)

    def base(self, prefix: str) -> Optional[str]:
        if os.environ.get(ENV[prefix]):
            return os.environ[ENV[prefix]].rstrip("/")
        at, ip = self._hit
        if time.time() - at > self.ttl:
            try:
                ip = self.find_ip()
            except Exception as e:  # noqa: BLE001
                print(f"[proxy] tim may kafka: {type(e).__name__}: {str(e)[:120]}", flush=True)
                ip = None
            self._hit = (time.time(), ip)
        return f"http://{ip}:{TARGETS[prefix]}" if ip else None


def mount(app, platform_dep, upstream: Upstream, audit: Callable[..., None], transport=None) -> None:
    import httpx
    from fastapi import Depends, Request
    from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
    from starlette.background import BackgroundTask

    client = httpx.AsyncClient(timeout=httpx.Timeout(60, connect=5), follow_redirects=False, transport=transport)
    seen: Dict[Tuple[str, str], float] = {}

    for prefix in TARGETS:
        def make(prefix: str):
            async def forward(request: Request, path: str = "", user=Depends(platform_dep)):
                base = upstream.base(prefix)
                if not base:
                    return JSONResponse({"detail": "Máy Kafka đang tắt: Grafana và Redpanda Console chưa dùng được."}, 503)
                k = (user.name, prefix)
                if time.time() - seen.get(k, 0) > 3600:          # một dòng audit mỗi giờ mỗi người, không phải mỗi request
                    seen[k] = time.time()
                    audit(user, f"open_{prefix.replace('-', '_')}", app="web")
                url = f"{base}/{prefix}/{path}"
                if request.url.query:
                    url += "?" + request.url.query
                req = client.build_request(request.method, url, content=await request.body(),
                                           headers=request_headers(request.headers, user.name, prefix, request.url.hostname or ""))
                try:
                    r = await client.send(req, stream=True)
                except httpx.HTTPError as e:
                    print(f"[proxy] {prefix}: {type(e).__name__}", flush=True)
                    return JSONResponse({"detail": f"Chưa nối được tới {prefix} trên máy Kafka. Hãy thử lại sau ít phút."}, 502)
                body = r.aiter_raw() if not r.is_stream_consumed else _once(r.content)     # transport đã đọc sẵn (test)
                resp = StreamingResponse(body, status_code=r.status_code, headers=response_headers(r.headers),
                                         background=BackgroundTask(r.aclose))
                for c in r.headers.get_list("set-cookie"):
                    resp.raw_headers.append((b"set-cookie", c.encode("latin-1")))
                return resp
            return forward

        h = make(prefix)
        app.add_api_route(f"/{prefix}", (lambda p=prefix: (lambda: RedirectResponse(f"/{p}/", 307)))(), methods=["GET"], include_in_schema=False)
        app.add_api_route(f"/{prefix}/{{path:path}}", h, methods=["GET", "POST", "PUT", "PATCH", "DELETE"], include_in_schema=False)
