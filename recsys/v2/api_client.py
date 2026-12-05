"""Client Reco API (Lambda Function URL, AuthType AWS_IAM): ký SigV4 bằng credential của role persona.

Đây là cách một kênh (CRM / app ngân hàng / tổng đài) lấy gợi ý: không đọc Athena, không cần biết lakehouse. Portal
dùng client này ở trang RM (vai CRM) và "Ưu đãi cho bạn" (vai app số).

    $env:FINGRAPH_RECO_API_URL = "<terraform output reco_api.url>"
    python -m recsys.v2.api_client health
    python -m recsys.v2.api_client recommend 874 [--profile fg-analyst-mcp]
    python -m recsys.v2.api_client why-not 874 card_gold
    python -m recsys.v2.api_client event 874 accept --product card_classic --rec-uid <uid>
    python -m recsys.v2.api_client recommend 3 --profile fg-client2-mcp      # 403: khách chỉ xem của mình
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

FUNCTION = "fingraph-dev-reco-api"
REGION = "ap-southeast-1"


class RecoAPIError(RuntimeError):
    def __init__(self, status: int, body: Any):
        super().__init__(f"HTTP {status}: {body}")
        self.status, self.body = status, body


class RecoAPI:
    def __init__(self, url: Optional[str] = None, profile: Optional[str] = None, region: str = REGION,
                 timeout: float = 10.0):
        import boto3

        self.session = boto3.Session(profile_name=profile, region_name=region)
        self.region, self.timeout = region, timeout
        self.url = (url or os.environ.get("FINGRAPH_RECO_API_URL") or self._discover()).rstrip("/")

    def _discover(self) -> str:
        try:
            return self.session.client("lambda").get_function_url_config(FunctionName=FUNCTION)["FunctionUrl"]
        except Exception as e:  # noqa: BLE001
            raise RuntimeError("Chua biet URL Reco API: dat FINGRAPH_RECO_API_URL (terraform output reco_api)") from e

    def call(self, method: str, path: str, body: Any = None) -> Tuple[int, Any, float]:
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest

        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = AWSRequest(method=method, url=self.url + path, data=data,
                         headers={"content-type": "application/json"} if data else {})
        SigV4Auth(self.session.get_credentials().get_frozen_credentials(), "lambda", self.region).add_auth(req)
        r = urllib.request.Request(req.url, data=data, method=method, headers=dict(req.headers.items()))
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(r, timeout=self.timeout) as resp:
                code, raw = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            code, raw = e.code, e.read()
        ms = (time.perf_counter() - t0) * 1000
        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else None
        except ValueError:
            parsed = raw.decode("utf-8", "replace")
        return code, parsed, ms

    def _ok(self, method: str, path: str, body: Any = None) -> Any:
        code, b, _ = self.call(method, path, body)
        if code >= 400:
            raise RecoAPIError(code, b)
        return b

    def health(self) -> Dict:
        return self._ok("GET", "/v1/health")

    def catalog(self) -> Dict:
        return self._ok("GET", "/v1/catalog")

    def recommendations(self, client_id) -> Dict:
        return self._ok("GET", f"/v1/recommendations/{int(client_id)}")

    def why_not(self, client_id, product: str) -> Dict:
        return self._ok("GET", f"/v1/why-not/{int(client_id)}/{product}")

    def events(self, events: List[Dict]) -> Dict:
        return self._ok("POST", "/v1/events", {"events": events})


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["health", "catalog", "recommend", "why-not", "event"])
    ap.add_argument("args", nargs="*")
    ap.add_argument("--profile", default="fg-analyst-mcp")
    ap.add_argument("--product")
    ap.add_argument("--rec-uid")
    ap.add_argument("--channel")
    ap.add_argument("--idempotency-key")
    a = ap.parse_args(argv)
    api = RecoAPI(profile=a.profile)
    path = {"health": "/v1/health", "catalog": "/v1/catalog"}.get(a.cmd)
    body = None
    if a.cmd == "recommend":
        path = f"/v1/recommendations/{a.args[0]}"
    elif a.cmd == "why-not":
        path = f"/v1/why-not/{a.args[0]}/{a.args[1]}"
    elif a.cmd == "event":
        body = {"events": [{k: v for k, v in {"client_id": a.args[0], "event": a.args[1], "product": a.product,
                                              "rec_uid": a.rec_uid, "channel": a.channel,
                                              "idempotency_key": a.idempotency_key}.items() if v}]}
        path = "/v1/events"
    code, out, ms = api.call("POST" if body else "GET", path, body)
    print(f"HTTP {code}  {ms:.0f} ms  ({a.profile})")
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0 if code < 400 else 1


if __name__ == "__main__":
    raise SystemExit(main())
