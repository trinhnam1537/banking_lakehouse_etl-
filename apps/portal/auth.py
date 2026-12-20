"""Đăng nhập (Amazon Cognito) và chế độ làm việc theo nhóm: khách hàng, nhân viên, nền tảng dữ liệu. Không phụ thuộc web framework để test được."""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, FrozenSet, Mapping, Optional, Tuple

STAFF, DATA_PLATFORM, CUSTOMER = "staff", "data-platform", "customer"
GROUPS = frozenset({STAFF, DATA_PLATFORM, CUSTOMER})
# Chế độ: một người một chế độ, thuộc nhiều nhóm thì lấy chế độ cao nhất
MODES = ("platform", "staff", "customer")
MODE_OF = {DATA_PLATFORM: "platform", STAFF: "staff", CUSTOMER: "customer"}
# Tự giới hạn phiên để người bị khoá / đổi nhóm mất quyền trong ngày
MAX_SESSION_S = int(os.environ.get("FINGRAPH_SESSION_HOURS", "12")) * 3600


@dataclass(frozen=True)
class User:
    id: str
    name: str
    groups: FrozenSet[str]
    client_id: str = ""            # chỉ chế độ khách: mã khách gắn với tài khoản (claim custom:client_id, admin ghi)

    @property
    def data_platform(self) -> bool:
        return DATA_PLATFORM in self.groups

    @property
    def mode(self) -> str:
        """platform > staff > customer."""
        for m in MODES:
            if any(MODE_OF[g] == m for g in self.groups):
                return m
        return ""

    @property
    def staff_like(self) -> bool:
        return self.mode in ("platform", "staff")


LOCAL = User("local", "máy cá nhân", frozenset({DATA_PLATFORM, STAFF}))


def local_user() -> User:
    """Máy cá nhân (không bật đăng nhập): FINGRAPH_LOCAL_MODE=platform|staff|customer để thử từng chế độ.
    Không bao giờ có hiệu lực khi FINGRAPH_AUTH_REQUIRED=1."""
    mode = os.environ.get("FINGRAPH_LOCAL_MODE", "platform").strip()
    if mode == "staff":
        return User("local", "máy cá nhân", frozenset({STAFF}))
    if mode == "customer":
        return User("local", "máy cá nhân", frozenset({CUSTOMER}), os.environ.get("FINGRAPH_LOCAL_CLIENT", "2"))
    return LOCAL


def required() -> bool:
    """Máy chủ mở ra Internet đặt FINGRAPH_AUTH_REQUIRED=1: không cấu hình được đăng nhập thì KHÔNG phục vụ gì."""
    return os.environ.get("FINGRAPH_AUTH_REQUIRED") == "1"


def evaluate(claims: Mapping[str, Any], now: Optional[float] = None) -> Tuple[Optional[User], str]:
    """ID token -> (người dùng, "") hoặc (None, lý do). Nhóm lấy từ claim cognito:groups, chỉ nhận nhóm đã khai."""
    now = time.time() if now is None else now
    try:
        born = float(claims.get("auth_time") or claims.get("iat") or 0)
    except (TypeError, ValueError):
        born = 0.0
    if not claims.get("sub") or not 0 <= now - born + 300 <= MAX_SESSION_S + 300:
        return None, "expired"
    raw = claims.get("cognito:groups") or []
    groups = GROUPS & frozenset([raw] if isinstance(raw, str) else raw)
    if not groups:
        return None, "no_group"
    cid = str(claims.get("custom:client_id") or "").strip()
    user = User(str(claims["sub"]), str(claims.get("email") or claims.get("cognito:username") or claims["sub"]), groups,
                cid if cid.isdigit() else "")
    if user.mode == "customer" and not user.client_id:
        return None, "no_client"          # tài khoản khách chưa gắn mã khách: không đoán, không mặc định
    return user, ""


def audit(user: User, action: str, **fields: Any) -> None:
    """Một dòng JSON vào log máy chủ (CloudWatch): ai làm gì, lúc nào. Phản hồi gợi ý nối với lake bằng event_id."""
    print("[audit] " + json.dumps({"ts": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "user": user.name,
                                   "sub": user.id, "action": action, **fields}, ensure_ascii=False, default=str), flush=True)


class DailyQuota:
    """Hạn mức câu hỏi trợ lý AI mỗi người mỗi ngày, giữ trong bộ nhớ: chỉ dùng trên máy cá nhân / test.
    Máy chủ dùng TableQuota (DynamoDB) để khởi động lại container hay chạy nhiều bản không làm mất số đã dùng."""

    def __init__(self, limit: int):
        self.limit, self.used = limit, {}                # type: int, Dict[Tuple[str, str], int]

    def left(self, user_id: str, day: Optional[str] = None) -> int:
        return max(0, self.limit - self.used.get((user_id, day or dt.date.today().isoformat()), 0))

    def take(self, user_id: str, day: Optional[str] = None) -> bool:
        key = (user_id, day or dt.date.today().isoformat())
        if self.used.get(key, 0) >= self.limit:
            return False
        self.used = {k: v for k, v in self.used.items() if k[1] == key[1]}
        self.used[key] = self.used.get(key, 0) + 1
        return True


class TableQuota:
    """Hạn mức trong DynamoDB (bảng app-state, khoá pk): đếm nguyên tử, đúng qua mọi lần deploy và nhiều container.
    Mỗi người mỗi ngày một dòng `quota#<sub>#<ngày>`, tự xoá sau 3 ngày (TTL expires_at)."""

    def __init__(self, limit: int, table: str, client=None):
        self.limit, self.table, self._c = limit, table, client

    @property
    def c(self):
        if self._c is None:
            import boto3

            self._c = boto3.client("dynamodb", region_name=os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION"))
        return self._c

    def _key(self, user_id: str, day: Optional[str]) -> Dict[str, Any]:
        return {"pk": {"S": f"quota#{user_id}#{day or dt.date.today().isoformat()}"}}

    def left(self, user_id: str, day: Optional[str] = None) -> int:
        it = self.c.get_item(TableName=self.table, Key=self._key(user_id, day), ConsistentRead=True).get("Item") or {}
        return max(0, self.limit - int(it.get("n", {}).get("N", "0")))

    def take(self, user_id: str, day: Optional[str] = None) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.c.update_item(
                TableName=self.table, Key=self._key(user_id, day),
                UpdateExpression="ADD n :one SET expires_at = if_not_exists(expires_at, :exp)",
                ConditionExpression="attribute_not_exists(n) OR n < :lim",
                ExpressionAttributeValues={":one": {"N": "1"}, ":lim": {"N": str(self.limit)},
                                           ":exp": {"N": str(int(time.time()) + 3 * 86400)}})
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise


def make_quota(limit: int):
    table = os.environ.get("FINGRAPH_APP_TABLE")
    return TableQuota(limit, table) if table else DailyQuota(limit)


class Directory:
    """Trạng thái tài khoản ở Cognito, hỏi lại mỗi `ttl` giây: khoá tài khoản hay đổi nhóm có hiệu lực trong vài phút thay vì
    chờ phiên 12 giờ hết hạn. Cognito lỗi thì giữ kết quả lần trước (hoặc tin token) để app không sập theo, có ghi log."""

    def __init__(self, pool_id: str, ttl: float = 300, client=None):
        self.pool, self.ttl, self._c, self.seen = pool_id, ttl, client, {}   # type: str, float, Any, Dict[str, Tuple[float, Any]]

    @property
    def c(self):
        if self._c is None:
            import boto3

            self._c = boto3.client("cognito-idp", region_name=os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION"))
        return self._c

    def status(self, username: str) -> Optional[Dict[str, Any]]:
        """{"enabled", "groups", "client_id"} hoặc None (chưa hỏi được)."""
        hit = self.seen.get(username)
        if hit and hit[0] > time.time():
            return hit[1]
        try:
            u = self.c.admin_get_user(UserPoolId=self.pool, Username=username)
            groups = [g["GroupName"] for g in self.c.admin_list_groups_for_user(UserPoolId=self.pool, Username=username)["Groups"]]
            attrs = {a["Name"]: a["Value"] for a in u.get("UserAttributes", [])}
            st = {"enabled": bool(u.get("Enabled", True)), "groups": groups, "client_id": attrs.get("custom:client_id", "")}
        except Exception as e:  # noqa: BLE001
            name = type(e).__name__
            if "UserNotFound" in name or "UserNotFoundException" in str(e):
                st = {"enabled": False, "groups": [], "client_id": ""}
            else:
                print(f"[directory] {name}: {str(e)[:160]}", flush=True)
                return hit[1] if hit else None
        self.seen[username] = (time.time() + self.ttl, st)
        return st


def directory() -> Optional[Directory]:
    pool = os.environ.get("FINGRAPH_USER_POOL_ID")
    return Directory(pool) if pool else None
