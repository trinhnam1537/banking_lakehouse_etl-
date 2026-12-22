"""Hạn mức AI ở DynamoDB và trạng thái tài khoản Cognito: không cần AWS, dùng client giả."""
import pytest
from botocore.exceptions import ClientError

from apps.portal import auth as A


class FakeDdb:
    def __init__(self):
        self.rows = {}

    def get_item(self, TableName, Key, ConsistentRead):
        it = self.rows.get(Key["pk"]["S"])
        return {"Item": {"n": {"N": str(it)}}} if it is not None else {}

    def update_item(self, TableName, Key, ExpressionAttributeValues, **kw):
        k, lim = Key["pk"]["S"], int(ExpressionAttributeValues[":lim"]["N"])
        if self.rows.get(k, 0) >= lim:
            raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "UpdateItem")
        self.rows[k] = self.rows.get(k, 0) + 1


def test_table_quota_dem_dung_va_chan_khi_het():
    q = A.TableQuota(2, "t", client=FakeDdb())
    assert q.left("u", "2026-12-21") == 2
    assert q.take("u", "2026-12-21") and q.take("u", "2026-12-21")
    assert not q.take("u", "2026-12-21")
    assert q.left("u", "2026-12-21") == 0
    assert q.left("u", "2026-12-22") == 2          # sang ngày mới đếm lại
    assert q.left("v", "2026-12-21") == 2          # mỗi người một dòng


def test_make_quota_chon_theo_bien_moi_truong(monkeypatch):
    monkeypatch.delenv("FINGRAPH_APP_TABLE", raising=False)
    assert isinstance(A.make_quota(3), A.DailyQuota)
    monkeypatch.setenv("FINGRAPH_APP_TABLE", "x")
    assert isinstance(A.make_quota(3), A.TableQuota)


class FakeIdp:
    def __init__(self, enabled=True, groups=("staff",), cid="", fail=None):
        self.enabled, self.groups, self.cid, self.fail, self.calls = enabled, groups, cid, fail, 0

    def admin_get_user(self, UserPoolId, Username):
        self.calls += 1
        if self.fail:
            raise self.fail
        return {"Enabled": self.enabled, "UserAttributes": [{"Name": "custom:client_id", "Value": self.cid}] if self.cid else []}

    def admin_list_groups_for_user(self, UserPoolId, Username):
        return {"Groups": [{"GroupName": g} for g in self.groups]}


def test_directory_lay_nhom_moi_va_cache():
    idp = FakeIdp(groups=("customer",), cid="2")
    d = A.Directory("pool", client=idp)
    assert d.status("a") == {"enabled": True, "groups": ["customer"], "client_id": "2"}
    d.status("a")
    assert idp.calls == 1                           # trong 5 phút không hỏi lại


def test_directory_loi_cognito_thi_giu_lan_truoc():
    idp = FakeIdp()
    d = A.Directory("pool", ttl=0, client=idp)
    first = d.status("a")
    idp.fail = RuntimeError("throttled")
    assert d.status("a") == first
    assert A.Directory("pool", client=FakeIdp(fail=RuntimeError("x"))).status("b") is None


def test_tai_khoan_bi_khoa_thi_401(monkeypatch):
    pytest.importorskip("fastapi")              # job Python 3.9 không cài app web
    pytest.importorskip("authlib")
    from fastapi import HTTPException
    from apps.web import login

    class Req:
        def __init__(self, d):
            self.session = {"claims": {"sub": "s1", "cognito:username": "a", "email": "a@x", "cognito:groups": ["data-platform"], "auth_time": __import__("time").time()}}
            self.app = type("App", (), {"state": type("S", (), {"directory": d, "oauth": object()})()})()

    monkeypatch.setattr(A, "required", lambda: True)
    r = Req(A.Directory("pool", client=FakeIdp(enabled=False)))
    try:
        login.current_user(r)
        raise AssertionError("phải 401")
    except HTTPException as e:
        assert e.status_code == 401 and r.session == {}
    # nhóm đổi trên Cognito (data-platform -> staff) có hiệu lực ngay, không chờ hết phiên
    u = login.current_user(Req(A.Directory("pool", client=FakeIdp(groups=("staff",)))))
    assert u.mode == "staff"


def test_issuer_cognito_tu_pool_id(monkeypatch):
    pytest.importorskip("authlib")
    from apps.web import login

    monkeypatch.setenv("FINGRAPH_USER_POOL_ID", "ap-southeast-1_qs5885p2d")
    assert login.issuer({}) == "https://cognito-idp.ap-southeast-1.amazonaws.com/ap-southeast-1_qs5885p2d"
    assert login.issuer({"issuer": "https://x"}) == "https://x"
    monkeypatch.delenv("FINGRAPH_USER_POOL_ID")
    assert login.issuer({}) == ""
