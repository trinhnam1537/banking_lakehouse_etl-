"""Tab Giám sát nhanh: truy vấn Athena của một tab chạy song song, cả tab nằm trong cache (có `as_of`). Không chạm AWS."""

import threading
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from apps.portal import data as D                       # noqa: E402
from apps.web import platform as PF                     # noqa: E402
from tests.web.test_modes import who                     # noqa: E402
from tests.web.test_web_api import client, env           # noqa: E402,F401


def test_spark_chay_song_song_va_nho_ca_tab(env, monkeypatch):
    calls, live, peak = [], [0], [0]
    lock = threading.Lock()

    def slow_sql(session, workgroup, sql, max_rows=None, **kw):
        with lock:
            calls.append(sql)
            live[0] += 1
            peak[0] = max(peak[0], live[0])
        time.sleep(0.3)
        with lock:
            live[0] -= 1
        return []

    monkeypatch.setattr(D, "run_sql", slow_sql)
    monkeypatch.setattr(PF.Sessions, "get", lambda self, p: None)   # CI không có profile AWS
    c = client(env, claims=who("data-platform"))
    t = time.time()
    r = c.get("/api/monitor/spark")
    assert r.status_code == 200 and r.json().get("as_of")
    assert len(calls) == 3 and peak[0] == 3          # 3 truy vấn cùng lúc, không nối đuôi
    assert time.time() - t < 0.8
    n = len(calls)
    assert c.get("/api/monitor/spark").json()["as_of"] == r.json()["as_of"]
    assert len(calls) == n                            # lần hai lấy từ cache, không gọi Athena
