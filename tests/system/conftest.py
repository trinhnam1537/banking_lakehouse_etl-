"""Test hệ thống (agent tester, docs/AGENT-WORKFLOW.md). Hai chế độ, phân bằng marker trong pytest.ini:

- `offline`  : chỉ đọc repo (YAML, TBox, mapping, DDL). Chạy trong CI, không chạm AWS.
- `live_dev` : SQL CHỈ ĐỌC qua Athena trên môi trường **dev**. Mặc định bị bỏ qua; bật bằng biến môi trường:

      $env:FINGRAPH_LIVE_DEV = "1"            # PowerShell; cần phiên MFA: docs/iam/assume-all.ps1 (repo hạ tầng)
      python -m pytest tests/system -m live_dev

  Persona data engineer (profile `fg-de-mcp`, workgroup `fingraph-dev-data-engineer`). Workgroup có trần quét 10 GB
  mỗi truy vấn; cả bộ live_dev quét cỡ vài GB, khoảng 0,01-0,05 USD.

Không dùng `pytest_addoption`: hook đó chỉ có hiệu lực ở conftest gốc, nên cổng bật/tắt là biến môi trường.
"""

from __future__ import annotations

import os
import pathlib
import time
from typing import Any, Callable, Dict, List

import pytest

REPO = pathlib.Path(__file__).resolve().parents[2]

LIVE = os.environ.get("FINGRAPH_LIVE_DEV", "").strip().lower() in ("1", "true", "yes")
DE_PROFILE = os.environ.get("FINGRAPH_DE_PROFILE", "fg-de-mcp")
DE_WORKGROUP = os.environ.get("FINGRAPH_DE_WORKGROUP", "fingraph-dev-data-engineer")


def pytest_collection_modifyitems(config, items):
    skip = pytest.mark.skip(reason="live_dev: dat FINGRAPH_LIVE_DEV=1 (can phien MFA, chi chay tren dev)")
    for item in items:
        if "live_dev" in item.keywords and not LIVE:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def athena() -> Callable[[str], List[Dict[str, Any]]]:
    """Hàm q(sql) -> list[dict], dưới persona data engineer trên dev. Từ chối mọi workgroup không phải dev."""
    if "dev" not in DE_WORKGROUP or "prd" in DE_WORKGROUP:
        pytest.fail(f"live_dev chi chay tren dev, workgroup hien tai: {DE_WORKGROUP}")
    boto3 = pytest.importorskip("boto3")
    from agent.tools import AthenaBackend

    be = AthenaBackend(DE_WORKGROUP, session=boto3.Session(profile_name=DE_PROFILE), timeout_s=300)
    log: List[str] = []

    def q(sql: str) -> List[Dict[str, Any]]:
        t = time.time()
        rows = be.run_sql(sql)
        log.append(f"{time.time() - t:5.1f}s {len(rows):>6} dong | {' '.join(sql.split())[:120]}")
        return rows

    yield q
    print("\n[athena] " + "\n[athena] ".join(log))


def scalar(rows: List[Dict[str, Any]], col: str = "n") -> int:
    """Giá trị số của dòng đầu (Athena trả chuỗi)."""
    v = rows[0][col] if rows else None
    return int(v) if v not in (None, "") else 0
