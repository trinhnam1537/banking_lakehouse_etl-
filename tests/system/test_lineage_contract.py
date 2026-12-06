"""TC-LIN: hợp đồng lineage xuyên tầng nguồn -> landing -> silver -> ontology (offline, chỉ đọc YAML trong repo).

Test đơn vị của từng tầng đã có (tests/sourcing, tests/silver, tests/ontology). Bộ này kiểm các MỐI NỐI giữa các
tầng, chỗ mà sửa một bên thì test của bên kia vẫn xanh:

    sourcing entry  target.dataset  ==  silver entry  source.dataset
    silver entry    target.db.table ==  bảng {db.bang} mà mapping ontology đọc
    cột khoá / thời gian mapping dùng  ⊆  cột silver entry khai báo
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Set

import pytest
import yaml

from tests.system.conftest import REPO
from transforms.onto import mapping as M

pytestmark = pytest.mark.offline

IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
# Cột kỹ thuật silver tự thêm (silver/writers, SILVER-ARCHITECTURE.md), không khai trong `columns`
TECH_PREFIXES = ("ds_", "_")

# Dataset landing KHÔNG do entry sourcing sinh ra, kèm lý do. Thêm vào đây phải có lý do, như mapping.TIMELESS.
LANDING_WITHOUT_SOURCING: Dict[str, str] = {}


def _load_dir(path) -> List[Dict[str, Any]]:
    out = []
    for f in sorted(path.rglob("*.yml")):
        with open(f, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
        raw["_file"] = str(f.relative_to(REPO))
        out.append(raw)
    return out


@pytest.fixture(scope="module")
def sourcing() -> List[Dict[str, Any]]:
    return _load_dir(REPO / "sourcing_etl" / "sources")


@pytest.fixture(scope="module")
def silver() -> List[Dict[str, Any]]:
    return _load_dir(REPO / "silver_etl" / "entries")


@pytest.fixture(scope="module")
def silver_by_table(silver) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for e in silver:
        t = e.get("target") or {}
        if t.get("database") and t.get("table"):
            out.setdefault(f"{t['database']}.{t['table']}", e)
    return out


def _columns(entry: Dict[str, Any]) -> Set[str]:
    return {c["name"] for c in entry.get("columns") or [] if isinstance(c, dict) and c.get("name")}


def test_lin01_moi_dataset_silver_doc_deu_co_entry_sourcing_ghi(sourcing, silver):
    """Đổi target.dataset ở sourcing mà quên silver -> silver đọc landing rỗng, job vẫn SUCCEEDED với 0 dòng."""
    produced = {(e.get("target") or {}).get("dataset") for e in sourcing}
    missing = sorted({(e.get("source") or {}).get("dataset") for e in silver}
                     - produced - set(LANDING_WITHOUT_SOURCING) - {None})
    assert not missing, f"silver doc dataset khong entry sourcing nao ghi: {missing}"


def test_lin02_moi_bang_silver_ma_ontology_doc_deu_co_entry_silver():
    """Mapping ontology đọc {silver_x.bang}: bảng đó phải do một entry silver tạo ra (bảng gold do tầng gold tạo)."""
    tables = sorted({t for m in M.load_all() for t in m.tables() if t.startswith("silver_")})
    silver_tables = {f"{(e.get('target') or {}).get('database')}.{(e.get('target') or {}).get('table')}"
                     for e in _load_dir(REPO / "silver_etl" / "entries")}
    missing = [t for t in tables if t not in silver_tables]
    assert not missing, f"mapping doc bang silver khong co entry: {missing}"


def test_lin03_bang_nguon_cua_do_thi_dang_bat(silver_by_table):
    """Entry silver tắt thì bảng đứng yên: đồ thị dựng lại vẫn chạy nhưng dữ liệu cũ, không ai biết."""
    used = sorted({t for m in M.load_all() for t in m.tables() if t in silver_by_table})
    off = [t for t in used if silver_by_table[t].get("enabled") is False]
    assert not off, f"bang nguon cua do thi dang tat o silver: {off}"


def test_lin04_bang_nguon_cua_node_co_khoa_va_chan_trung_khoa(silver_by_table):
    """uid = sha256(lớp|nguồn|khoá tự nhiên): khoá silver trùng -> hai dòng cùng uid -> node 'gộp' sai lặng lẽ."""
    bad = []
    for m in M.load_all():
        for e in m.entities.values():
            if not e.source.sql.startswith("SELECT * FROM {"):
                continue  # mục viết bằng `sql` tự gom nhóm, không gắn trực tiếp với khoá bảng
            t = e.source.tables[0]
            entry = silver_by_table.get(t)
            if entry is None:
                continue
            tech = entry.get("technical") or {}
            q = entry.get("quality") or {}
            if not tech.get("keys"):
                bad.append(f"{m.name}.{e.id} <- {t}: silver khong khai technical.keys")
            elif (entry.get("writer") or {}).get("type") == "simple" and q.get("duplicate_keys") != "fail":
                bad.append(f"{m.name}.{e.id} <- {t}: quality.duplicate_keys != fail")
    assert not bad, "\n".join(bad)


def test_lin05_cot_mapping_dung_co_trong_silver(silver_by_table):
    """Mục `from:` dùng cột trần (khoá, valid_from/to, thuộc tính): cột phải có trong silver. Đổi tên cột ở silver
    mà quên mapping thì Spark báo lỗi lúc 2 giờ sáng, không phải lúc review."""
    bad = []
    for m in M.load_all():
        items = [*m.entities.values(), *m.holdings]
        for it in items:
            if not it.source.sql.startswith("SELECT * FROM {"):
                continue
            t = it.source.tables[0]
            entry = silver_by_table.get(t)
            if entry is None or not _columns(entry):
                continue
            cols = _columns(entry)
            exprs = list(it.key.values()) + [it.valid_from, it.valid_to] + list(it.attributes.values())
            for x in exprs:
                if x and IDENT.match(x) and x not in cols and not x.startswith(TECH_PREFIXES):
                    bad.append(f"{m.name}.{it.id}: cot `{x}` khong co trong {t} ({entry['_file']})")
    assert not bad, "\n".join(bad)


def test_lin06_ten_bang_trong_mapping_dung_database_cua_file():
    """berka.yml chỉ đọc silver_berka (+ gold phục vụ), không đọc nhầm silver_corebank: hai vũ trụ id khác nhau."""
    bad = []
    for m in M.load_all():
        for t in m.tables():
            db = t.split(".")[0]
            if db.startswith("silver_") and db != m.database:
                bad.append(f"{m.name}: doc {t} nhung database cua mapping la {m.database}")
    assert not bad, "\n".join(bad)
