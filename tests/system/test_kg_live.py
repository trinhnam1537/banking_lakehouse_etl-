"""TC-KG-L: nghiệm thu knowledge graph TRÊN DỮ LIỆU THẬT ở dev (live_dev, SQL chỉ đọc qua Athena).

Bổ sung cho scripts/onto_acceptance.py (báo cáo O5-O11). Bộ này kiểm các bất biến mà job dựng đồ thị kiểm lúc ghi
(build_graph.check_invariants), nhưng có thể bị phá SAU khi ghi: chạy lại một phần, sửa tay bảng, silver đổi mà đồ
thị chưa dựng lại. Mỗi test in bằng chứng (con số) trong thông báo lỗi, để báo cáo tester trích dẫn được.

Bật:  $env:FINGRAPH_LIVE_DEV = "1"; python -m pytest tests/system/test_kg_live.py -m live_dev -v
"""

from __future__ import annotations

import pytest

from tests.system.conftest import scalar
from transforms.onto import mapping as M
from transforms.onto import tbox as T

pytestmark = pytest.mark.live_dev

DB = "track_a_onto"


@pytest.fixture(scope="module")
def tb():
    return T.load()


# ---------------------------------------------------------------- định danh

def test_kg_l01_uid_duy_nhat(athena):
    """uid là khoá của node. Trùng uid -> join theo node nhân đôi cạnh, agent đếm sai."""
    r = athena(f"SELECT count(*) n, count(DISTINCT uid) d FROM {DB}.entity")[0]
    assert int(r["n"]) == int(r["d"]), f"entity: {r['n']} dong nhung {r['d']} uid khac nhau"


def test_kg_l02_triple_id_duy_nhat(athena):
    """triple_id là thứ agent TRÍCH DẪN. Trùng -> một trích dẫn trỏ hai cạnh, grounding mất nghĩa."""
    r = athena(f"SELECT count(*) n, count(DISTINCT triple_id) d FROM {DB}.triple")[0]
    assert int(r["n"]) == int(r["d"]), f"triple: {r['n']} dong nhung {r['d']} triple_id khac nhau"


def test_kg_l03_entity_va_triple_cung_mot_lan_dung(athena):
    """entity và triple ghi bởi cùng run: lệch run_id = đồ thị nửa cũ nửa mới."""
    e = {r["run_id"] for r in athena(f"SELECT DISTINCT run_id FROM {DB}.entity")}
    t = {r["run_id"] for r in athena(f"SELECT DISTINCT run_id FROM {DB}.triple")}
    assert len(e) == 1 and e == t, f"entity run_id {sorted(e)}, triple run_id {sorted(t)}"


# ---------------------------------------------------------------- toàn vẹn

def test_kg_l04_khong_canh_mo_coi(athena):
    """Mọi subject/object uid phải là một node. Cạnh mồ côi = câu trả lời trích một node không tồn tại."""
    r = athena(f"""
        WITH u AS (SELECT uid FROM {DB}.entity)
        SELECT
          (SELECT count(*) FROM {DB}.triple t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.uid = t.subject_uid)) s,
          (SELECT count(*) FROM {DB}.triple t WHERE t.object_uid IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM u WHERE u.uid = t.object_uid)) o""")[0]
    assert int(r["s"]) == 0 and int(r["o"]) == 0, f"canh mo coi: {r['s']} subject, {r['o']} object"


def test_kg_l05_moi_predicate_da_khai_trong_tbox(athena, tb):
    """Ontology là hợp đồng (ONTOLOGY.md nguyên tắc 2): predicate lạ trên đồ thị = ai đó ghi ngoài mapping."""
    declared = {p["iri"] for p in tb["properties"]}
    used = {r["predicate_iri"] for r in athena(f"SELECT DISTINCT predicate_iri FROM {DB}.triple")}
    assert not used - declared, f"predicate chua khai trong TBox {tb['version']}: {sorted(used - declared)}"


def test_kg_l06_moi_lop_node_da_khai_trong_tbox(athena, tb):
    declared = {c["iri"] for c in tb["classes"]}
    used = {r["class_iri"] for r in athena(f"SELECT DISTINCT class_iri FROM {DB}.entity")}
    assert not used - declared, f"lop chua khai trong TBox {tb['version']}: {sorted(used - declared)}"


# ---------------------------------------------------------------- thời gian (bitemporal)

def test_kg_l07_khoang_hieu_luc_hop_le(athena):
    """valid_to < valid_from làm truy vấn 'tại ngày D' trả sai; valid_from ở tương lai là rò rỉ dữ liệu sinh sau."""
    r = athena(f"""SELECT sum(CASE WHEN valid_to < valid_from THEN 1 ELSE 0 END) nguoc,
                          sum(CASE WHEN valid_from > current_date THEN 1 ELSE 0 END) tuong_lai
                   FROM {DB}.triple""")[0]
    assert scalar([r], "nguoc") == 0 and scalar([r], "tuong_lai") == 0, \
        f"{r['nguoc']} canh valid_to < valid_from, {r['tuong_lai']} canh valid_from o tuong lai"


def test_kg_l08_canh_khong_thoi_diem_deu_da_khai_ly_do(athena):
    """O6: cạnh thiếu valid_from phải thuộc mapping.TIMELESS (có lý do). Predicate mới thiếu ngày -> đỏ."""
    rows = athena(f"SELECT predicate_iri, count(*) n FROM {DB}.triple WHERE valid_from IS NULL GROUP BY 1")
    undeclared = {r["predicate_iri"]: int(r["n"]) for r in rows if r["predicate_iri"] not in M.TIMELESS}
    assert not undeclared, f"canh thieu valid_from chua khai TIMELESS: {undeclared}"


# ---------------------------------------------------------------- đối soát silver -> đồ thị (Berka)

RECONCILE = [
    # (mô tả, SQL đếm phía silver, SQL đếm phía đồ thị)
    ("khach Berka",
     "SELECT count(*) n FROM silver_berka.client",
     f"SELECT count(*) n FROM {DB}.entity WHERE class_iri = 'fin:Customer' AND source_system = 'berka'"),
    ("tai khoan Berka (khong tinh tai khoan doi tac ngoai)",
     "SELECT count(*) n FROM silver_berka.account",
     f"SELECT count(*) n FROM {DB}.entity WHERE class_iri = 'fin:Account' AND source_system = 'berka' "
     f"AND natural_key LIKE 'account_id=%'"),
    ("holdsAccount = disp OWNER",
     "SELECT count(*) n FROM silver_berka.disp WHERE is_owner",
     f"SELECT count(*) n FROM {DB}.triple t JOIN {DB}.entity e ON e.uid = t.subject_uid "
     f"WHERE t.predicate_iri = 'fin:holdsAccount' AND e.source_system = 'berka'"),
    ("isAuthorizedOn = disp DISPONENT",
     "SELECT count(*) n FROM silver_berka.disp WHERE disp_type = 'DISPONENT'",
     f"SELECT count(*) n FROM {DB}.triple t JOIN {DB}.entity e ON e.uid = t.subject_uid "
     f"WHERE t.predicate_iri = 'fin:isAuthorizedOn' AND e.source_system = 'berka'"),
]


@pytest.mark.parametrize("what,silver_sql,graph_sql", RECONCILE, ids=[r[0] for r in RECONCILE])
def test_kg_l09_doi_soat_silver_va_do_thi(athena, what, silver_sql, graph_sql):
    """Lệch = silver đã đổi mà đồ thị chưa dựng lại, hoặc mapping lọc mất dòng. Job dựng đồ thị kiểm lúc ghi
    (expect_rows); test này bắt lệch phát sinh SAU lần dựng."""
    s, g = scalar(athena(silver_sql)), scalar(athena(graph_sql))
    assert s == g, f"{what}: silver {s:,} != do thi {g:,} (lech {g - s:+,})"


def test_kg_l10_do_thi_khong_cu_hon_silver(athena):
    """Đồ thị dựng trước lần ghi silver gần nhất -> agent trả lời trên dữ liệu cũ mà không ai biết."""
    g = athena(f"SELECT max(recorded_at) t FROM {DB}.entity")[0]["t"]
    s = athena('SELECT max(committed_at) t FROM silver_berka."disp$snapshots"')[0]["t"]
    assert g and s and g >= s, f"do thi ghi luc {g}, silver_berka.disp commit moi nhat luc {s}: can dung lai do thi"


# ---------------------------------------------------------------- hợp nhất thực thể

def test_kg_l11_same_as_xac_nhan_khong_tu_tro_va_du_tin_cay(athena):
    """same_as đã xác nhận: không nối node với chính nó, confidence >= 0.9 (ứng viên thấp hơn nằm ở same_as_review)."""
    r = athena(f"""SELECT sum(CASE WHEN uid_a = uid_b THEN 1 ELSE 0 END) tu_tro, min(confidence) cmin, count(*) n
                   FROM {DB}.same_as""")[0]
    assert scalar([r], "tu_tro") == 0, f"{r['tu_tro']} cap same_as tro ve chinh no"
    assert int(r["n"]) == 0 or float(r["cmin"]) >= 0.9, f"same_as co confidence {r['cmin']} < 0.9"
