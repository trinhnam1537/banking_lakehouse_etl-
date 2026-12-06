"""TC-SLV-L: bất biến silver trên dữ liệu thật ở dev (live_dev, SQL chỉ đọc).

SCD2 (silver/writers/scd2.py): khoảng [ds_valid_from, ds_valid_to), bản hiện hành có ds_valid_to = 9999-12-31.
Đồ thị lấy valid_from/valid_to của corebank thẳng từ lịch sử này (ONTOLOGY.md 5.1), nên SCD2 hỏng thì đồ thị hỏng.
"""

from __future__ import annotations

import pytest

from tests.system.conftest import scalar

pytestmark = pytest.mark.live_dev

OPEN_END = "9999-12-31"
SCD2_TABLES = ["silver_corebank.client", "silver_corebank.account", "silver_corebank.disp",
               "silver_corebank.loan", "silver_corebank.card"]


@pytest.mark.parametrize("table", SCD2_TABLES)
def test_slv_l01_moi_khoa_toi_da_mot_ban_hien_hanh(athena, table):
    n = scalar(athena(f"""SELECT count(*) n FROM (
        SELECT ds_key FROM {table} WHERE ds_is_current GROUP BY ds_key HAVING count(*) > 1)"""))
    assert n == 0, f"{table}: {n} khoa co nhieu ban hien hanh"


@pytest.mark.parametrize("table", SCD2_TABLES)
def test_slv_l02_ban_hien_hanh_mo_den_vo_cung_va_ban_cu_da_dong(athena, table):
    r = athena(f"""SELECT
        sum(CASE WHEN ds_is_current AND ds_valid_to <> DATE '{OPEN_END}' THEN 1 ELSE 0 END) cur_dong,
        sum(CASE WHEN NOT ds_is_current AND ds_valid_to = DATE '{OPEN_END}' THEN 1 ELSE 0 END) cu_mo,
        sum(CASE WHEN ds_valid_to <= ds_valid_from THEN 1 ELSE 0 END) rong
        FROM {table}""")[0]
    assert (scalar([r], "cur_dong"), scalar([r], "cu_mo"), scalar([r], "rong")) == (0, 0, 0), \
        f"{table}: hien hanh bi dong {r['cur_dong']}, ban cu con mo {r['cu_mo']}, khoang rong/nguoc {r['rong']}"


@pytest.mark.parametrize("table", SCD2_TABLES)
def test_slv_l03_cac_phien_ban_khong_chong_nhau(athena, table):
    """Hai phiên bản cùng khoá chồng thời gian -> truy vấn 'tại ngày D' ra hai dòng (đồ thị nhân đôi cạnh)."""
    n = scalar(athena(f"""SELECT count(*) n FROM (
        SELECT ds_valid_to, lead(ds_valid_from) OVER (PARTITION BY ds_key ORDER BY ds_valid_from) nxt
        FROM {table}) WHERE nxt IS NOT NULL AND nxt < ds_valid_to"""))
    assert n == 0, f"{table}: {n} cap phien ban chong thoi gian"
