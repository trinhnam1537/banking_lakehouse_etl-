"""scripts/backfill.py: thứ tự và cách gộp đơn vị chạy (không gọi AWS)."""

import importlib.util
import pathlib

_p = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "backfill.py"
_spec = importlib.util.spec_from_file_location("backfill", _p)
bf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bf)


def m(key, date, silver=""):
    return {"key": key, "date": date, "silver": silver, "created_at": f"{date}T00:00:{key}"}


def test_khong_gop_thi_moi_manifest_mot_lan():
    todo = [m("1", "2026-12-01"), m("2", "2026-12-01")]
    assert bf.units_of(todo, todo, by_day=False, rebuild=False) == [{"manifest": todo[0]}, {"manifest": todo[1]}]


def test_gop_ngay_toan_manifest_chua_xu_ly():
    todo = [m("1", "2026-12-01"), m("2", "2026-12-01"), m("3", "2026-12-02")]
    u = bf.units_of(todo, todo, by_day=True, rebuild=False)
    assert [x.get("day") for x in u] == ["2026-12-01", "2026-12-02"]
    assert len(u[0]["manifests"]) == 2


def test_ngay_da_co_manifest_vao_silver_thi_khong_gop():
    # Gộp sẽ đọc cả file của manifest đã áp -> append trùng; phải chạy từng manifest còn lại
    done = m("0", "2026-12-01", "SUCCESS")
    todo = [m("1", "2026-12-01"), m("2", "2026-12-01")]
    u = bf.units_of(todo, [done] + todo, by_day=True, rebuild=False)
    assert u == [{"manifest": todo[0]}, {"manifest": todo[1]}]


def test_rebuild_gop_ca_ngay_da_xu_ly():
    done = m("0", "2026-12-01", "SUCCESS")
    todo = [done, m("1", "2026-12-01")]
    u = bf.units_of(todo, todo, by_day=True, rebuild=True)
    assert u == [{"day": "2026-12-01", "manifests": todo}]


def test_trigger_key_khop_silver_state():
    from silver.state import trigger_key

    k = "landing/_manifests/cards/authorizations/ingest_date=2026-12-13/f149948c295b4834.json"
    assert bf.trigger_key(k) == trigger_key(k)


def test_status_uu_tien_ket_cuc_cua_lan_chay():
    assert bf._status_of({"status": "SUCCEEDED", "run": {"status": "SUCCESS"}}) == "SUCCESS"
    assert bf._status_of({"status": "RUNNING", "run": {"status": "RUNNING"}}) == "RUNNING"
    assert bf._status_of({"status": "RUNNING", "orch": {"run_status": "FAILED"}}) == "FAILED"
