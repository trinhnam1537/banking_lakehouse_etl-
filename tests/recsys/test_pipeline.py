"""Vòng MLOps hằng tuần (recsys/v2/pipeline.py): khi nào chặn, khi nào train, khi nào được duyệt."""

from __future__ import annotations

import pytest

pytest.importorskip("lightgbm")  # import truoc numpy/pandas (Windows)
pytest.importorskip("pandas")

from recsys.v2 import pipeline as P  # noqa: E402

GOOD = {"month": "2023-11-01", "clients": 5900, "prev_clients": 5862, "duplicates": 0, "null_share": 0.0}
STATE = {"last_label_end": "2023-09-01", "scored_month": "2023-10-01"}


def test_chi_train_khi_co_thang_nhan_moi():
    assert P.assess(GOOD, STATE, "2023-10-01")["need_train"]
    assert not P.assess(GOOD, STATE, "2023-09-01")["need_train"]


@pytest.mark.parametrize("bad", [{"duplicates": 3}, {"clients": 4000}, {"null_share": 0.2}, {"month": "2023-09-01"}])
def test_du_lieu_hong_thi_chan(bad):
    r = P.assess({**GOOD, **bad}, STATE, "2023-10-01")
    assert len(r["errors"]) == 1 and not r["need_train"]


class FakeS3:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self, files):
        self.files = files

    def get_object(self, Bucket, Key):
        import io

        if Key not in self.files:
            raise self.exceptions.NoSuchKey()
        return {"Body": io.BytesIO(self.files[Key])}

    def head_object(self, Bucket, Key):
        if Key not in self.files:
            raise KeyError(Key)

    def put_object(self, Bucket, Key, Body, **_):
        self.files[Key] = Body


@pytest.fixture
def s3(monkeypatch, tmp_path):
    import json

    reg = f"{P.RF.REGISTRY_S3}/corebank"
    fake = FakeS3({f"{reg}/CHAMPION": b"old", f"{reg}/new/model.lgb.txt": b"x", f"{reg}/new/model_card.json": b"{}",
                   f"{P.RUNS}/r1/run.json": json.dumps({"run_id": "r1", "status": P.PENDING, "champion": "old",
                                                        "candidate": "new", "map3": [0.01, 0.002, 0.018],
                                                        "checks": {"map3_tot_hon": True}}).encode()})
    (tmp_path / "corebank").mkdir()

    def pull(**_):
        (tmp_path / "corebank" / "CHAMPION").write_bytes(fake.files[f"{reg}/CHAMPION"])

    monkeypatch.setattr(P.RF, "_bucket", lambda _="": (fake, "b"))
    monkeypatch.setattr(P.RF, "pull_registry", pull)
    monkeypatch.setattr(P, "REGISTRY", tmp_path)
    monkeypatch.setattr(P, "_who", lambda: "arn:test")
    monkeypatch.setattr(P, "score", lambda *_: None)
    fake.champion = f"{reg}/CHAMPION"
    return fake


def test_duyet_mot_lan(s3):
    P.approve("r1")
    assert s3.files[s3.champion] == b"new"
    with pytest.raises(SystemExit):        # đã duyệt rồi thì không duyệt lại
        P.approve("r1")


def test_khong_duyet_khi_champion_da_doi(s3):
    s3.files[s3.champion] = b"khac"
    with pytest.raises(SystemExit):
        P.approve("r1")
    assert s3.files[s3.champion] == b"khac"


def test_lui_ve_ban_thieu_file_thi_giu_nguyen(s3):
    with pytest.raises(KeyError):
        P.rollback("r2", "khong-co")
    assert s3.files[s3.champion] == b"old"


def test_email_noi_ro_ket_qua():
    d = {"run_id": "r1", "status": P.PENDING, "champion": "old", "candidate": "new", "map3": [0.01, 0.002, 0.018],
         "checks": {"map3_tot_hon": True, "hieu_chinh": True}}
    assert "approve r1" in P.summary(d)
    d["checks"]["hieu_chinh"] = False
    assert "approve" not in P.summary(d) and "hieu_chinh" in P.summary(d)
    assert "khong train" in P.summary({"run_id": "r2", "status": "da_cham"})


def test_email_canh_bao_khi_mat_do_thi():
    d = {"run_id": "r1", "status": "da_cham", "scored": {"version": "v", "month": "2023-11-01", "clients": 10,
                                                         "fallback": {"popularity": 5}}}
    assert "CANH BAO" in P.summary(d)
    d["scored"]["fallback"] = {"kg": 4, "popularity": 1}
    assert "CANH BAO" not in P.summary(d)
