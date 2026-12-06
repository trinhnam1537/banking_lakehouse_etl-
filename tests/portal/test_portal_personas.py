"""Portal trên máy chủ: khoá persona bằng FINGRAPH_PERSONAS (repo hạ tầng modules/portal)."""


def test_khoa_persona_khi_deploy(monkeypatch):
    from apps.portal import data as D

    monkeypatch.setenv("FINGRAPH_PERSONAS", "analyst")
    assert list(D.personas()) == ["analyst"]
    monkeypatch.delenv("FINGRAPH_PERSONAS")
    assert set(D.personas()) == {"analyst", "de", "customer"}
