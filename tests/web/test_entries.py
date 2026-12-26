"""Sửa entry YAML trên app: kiểm như CI, ghi có điều kiện, dấu hotfix, đồng bộ lại từ main, CI ghi đè hotfix. Không chạm AWS."""

import pytest

pytest.importorskip("yaml")

from botocore.exceptions import ClientError  # noqa: E402

from apps.web import entries as EN           # noqa: E402
from deploy import config_sync as CS          # noqa: E402

NAME = "cnb_czk_rates"


class FakeTable:
    def __init__(self, item):
        self.item, self.calls = dict(item), []

    def update_item(self, Key, UpdateExpression, ExpressionAttributeNames, ExpressionAttributeValues, ConditionExpression=None, **kw):
        self.calls.append(UpdateExpression)
        if ConditionExpression and self.item.get("config_sha") != ExpressionAttributeValues[":expect"]:
            raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "UpdateItem")
        names, vals = ExpressionAttributeNames, ExpressionAttributeValues
        set_part, _, rem = UpdateExpression.partition(" REMOVE ")
        for pair in set_part[4:].split(", "):
            k, v = pair.split(" = ")
            self.item[names[k]] = vals[v]
        for k in filter(None, rem.split(", ")):
            self.item.pop(names[k], None)


def main_item():
    raw, path = EN.main_entry("src", NAME)
    return {"job_name": NAME, **CS.sourcing_fields(raw, path), "config_origin": "main"}, raw


def test_tim_thay_ban_tren_main():
    raw, path = EN.main_entry("src", NAME)
    assert path == "sourcing_etl/sources/fx/cnb_czk_rates.yml" and raw["name"] == NAME
    assert EN.main_entry("src", "khong_co") is None


def test_yaml_sai_cu_phap_bao_dong():
    with pytest.raises(EN.Invalid) as e:
        EN.parse("name: a\n  bad: [\n")
    assert e.value.errors[0]["line"]


def test_entry_khong_qua_bo_kiem_ci():
    item, raw = main_item()
    bad = EN.dump({**raw, "cdc": {"mode": "cdc9"}})
    with pytest.raises(EN.Invalid) as e:
        EN.check("src", NAME, bad, item)
    assert "cdc" in str(e.value)
    with pytest.raises(EN.Invalid):
        EN.check("src", NAME, EN.dump({**raw, "name": "job_khac"}), item)


def test_hotfix_ghi_dau_va_canh_bao_lich():
    item, raw = main_item()
    t = FakeTable(item)
    text = EN.dump({**raw, "description": "hotfix thu", "schedule": {"enabled": True, "expression": "cron(0 1 * * ? *)"}})
    chk = EN.check("src", NAME, text, item)
    assert chk["changed"] and any("Terraform" in w for w in chk["warnings"]) and any("hotfix thu" in l for l in chk["diff"])
    out = EN.save_hotfix(t, "src", NAME, text, item, "nam", item["config_sha"])
    assert out["origin"] == "hotfix" and t.item["config_origin"] == "hotfix" and t.item["hotfix_by"] == "nam"
    assert t.item["description"] == "hotfix thu" and t.item["config_sha"] == out["sha"]
    v = EN.view("src", NAME, t.item)
    assert v["origin"] == "hotfix" and v["differs"] and v["diff_main"]


def test_hai_nguoi_sua_cung_luc_nguoi_sau_bi_409():
    item, raw = main_item()
    t = FakeTable(item)
    EN.save_hotfix(t, "src", NAME, EN.dump({**raw, "description": "a"}), item, "a", item["config_sha"])
    with pytest.raises(EN.Conflict):
        EN.save_hotfix(t, "src", NAME, EN.dump({**raw, "description": "b"}), item, "b", item["config_sha"])


def test_dong_bo_lai_tu_main_xoa_dau_hotfix():
    item, raw = main_item()
    t = FakeTable(item)
    out = EN.save_hotfix(t, "src", NAME, EN.dump({**raw, "description": "x"}), item, "nam", item["config_sha"])
    EN.resync(t, "src", NAME, dict(t.item), out["sha"])
    assert t.item["config_origin"] == "main" and "hotfix_by" not in t.item and t.item["config_sha"] == item["config_sha"]


def test_sua_trung_main_thi_het_hotfix():
    item, raw = main_item()
    t = FakeTable({**item, "config_origin": "hotfix", "hotfix_by": "a", "config_sha": "khac", "config": "{}"})
    out = EN.save_hotfix(t, "src", NAME, EN.dump(raw), t.item, "nam", "khac")
    assert out["origin"] == "main" and "hotfix_by" not in t.item


def test_policy_chi_cho_cot_cau_hinh():
    from apps.web import workspace as WS

    st = WS.config_policy("fingraph-dev")["Statement"][-1]
    cols = st["Condition"]["ForAllValues:StringEquals"]["dynamodb:Attributes"]
    assert st["Action"] == "dynamodb:UpdateItem" and "config" in cols and "hotfix_by" in cols
    assert "paused" not in cols and "glue_job_name" not in cols


def test_ci_ghi_de_ban_hotfix_va_canh_bao():
    item, raw = main_item()

    class Res:
        def __init__(self, items):
            self.t = FakeTable({})
            self.items = items

        def Table(self, name):
            outer = self

            class T:
                def scan(self, **kw):
                    return {"Items": outer.items}

                def update_item(self, **kw):
                    kw.pop("Key")
                    for it in outer.items:
                        ft = FakeTable(it)
                        ft.update_item(Key=None, **kw)
                        it.clear()
                        it.update(ft.item)
            return T()

    hot = {**item, "config": CS._config_json({**raw, "description": "hotfix"}), "config_sha": "h", "config_origin": "hotfix",
           "hotfix_by": "nam", "hotfix_at": "2026-12-26T00:00:00+00:00"}
    logs = []
    rep = CS.sync("t", {NAME: CS.sourcing_fields(raw, item["config_path"])}, dynamodb=Res([hot]), log=logs.append)
    assert rep.hotfix_reset == [NAME] and rep.updated == [NAME] and any("hotfix" in l for l in logs)
    assert hot["config_origin"] == "main" and "hotfix_by" not in hot
