"""Transform có trong code nhưng hạ tầng chưa tạo Glue job thì không hiện ở Workspace (nút Chạy sẽ hỏng). Không chạm AWS."""

from apps.web import workspace as WS


class Pages:
    def __init__(self, names):
        self.names = names

    def paginate(self):
        yield {"Jobs": [{"Name": n} for n in self.names]}


class Glue:
    def __init__(self, names=None, fail=False):
        self.names, self.fail = names or [], fail

    def get_paginator(self, op):
        assert op == "get_jobs"
        if self.fail:
            raise RuntimeError("AccessDenied")
        return Pages(self.names)


def test_an_transform_chua_co_glue_job():
    ts = ["gold.aml_detect", "gold.iceberg_maintenance"]
    have = [WS.transform_job("gold.aml_detect")]
    assert WS.live_transforms(Glue(have), ts) == ["gold.aml_detect"]


def test_khong_doc_duoc_danh_sach_job_thi_khong_loc():
    ts = ["gold.aml_detect", "gold.iceberg_maintenance"]
    assert WS.live_transforms(Glue(fail=True), ts) == ts
