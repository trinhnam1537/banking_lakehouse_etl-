"""Trang "Gợi ý trên Santander": kết quả đánh giá offline của champion Santander và số liệu dữ liệu thật.

Santander chưa có bảng gợi ý phục vụ từng khách (chưa chấm tháng mới nhất), nên trang chỉ để xem kết quả:
- đánh giá: recsys/v2/reports/santander/offline.json (có sẵn trong image, sinh bởi `python -m recsys.v2.run evaluate --domain santander`);
- dữ liệu: track_a_pretrain.uc2_next_product_santander_stats qua Athena (persona analyst).
Gỡ trang: xoá file này, route /api/santander trong main.py, pages/santander.tsx và mục menu."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

REPORT = Path(__file__).resolve().parents[2] / "recsys" / "v2" / "reports" / "santander" / "offline.json"
STATS_TABLE = "track_a_pretrain.uc2_next_product_santander_stats"
SQL_MONTHS = (f"SELECT month, max(clients) AS clients, max(labeled) AS labeled, max(buyers) AS buyers, sum(added) AS added "
              f"FROM {STATS_TABLE} GROUP BY 1 ORDER BY 1")
SQL_PRODUCTS = f"SELECT product, sum(added) AS added FROM {STATS_TABLE} GROUP BY 1 ORDER BY 2 DESC"

PRODUCTS = {
    "ahor": "Tài khoản tiết kiệm", "aval": "Bảo lãnh", "cco": "Tài khoản thanh toán", "cder": "Tài khoản phái sinh",
    "cno": "Tài khoản nhận lương", "ctju": "Tài khoản trẻ em", "ctma": "Tài khoản Más particular", "ctop": "Tài khoản particular",
    "ctpp": "Tài khoản particular Plus", "deco": "Tiền gửi ngắn hạn", "deme": "Tiền gửi trung hạn", "dela": "Tiền gửi dài hạn",
    "ecue": "Tài khoản điện tử", "fond": "Quỹ đầu tư", "hip": "Vay mua nhà", "plan": "Quỹ hưu trí", "pres": "Vay cá nhân",
    "reca": "Nộp thuế", "tjcr": "Thẻ tín dụng", "valo": "Chứng khoán", "viv": "Tài khoản nhà ở", "nomina": "Trả lương",
    "nom_pens": "Trả lương hưu", "recibo": "Ghi nợ tự động",
}
MODELS = {
    "v2 (xep theo calibrated, champion)": ("Mô hình của nhóm (v2, champion)", "LightGBM đa nhiệm, xác suất đã hiệu chỉnh"),
    "v2 (xep theo raw, so sanh)": ("v2, chưa hiệu chỉnh", "Cùng mô hình, xếp theo điểm thô"),
    "kaggle_multiclass": ("Cách làm kiểu Kaggle", "Softmax chỉ trên khách có mua: công thức của các bài đầu bảng"),
    "repeat": ("Gợi ý lại thứ từng giữ", "Luật đơn giản: sản phẩm vừa bỏ hoặc từng có"),
    "popularity": ("Phổ biến nhất", "Sản phẩm được thêm nhiều nhất"),
    "random (trong san pham du dieu kien, TB 50 lan)": ("Ngẫu nhiên", "Chọn ngẫu nhiên trong sản phẩm đủ điều kiện"),
}
SEGMENTS = {"phan khuc": "Phân khúc", "hoat dong": "Hoạt động", "tuoi": "Tuổi", "gioi tinh": "Giới tính"}
FEATURES = {"own_since": "Bỏ sản phẩm này từ bao lâu", "product": "Loại sản phẩm", "own_cnt": "Số tháng từng giữ sản phẩm",
            "relation_type_code": "Loại quan hệ với ngân hàng", "seniority_months": "Thâm niên", "age": "Tuổi",
            "join_channel_code": "Kênh gia nhập", "prev_relation_type_code": "Loại quan hệ tháng trước", "is_active": "Đang hoạt động",
            "n_held_lag1": "Số sản phẩm đang giữ tháng trước", "own_lag1": "Giữ sản phẩm này tháng trước"}
CAMPAIGN_PRODUCTS = ("tjcr", "nomina", "nom_pens", "cno", "recibo", "ecue")
MIN_POSITIVES = 10          # dưới ngưỡng này chỉ số theo sản phẩm không đáng tin (RECSYS-SANTANDER.md mục 6.3)


def _f(v: Any) -> Optional[float]:
    """Số hoặc None; NaN / vô cực (sản phẩm không có lượt thêm nào trong tập kiểm tra) thành None để JSON hợp lệ."""
    try:
        f = None if v in (None, "") else float(v)
    except (TypeError, ValueError):
        return None
    return f if f is not None and math.isfinite(f) else None


def _label(code: str) -> str:
    return PRODUCTS.get(code, code)


def summarize(r: Dict[str, Any]) -> Dict[str, Any]:
    """Rút báo cáo offline (khoảng 200 KB) về phần trang cần; thứ tự mô hình giữ như báo cáo."""
    at7 = {x["model"]: x for x in r.get("ranking_at7", [])}
    ranking = []
    for x in r.get("ranking", []):
        name, note = MODELS.get(x["model"], (x["model"], ""))
        ranking.append({"key": x["model"], "model": name, "note": note, "champion": "champion" in x["model"],
                        "hit1": _f(x.get("hit@1")), "map3": _f(x.get("map@3")), "recall3": _f(x.get("recall@3")),
                        "map7": _f(at7.get(x["model"], {}).get("map@7")), "map7_all": _f(at7.get(x["model"], {}).get("map@7_all"))})
    champ = next((k for k in r.get("bootstrap", {}) if "champion" in k), None)
    boot = r.get("bootstrap", {}).get(champ, {}) if champ else {}
    vs = {k: {"diff": _f(v[0]), "lo": _f(v[1]), "hi": _f(v[2])} for k, v in boot.items() if isinstance(v, list) and len(v) == 3}
    cal = r.get("calibration", {})
    products = []
    for p in r.get("per_product", []):
        c = cal.get(p["product"], {})
        products.append({"code": p["product"], "label": _label(p["product"]), "positives": int(p.get("pos") or 0),
                         "rate": _f(p.get("rate")), "auc": _f(p.get("roc_auc")), "lift1": _f(p.get("lift@1%")),
                         "recall5": _f(p.get("recall@5%")), "ece_before": _f(c.get("before", {}).get("ece")),
                         "ece_after": _f(c.get("after", {}).get("ece")), "reliable": int(p.get("pos") or 0) >= MIN_POSITIVES})
    products.sort(key=lambda p: -p["positives"])
    campaign = []
    for code in CAMPAIGN_PRODUCTS:
        top = next((t for t in r.get("campaign", {}).get(code, []) if t.get("top") == "1%"), None)
        if top:
            campaign.append({"code": code, "label": _label(code), "contacts": int(top["contacts"]), "conversions": int(top["conversions"]),
                             "random": _f(top.get("random_conversions")), "lift": _f(top.get("lift"))})
    segments = [{"dimension": SEGMENTS.get(dim, dim), "segment": s.get("segment"), "rows": s.get("rows"),
                 "hit1": _f(s.get("hit@1")), "map3": _f(s.get("map@3"))}
                for dim, v in r.get("segments", {}).items() for s in (v.get("rows", []) if isinstance(v, dict) else [])]
    imp = sorted(r.get("importance", {}).items(), key=lambda kv: -kv[1])[:8]
    el = r.get("eligibility", {})
    return {"model_version": r.get("model_version"), "test_months": r.get("test_months", []), "n_test": r.get("n_test"),
            "buyers": el.get("rows"), "mean_eligible": _f(el.get("mean_eligible")), "mean_positive": _f(el.get("mean_positive")),
            "random_hit1": _f(el.get("random_hit1_expected")), "baseline": r.get("bootstrap_vs"), "vs_baseline": vs,
            "ranking": ranking, "products": products, "campaign": campaign, "segments": segments,
            "importance": [{"feature": FEATURES.get(k, k), "share": _f(v)} for k, v in imp]}


def load_report(path: Path = REPORT) -> Optional[Dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def page(q: Callable[..., List[Dict[str, Any]]], report: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Báo cáo luôn có (đi theo image); số liệu dữ liệu từ Athena, lỗi thì trang vẫn hiện phần đánh giá."""
    r = report if report is not None else load_report()
    out: Dict[str, Any] = {"ready": r is not None, "eval": summarize(r) if r else None, "months": [], "added": [], "data_error": None}
    try:
        out["months"] = [{"month": str(m["month"])[:10], "clients": _f(m.get("clients")), "buyers": _f(m.get("buyers")),
                          "added": _f(m.get("added"))} for m in q(SQL_MONTHS)]
        out["added"] = [{"code": p["product"], "label": _label(p["product"]), "added": _f(p.get("added"))} for p in q(SQL_PRODUCTS)]
    except Exception as e:      # noqa: BLE001 - quyền / bảng chưa có: vẫn trả phần đánh giá
        out["data_error"] = str(e)[:200]
    return out
