"""Lý do gợi ý CÓ CẤU TRÚC (docs/ARCHITECTURE-ROLES.md mục 4): thay chuỗi tên đặc trưng SHAP bằng lý do có giá trị
thật, so sánh với tổng thể và với người từng mua, luật đủ điều kiện, và "vì sao KHÔNG" cho sản phẩm bị loại.

Mỗi dòng lý do (bảng track_a_gold.reco_reason):
  reason_type   behaviour | holding | peer_region | rule_pass   (status = shown, gắn với một gợi ý)
                already_held | rule_block | cooldown | low_probability  (status = blocked: trả lời "vì sao không")
  feature, value, population_pct (phân vị trong khách cùng tháng chấm), adopter_median (trung vị của người từng
  mua sản phẩm, tập train), shap, direction, text_vi, evidence_uid / evidence_kind (node trên đồ thị hoặc IRI luật)

Nguyên tắc (có test):
  1. Đặc trưng NHẠY CẢM / bối cảnh (giới tính, tuổi, vùng, tháng trong năm, đặc trưng quận, `product`) không bao giờ
     thành lý do, kể cả khi SHAP lớn. Tỉ trọng SHAP của chúng ghi ở `sensitive_share` để báo cáo.
  2. Trung thực: lý do hành vi chỉ lấy đặc trưng có SHAP > 0 cho ĐÚNG sản phẩm được gợi ý; con số hiển thị là giá
     trị trong dòng đặc trưng.
  3. uid tất định: rec_uid / reason_uid = transforms.onto.ids.make_uid(...) với cùng khoá tự nhiên mà mapping đồ thị
     dùng, nên gold và KG có chung id (agent trích dẫn một id).
"""

from __future__ import annotations

import json
import pathlib
from dataclasses import dataclass
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from transforms.onto import ids

# --------------------------------------------------------------------------------------------- metadata đặc trưng
MONEY, COUNT, MONTHS, RATIO, FLAG = "money", "count", "months", "ratio", "flag"


@dataclass(frozen=True)
class Feat:
    label: str
    fmt: str = MONEY
    kind: str = "behaviour"         # behaviour | holding | context | sensitive
    on_text: str = ""               # cờ = 1
    off_text: str = ""              # cờ = 0 (SHAP > 0 khi KHÔNG có: diễn đạt sự vắng mặt)


FEATURE_META: Dict[str, Feat] = {
    # dòng tiền / số dư (CZK)
    "avg_balance_3m": Feat("số dư bình quân 3 tháng"), "avg_balance": Feat("số dư bình quân tháng"),
    "min_balance_3m": Feat("số dư thấp nhất 3 tháng"), "min_balance": Feat("số dư thấp nhất tháng"),
    "end_balance": Feat("số dư cuối tháng"), "inflow_3m": Feat("tiền vào 3 tháng"), "inflow": Feat("tiền vào trong tháng"),
    "outflow_3m": Feat("tiền ra 3 tháng"), "outflow": Feat("tiền ra trong tháng"),
    "net_flow_3m": Feat("dòng tiền ròng 3 tháng"),
    # số đếm
    "txn_cnt_3m": Feat("số giao dịch 3 tháng", COUNT), "txn_cnt": Feat("số giao dịch trong tháng", COUNT),
    "cash_wd_cnt_3m": Feat("số lần rút tiền mặt 3 tháng", COUNT), "cash_wd_cnt": Feat("số lần rút tiền mặt trong tháng", COUNT),
    "card_wd_cnt_3m": Feat("số lần rút bằng thẻ 3 tháng", COUNT), "card_wd_cnt": Feat("số lần rút bằng thẻ trong tháng", COUNT),
    "n_accounts": Feat("số tài khoản", COUNT), "n_products": Feat("số sản phẩm đang dùng", COUNT),
    "tenure_months": Feat("thời gian gắn bó", MONTHS),
    "inflow_trend": Feat("tiền vào tháng này so với trung bình 3 tháng", RATIO),
    # cờ
    "overdraft_3m": Feat("thấu chi", FLAG, on_text="có thấu chi trong 3 tháng gần nhất",
                         off_text="không thấu chi trong 3 tháng gần nhất"),
    "pension_3m": Feat("lương hưu", FLAG, on_text="nhận lương hưu đều đặn", off_text="chưa nhận lương hưu"),
    # sản phẩm đang giữ (bằng chứng trên đồ thị)
    "has_household": Feat("thanh toán định kỳ", FLAG, "holding"), "has_insurance": Feat("bảo hiểm", FLAG, "holding"),
    "has_loan": Feat("khoản vay", FLAG, "holding"), "has_card_classic": Feat("thẻ classic", FLAG, "holding"),
    "has_card_junior": Feat("thẻ junior", FLAG, "holding"), "has_card_gold": Feat("thẻ vàng", FLAG, "holding"),
    # bối cảnh khu vực: không phải lý do cá nhân
    "district_avg_salary": Feat("lương trung bình khu vực", kind="context"),
    "district_unemployment_96": Feat("thất nghiệp khu vực", RATIO, "context"),
    "district_urban_ratio": Feat("đô thị hoá khu vực", RATIO, "context"),
    "district_inhabitants": Feat("dân số khu vực", COUNT, "context"),
    "district_entrepreneurs_per_1000": Feat("mật độ doanh nghiệp khu vực", RATIO, "context"),
    "moy": Feat("tháng trong năm", COUNT, "context"),
    # nhạy cảm: không bao giờ là lý do
    "age": Feat("độ tuổi", COUNT, "sensitive"), "is_male": Feat("giới tính", FLAG, "sensitive"),
    "region_code": Feat("vùng", COUNT, "sensitive"), "product": Feat("tỉ lệ nền sản phẩm", RATIO, "sensitive"),
}
# Lớp ontology của sản phẩm "đang giữ" (bằng chứng): sản phẩm chào lấy từ ontology, cộng hai sản phẩm chỉ có trong dữ liệu
# Nhóm đặc trưng tương quan mạnh: mỗi nhóm chỉ nêu MỘT lý do (mạnh nhất). Không gom thì "số dư bình quân 3 tháng",
# "số dư thấp nhất 3 tháng", "số dư cuối tháng" cùng xuất hiện, đọc lặp và giả tạo cảm giác có 3 bằng chứng độc lập.
FAMILY = {
    **{f: "balance" for f in ("avg_balance_3m", "avg_balance", "min_balance_3m", "min_balance", "end_balance")},
    **{f: "inflow" for f in ("inflow_3m", "inflow", "inflow_trend")},
    **{f: "outflow" for f in ("outflow_3m", "outflow")},
    **{f: "txn" for f in ("txn_cnt_3m", "txn_cnt")},
    **{f: "cash" for f in ("cash_wd_cnt_3m", "cash_wd_cnt")},
    **{f: "card_wd" for f in ("card_wd_cnt_3m", "card_wd_cnt")},
}
HELD_IRI = {"has_household": "fin:RecurringPayment", "has_insurance": "fin:InsuranceProduct"}

SHOWABLE = {"behaviour", "holding"}
MAX_BEHAVIOUR = 3
# Lý do hành vi phải ĐÓNG GÓP ĐÁNG KỂ: >= 10% tổng SHAP dương của gợi ý và >= 0,02 log-odds. Không có đặc trưng nào
# đạt thì KHÔNG bịa lý do hành vi (chỉ còn lý do đang giữ / luật): đặc trưng nhiễu có SHAP dương rất nhỏ vẫn trung thực
# với mô hình nhưng vô nghĩa với người đọc (đo trên dữ liệu thử: 50% "lý do" số 1 là nhiễu khi không có ngưỡng).
MIN_SHAP_SHARE, MIN_SHAP_ABS = 0.10, 0.02
PEER_MIN_RATIO, PEER_MIN_N = 1.2, 30
REC_KEY = ("client_id", "product", "scored_month", "model_version")


def is_reason_feature(name: str) -> bool:
    f = FEATURE_META.get(name)
    return f is not None and f.kind in SHOWABLE


def fmt_value(name: str, v) -> str:
    f = FEATURE_META.get(name, Feat(name))
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "không có dữ liệu"
    if f.fmt == MONEY:
        return f"{float(v):,.0f} CZK".replace(",", ".")
    if f.fmt == MONTHS:
        return f"{int(round(float(v)))} tháng"
    if f.fmt == RATIO:
        return f"{float(v):.2f}".replace(".", ",") + (" lần" if name == "inflow_trend" else "")
    if f.fmt == FLAG:
        return "có" if float(v) >= 0.5 else "không"
    return f"{int(round(float(v)))}"


# --------------------------------------------------------------------------------------------- uid tất định
def rec_uid(domain: str, client_id, product: str, scored_month, model_version: str) -> str:
    nk = ids.natural_key(REC_KEY, [client_id, product, scored_month, model_version])
    return ids.make_uid("fin:Recommendation", domain, nk)


def reason_uid(domain: str, client_id, product: str, scored_month, model_version: str, ordinal: int) -> str:
    nk = ids.natural_key(REC_KEY + ("ordinal",), [client_id, product, scored_month, model_version, ordinal])
    return ids.make_uid("fin:Reason", domain, nk)


def customer_uid(domain: str, client_id) -> str:
    return ids.make_uid("fin:Customer", domain, ids.natural_key(["client_id"], [client_id]))


def region_uid(domain: str, region: str) -> str:
    return ids.make_uid("fin:Region", domain, ids.natural_key(["region"], [region]))


# --------------------------------------------------------------------------------------------- hồ sơ người từng mua
def adopter_profile(ds, split: str = "train") -> Dict[str, Dict[str, float]]:
    """{mã sản phẩm: {đặc trưng hành vi: trung vị ở tháng chụp TRƯỚC khi mua}} trên tập `split` (dòng nhãn = 1)."""
    d = ds.split(split)
    feats = [f for f in ds.features if f in FEATURE_META and FEATURE_META[f].kind == "behaviour"]
    out = {}
    for c in ds.domain.codes:
        pos = d[(d[ds.domain.label_prefix + c].fillna(0) > 0) & d[f"elig_{c}"].astype(bool)]
        out[c] = {f: float(pos[f].median()) for f in feats if len(pos) and pos[f].notna().any()}
        out[c]["_n"] = float(len(pos))
    return out


def save_profile(profile: Dict, path: pathlib.Path) -> None:
    path.write_text(json.dumps(profile, ensure_ascii=False, indent=1), encoding="utf-8")


def load_profile(path: pathlib.Path) -> Optional[Dict]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


# --------------------------------------------------------------------------------------------- sinh lý do
def _percentiles(d: pd.DataFrame, cols: List[str]) -> Dict[str, np.ndarray]:
    """Phân vị (0..100) của từng giá trị trong chính tháng chấm: '% khách có giá trị THẤP hơn'."""
    out = {}
    for c in cols:
        v = pd.to_numeric(d[c], errors="coerce")
        out[c] = (v.rank(pct=True, method="average") * 100).to_numpy()
    return out


def _behaviour_text(name: str, v, pct: float, adopter: Optional[float], product_label: str) -> (str, str):
    f = FEATURE_META[name]
    if f.fmt == FLAG:
        on = float(v or 0) >= 0.5
        return (f.on_text if on else f.off_text) or f"{f.label}: {'có' if on else 'không'}", "present" if on else "absent"
    high = pct >= 50
    cmp = f"cao hơn {pct:.0f}% khách" if high else f"thấp hơn {100 - pct:.0f}% khách"
    text = f"{f.label[0].upper() + f.label[1:]} {fmt_value(name, v)}, {cmp}"
    if adopter is not None and not np.isnan(adopter):
        text += f"; người từng dùng {product_label.lower()} có trung vị {fmt_value(name, adopter)}"
    return text, "high" if high else "low"


def explain(ds, d: pd.DataFrame, model, picked: List[List[int]], P: np.ndarray, status: Dict[str, np.ndarray],
            profile: Optional[Dict] = None, region_col: str = "region") -> pd.DataFrame:
    """Sinh bảng lý do cho các dòng `d` (một dòng = một khách ở tháng chấm).

    picked[i] = chỉ số sản phẩm ĐƯỢC gợi ý (theo thứ hạng) cho dòng i.
    status = {"held", "rule_fail", "cooldown", "low_p"}: ma trận (n, K) bool lý do bị loại, dùng cho dòng blocked."""
    dom = ds.domain
    codes, prods = dom.codes, dom.products
    version = model.meta.get("version", "")
    fcols = model.fcols
    feats_pct = [f for f in fcols if f in FEATURE_META and FEATURE_META[f].kind == "behaviour" and f in d]
    pct = _percentiles(d, feats_pct)
    sens_idx = [k for k, f in enumerate(fcols) if FEATURE_META.get(f, Feat(f, kind="context")).kind not in SHOWABLE]
    rules_by_code: Dict[str, list] = {}
    for r in dom.rules:
        rules_by_code.setdefault(r.code, []).append(r)
    # tỉ lệ đang dùng sản phẩm theo vùng vs toàn bộ, tính trên chính tháng chấm (bằng chứng: node vùng trên KG)
    peer = {}
    if region_col in d:
        for c in codes:
            col = f"has_{c}"
            if col in d:
                g = d.groupby(region_col)[col].agg(["mean", "size"])
                peer[c] = (g, float(d[col].mean()))

    ids_ = d[ds.id_col].astype(str).to_numpy()
    month = d[ds.month_col].astype(str).to_numpy()
    rows: List[dict] = []
    # SHAP theo thứ hạng (một lần predict_contrib cho mỗi vị trí hạng)
    max_k = max((len(p) for p in picked), default=0)
    shap_by_rank = []
    for r in range(max_k):
        idx = np.array([p[r] if r < len(p) else 0 for p in picked])
        shap_by_rank.append(model.shap(ds, d, idx))

    for i in range(len(d)):
        cid, sm = ids_[i], month[i]
        for r, j in enumerate(picked[i]):
            code, prod = codes[j], prods[j]
            C = shap_by_rank[r][i]
            ruid = rec_uid(dom.name, cid, code, sm, version)
            out = []
            # 1. hành vi: SHAP > 0, không nhạy cảm, lớn nhất trước
            floor = max(MIN_SHAP_ABS, MIN_SHAP_SHARE * float(C[C > 0].sum()))
            beh, fams = [], set()
            for k in np.argsort(-C):
                name = fcols[k]
                if C[k] < floor or len(beh) >= MAX_BEHAVIOUR:
                    break
                if FEATURE_META.get(name, Feat("", kind="context")).kind != "behaviour":
                    continue
                fam = FAMILY.get(name, name)
                if fam in fams:          # cùng nhóm với lý do đã chọn: bỏ (đã có lý do mạnh hơn cùng ý)
                    continue
                fams.add(fam)
                beh.append((name, C[k]))
            for name, s in beh:
                v = d[name].iat[i]
                pc = float(pct[name][i]) if name in pct else float("nan")
                adopter = (profile or {}).get(code, {}).get(name)
                text, direction = _behaviour_text(name, v, pc, adopter, prod.label_vi)
                out.append({"reason_type": "behaviour", "feature": name, "value": _num(v), "population_pct": pc,
                            "adopter_median": adopter, "shap": float(s), "direction": direction, "text_vi": text,
                            "evidence_uid": None, "evidence_kind": None})
            # 2. đang giữ sản phẩm khác (SHAP > 0, giá trị = 1): bằng chứng là lớp sản phẩm trên đồ thị
            for k in np.argsort(-C):
                name = fcols[k]
                if C[k] <= 0 or FEATURE_META.get(name, Feat("", kind="x")).kind != "holding" or not _num(d[name].iat[i]):
                    continue
                held = name[len("has_"):]
                iri = next((p.iri for p in prods if p.code == held), HELD_IRI.get(name))
                out.append({"reason_type": "holding", "feature": name, "value": 1.0, "population_pct": None,
                            "adopter_median": None, "shap": float(C[k]), "direction": "present",
                            "text_vi": f"Đang dùng {FEATURE_META[name].label}",
                            "evidence_uid": ids.product_uid(iri) if iri else None, "evidence_kind": "held_product"})
                break
            # 3. so với vùng (bối cảnh, chỉ khi chênh rõ và đủ mẫu)
            if code in peer and region_col in d:
                g, base = peer[code]
                reg = d[region_col].iat[i]
                if reg in g.index and base > 0:
                    rate, n = float(g.at[reg, "mean"]), int(g.at[reg, "size"])
                    if n >= PEER_MIN_N and rate / base >= PEER_MIN_RATIO:
                        out.append({"reason_type": "peer_region", "feature": f"has_{code}", "value": rate,
                                    "population_pct": None, "adopter_median": base, "shap": None, "direction": "high",
                                    "text_vi": f"Khách cùng vùng {reg} dùng {prod.label_vi.lower()} nhiều gấp "
                                               f"{rate / base:.1f} lần mức chung".replace(".", ","),
                                    "evidence_uid": region_uid(dom.name, reg), "evidence_kind": "region"})
            # 4. qua luật đủ điều kiện (từ ontology). Luật trên đặc trưng NHẠY CẢM (vd tuổi của thẻ junior) vẫn ÁP,
            # nhưng không nêu làm lý do chào (đo 12-05: 309 dòng "đủ điều kiện: 25-60 tuổi" bị bộ đánh giá bắt).
            for rule in rules_by_code.get(code, []):
                v = d[rule.feature].iat[i] if rule.feature in d else None
                shown = FEATURE_META.get(rule.feature, Feat(rule.feature)).kind != "sensitive"
                if not shown:
                    continue
                is_flag = FEATURE_META.get(rule.feature, Feat(rule.feature)).fmt == FLAG   # cờ 0/1: câu luật đã đủ nghĩa
                out.append({"reason_type": "rule_pass", "feature": rule.feature, "value": _num(v),
                            "population_pct": None, "adopter_median": None, "shap": None, "direction": "pass",
                            "text_vi": f"Đủ điều kiện: {rule.text_vi}" + ("" if is_flag else
                                                                         f" (hiện {fmt_value(rule.feature, v)})"),
                            "evidence_uid": rule.id, "evidence_kind": "rule"})
            for o, x in enumerate(out, 1):
                rows.append({"domain": dom.name, "client_id": cid, "rec_uid": ruid, "product": code, "scored_month": sm,
                             "model_version": version, "ordinal": o, "status": "shown",
                             "reason_uid": reason_uid(dom.name, cid, code, sm, version, o), **x})
        # 5. vì sao KHÔNG: mọi sản phẩm không được gợi ý, kèm lý do bị loại đầu tiên theo thứ tự chính sách
        chosen = set(picked[i])
        for j, code in enumerate(codes):
            if j in chosen:
                continue
            o = 100 + j
            base = {"domain": dom.name, "client_id": cid, "rec_uid": None, "product": code, "scored_month": sm,
                    "model_version": version, "ordinal": o, "status": "blocked", "population_pct": None,
                    "adopter_median": None, "shap": None, "reason_uid": reason_uid(dom.name, cid, code, sm, version, o)}
            label = prods[j].label_vi
            if status["held"][i, j]:
                rows.append({**base, "reason_type": "already_held", "feature": f"has_{code}", "value": 1.0,
                             "direction": "held", "text_vi": f"Khách đã có {label.lower()}",
                             "evidence_uid": ids.product_uid(prods[j].iri), "evidence_kind": "held_product"})
            elif status["rule_fail"][i, j]:
                for rule in rules_by_code.get(code, []):
                    v = d[rule.feature].iat[i] if rule.feature in d else None
                    if rule.passes(v):
                        continue
                    shown = FEATURE_META.get(rule.feature, Feat(rule.feature)).kind != "sensitive"
                    rows.append({**base, "reason_type": "rule_block", "feature": rule.feature, "value": _num(v),
                                 "direction": "fail",
                                 "text_vi": f"Chưa đủ điều kiện {label.lower()}: cần {rule.text_vi}"
                                            + (f" (hiện {fmt_value(rule.feature, v)})"
                                               if shown and FEATURE_META.get(rule.feature, Feat(rule.feature)).fmt != FLAG
                                               else ""),
                                 "evidence_uid": rule.id, "evidence_kind": "rule"})
                    break
            elif status["cooldown"][i, j]:
                rows.append({**base, "reason_type": "cooldown", "feature": None, "value": None, "direction": "wait",
                             "text_vi": f"Khách vừa phản hồi về {label.lower()}: đang trong thời gian chờ, chưa chào lại",
                             "evidence_uid": None, "evidence_kind": None})
            elif not status["low_p"][i, j]:
                # đủ điều kiện, đủ ngưỡng nhưng xếp sau các gợi ý đã chọn (chỉ chào top-k)
                rows.append({**base, "reason_type": "lower_rank", "feature": None, "value": float(P[i, j]),
                             "direction": "lower",
                             "text_vi": f"{label} có khả năng quan tâm {P[i, j]:.1%} nhưng giá trị kỳ vọng thấp hơn các "
                                        "gợi ý đã chọn".replace(".", ","),
                             "evidence_uid": None, "evidence_kind": None})
            else:
                rows.append({**base, "reason_type": "low_probability", "feature": None, "value": float(P[i, j]),
                             "direction": "low",
                             "text_vi": f"Khả năng quan tâm {label.lower()} chỉ {P[i, j]:.1%}, dưới ngưỡng chào "
                                        f"{dom.min_p_show:.1%}".replace(".", ","),
                             "evidence_uid": None, "evidence_kind": None})
    out = pd.DataFrame(rows)
    if len(out):
        out["population_pct"] = pd.to_numeric(out["population_pct"], errors="coerce")
    return out


def sensitive_share(C: np.ndarray, fcols: List[str]) -> np.ndarray:
    """Tỉ trọng |SHAP| của đặc trưng không được phép làm lý do (nhạy cảm + bối cảnh) trên tổng |SHAP|, theo dòng."""
    mask = np.array([FEATURE_META.get(f, Feat(f, kind="context")).kind not in SHOWABLE for f in fcols])
    tot = np.abs(C).sum(1)
    return np.where(tot > 0, np.abs(C[:, mask]).sum(1) / np.maximum(tot, 1e-12), 0.0)


def headline(reasons: pd.DataFrame, rec: str, product_label: str) -> str:
    """Câu tóm tắt: sản phẩm + lý do mạnh nhất (hành vi > đang giữ > vùng)."""
    r = reasons[(reasons.rec_uid == rec) & (reasons.status == "shown")]
    for t in ("behaviour", "holding", "peer_region"):
        x = r[r.reason_type == t]
        if len(x):
            return f"{product_label}: {x.iloc[0].text_vi[0].lower() + x.iloc[0].text_vi[1:]}"
    return product_label


def _num(v):
    try:
        f = float(v)
        return None if np.isnan(f) else f
    except (TypeError, ValueError):
        return None
