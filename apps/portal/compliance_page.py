"""Trang Tuân thủ: tổng quan rủi ro AML, sàng lọc cấm vận, gian lận thẻ, đọc từ đồ thị tri thức và gold qua Athena.

Mọi số đi qua persona của người xem (Lake Formation), không có bảng riêng cho trang này.
"""

from __future__ import annotations

from typing import Callable, Optional

import pandas as pd
import streamlit as st

O = "track_a_onto"
BAR = "#257de0"   # một chuỗi số liệu mỗi biểu đồ: một màu, không cần chú giải

SQL_KPI = (f"SELECT (SELECT count(*) FROM {O}.entity WHERE class_iri = 'fin:LaunderingAttempt') AS cases, "
           f"(SELECT count(DISTINCT subject_uid) FROM {O}.triple WHERE predicate_iri = 'fin:involvedIn') AS accounts, "
           f"(SELECT count(*) FROM {O}.entity WHERE source_system = 'opensanctions' "
           f"AND contains(also_types, 'fin:SanctionedEntity')) AS sanctioned, "
           f"(SELECT count(*) FROM {O}.same_as_review) AS review_queue, "
           f"(SELECT count(*) FROM {O}.triple WHERE predicate_iri = 'fin:isDirectlyOwnedBy') AS ownership")
SQL_TYPOLOGY = (f"SELECT ty.label AS typology, count(DISTINCT a.uid) AS cases, "
                f"sum(CAST(element_at(a.attributes, 'n_txn') AS bigint)) AS txn "
                f"FROM {O}.entity a JOIN {O}.triple h ON h.subject_uid = a.uid AND h.predicate_iri = 'fin:hasTypology' "
                f"JOIN {O}.entity ty ON ty.uid = h.object_uid WHERE a.class_iri = 'fin:LaunderingAttempt' GROUP BY 1")
SQL_DAILY = (f"SELECT CAST(valid_from AS date) AS day, count(*) AS cases FROM {O}.entity "
             f"WHERE class_iri = 'fin:LaunderingAttempt' AND valid_from IS NOT NULL GROUP BY 1 ORDER BY 1")
SQL_BANKS = (f"SELECT b.label AS bank, count(DISTINCT i.subject_uid) AS accounts, count(DISTINCT i.object_uid) AS cases "
             f"FROM {O}.triple i JOIN {O}.triple ab ON ab.subject_uid = i.subject_uid AND ab.predicate_iri = 'fin:atBank' "
             f"JOIN {O}.entity b ON b.uid = ab.object_uid WHERE i.predicate_iri = 'fin:involvedIn' "
             f"GROUP BY 1 ORDER BY 2 DESC LIMIT 10")
SQL_REVIEW = (f"SELECT CASE WHEN confidence >= 0.8 THEN '0,8 – 0,9' WHEN confidence >= 0.7 THEN '0,7 – 0,8' "
              f"ELSE '0,6 – 0,7' END AS band, count(*) AS pairs FROM {O}.same_as_review GROUP BY 1")
SQL_FRAUD = ("SELECT rule, n, tp, fp, fn, precision, recall, alert_rate, eval_from, eval_to "
             "FROM track_a_gold.card_rule_eval_summary WHERE level = 'txn' AND severity = 'any'")

RULE_VI = {"MULTI_RULE_2": "Kết hợp ≥ 2 luật", "MULTI_RULE_3": "Kết hợp cả 3 luật", "ANY_RULE": "Bất kỳ luật nào",
           "AMOUNT_SPIKE": "Số tiền tăng đột biến", "NIGHT_HIGH_RISK": "Đêm khuya, nhóm rủi ro cao",
           "VELOCITY_2H": "Nhiều giao dịch trong 2 giờ"}


def _num(df: pd.DataFrame, *cols: str) -> pd.DataFrame:
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def _vn(x) -> str:
    """Số nguyên theo cách viết tiếng Việt: 22.279."""
    return f"{int(x):,}".replace(",", ".")


def _ok(df: Optional[pd.DataFrame]) -> bool:
    return df is not None and not df.empty


def render(query: Callable[[str], Optional[pd.DataFrame]]) -> None:
    st.header("Tuân thủ: rủi ro rửa tiền, cấm vận, gian lận")
    st.caption("Số liệu đọc từ đồ thị tri thức (`track_a_onto`) và tầng gold, theo quyền của bạn. Vụ rửa tiền là bộ IBM AML "
               "tổng hợp; giao dịch thẻ và nhãn gian lận là mô phỏng.")

    k = query(SQL_KPI)
    if _ok(k):
        r = _num(k, *k.columns).iloc[0]
        c = st.columns(5)
        c[0].metric("Vụ rửa tiền ghi nhận", _vn(r["cases"]))
        c[1].metric("Tài khoản liên quan", _vn(r["accounts"]))
        c[2].metric("Đối tượng cấm vận / PEP", _vn(r["sanctioned"]))
        c[3].metric("Cặp trùng tên chờ duyệt", int(r["review_queue"]),
                    help="Khách trùng tên với danh sách cấm vận, độ tin cậy 0,6–0,9: người duyệt quyết định.")
        c[4].metric("Quan hệ sở hữu đã biết", _vn(r["ownership"]))

    st.subheader("Rửa tiền theo kiểu hình")
    t = query(SQL_TYPOLOGY)
    if _ok(t):
        t = _num(t, "cases", "txn").sort_values("cases", ascending=False)
        st.bar_chart(t, x="typology", y="cases", horizontal=True, color=BAR, x_label="Số vụ", y_label="",
                     sort="-cases")
        with st.expander("Bảng số liệu"):
            st.dataframe(t.rename(columns={"typology": "Kiểu hình", "cases": "Số vụ", "txn": "Số giao dịch"}),
                         hide_index=True, width="stretch")
        st.caption("Kiểu hình là khái niệm SKOS trong ontology (`fin:hasTypology`), không phải nhãn tự do của nguồn.")

    left, right = st.columns(2)
    with left:
        st.subheader("Vụ mới theo ngày bắt đầu")
        d = query(SQL_DAILY)
        if _ok(d):
            d = _num(d, "cases")
            st.bar_chart(d, x="day", y="cases", color=BAR, x_label="", y_label="Số vụ")
    with right:
        st.subheader("Ngân hàng có nhiều tài khoản dính vụ nhất")
        b = query(SQL_BANKS)
        if _ok(b):
            b = _num(b, "accounts", "cases")
            st.bar_chart(b, x="bank", y="accounts", horizontal=True, color=BAR, x_label="Số tài khoản", y_label="",
                         sort="-accounts")
            st.caption("Đi theo đồ thị: vụ ← `involvedIn` ← tài khoản → `atBank` → ngân hàng.")

    st.subheader("Sàng lọc cấm vận")
    v = query(SQL_REVIEW)
    if _ok(v):
        v = _num(v, "pairs").sort_values("band", ascending=False)
        st.dataframe(v.rename(columns={"band": "Độ tin cậy", "pairs": "Số cặp chờ duyệt"}), hide_index=True,
                     width="content")
        st.caption("Khớp tự động chỉ khi độ tin cậy ≥ 0,9 (khoá chung); 0,6–0,9 vào hàng đợi, chi tiết ở trang Điều tra AML.")

    st.subheader("Gian lận thẻ: chất lượng luật cảnh báo")
    f = query(SQL_FRAUD)
    if _ok(f):
        f = _num(f, "n", "tp", "fp", "fn", "precision", "recall", "alert_rate")
        f["rule"] = f["rule"].map(lambda x: RULE_VI.get(x, x))
        f = f.sort_values("precision", ascending=False)
        st.dataframe(f[["rule", "tp", "fp", "fn", "precision", "recall", "alert_rate"]].rename(columns={
            "rule": "Luật", "tp": "Bắt đúng", "fp": "Báo nhầm", "fn": "Bỏ sót", "precision": "Báo đúng",
            "recall": "Bắt được", "alert_rate": "Tỉ lệ cảnh báo"}), hide_index=True, width="stretch",
            column_config={c: st.column_config.NumberColumn(format="%.3f") for c in ("Báo đúng", "Bắt được",
                                                                                    "Tỉ lệ cảnh báo")})
        st.caption(f"Đánh giá trên {_vn(f['n'].iloc[0])} giao dịch, {f['eval_from'].iloc[0]} → {f['eval_to'].iloc[0]}. "
                   "Nhãn gian lận sinh theo đúng 3 kiểu luật nhắm tới, nên đây là kiểm khung đánh giá, không phải hiệu "
                   "quả ngoài thực tế.")
