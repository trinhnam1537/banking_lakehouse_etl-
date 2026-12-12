"""FinGraph Portal (streamlit run apps/portal/app.py): mỗi persona là một role AWS, phân quyền dữ liệu do Lake Formation quyết."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from apps.portal import auth as A  # noqa: E402
from apps.portal import data as D  # noqa: E402
from apps.portal import reco as RC  # noqa: E402

st.set_page_config(page_title="FinGraph Portal", page_icon="🏦", layout="wide")


# ------------------------------------------------------------------ đăng nhập (chạy TRƯỚC mọi thứ khác)

def sign_in() -> A.User:
    """Trả về người đang đăng nhập, hoặc vẽ trang đăng nhập rồi dừng. Không có cấu hình đăng nhập trên máy chủ thì dừng hẳn."""
    if not A.required():
        return A.LOCAL
    try:
        configured = "auth" in st.secrets
    except Exception:  # noqa: BLE001  (không có secrets.toml)
        configured = False
    if not configured:
        st.error("Cổng chưa được cấu hình đăng nhập. Hãy báo quản trị hệ thống.")
        st.stop()
    if not st.user.is_logged_in:
        _, mid, _ = st.columns([1, 1.2, 1])
        with mid.container(border=True):
            st.title("🏦 FinGraph")
            st.write("Cổng dữ liệu cho nhân viên ngân hàng.")
            if st.button("Đăng nhập", type="primary", width="stretch"):
                st.login()
            st.caption("Dùng tài khoản nội bộ và mã xác thực trên điện thoại. Chưa có tài khoản: liên hệ quản trị hệ thống.")
        st.stop()
    user, why = A.evaluate(st.user.to_dict())
    if user is None:
        st.warning("Phiên đăng nhập đã hết hạn." if why == "expired" else
                   "Tài khoản của bạn chưa được cấp quyền dùng cổng này. Hãy liên hệ quản trị hệ thống.")
        if st.button("Đăng nhập lại"):
            st.logout()
        st.stop()
    if st.session_state.get("_signed_in") != user.id:
        st.session_state["_signed_in"] = user.id
        A.audit(user, "login", groups=sorted(user.groups))
    return user


USER = sign_in()


@st.cache_resource
def ai_quota() -> A.DailyQuota:
    return A.DailyQuota(int(os.environ.get("FINGRAPH_AI_DAILY_LIMIT", "30")))


# ------------------------------------------------------------------ phiên làm việc theo persona

@st.cache_resource(show_spinner=False)
def session_for(profile: str):
    import boto3

    return boto3.Session(profile_name=profile, region_name=D.REGION)


@st.cache_data(ttl=600, show_spinner="Đang lấy dữ liệu…")
def q(profile: str, workgroup: str, sql: str, max_rows: int = 1000) -> pd.DataFrame:
    return pd.DataFrame(D.run_sql(session_for(profile), workgroup, sql, max_rows=max_rows))


def query(p: D.Persona, sql: str, max_rows: int = 1000) -> pd.DataFrame | None:
    try:
        return q(p.profile, p.workgroup, sql, max_rows)
    except D.QueryError as e:
        st.warning(str(e))
    except Exception as e:  # credential hết hạn, mạng…
        st.error(f"Chưa lấy được dữ liệu, hãy tải lại trang sau ít phút. ({type(e).__name__}: {str(e)[:200]})")
    return None


@st.cache_data(ttl=300, show_spinner="Đang lấy gợi ý…")
def reco_view(persona_key: str, client_id: str) -> dict:
    """Một bộ gợi ý cho mọi trang nhân viên: Reco API, hoặc bảng gold khi chạy máy cá nhân."""
    p = PERSONAS[persona_key]
    labels = {c: D.PRODUCTS[c][1] for c in D.RECO_PRODUCTS}
    api = D.reco_api(p)
    if api is not None:
        return RC.from_api(api, client_id, labels).to_dict()
    rows = D.run_sql(session_for(p.profile), p.workgroup, D.sql_reco_client(client_id))
    why = D.run_sql(session_for(p.profile), p.workgroup, D.sql_reco_reasons(client_id))
    return RC.from_tables(rows, why, client_id, labels).to_dict()


@st.cache_data(ttl=600, show_spinner=False)
def past_events(persona_key: str) -> list:
    return D.reco_event_log(PERSONAS[persona_key]).read()


@st.cache_data(ttl=300, show_spinner=False)
def reco_health(persona_key: str) -> dict | None:
    api = D.reco_api(PERSONAS[persona_key])
    return api.health() if api is not None else None


def page_ops():
    from apps.portal import ops_page

    p = D.ops_persona()
    ops_page.render(lambda sql: query(p, sql), session_for(p.profile), D.PREFIX, lambda: reco_health(P.key))


@st.cache_data(ttl=900, show_spinner="Đang tải danh sách khách…")
def _cards(profile: str, workgroup: str) -> dict:
    try:
        rows = D.run_sql(session_for(profile), workgroup, D.SQL_CUSTOMER_CARDS, max_rows=D.CAMPAIGN_MAX)
    except D.QueryError as e:      # chưa có bảng: nhớ luôn kết quả rỗng, không hỏi lại Athena ở mỗi lần bấm
        print(f"[cards] {e}", flush=True)
        return {}
    return {str(r["client_id"]): r for r in rows}


def customer_cards() -> dict:
    """client_id -> thẻ nhận diện. Chưa có bảng hay lỗi thì trả rỗng: các trang vẫn chạy bằng mã khách."""
    try:
        return _cards(P.profile, P.workgroup)
    except Exception as e:  # noqa: BLE001
        print(f"[cards] {type(e).__name__}: {str(e)[:200]}", flush=True)
        return {}


def with_identity(df: pd.DataFrame, col: str = "Mã khách") -> pd.DataFrame:
    """Thêm tên đã che và số tài khoản cạnh mã khách trong các bảng danh sách."""
    cards = customer_cards()
    if df.empty or not cards:
        return df
    ids = df[col].astype(str)
    out = df.copy()
    out.insert(out.columns.get_loc(col), "Khách hàng", [cards.get(i, {}).get("display_name") for i in ids])
    out.insert(out.columns.get_loc(col), "Số tài khoản", [cards.get(i, {}).get("account_no") for i in ids])
    return out


def pick_client() -> str | None:
    """Chọn khách dùng chung cho các trang: đổi trang vẫn giữ khách đang làm việc."""
    st.session_state.setdefault("_cid", st.session_state.get("client", "2"))
    cards = customer_cards()
    if cards:
        if st.session_state["_cid"] not in cards:
            st.session_state["_cid"] = next(iter(cards))
        cid = st.selectbox("Khách hàng", list(cards), key="_cid", format_func=lambda c: D.customer_label(cards.get(c), c),
                           help="Gõ tên, số tài khoản hoặc mã khách để tìm. Tên được che một phần theo quy định bảo vệ dữ liệu.")
        st.session_state["client"] = cid
        c = cards[cid]
        st.caption(" · ".join(x for x in (c.get("district_name"), f"mở tài khoản {str(c['account_opened'])[:10]}"
                                          if c.get("account_opened") else None) if x))
        return cid
    cid = st.text_input("Mã khách", key="_cid", max_chars=9).strip()
    if not (cid.isascii() and cid.isdigit()):
        st.info("Nhập mã khách bằng số, ví dụ 2 hoặc 874.")
        return None
    st.session_state["client"] = cid = str(int(cid))
    return cid


def num(df: pd.DataFrame, cols) -> pd.DataFrame:
    for c in cols:
        if c in df:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


PERSONAS = D.personas()
with st.sidebar:
    st.title("🏦 FinGraph")
    key = (st.radio("Vai trò", list(PERSONAS), format_func=lambda k: PERSONAS[k].label) if len(PERSONAS) > 1
           else next(iter(PERSONAS)))
    P = PERSONAS[key]
    try:
        ident = session_for(P.profile).client("sts").get_caller_identity()["Arn"].split("/")[-2]
    except Exception as e:
        st.error("Cổng chưa đăng nhập được vào kho dữ liệu. Hãy báo quản trị hệ thống." if D.locked() else
                 f"Chưa có credential cho `{P.profile}`: chạy docs/iam/assume-all.ps1 (repo hạ tầng).")
        st.caption(str(e)[:160])
        st.stop()


# ------------------------------------------------------------------ trang

def page_overview():
    st.header("Danh mục dữ liệu")
    st.write("Các bảng bạn được phép đọc. Dùng tên bảng ở đây cho trang Truy vấn SQL.")
    try:
        t = pd.DataFrame(D.visible_tables(session_for(P.profile)))
    except Exception as e:
        st.error(str(e)[:300])
        return
    if t.empty:
        st.info("Không thấy bảng nào.")
        return
    c1, c2 = st.columns(2)
    c1.metric("Database", t["database"].nunique())
    c2.metric("Bảng", len(t))
    st.dataframe(t, width="stretch", hide_index=True)
    if P.ops:
        st.subheader("Lần chạy Glue gần nhất")
        try:
            runs = pd.DataFrame(D.glue_job_runs(session_for(P.profile)))
            if not runs.empty:
                bad = (runs["state"] == "FAILED").sum()
                st.metric("Lần chạy lỗi (trong danh sách)", int(bad))
                st.dataframe(runs, width="stretch", hide_index=True)
        except Exception as e:
            st.warning(str(e)[:300])


def page_customer360():
    st.header("Khách hàng 360")
    cid = pick_client()
    if cid is None:
        return
    h = query(P, D.sql_client_history(cid))
    if h is None:
        return
    if h.empty:
        st.info(f"Không có khách mang mã {cid}. Kiểm tra lại mã khách.")
        return
    r = h.iloc[-1].to_dict()
    c = st.columns(5)
    c[0].metric("Dữ liệu đến tháng", str(r["month"])[:7])
    c[1].metric("Tuổi / giới", f"{r['age']} / {'Nam' if r['gender'] == 'M' else 'Nữ'}")
    c[2].metric("Vùng", r["region"])
    c[3].metric("Số tháng gắn bó", r["tenure_months"])
    c[4].metric("Số dư (CZK)", f"{float(r['end_balance'] or 0):,.0f}")
    owned = [n for p, (f, n) in D.PRODUCTS.items() if str(r.get(f)).lower() in ("true", "1")]
    st.write("**Đã từng sử dụng:** " + (", ".join(owned) if owned else "chưa có sản phẩm nào"))

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Số dư cuối tháng (CZK)")
        h = num(h, ["end_balance", "inflow", "outflow"])
        h["month"] = h["month"].astype(str).str[:7]
        h = h.rename(columns={"end_balance": "Số dư", "inflow": "Tiền vào", "outflow": "Tiền ra"}).set_index("month")
        st.line_chart(h[["Số dư"]], height=220)
        st.subheader("Dòng tiền 24 tháng gần nhất (CZK)")
        st.bar_chart(h[["Tiền vào", "Tiền ra"]].tail(24), height=220, stack=False)
    with right:
        st.subheader("Gợi ý sản phẩm")
        v = load_view(cid)
        if v is not None:
            show_reco(v, "portal_360", buttons=False)
            if v["items"]:
                st.button("Ghi phản hồi của khách", on_click=go, args=("Gợi ý cho khách",), width="stretch")

    if st.toggle("Xem quan hệ trên đồ thị tri thức", key=f"kg_{cid}"):
        u = query(P, D.sql_customer_uid(cid))
        if u is None:
            return
        if u.empty:
            st.info("Khách chưa có trên đồ thị tri thức.")
            return
        from agent.tools import AthenaBackend, Tools

        with st.spinner("Đang đọc đồ thị…"):
            tools = Tools(AthenaBackend(P.workgroup, session=session_for(P.profile)))
            out = tools.call("customer_360", {"uid": u.iloc[0]["uid"], "as_of": None})
        if out.get("_is_error"):
            st.warning(out.get("error"))
        else:
            st.dataframe(pd.DataFrame(out.get("rows", [])), width="stretch", hide_index=True)


def page_aml():
    st.header("Điều tra AML")
    from agent.tools import AthenaBackend, NeptuneBackend, Tools

    s = session_for(P.profile)
    tools = Tools(AthenaBackend(P.workgroup, session=s), graph=NeptuneBackend(session=s) if P.graph else None)
    st.subheader("Hàng đợi duyệt khớp danh sách cấm vận")
    conf = st.slider("Độ tin cậy tối thiểu", 0.6, 0.9, 0.7, 0.01)
    out = tools.call("sanctions_review", {"uid": None, "min_confidence": conf, "limit": 50})
    if out.get("_is_error"):
        st.warning(out.get("error"))
    else:
        rows = D.review_rows(out.get("rows", []))
        if rows:
            st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True,
                         column_config={"Độ tin cậy": st.column_config.NumberColumn(format="%.2f")})
            st.caption("Đây là khách TRÙNG TÊN, chưa phải kết luận bị cấm vận: cần người đối chiếu giấy tờ.")
        else:
            st.info("Không có cặp nào từ mức tin cậy này. Kéo thanh về bên trái để xem thêm.")

    if not P.graph:
        st.caption("Cần tìm đường liên hệ giữa hai thực thể: gửi hai mã uid cho Data engineer (đồ thị điều tra chỉ bật theo "
                   "phiên).")
        return
    st.subheader("Liên hệ giữa hai thực thể (Neptune)")
    a, b = st.columns(2)
    ua, ub = a.text_input("uid A"), b.text_input("uid B")
    hops = st.slider("Số bước tối đa", 1, 4, 3)
    if ua and ub and st.button("Tìm đường liên hệ"):
        out = tools.call("explain_link", {"uid_a": ua.strip(), "uid_b": ub.strip(), "max_hops": hops})
        st.json(out)


def page_compliance():
    from apps.portal import compliance_page

    compliance_page.render(lambda sql: query(P, sql))


def page_fraud():
    st.header("Gian lận thẻ: chất lượng luật cảnh báo")
    s = query(P, D.SQL_FRAUD_SUMMARY)
    if s is None or s.empty:
        st.info("Chưa có bảng đánh giá (gold.card_fraud_eval).")
        return
    s = num(s, ["n", "n_fraud", "tp", "fp", "fn", "precision", "recall", "f1", "alert_rate"])
    c1, c2 = st.columns(2)
    lv = c1.radio("Đơn vị đánh giá", ["txn", "card_day"], horizontal=True,
                  format_func={"txn": "từng giao dịch", "card_day": "thẻ × ngày"}.get)
    sv = c2.radio("Mức cảnh báo", ["any", "high"], horizontal=True,
                  format_func={"any": "mọi mức", "high": "chỉ mức cao"}.get)
    s = s[(s["level"] == lv) & (s["severity"] == sv)].drop(columns=["level", "severity"])
    st.caption(f"Kỳ đánh giá {s['eval_from'].iloc[0]} → {s['eval_to'].iloc[0]}: {int(s['n'].iloc[0]):,} đơn vị, "
               f"{int(s['n_fraud'].iloc[0]):,} gian lận.")
    s = s.assign(rule=s["rule"].map(lambda x: D.RULE_VI.get(x, x)), precision=s["precision"] * 100, recall=s["recall"] * 100)
    st.dataframe(s[list(D.FRAUD_VI)].rename(columns=D.FRAUD_VI), width="stretch", hide_index=True,
                 column_config={k: st.column_config.NumberColumn(format="%.1f%%") for k in ("Báo đúng", "Bắt được")})
    d = query(P, D.SQL_FRAUD_DAILY)
    if d is not None and not d.empty:
        d = num(d, ["precision", "recall"])
        metric = st.radio("Chỉ số theo ngày", ["precision", "recall"], horizontal=True,
                          format_func={"precision": "Báo đúng", "recall": "Bắt được"}.get)
        d["rule"] = d["rule"].map(lambda x: D.RULE_VI.get(x, x))
        st.line_chart(d.pivot_table(index="txn_date", columns="rule", values=metric), height=260)
        st.caption("Theo ngày, đơn vị từng giao dịch.")
    st.caption("Đo trên giao dịch mô phỏng. Cảnh báo theo thời gian thực nằm ở Grafana, chỉ chạy khi luồng thẻ được bật.")


def page_sql():
    st.header("Truy vấn tự phục vụ")
    st.caption("Chỉ SELECT/WITH. Cột hoặc dòng vai trò không được xem sẽ bị Lake Formation từ chối hoặc lọc bỏ.")
    sql = st.text_area("SQL", "SELECT region, count(*) AS khach FROM track_a_gold.corebank_client_month "
                              "WHERE month = (SELECT max(month) FROM track_a_gold.corebank_client_month) GROUP BY 1 ORDER BY 2 DESC",
                       height=120)
    if st.button("Chạy"):
        try:
            safe = D.readonly_sql(sql)
        except ValueError as e:
            st.error(str(e))
            return
        A.audit(USER, "sql", sql=safe[:500])
        df = query(P, safe)
        if df is not None:
            if len(df) >= 1000:
                st.warning("Chỉ hiện 1.000 dòng đầu. Thêm điều kiện lọc để xem phần còn lại.")
            st.dataframe(df, width="stretch", hide_index=True)
            st.download_button("Tải CSV", df.to_csv(index=False).encode("utf-8-sig"), "ket_qua.csv")


SAMPLE_QUESTIONS = ("Khách 874 nên được chào sản phẩm gì, vì sao?", "Vì sao không chào thẻ vàng cho khách 874?",
                    "Có bao nhiêu khách đang giữ sản phẩm tín dụng?")


def page_assistant():
    st.header("Trợ lý AI")
    st.caption("Trả lời từ dữ liệu bạn được phép xem, kèm trích dẫn tra ngược được. Mỗi câu hỏi là độc lập: hãy nêu đủ mã "
               "khách trong từng câu. Thường mất 10–40 giây.")
    cid = st.session_state.get("client")
    if cid:
        st.caption(f"Khách đang làm việc: {D.customer_label(customer_cards().get(cid), cid)}. Trong câu hỏi, gọi là \"Khách {cid}\".")
    provider = os.environ.get("FINGRAPH_PROVIDER", "bedrock-runtime")
    if not D.locked():
        provider = st.selectbox("Nhà cung cấp model", [provider, "anthropic"], index=0)
    chat = st.session_state.setdefault(f"chat_{P.key}", [])
    for m in chat:
        with st.chat_message(m["role"]):
            st.markdown(m["content"])
            if m.get("tools"):
                st.caption("Đã tra bằng: " + ", ".join(m["tools"]))
    picked = None
    if not chat:
        for i, (col, s) in enumerate(zip(st.columns(len(SAMPLE_QUESTIONS)), SAMPLE_QUESTIONS)):
            if col.button(s, key=f"sample_{i}", width="stretch"):
                picked = s
    elif st.button("Xoá hội thoại"):
        chat.clear()
        st.rerun()
    qn = st.chat_input("Ví dụ: Khách 2 đang giữ sản phẩm nào?") or picked
    if not qn:
        return
    if A.required() and not ai_quota().take(USER.id):
        st.warning(f"Bạn đã dùng hết {ai_quota().limit} câu hỏi hôm nay. Hạn mức mở lại vào ngày mai.")
        return
    st.chat_message("user").markdown(qn)
    from agent import loop as L
    from agent.tools import AthenaBackend, NeptuneBackend
    from apps.web.assistant import StaffTools      # cùng bộ lọc với app web: khách nhóm đối chứng không lộ lời chào qua trợ lý

    s, used = session_for(P.profile), []
    tools = StaffTools(AthenaBackend(P.workgroup, session=s), graph=NeptuneBackend(session=s) if P.graph else None)
    with st.chat_message("assistant"):
        try:
            with st.spinner("Đang tra dữ liệu…"):
                client, model = L.make_client(provider)
                ans = L.ask(qn, tools, client, model, provider=provider)
            text = ans.text + ("" if ans.grounded else
                               "\n\n_⚠ Câu trả lời không qua được kiểm tra trích dẫn, đừng dùng làm căn cứ._")
            used = sorted({str(x["tool"]) for x in ans.tool_log if x.get("tool")})
            A.audit(USER, "assistant", grounded=ans.grounded, turns=ans.turns, model=model, usage=ans.usage)
        except Exception as e:  # noqa: BLE001  (chi tiết vào log máy chủ, không đưa cho người dùng)
            print(f"[assistant] {type(e).__name__}: {e}", flush=True)
            text = f"Trợ lý đang không trả lời được, hãy thử lại sau ít phút. (Mã lỗi: {type(e).__name__})"
    chat += [{"role": "user", "content": qn}, {"role": "assistant", "content": text, "tools": used}]
    st.rerun()


def page_my_account():
    st.header("Tài khoản của tôi")
    st.caption("Bạn chỉ thấy dữ liệu của chính mình: Lake Formation lọc dòng theo mã khách của vai trò.")
    acc = query(P, D.SQL_MY_ACCOUNTS)
    if acc is not None:
        st.subheader("Tài khoản")
        st.dataframe(acc, width="stretch", hide_index=True)
    bal = query(P, D.SQL_MY_BALANCE)
    if bal is not None and not bal.empty:
        bal = num(bal, ["net", "end_balance"])
        st.subheader("Số dư cuối tháng")
        st.line_chart(bal.set_index("month")[["end_balance"]], height=220)
    tr = query(P, D.SQL_MY_TRANS)
    if tr is not None:
        st.subheader("50 giao dịch gần nhất")
        st.dataframe(tr, width="stretch", hide_index=True)
    ln = query(P, D.SQL_MY_LOANS)
    if ln is not None and not ln.empty:
        st.subheader("Khoản vay")
        st.dataframe(ln, width="stretch", hide_index=True)


# ------------------------------------------------------------------ hệ gợi ý v2: người dùng cuối

def load_view(cid: str) -> dict | None:
    try:
        return reco_view(P.key, cid)
    except Exception as e:  # noqa: BLE001  (API lỗi: báo người dùng, không làm hỏng cả trang)
        print(f"[reco] khach {cid}: {type(e).__name__}: {e}", flush=True)
        st.error("Chưa lấy được gợi ý. Hãy tải lại trang; nếu vẫn lỗi thì báo quản trị hệ thống.")
        return None


def record(view: dict, item: dict, event_type: str, surface: str) -> bool:
    """Gửi phản hồi; lỗi thì giữ trong hàng chờ của phiên để gửi lại (cùng event_id nên không đếm hai lần)."""
    rec = RC.make_event(view, item, event_type, surface, P.key)
    left = RC.flush(D.reco_event_log(P), [rec])
    if event_type != "impression":
        A.audit(USER, "feedback", client_id=view["client_id"], product=item["product"], event=event_type,
                event_id=rec["event"].event_id, sent=not left)
    st.session_state.setdefault("pending", []).extend(left)
    return not left


def pending_bar():
    left = st.session_state.get("pending", [])
    if not left:
        return
    c1, c2 = st.columns([4, 1])
    c1.error(f"Còn {len(left)} phản hồi chưa gửi được. Hãy gửi lại trước khi đóng trang.")
    if c2.button("Gửi lại", width="stretch"):
        st.session_state["pending"] = RC.flush(D.reco_event_log(P), left)
        st.rerun()
    with c1.expander("Chi tiết lỗi"):
        st.caption(left[-1].get("error", ""))


def cooldown() -> dict:
    from recsys.v2.config import COREBANK

    return COREBANK.cooldown_days


def feedback(view: dict, item: dict, surface: str, customer: bool):
    """Nút phản hồi, hoặc trạng thái đã ghi. Đồng ý / từ chối chỉ ghi một lần."""
    key = (str(view["client_id"]), item["product"])
    done = st.session_state.setdefault("feedback", {})
    past = {} if customer else D.recent_feedback(past_events(P.key), cooldown())
    if key in done or key in past:
        ev = done.get(key) or past[key]["event_type"]
        when = "trong phiên này" if key in done else f"ngày {past[key]['date']}"
        st.success(f"Đã ghi: {RC.EVENT_VI[ev]} ({when}). Không chào lại sản phẩm này trong {cooldown()[ev]} ngày.")
        return
    labels = ((("Tôi quan tâm", "accept"), ("Ẩn gợi ý này", "dismiss"), ("Xem chi tiết", "click")) if customer else
              (("Khách đồng ý", "accept"), ("Khách không quan tâm", "dismiss"), ("Đã giới thiệu", "click")))
    for col, (text, ev) in zip(st.columns(3), labels):
        if col.button(text, key=f"{surface}_{view['client_id']}_{item['product']}_{ev}", width="stretch"):
            ok = record(view, item, ev, surface)
            if ev != "click":
                done[key] = ev
            st.session_state["flash"] = "Đã ghi nhận phản hồi." if ok else "Chưa gửi được, phản hồi đang được giữ lại."
            st.rerun()


def show_reco(view: dict, surface: str, customer: bool = False, buttons: bool = True, limit: int = 3):
    """Thẻ gợi ý: lý do do hệ gợi ý tính, portal chỉ hiển thị. Khách holdout không có lời chào nào để hiện."""
    if view["holdout"] and not customer:
        st.warning("**Không chào khách này trong tháng.** Khách thuộc nhóm đối chứng (10% khách) dùng để đo hiệu quả thật "
                   "của gợi ý. Nếu khách tự hỏi về sản phẩm, hãy phục vụ bình thường.")
        return
    if not view["known"]:
        st.info("Khách này chưa có bản chấm. Kiểm tra lại mã khách.")
        return
    for it in view["items"][:limit]:
        if buttons:
            seen, k = st.session_state.setdefault("seen", set()), (view["client_id"], it["rec_uid"], surface)
            if k not in seen:
                seen.add(k)
                record(view, it, "impression", surface)
        with st.container(border=True):
            c1, c2 = st.columns([3, 1])
            c1.markdown(f"**{int(it['rank'])}. {it['label']}**")
            c2.metric("Khả năng", f"{float(it['p'] or 0):.1%}", help="Xác suất khách nhận sản phẩm này, mô hình ước tính.")
            why = [r["text"] for r in it.get("reasons") or [] if r["type"] != "rule_pass"]
            st.markdown(("**Vì sao bạn thấy gợi ý này**" if customer else "**Lý do**") + "\n" +
                        "\n".join(f"- {x}" for x in why or [it.get("headline") or it["label"]]))
            for r in it.get("reasons") or []:
                if r["type"] == "rule_pass":
                    st.caption(f"✓ {r['text']}")
            if not customer and it.get("pitch"):
                st.caption(f"Gợi ý cách nói chuyện: {it['pitch']}")
            if buttons:
                feedback(view, it, surface, customer)
    fb = view["fallback"]
    if not view["items"] and fb:
        with st.container(border=True):
            st.markdown(f"**Gợi ý tham khảo: {fb['label']}**")
            st.write(fb["text"])
            st.caption("Không phải lời chào của mô hình. Chỉ dùng khi khách chủ động hỏi.")
            if buttons:
                feedback(view, fb, surface, customer)
    elif not view["items"]:
        st.info("Tháng này không có gợi ý cho khách." + (" Lý do ở bên dưới." if view["blocked"] else ""))
    if view["blocked"]:
        with st.expander("Vì sao bạn chưa thấy ưu đãi khác" if customer else "Vì sao không chào sản phẩm khác",
                         expanded=not view["items"] and not customer):
            for b in view["blocked"]:
                st.write(f"- {b['text']}" if customer else f"- **{b['label']}:** {b['text']}")


def go(page: str):
    """Chuyển trang từ nút bấm (callback chạy trước khi vẽ lại menu)."""
    st.session_state["work"], st.session_state[f"page_{P.key}"] = "Tất cả", page


def page_home():
    st.header("Trang chủ")
    h = None
    try:
        h = reco_health(P.key)
    except Exception as e:  # noqa: BLE001
        print(f"[home] {type(e).__name__}: {e}", flush=True)
        st.error("Dịch vụ gợi ý đang không phản hồi. Các trang dữ liệu khác vẫn dùng được.")
    if h:
        c = st.columns(4)
        c[0].metric("Gợi ý của tháng", str(h.get("scored_month", "-"))[:7])
        c[1].metric("Khách đã chấm", f"{int(h.get('clients') or 0):,}")
        c[2].metric("Gợi ý đã tạo", f"{int(h.get('recommendations') or 0):,}")
        c[3].metric("Cập nhật ngày", str(h.get("published_at", "-"))[:10])
    st.subheader("Bạn muốn làm gì?")
    for col, (title, what, page) in zip(st.columns(3), (
            ("Tư vấn một khách", "Xem nên chào gì, vì sao, và ghi lại phản hồi của khách.", "Gợi ý cho khách"),
            ("Lập danh sách chiến dịch", "Chọn khách cho một sản phẩm, ước tính kết quả, tải danh sách.", "Chiến dịch"),
            ("Rà soát rủi ro", "Duyệt các khách trùng tên với danh sách cấm vận.", "Điều tra AML"))):
        with col.container(border=True):
            st.markdown(f"**{title}**")
            st.write(what)
            st.button(f"Mở {page}", key=f"go_{page}", on_click=go, args=(page,), width="stretch")
    mine = st.session_state.get("feedback", {})
    if mine:
        st.subheader("Phản hồi bạn đã ghi trong phiên này")
        st.dataframe(with_identity(pd.DataFrame([{"Mã khách": c, "Sản phẩm": D.PRODUCTS[p][1], "Phản hồi": RC.EVENT_VI[e]}
                                                 for (c, p), e in mine.items()])), width="stretch", hide_index=True)


def page_reco_rm():
    st.header("Gợi ý cho khách")
    cid = pick_client()
    if cid is None:
        return
    v = load_view(cid)
    if v is None:
        return
    if v["scored_month"]:
        st.caption(f"Gợi ý tháng {v['scored_month'][:7]}. Mô hình đề xuất, bạn quyết định có chào hay không.")
    show_reco(v, "portal_rm")


def page_reco_campaign():
    st.header("Chiến dịch: chọn khách cho một sản phẩm")
    st.caption("Khách được xếp theo khả năng nhận sản phẩm. Danh sách đã bỏ khách không đủ điều kiện, khách thuộc nhóm "
               "đối chứng và khách vừa phản hồi.")
    from recsys.v2.config import COREBANK as DOM

    c1, c2, c3 = st.columns(3)
    prod = c1.selectbox("Sản phẩm", D.RECO_PRODUCTS, format_func=lambda c: DOM.product(c).label_vi)
    n = int(c2.number_input("Số khách liên hệ", 10, 5000, 200, step=50))
    cost = c3.number_input(f"Chi phí một lần liên hệ ({DOM.currency})", 0.0, 10000.0, float(DOM.contact_cost))
    raw = query(P, D.sql_campaign(prod, D.CAMPAIGN_MAX), max_rows=D.CAMPAIGN_MAX)
    if raw is None:
        return
    if raw.empty:
        st.info("Chưa có khách nào được chấm cho sản phẩm này.")
        return
    sup = set(D.recent_feedback(past_events(P.key), DOM.cooldown_days)) | set(st.session_state.get("feedback", {}))
    pool = RC.campaign_pool(raw.to_dict("records"), sup, prod)
    ok = pd.DataFrame(pool["rows"])
    if ok.empty:
        st.info("Không còn khách nào có thể liên hệ cho sản phẩm này.")
        return
    top = ok.head(n)
    exp, rnd = float(top.p_calibrated.sum()), float(ok.p_calibrated.mean()) * len(top)
    value, spend = DOM.product(prod).value, len(top) * cost
    m = st.columns(4)
    m[0].metric("Khách có thể liên hệ", f"{len(ok):,}")
    m[1].metric("Dự kiến nhận", f"{exp:,.1f}", f"{exp / rnd - 1:+.0%} so với chọn ngẫu nhiên" if rnd else None)
    m[2].metric(f"Giá trị dự kiến ({DOM.currency})", f"{exp * value:,.0f}")
    m[3].metric("ROI dự kiến", f"{(exp * value - spend) / spend:.1f}x" if spend else "-")
    if len(ok) < n:
        st.warning(f"Chỉ có {len(ok):,} khách phù hợp, ít hơn {n:,} khách bạn cần.")
    st.caption(f"Đã loại {pool['holdout']:,} khách nhóm đối chứng và {pool['cooldown']:,} khách vừa phản hồi. "
               "Giá trị sản phẩm và chi phí liên hệ là giả định.")
    view = top.rename(columns={"client_id": "Mã khách", "p_calibrated": "Khả năng nhận",
                               "expected_value": "Giá trị kỳ vọng", "scored_month": "Tháng chấm",
                               "model_version": "Phiên bản mô hình"})
    view = with_identity(view)
    st.dataframe(view, width="stretch", hide_index=True,
                 column_config={"Khả năng nhận": st.column_config.NumberColumn(format="%.4f"),
                                "Giá trị kỳ vọng": st.column_config.NumberColumn(format="%.0f")})
    st.download_button("Tải danh sách (CSV)", view.to_csv(index=False).encode("utf-8-sig"), f"chien_dich_{prod}.csv")


def page_reco_monitor():
    st.header("Giám sát hệ gợi ý")
    card = D.reco_model_card()
    if not card:
        st.info("Chưa có mô hình trong registry.")
        return
    tr = card.get("metrics", {}).get("test_ranking", {})
    c = st.columns(3)
    c[0].metric("Đúng ở hạng 1", f"{tr.get('hit@1', 0):.1%}")
    c[1].metric("MAP@3", f"{tr.get('map@3', 0):.3f}")
    c[2].metric("Huấn luyện ngày", str(card.get("trained_at", "-"))[:10])
    st.caption(f"Mô hình `{card.get('version', '-')}`.")
    try:
        h = reco_health(P.key)
        if h and h.get("model_version") != card.get("version"):
            st.warning(f"Dịch vụ đang dùng mô hình `{h.get('model_version')}`, khác mô hình ở trên.")
    except Exception as e:  # noqa: BLE001
        st.warning(f"Chưa kiểm được phiên bản đang phục vụ ({type(e).__name__}).")
    st.caption("Đo trên dữ liệu lịch sử. Các tháng gần đây do hệ thống mô phỏng sinh ra, nên con số này không phải độ chính "
               "xác trên khách thật.")
    st.subheader("Phản hồi của khách")
    from recsys.v2.online import online_metrics, srm, two_proportion

    ev = past_events(P.key)
    if not ev:
        st.info("Chưa có phản hồi nào trong kho dữ liệu. Phản hồi mới xuất hiện sau lần nạp dữ liệu kế tiếp.")
    else:
        om = online_metrics(ev)
        names = {"*": "Tất cả", **{k: v[1] for k, v in D.PRODUCTS.items()}}
        t = pd.DataFrame(om["rows"])
        t["product"] = t["product"].map(lambda x: names.get(x, x))
        t["variant"] = t["variant"].map({"control": "Theo độ phổ biến", "treatment": "Theo mô hình"})
        t = t.rename(columns={"variant": "Cách xếp hạng", "product": "Sản phẩm", "impression": "Hiển thị",
                              "click": "Đã giới thiệu", "accept": "Đồng ý", "dismiss": "Từ chối"})
        st.dataframe(t[["Cách xếp hạng", "Sản phẩm", "Hiển thị", "Đã giới thiệu", "Đồng ý", "Từ chối"]],
                     width="stretch", hide_index=True)
        st.caption("Phản hồi mới xuất hiện ở đây sau lần nạp dữ liệu kế tiếp, không phải ngay khi bấm.")
        a, b = om["per_user"].get("control", {}), om["per_user"].get("treatment", {})
        if min(a.get("users", 0), b.get("users", 0)) >= 100:
            z = two_proportion(a["users_accept"], a["users"], b["users_accept"], b["users"])
            s = srm(a["users"], b["users"])
            st.write(f"Khách đồng ý: theo độ phổ biến {z['rate_a']:.2%}, theo mô hình {z['rate_b']:.2%} "
                     f"(p = {z['p_value']:.3f}); chia nhóm {'đạt' if s['ok'] else 'HỎNG: không đọc kết quả'}.")
        else:
            st.caption("Cần ít nhất 100 khách mỗi nhóm mới so sánh hai cách xếp hạng.")
    for title, name in (("Báo cáo đánh giá mô hình", "offline"), ("Báo cáo độ lệch dữ liệu", "drift")):
        text = D.reco_report(name)
        if text:
            with st.expander(title):
                st.markdown(text)


def page_my_offers():
    st.header("Ưu đãi dành cho bạn")
    st.caption("Gợi ý dựa trên giao dịch và sản phẩm bạn đang dùng tại ngân hàng. Dữ liệu không chia sẻ cho bên thứ "
               "ba. Bạn có thể ẩn một gợi ý: chúng tôi sẽ không chào lại sản phẩm đó trong 60 ngày.")
    df = query(P, D.SQL_MY_RECO)
    if df is None:
        st.info("Vai trò của bạn chưa được cấp quyền xem gợi ý (Lake Formation, repo hạ tầng: customer_gold_tables).")
        return
    if df.empty:
        st.info("Hiện chưa có ưu đãi phù hợp với bạn.")
        return
    # client_id THẬT của dòng (LF chỉ trả dòng của khách đăng nhập), không dùng hằng số: chỉ số online tính theo khách
    why = query(P, D.SQL_MY_REASONS)
    v = RC.from_tables(df.to_dict("records"), [] if why is None else why.to_dict("records"), df["client_id"].iat[0],
                       {c: D.PRODUCTS[c][1] for c in D.RECO_PRODUCTS})
    show_reco(v.to_dict(), "portal_customer", customer=True, limit=2)


def page_reco_pilot():
    """Pilot người dùng thật (docs/RECSYS-PILOT.md): so sánh mù hai danh sách gợi ý, rồi chấm lời giải thích."""
    import json
    import time as _t

    from recsys.v2 import pilot as PL
    from recsys.v2.config import BERKA

    st.header("Đánh giá mù hệ gợi ý (pilot)")
    st.caption("Bạn đóng vai cán bộ quan hệ khách hàng. Mỗi bài: xem hồ sơ khách, chọn danh sách gợi ý A hay B phù hợp "
               "hơn (hai danh sách do hai cách khác nhau tạo ra, thứ tự ngẫu nhiên), rồi chấm lời giải thích. "
               "Không có đáp án đúng sai: chúng tôi đo hệ thống, không đo bạn.")
    if not PL.TASKS.exists():
        st.info("Chưa có bài: chạy `python -m recsys.v2.pilot build --participants 8`.")
        return
    tasks = pd.read_parquet(PL.TASKS)
    who = st.text_input("Mã người tham gia (vd P01)", key="pilot_who").strip().upper()
    if not who:
        return
    mine = PL.assignment(tasks.task_id.tolist(), who)
    done = {r["task_id"] for r in PL.read_responses() if r["participant"] == who}
    todo = [t for t in mine if t not in done]
    st.progress(len(done & set(mine)) / len(mine), text=f"Đã làm {len(done & set(mine))} / {len(mine)} bài")
    if not todo:
        st.success("Bạn đã làm xong. Cảm ơn! Mời bạn điền bảng hỏi SUS (docs/RECSYS-PILOT.md, phụ lục).")
        return
    t = tasks.set_index("task_id").loc[todo[0]]
    side = PL.v2_side(who, todo[0])
    lists = {"v2": json.loads(t.list_v2), "pop": json.loads(t.list_pop)}
    show = {"A": lists["v2"] if side == "A" else lists["pop"], "B": lists["pop"] if side == "A" else lists["v2"]}
    st.subheader(f"Bài {todo[0]}")
    prof = json.loads(t.profile)
    cols = st.columns(4)
    for i, (k, v) in enumerate(prof.items()):
        cols[i % 4].metric(k, f"{v:,.0f}" if isinstance(v, (int, float)) and k != "Nam" else
                           ("có" if v == 1 else "không") if k == "Nam" else str(v))
    t0_key = f"pilot_t0_{who}_{todo[0]}"
    st.session_state.setdefault(t0_key, _t.time())
    c1, c2 = st.columns(2)
    for col, name in ((c1, "A"), (c2, "B")):
        with col.container(border=True):
            st.markdown(f"**Danh sách {name}**")
            for r, code in enumerate(show[name], 1):
                st.write(f"{r}. {BERKA.product(code).label_vi}")
    stage = f"pilot_stage_{who}_{todo[0]}"
    if not st.session_state.get(stage):
        with st.form(f"pilot_choose_{todo[0]}"):
            choice = st.radio("Danh sách nào phù hợp với khách này hơn?", ["A", "B", "Như nhau"], horizontal=True)
            pitch = st.selectbox("Nếu chỉ được chào MỘT sản phẩm, bạn chào sản phẩm nào?",
                                 sorted(set(lists["v2"]) | set(lists["pop"])),
                                 format_func=lambda c: BERKA.product(c).label_vi)
            if st.form_submit_button("Tiếp"):
                st.session_state[stage] = {"choice": "same" if choice == "Như nhau" else choice, "pitch": pitch}
                st.rerun()
        return
    st.info(f"Mô hình đưa ra lý do cho gợi ý **{BERKA.product(t.top_v2).label_vi}**: {t.reason_v2 or '-'}")
    with st.form(f"pilot_reason_{todo[0]}"):
        useful = st.slider("Lý do này giúp bạn nói chuyện với khách đến mức nào? (1 = không giúp, 5 = rất giúp)", 1, 5, 3)
        fits = st.radio("Lý do có khớp với hồ sơ khách ở trên không?", ["Có", "Một phần", "Không"], horizontal=True)
        comment = st.text_input("Góp ý (không bắt buộc)")
        if st.form_submit_button("Lưu và sang bài tiếp"):
            s = st.session_state.pop(stage)
            PL.write_response(PL.Response(
                participant=who, task_id=todo[0], choice=s["choice"], v2_side=side, reason_useful=int(useful),
                reason_fits={"Có": "yes", "Một phần": "partly", "Không": "no"}[fits], pitch=s["pitch"],
                seconds=round(_t.time() - st.session_state.pop(t0_key, _t.time()), 1), comment=comment))
            st.rerun()


WORK = {"Tất cả": None, "Quan hệ khách hàng": ("Gợi ý cho khách", "Khách hàng 360"),
        "Marketing": ("Chiến dịch", "Giám sát gợi ý"), "Rủi ro": ("Tuân thủ", "Điều tra AML", "Gian lận thẻ", "Khách hàng 360"),
        "Phân tích dữ liệu": ("Danh mục dữ liệu", "Truy vấn SQL", "Giám sát gợi ý")}
OPS = "Vận hành hệ thống"

if P.customer:
    pages = {"Tài khoản của tôi": page_my_account, "Ưu đãi cho bạn": page_my_offers}
else:
    pages = {"Trang chủ": page_home, "Gợi ý cho khách": page_reco_rm, "Khách hàng 360": page_customer360,
             "Chiến dịch": page_reco_campaign, "Giám sát gợi ý": page_reco_monitor, "Tuân thủ": page_compliance,
             "Điều tra AML": page_aml,
             "Gian lận thẻ": page_fraud, "Danh mục dữ liệu": page_overview, "Truy vấn SQL": page_sql,
             "Trợ lý AI": page_assistant}
    from recsys.v2 import pilot as _PL

    if _PL.TASKS.exists():                         # chỉ hiện khi đã dựng bài đánh giá (máy chủ không có)
        pages["Đánh giá mù (pilot)"] = page_reco_pilot
    # Trang vận hành: chỉ nhóm data-platform. Máy chủ chưa bật đăng nhập thì không biết ai là ai nên không hiện,
    # trừ cổng nội bộ: vào được bằng SSM nghĩa là đã có quyền kỹ thuật trên AWS.
    if USER.data_platform and (A.required() or D.internal() or not D.locked()):
        pages[OPS] = page_ops
        WORK["Nền tảng dữ liệu"] = (OPS, "Danh mục dữ liệu", "Truy vấn SQL")
# Chỉ chạy trang đang mở: st.tabs chạy MỌI tab mỗi lần tương tác (≈ 10 truy vấn Athena, 30 s).
with st.sidebar:
    if not P.customer:
        work = st.selectbox("Công việc", list(WORK), key="work", help="Chỉ rút gọn menu, không thay đổi quyền xem dữ liệu.")
        if WORK[work]:
            pages = {k: pages[k] for k in ("Trang chủ", *WORK[work], "Trợ lý AI")}
    page = st.radio("Trang", list(pages), key=f"page_{P.key}")
    st.divider()
    if A.required():
        st.caption(f"Đăng nhập: **{USER.name}**")
        if st.button("Đăng xuất", width="stretch"):
            st.logout()
    st.caption(f"Quyền: {ident}. Dữ liệu cá nhân được che ở tầng dữ liệu.")
    st.caption(f"Phiên bản {os.environ.get('FINGRAPH_RELEASE', '-')[:7]}" if D.locked() else "Chạy trên máy cá nhân")
if st.session_state.get("flash"):
    st.toast(st.session_state.pop("flash"))
pending_bar()
pages[page]()
