"""Dữ liệu cho app nhân viên: gọi lại apps.portal (data, reco) dưới role persona, có cache trong bộ nhớ dùng chung mọi người."""

from __future__ import annotations

import datetime as dt
import os
import re
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Tuple

from apps.portal import auth as A
from apps.portal import data as D
from apps.portal import reco as RC


# Bảng gold / onto của trang rủi ro chỉ đổi khi job chạy (tối đa mỗi ngày một lần): giữ 1 giờ, quá hạn trong 1 ngày thì
# trả bản cũ ngay và làm mới ở nền. Athena không dùng lại kết quả cho bảng có S3 đăng ký Lake Formation, nên cache ở đây.
RISK_TTL, RISK_STALE = 3600.0, 86400.0
_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="athena")


def parallel(*fns: Callable[[], Any]) -> List[Any]:
    """Chạy các truy vấn độc lập cùng lúc (mỗi câu Athena ~0,7-3 s; nối tiếp thì cộng dồn). Lỗi của câu nào ném lại nguyên."""
    futs = [_POOL.submit(f) for f in fns]
    return [f.result() for f in futs]


class TTL:
    """Cache theo khoá; hai người cùng mở một trang thì chỉ một người chờ truy vấn. Lỗi không được nhớ."""

    def __init__(self, max_items: int = 2000):
        self.max, self.items, self.locks, self.guard = max_items, {}, {}, threading.Lock()

    def get(self, key: Tuple, ttl: float, fn: Callable[[], Any], stale: float = 0) -> Any:
        """stale > 0: hết hạn chưa quá `stale` giây thì trả ngay bản cũ và làm mới ở nền (một luồng cho mỗi khoá);
        người mở trang không phải chờ Athena. Lỗi khi làm mới thì giữ bản cũ tới khi quá hạn stale."""
        hit = self.items.get(key)
        now = time.monotonic()
        if hit and hit[0] > now:
            return hit[1]
        if hit and stale and hit[0] + stale > now:
            self._refresh(key, ttl, fn)
            return hit[1]
        return self._load(key, ttl, fn)

    def _refresh(self, key: Tuple, ttl: float, fn: Callable[[], Any]) -> None:
        with self.guard:
            lock = self.locks.setdefault(key, threading.Lock())
        if not lock.acquire(blocking=False):          # đã có luồng đang làm mới khoá này
            return

        def run():
            try:
                self._store(key, ttl, fn())
            except Exception as e:  # noqa: BLE001
                print(f"[cache] lam moi {key[0]}: {type(e).__name__}: {str(e)[:160]}", flush=True)
            finally:
                lock.release()
        threading.Thread(target=run, daemon=True).start()

    def _store(self, key: Tuple, ttl: float, val: Any) -> None:
        with self.guard:
            if len(self.items) >= self.max:
                now = time.monotonic()
                self.items = {k: v for k, v in self.items.items() if v[0] > now} if any(
                    v[0] <= now for v in self.items.values()) else {}
                self.locks = {k: v for k, v in self.locks.items() if k in self.items or k == key}
            self.items[key] = (time.monotonic() + ttl, val)

    def _load(self, key: Tuple, ttl: float, fn: Callable[[], Any]) -> Any:
        with self.guard:
            lock = self.locks.setdefault(key, threading.Lock())
        with lock:
            hit = self.items.get(key)
            if hit and hit[0] > time.monotonic():
                return hit[1]
            val = fn()
            self._store(key, ttl, val)
            return val


def fold(s: Any) -> str:
    """Bỏ dấu + chữ thường để tìm 'đenisa' ra 'Denisa'."""
    t = unicodedata.normalize("NFD", str(s or "").lower().replace("đ", "d"))
    return "".join(c for c in t if not unicodedata.combining(c))


def flag(v: Any) -> bool:
    return str(v).lower() in ("true", "1")


def fnum(v: Any) -> Optional[float]:
    try:
        return None if v in (None, "") else float(v)
    except (TypeError, ValueError):
        return None


class Service:
    """Một bản cho cả tiến trình. Persona nghiệp vụ duy nhất là analyst; quyền xem cột / dòng do Lake Formation quyết."""

    def __init__(self):
        self.cache = TTL()
        self.p = D.personas()["analyst"]
        self.labels = {c: D.PRODUCTS[c][1] for c in D.RECO_PRODUCTS}
        self.recent: Dict[Tuple[str, str], Dict[str, str]] = {}       # phản hồi vừa ghi, chưa kịp vào lake
        self._sessions: Dict[str, Any] = {}
        self._slock = threading.Lock()
        from apps.web.risk import Risk

        self.risk = Risk(self.q, ttl=RISK_TTL, stale=RISK_STALE, run=parallel)

    # ---------------------------------------------------------------- nền
    def session(self, profile: Optional[str] = None):
        import boto3

        name = profile or self.p.profile
        with self._slock:
            if name not in self._sessions:
                self._sessions[name] = boto3.Session(profile_name=name, region_name=D.REGION)
            return self._sessions[name]

    def q(self, sql: str, max_rows: int = 1000, ttl: float = 600, stale: float = 0) -> List[Dict[str, Any]]:
        return self.cache.get(("sql", sql, max_rows), ttl,
                              lambda: D.run_sql(self.session(), self.p.workgroup, sql, max_rows=max_rows), stale=stale)

    def warm(self) -> None:
        """Chạy nền lúc khởi động: lần mở trang đầu không phải chờ Athena."""
        for f in (self.cards, self.past_events, self.health, self.risk.compliance, lambda: self.risk.alerts(None, None),
                  lambda: self.sanctions(0.7), self.fraud):
            try:
                f()
            except Exception as e:  # noqa: BLE001
                print(f"[warm] {getattr(f, '__name__', 'risk')}: {type(e).__name__}: {str(e)[:160]}", flush=True)
        after = getattr(self, "after_warm", None)   # app gắn việc nạp sẵn Giám sát (vòng lặp nền) vào đây
        if after:
            after()

    def health(self) -> Optional[Dict[str, Any]]:
        api = D.reco_api(self.p)
        return self.cache.get(("health",), 300, api.health) if api is not None else None

    # ---------------------------------------------------------------- khách
    def cards(self) -> Dict[str, Dict[str, Any]]:
        def load():
            try:
                rows = D.run_sql(self.session(), self.p.workgroup, D.SQL_CUSTOMER_CARDS, max_rows=D.CAMPAIGN_MAX)
            except D.QueryError as e:          # chưa có bảng: tìm theo mã khách vẫn chạy
                print(f"[cards] {e}", flush=True)
                return {}
            return {str(r["client_id"]): {**r, "_find": fold(f"{r.get('display_name')} {r.get('region')} {r.get('district_name')}")}
                    for r in rows}
        return self.cache.get(("cards",), 900, load)

    @staticmethod
    def _card(c: Dict[str, Any], cid: str) -> Dict[str, Any]:
        return {"client_id": cid, "name": c.get("display_name"), "account_no": c.get("account_no"), "region": c.get("region"),
                "district": c.get("district_name"), "opened": str(c["account_opened"])[:10] if c.get("account_opened") else None}

    def card(self, cid: str) -> Dict[str, Any]:
        try:
            return self._card(self.cards().get(cid) or {}, cid)
        except Exception as e:  # noqa: BLE001  (thẻ nhận diện là phần thêm, không làm hỏng trang)
            print(f"[cards] {type(e).__name__}: {str(e)[:160]}", flush=True)
            return self._card({}, cid)

    def search(self, text: str, limit: int = 12) -> List[Dict[str, Any]]:
        """Tìm theo mã khách, số tài khoản hoặc tên. Mã khách khớp đúng luôn đứng đầu."""
        cards, t = self.cards(), fold(text).strip()
        if not t:
            return [self._card(c, i) for i, c in list(cards.items())[:limit]]
        words, digits = t.split(), re.sub(r"\D", "", t) if re.fullmatch(r"[\d\s.-]+", t) else ""
        hits = []
        for i, c in cards.items():
            if digits:
                acc = str(c.get("account_no") or "")
                rank = 0 if i == digits.lstrip("0") else 1 if acc.lstrip("0") == digits.lstrip("0") else (
                    2 if i.startswith(digits) else 3 if digits in acc else None)
            else:
                rank = None if not all(w in c["_find"] for w in words) else 0 if c["_find"].startswith(t) else 1
            if rank is not None:
                hits.append((rank, int(i), i))
        out = [self._card(cards[i], i) for _, _, i in sorted(hits)[:limit]]
        if digits and len(digits) <= 9 and not any(o["client_id"] == str(int(digits)) for o in out) and not cards:
            out.insert(0, self._card({}, str(int(digits))))
        return out

    def customer(self, cid: str) -> Optional[Dict[str, Any]]:
        h = self.q(D.sql_client_history(cid))
        if not h:
            return None
        r = h[-1]
        return {**self.card(cid), "month": str(r["month"])[:7], "age": r["age"], "gender": "Nam" if r["gender"] == "M" else "Nữ",
                "region": r["region"], "tenure_months": r["tenure_months"], "balance": fnum(r["end_balance"]),
                "owned": [n for f, n in D.PRODUCTS.values() if flag(r.get(f))],
                "history": [{"month": str(x["month"])[:7], "balance": fnum(x["end_balance"]), "inflow": fnum(x["inflow"]),
                             "outflow": fnum(x["outflow"])} for x in h]}

    def graph(self, cid: str) -> Dict[str, Any]:
        u = self.q(D.sql_customer_uid(cid))
        if not u:
            return {"found": False, "rows": []}
        from apps.web.assistant import StaffTools
        from agent.tools import AthenaBackend

        def load():
            out = StaffTools(AthenaBackend(self.p.workgroup, session=self.session())).call(
                "customer_360", {"uid": u[0]["uid"], "as_of": None})
            if out.get("_is_error"):
                raise D.QueryError(str(out.get("error")))
            return out.get("rows", [])
        return {"found": True, "rows": self.cache.get(("graph", cid), 600, load)}

    # ---------------------------------------------------------------- gợi ý + phản hồi
    def view(self, cid: str) -> Dict[str, Any]:
        def load():
            api = D.reco_api(self.p)
            if api is not None:
                return RC.from_api(api, cid, self.labels).to_dict()
            rows = D.run_sql(self.session(), self.p.workgroup, D.sql_reco_client(cid))
            why = D.run_sql(self.session(), self.p.workgroup, D.sql_reco_reasons(cid))
            return RC.from_tables(rows, why, cid, self.labels).to_dict()
        return self.cache.get(("reco", cid), 300, load)

    def past_events(self) -> List[Dict[str, Any]]:
        return self.cache.get(("events",), 600, lambda: D.reco_event_log(self.p).read())

    def cooldown(self) -> Dict[str, int]:
        from recsys.v2.config import COREBANK

        return COREBANK.cooldown_days

    def responded(self) -> Dict[Tuple[str, str], Dict[str, str]]:
        """(khách, sản phẩm) -> phản hồi còn trong thời gian chờ: từ lake + vừa ghi trên app."""
        return {**D.recent_feedback(self.past_events(), self.cooldown()), **self.recent}

    def reco(self, cid: str) -> Dict[str, Any]:
        with ThreadPoolExecutor(2) as ex:
            fv, fr = ex.submit(self.view, cid), ex.submit(self.responded)
            v, done = fv.result(), fr.result()
        cool = self.cooldown()
        fb = {p: {"event": e["event_type"], "label": RC.EVENT_VI[e["event_type"]], "date": e["date"],
                  "days": cool.get(e["event_type"], 0)} for (c, p), e in done.items() if c == cid}
        return {**v, "feedback": fb, "customer": self.card(cid)}

    def feedback(self, user: A.User, cid: str, product: str, event: str, event_id: str) -> Dict[str, Any]:
        """Ghi phản hồi theo lời chào MÁY CHỦ đang giữ (không tin số liệu trình duyệt gửi). event_id do trình duyệt tạo và giữ
        nguyên khi gửi lại nên không đếm hai lần."""
        return self._record(user, cid, product, event, event_id, "portal_rm", self.p.key)

    def _record(self, user: A.User, cid: str, product: str, event: str, event_id: str, surface: str, actor: str,
                **audit: Any) -> Dict[str, Any]:
        v = self.view(cid)
        item = next((i for i in self._offers(v) if i["product"] == product), None)
        if item is None:
            raise LookupError("Lời chào này không còn hiệu lực. Hãy tải lại trang.")
        rec = RC.make_event(v, item, event, surface, actor)
        rec["event"].event_id = event_id
        left = RC.flush(D.reco_event_log(self.p), [rec])
        if event != "impression":
            A.audit(user, "feedback", client_id=cid, product=product, event=event, event_id=event_id, sent=not left, app="web",
                    surface=surface, **audit)
        if left:
            print(f"[feedback] {left[0]['error']}", flush=True)
            raise ConnectionError("Chưa gửi được phản hồi.")
        if self.cooldown().get(event):
            self.recent[(cid, product)] = {"event_type": event, "date": dt.date.today().isoformat()}
        return {"ok": True}

    @staticmethod
    def _offers(v: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Lời chào đang có hiệu lực: gợi ý của mô hình, không có thì gợi ý dự phòng. Khách đối chứng: không có gì."""
        if v.get("holdout"):
            return []
        return list(v["items"]) + ([v["fallback"]] if v.get("fallback") and not v["items"] else [])

    # ---------------------------------------------------------------- kênh số (demo): mô phỏng app ngân hàng của khách
    DEMO_LIMIT = 2                      # như trang "Ưu đãi cho bạn" của portal: khách chỉ thấy tối đa 2 lời chào

    def demo_ids(self) -> List[str]:
        """Khách mẫu: FINGRAPH_DEMO_CLIENTS (vd "2,19,25"); không đặt thì 6 khách đầu không thuộc nhóm đối chứng."""
        from recsys.v2.online import in_holdout

        raw = os.environ.get("FINGRAPH_DEMO_CLIENTS", "").strip()
        if raw:
            return list(dict.fromkeys(str(int(x)) for x in re.findall(r"\d{1,9}", raw)))
        try:
            ids = self.cards().keys()
        except Exception as e:  # noqa: BLE001
            print(f"[demo] {type(e).__name__}: {str(e)[:160]}", flush=True)
            return []
        return sorted((i for i in ids if i.isdigit() and not in_holdout(i)), key=int)[:6]

    def demo_clients(self) -> List[Dict[str, Any]]:
        return [{"client_id": i, "name": self.card(i)["name"]} for i in self.demo_ids()]

    def demo_offers(self, cid: str) -> Dict[str, Any]:
        if cid not in self.demo_ids():
            raise LookupError("Không có khách mẫu này.")
        return self.customer_offers(cid)

    def customer_offers(self, cid: str) -> Dict[str, Any]:
        """Bản khách thấy: không xác suất, không giá trị kỳ vọng, không "vì sao không", không mã mô hình, không câu mở lời của RM. Sản phẩm khách đã ẩn
        hay đã đăng ký trong thời gian chờ thì không chào lại (cùng chính sách với gợi ý cho nhân viên). Chế độ khách: cid lấy từ tài khoản đăng nhập."""
        v, done = self.view(cid), self.responded()
        out = []
        for i in self._offers(v):
            state = (done.get((cid, i["product"])) or {}).get("event_type")
            if state == "dismiss":
                continue
            out.append({"product": i["product"], "label": i.get("label") or self.labels.get(i["product"], i["product"]),
                        "headline": i.get("headline") or None,
                        "reasons": [str(r["text"]) for r in (i.get("reasons") or []) if r.get("text") and r.get("type") != "rule_pass"][:3],
                        "accepted": state == "accept"})
        return {"client_id": cid, "name": self.card(cid)["name"], "offers": out[:self.DEMO_LIMIT]}

    def demo_event(self, user: A.User, cid: str, product: str, event: str, event_id: str) -> Dict[str, Any]:
        if cid not in self.demo_ids():
            raise LookupError("Không có khách mẫu này.")
        return self._record(user, cid, product, event, event_id, "portal_customer", "customer_demo", demo=True)

    def customer_event(self, user: A.User, product: str, event: str, event_id: str) -> Dict[str, Any]:
        return self._record(user, user.client_id, product, event, event_id, "portal_customer", "customer")

    # ---------------------------------------------------------------- chiến dịch, rủi ro
    def campaign(self, product: str, n: int, cost: float) -> Dict[str, Any]:
        from recsys.v2.config import COREBANK as DOM

        raw = self.q(D.sql_campaign(product, D.CAMPAIGN_MAX), max_rows=D.CAMPAIGN_MAX)
        pool = RC.campaign_pool(raw, set(self.responded()), product)
        ok, top = pool["rows"], pool["rows"][:n]
        exp = sum(r["p_calibrated"] for r in top)
        rnd = sum(r["p_calibrated"] for r in ok) / len(ok) * len(top) if ok else 0.0
        value, spend = DOM.product(product).value, len(top) * cost
        return {"product": product, "label": self.labels[product], "currency": DOM.currency, "available": len(ok),
                "holdout": pool["holdout"], "cooldown": pool["cooldown"], "expected": exp, "lift": exp / rnd - 1 if rnd else None,
                "value": exp * value, "roi": (exp * value - spend) / spend if spend else None,
                "rows": [{**self.card(str(r["client_id"])), "p": r["p_calibrated"], "expected_value": r["expected_value"],
                          "month": str(r["scored_month"])[:7], "model_version": r["model_version"]} for r in top]}

    def sanctions(self, min_confidence: float) -> List[Dict[str, Any]]:
        from agent.tools import AthenaBackend, Tools

        def load():
            out = Tools(AthenaBackend(self.p.workgroup, session=self.session())).call(
                "sanctions_review", {"uid": None, "min_confidence": min_confidence, "limit": 100})
            if out.get("_is_error"):
                raise D.QueryError(str(out.get("error")))
            return [{"customer": r["Khách"], "matched": r["Trùng tên với"], "confidence": r["Độ tin cậy"], "basis": r["Căn cứ"],
                     "source": r["Nguồn khách"], "customer_uid": r["uid khách"], "matched_uid": r["uid đối tượng"]}
                    for r in D.review_rows(out.get("rows", []))]
        return self.cache.get(("aml", min_confidence), RISK_TTL, load, stale=RISK_STALE)

    def fraud(self) -> Dict[str, Any]:
        nums = ("n", "n_fraud", "tp", "fp", "fn", "precision", "recall", "f1", "alert_rate")
        summary, daily = parallel(lambda: self.q(D.SQL_FRAUD_SUMMARY, ttl=RISK_TTL, stale=RISK_STALE),
                                  lambda: self.q(D.SQL_FRAUD_DAILY, max_rows=5000, ttl=RISK_TTL, stale=RISK_STALE))
        s = [{**r, **{k: fnum(r.get(k)) for k in nums}, "label": D.RULE_VI.get(r["rule"], r["rule"])} for r in summary]
        d = [{"date": str(r["txn_date"])[:10], "rule": r["rule"], "label": D.RULE_VI.get(r["rule"], r["rule"]),
              "precision": fnum(r["precision"]), "recall": fnum(r["recall"])} for r in daily]
        return {"summary": s, "daily": d}

    def online(self) -> Dict[str, Any]:
        """Phản hồi của khách theo hai cách xếp hạng; chỉ so sánh khi mỗi nhóm đủ 100 khách."""
        from recsys.v2.online import online_metrics, srm, two_proportion

        ev = self.past_events()
        if not ev:
            return {"rows": [], "test": None}
        om = online_metrics(ev)
        names = {"*": "Tất cả", **{k: v[1] for k, v in D.PRODUCTS.items()}}
        rows = [{"variant": {"control": "Theo độ phổ biến", "treatment": "Theo mô hình"}.get(r["variant"], r["variant"]),
                 "product": names.get(r["product"], r["product"]), **{k: r[k] for k in ("impression", "click", "accept", "dismiss")}}
                for r in om["rows"]]
        a, b = om["per_user"].get("control", {}), om["per_user"].get("treatment", {})
        test = None
        if min(a.get("users", 0), b.get("users", 0)) >= 100:
            z = two_proportion(a["users_accept"], a["users"], b["users_accept"], b["users"])
            test = {"control": z["rate_a"], "treatment": z["rate_b"], "p_value": z["p_value"], "split_ok": bool(srm(a["users"], b["users"])["ok"])}
        return {"rows": rows, "test": test}
