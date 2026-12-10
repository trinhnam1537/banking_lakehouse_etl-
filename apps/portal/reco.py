"""Gợi ý cho màn hình nhân viên: đọc Reco API (hoặc bảng gold khi chạy máy cá nhân), ẩn khách holdout, gửi phản hồi có gửi lại."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, Iterable, List, Optional

from recsys.v2.online import RecoEvent, in_holdout

EVENT_VI = {"accept": "Khách đồng ý", "dismiss": "Khách không quan tâm", "click": "Đã giới thiệu", "impression": "Đã hiển thị"}


@dataclass
class RecoView:
    client_id: str
    known: bool = True                  # False: khách chưa có bản chấm
    holdout: bool = False               # nhóm đối chứng: KHÔNG được chào, nên không mang theo gợi ý nào
    scored_month: str = ""
    model_version: str = ""
    variant: str = ""
    items: List[Dict[str, Any]] = field(default_factory=list)
    fallback: Optional[Dict[str, Any]] = None
    blocked: List[Dict[str, str]] = field(default_factory=list)      # {product, label, text}

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def from_api(api, client_id: Any, labels: Dict[str, str]) -> RecoView:
    """API đã ẩn lời chào của khách holdout; "vì sao không" hỏi song song cho các sản phẩm không được chào."""
    cid = str(int(client_id))
    doc = api.recommendations(cid)
    v = RecoView(cid, holdout=bool(doc.get("holdout")), scored_month=str(doc.get("scored_month") or ""),
                 model_version=str(doc.get("model_version") or ""), variant=str(doc.get("variant") or ""))
    if v.holdout:
        return v
    v.items, v.fallback = list(doc.get("items") or []), doc.get("fallback")
    offered = {i["product"] for i in v.items}
    rest = [p for p in labels if p not in offered]
    with ThreadPoolExecutor(max_workers=4) as ex:
        res = list(ex.map(lambda p: api.call("GET", f"/v1/why-not/{cid}/{p}"), rest))
    for p, (code, body, _) in zip(rest, res):
        if code == 404:                 # API trả 404 khi khách không có tài liệu chấm
            v.known = False
        elif code >= 400:
            raise RuntimeError(f"why-not {p}: HTTP {code}")
        else:
            v.blocked += [{"product": p, "label": labels[p], "text": r["text"]} for r in body.get("reasons") or []]
    return v


def from_tables(rows: Iterable[Dict[str, Any]], reasons: Iterable[Dict[str, Any]], client_id: Any,
                labels: Dict[str, str]) -> RecoView:
    """Cùng kết quả từ reco_topk + reco_reason (không có Reco API)."""
    rows, reasons = list(rows), list(reasons)
    v = RecoView(str(client_id), known=bool(rows or reasons), holdout=in_holdout(client_id))
    if rows:
        v.scored_month, v.model_version = str(rows[0]["scored_month"]), str(rows[0]["model_version"])
        v.variant = str(rows[0]["variant"] or "")
    if v.holdout:
        return v
    for r in rows:
        mine = [{"type": x["reason_type"], "text": x["text_vi"]} for x in reasons
                if x["rec_uid"] == r["rec_uid"] and x["status"] == "shown"]
        v.items.append({"rank": int(float(r["rank"])), "product": r["product"], "label": r["product_label"],
                        "p": float(r["p_calibrated"]), "headline": r.get("headline_vi"), "pitch": r.get("pitch"),
                        "rec_uid": r["rec_uid"], "source": "model", "reasons": mine})
    v.blocked = [{"product": x["product"], "label": labels.get(x["product"], x["product"]), "text": x["text_vi"]}
                 for x in reasons if x["status"] == "blocked"]
    return v


def make_event(view: Dict[str, Any], item: Dict[str, Any], event_type: str, surface: str, actor: str) -> Dict[str, Any]:
    """Sự kiện + uid của lời chào. event_id cố định từ lúc bấm: gửi lại bao nhiêu lần cũng chỉ tính một."""
    ev = RecoEvent(client_id=str(view["client_id"]), product=str(item["product"]), event_type=event_type,
                   variant=str(view.get("variant") or ""), model_version=str(view.get("model_version") or ""),
                   rank=int(item.get("rank") or 1), p_shown=item.get("p"), surface=surface, domain="corebank", actor=actor)
    return {"event": ev, "uid": item.get("rec_uid") or item.get("fallback_uid")}


def send(log, rec: Dict[str, Any]) -> None:
    if hasattr(log, "sql"):             # ApiEventLog: kèm uid để nối với gợi ý trên gold / KG
        log.write(rec["event"], rec_uid=rec["uid"])
    else:
        log.write(rec["event"])


def flush(log, pending: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Gửi lại các sự kiện đang chờ; trả về những sự kiện vẫn lỗi (kèm lý do)."""
    left = []
    for rec in pending:
        try:
            send(log, rec)
        except Exception as e:  # noqa: BLE001  (mạng / API lỗi: giữ lại, không mất phản hồi của nhân viên)
            left.append({**rec, "error": f"{type(e).__name__}: {str(e)[:160]}"})
    return left


def campaign_pool(rows: Iterable[Dict[str, Any]], suppressed: set, product: str) -> Dict[str, Any]:
    """Danh sách liên hệ được phép: bỏ khách holdout (giữ phép đo tác động) và khách đang trong thời gian chờ."""
    keep, n_hold, n_cool = [], 0, 0
    for r in rows:
        if in_holdout(r["client_id"]):
            n_hold += 1
        elif (str(r["client_id"]), product) in suppressed:
            n_cool += 1
        else:
            keep.append({**r, "p_calibrated": float(r["p_calibrated"]), "expected_value": float(r["expected_value"])})
    return {"rows": keep, "holdout": n_hold, "cooldown": n_cool}
