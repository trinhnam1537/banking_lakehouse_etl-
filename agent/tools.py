"""Tool hẹp, có kiểu của agent (mỗi kết quả kèm uid để trích); mọi tham số SQL được kiểm regex/escape chống injection."""

from __future__ import annotations

import getpass
import hashlib
import json
import os
import re
import time
from typing import Any, Callable, Dict, List, Optional, Protocol

from . import catalog as C
from . import metrics as MT

DB = "track_a_onto"
UID = re.compile(r"^[0-9a-f]{32}$")
CLASS = re.compile(r"^fin:[A-Za-z][A-Za-z0-9_]*$")
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
READ_DBS = ("track_a_onto", "track_a_gold")
FORBIDDEN = re.compile(r"\b(insert|update|delete|merge|drop|create|alter|grant|revoke|unload|msck|call|optimize|vacuum)\b",
                       re.IGNORECASE)
MAX_ROWS = 200


def _ids_in(obj: Any, out: set) -> None:
    """Mọi id 32 hex (uid, triple_id, cite_id của metric) trong kết quả tool, kể cả lồng nhau."""
    if isinstance(obj, dict):
        for v in obj.values():
            _ids_in(v, out)
    elif isinstance(obj, list):
        for v in obj:
            _ids_in(v, out)
    elif isinstance(obj, str) and UID.match(obj):
        out.add(obj)


class ToolError(ValueError):
    """Lỗi do tham số: trả về cho LLM dưới dạng tool_result is_error để nó tự sửa."""


class Backend(Protocol):
    def run_sql(self, sql: str) -> List[Dict[str, Any]]: ...


class GraphBackend(Protocol):
    """openCypher CHỈ ĐỌC trên Neptune (bản chiếu track_a_onto, xem fingraph-docs/etl/NEPTUNE.md)."""
    def run_cypher(self, query: str, params: Dict[str, Any]) -> List[Dict[str, Any]]: ...


def _uid(v: str) -> str:
    if not isinstance(v, str) or not UID.match(v):
        raise ToolError(f"uid phai la 32 ky tu hex, nhan duoc {v!r}. Dung find_entity de lay uid.")
    return v


def _cls(v: str) -> str:
    if not isinstance(v, str) or not CLASS.match(v):
        raise ToolError(f"class_iri phai dang fin:TenLop, nhan duoc {v!r}. Dung describe de tra lop.")
    return v


def _date(v: Optional[str]) -> Optional[str]:
    if v is None:
        return None
    if not isinstance(v, str) or not DATE.match(v):
        raise ToolError(f"ngay phai dang YYYY-MM-DD, nhan duoc {v!r}")
    return v


def _text(v: str, n: int = 80) -> str:
    if not isinstance(v, str) or not v.strip():
        raise ToolError("text rong")
    return v.strip()[:n].replace("'", "''")


def _at(alias: str, as_of: Optional[str]) -> str:
    if not as_of:
        return ""
    return f" AND {alias}.valid_from <= DATE '{as_of}' AND ({alias}.valid_to IS NULL OR {alias}.valid_to >= DATE '{as_of}')"


# ---------------------------------------------------------------- SQL (tách để test)

def sql_find_entity(text: str, class_iri: Optional[str], limit: int) -> str:
    t = _text(text).lower()
    where = f"lower(label) LIKE '%{t}%'"
    if class_iri:
        where += f" AND (class_iri = '{_cls(class_iri)}' OR contains(also_types, '{class_iri}'))"
    return (f"SELECT uid, class_iri, label, source_system FROM {DB}.entity WHERE {where} "
            f"ORDER BY label LIMIT {max(1, min(int(limit), 50))}")


def sql_customer_360(uid: str, as_of: Optional[str]) -> str:
    u, d = _uid(uid), _date(as_of)
    return f"""
SELECT 'holding' AS kind, h.triple_id, p.class_iri AS item_class, p.label AS item_label, hd.uid AS item_uid,
       h.valid_from, h.valid_to, element_at(hd.attributes, 'status') AS detail, h.source_dataset
FROM {DB}.triple h
JOIN {DB}.entity hd ON hd.uid = h.object_uid
JOIN {DB}.triple o ON o.subject_uid = h.object_uid AND o.predicate_iri = 'fin:ofProduct'
JOIN {DB}.entity p ON p.uid = o.object_uid
WHERE h.subject_uid = '{u}' AND h.predicate_iri = 'fin:hasHolding'{_at('h', d)}
UNION ALL
SELECT replace(t.predicate_iri, 'fin:', '') AS kind, t.triple_id, e.class_iri, e.label, e.uid,
       t.valid_from, t.valid_to, CAST(NULL AS varchar), t.source_dataset
FROM {DB}.triple t JOIN {DB}.entity e ON e.uid = t.object_uid
WHERE t.subject_uid = '{u}' AND t.predicate_iri IN ('fin:holdsAccount', 'fin:isAuthorizedOn', 'fin:locatedIn'){_at('t', d)}
ORDER BY kind, valid_from""".strip()


def sql_entity(uid: str) -> str:
    return f"SELECT uid, class_iri, also_types, label, source_system, source_dataset, natural_key, attributes, " \
           f"valid_from, valid_to FROM {DB}.entity WHERE uid = '{_uid(uid)}'"


# ---------------------------------------------------------------- hệ gợi ý (fingraph-docs/etl/ARCHITECTURE-ROLES.md)
# Bảng phục vụ chung (recsys/v2/refresh.py publish); rec_uid / reason_uid = uid node trên đồ thị.
RECO_DOMAIN = "corebank"


def _cid(v: Any) -> str:
    c = str(v).strip()
    if not re.fullmatch(r"\d{1,9}", c):
        raise ToolError("client_id phai la so nguyen (vd 2)")
    return c


def sql_reco(cid: str) -> str:
    return ("SELECT rank, product, product_label, product_iri, p_calibrated, expected_value, headline_vi, pitch, variant, "
            "model_version, scored_month, rec_uid, customer_uid, product_uid FROM track_a_gold.reco_topk "
            f"WHERE domain = '{RECO_DOMAIN}' AND client_id = '{_cid(cid)}' ORDER BY rank")


def sql_reco_reasons(cid: str, product: Optional[str] = None) -> str:
    extra = f" AND product = '{product}'" if product else ""
    return ("SELECT rec_uid, reason_uid, product, status, reason_type, feature, value, population_pct, adopter_median, "
            "text_vi, evidence_uid, evidence_kind FROM track_a_gold.reco_reason "
            f"WHERE domain = '{RECO_DOMAIN}' AND client_id = '{_cid(cid)}'{extra} ORDER BY product, ordinal")


def sql_holding_evidence(customer_uid: str, product_uids: List[str]) -> str:
    """Cạnh hasHolding thật trên đồ thị cho lý do "đang giữ": triple_id + ngày bắt đầu giữ (bằng chứng kiểm chứng được)."""
    pl = ", ".join(f"'{_uid(u)}'" for u in product_uids)
    return (f"SELECT h.triple_id, h.valid_from, o.object_uid AS product_uid FROM {DB}.triple h "
            f"JOIN {DB}.triple o ON o.subject_uid = h.object_uid AND o.predicate_iri = 'fin:ofProduct' "
            f"WHERE h.subject_uid = '{_uid(customer_uid)}' AND h.predicate_iri = 'fin:hasHolding' "
            f"AND o.object_uid IN ({pl}) ORDER BY h.valid_from")


def sql_neighborhood(uid: str, predicate_iri: Optional[str], direction: str, limit: int) -> str:
    u = _uid(uid)
    pred = f" AND t.predicate_iri = '{_cls(predicate_iri)}'" if predicate_iri else ""
    lim = max(1, min(int(limit), 100))
    out = (f"SELECT 'out' AS dir, t.triple_id, t.predicate_iri, t.object_uid AS other_uid, e.class_iri, e.label, "
           f"t.object_literal, t.weight, t.valid_from, t.valid_to, t.is_inferred, t.confidence "
           f"FROM {DB}.triple t LEFT JOIN {DB}.entity e ON e.uid = t.object_uid WHERE t.subject_uid = '{u}'{pred}")
    inc = (f"SELECT 'in' AS dir, t.triple_id, t.predicate_iri, t.subject_uid AS other_uid, e.class_iri, e.label, "
           f"t.object_literal, t.weight, t.valid_from, t.valid_to, t.is_inferred, t.confidence "
           f"FROM {DB}.triple t JOIN {DB}.entity e ON e.uid = t.subject_uid WHERE t.object_uid = '{u}'{pred}")
    parts = {"out": [out], "in": [inc], "both": [out, inc]}.get(direction)
    if parts is None:
        raise ToolError("direction phai la out | in | both")
    return " UNION ALL ".join(parts) + f" ORDER BY predicate_iri, valid_from LIMIT {lim}"


def sql_count_holders(product_class: str, region_label: Optional[str], as_of: Optional[str]) -> str:
    """CQ2: số khách giữ sản phẩm lớp X (gồm lớp con); dòng tổng '*' đếm khách khác nhau, không cộng các lớp con."""
    c, d = _cls(product_class), _date(as_of)
    region = ""
    if region_label:
        r = _text(region_label).lower()
        # khach -> locatedIn quan -> partOf vung (2 buoc, du cho cay Berka/corebank)
        region = f"""
  AND EXISTS (SELECT 1 FROM {DB}.triple l
              JOIN {DB}.triple po ON po.subject_uid = l.object_uid AND po.predicate_iri = 'fin:partOf'
              JOIN {DB}.entity rg ON rg.uid = po.object_uid
              WHERE l.subject_uid = h.subject_uid AND l.predicate_iri = 'fin:locatedIn'
                AND lower(rg.label) LIKE '%{r}%')"""
    return f"""
SELECT coalesce(p.class_iri, '*') AS class_iri,
       coalesce(p.label, 'TONG so khach khac nhau (moi lop con)') AS label,
       c.source_system, count(DISTINCT h.subject_uid) AS customers
FROM {DB}.triple h
JOIN {DB}.triple o ON o.subject_uid = h.object_uid AND o.predicate_iri = 'fin:ofProduct'
JOIN {DB}.entity p ON p.uid = o.object_uid
JOIN {DB}.subclass s ON s.class_iri = p.class_iri AND s.ancestor_iri = '{c}'
JOIN {DB}.entity c ON c.uid = h.subject_uid
WHERE h.predicate_iri = 'fin:hasHolding'{_at('h', d)}{region}
GROUP BY GROUPING SETS ((p.class_iri, p.label, c.source_system), (c.source_system))
ORDER BY c.source_system, (p.class_iri IS NULL) DESC, customers DESC""".strip()


# ---------------------------------------------------------------- openCypher (Neptune)
# Giá trị đi qua `params`, không ghép chuỗi; độ dài đường đi chỉ chèn số nguyên đã kiểm biên.

LINK_TYPES = ("transfersTo", "isHeldBy", "involvedIn", "isDirectlyOwnedBy", "sameAs", "holdsAccount",
              "isAuthorizedOn", "atBank", "hasHolding", "ofProduct")
MAX_LINK_HOPS = 6


def cypher_explain_link(hops: int) -> str:
    h = max(1, min(int(hops), MAX_LINK_HOPS))
    rel = "|".join(LINK_TYPES)
    return (f"MATCH p = (a)-[:{rel}*{h}]-(b) WHERE id(a) = $a AND id(b) = $b "
            "RETURN [n IN nodes(p) | {uid: id(n), label: n.label, labels: labels(n)}] AS nodes, "
            "[r IN relationships(p) | {triple_id: id(r), type: type(r), from_uid: id(startNode(r)), "
            "to_uid: id(endNode(r)), weight: r.weight, confidence: r.confidence}] AS edges LIMIT 1")


CYPHER_AML_CASES = (
    "MATCH (a) WHERE id(a) = $uid "
    "OPTIONAL MATCH (a)-[i:involvedIn]->(v)-[h:hasTypology]->(t) "
    "OPTIONAL MATCH (a)-[o:isHeldBy]->(p) "
    "RETURN a.label AS label, labels(a) AS labels, "
    "collect(DISTINCT {attempt_uid: id(v), attempt: v.label, typology: t.label, detail: v.typology_detail, "
    "triple_id: id(i), typology_triple_id: id(h)}) AS attempts, "
    "collect(DISTINCT {owner_uid: id(p), owner: p.label, triple_id: id(o)}) AS owners")


def cypher_aml_transfers(hops: int) -> str:
    h = max(1, min(int(hops), 2))
    return (f"MATCH p = (a)-[:transfersTo*1..{h}]-(b) WHERE id(a) = $uid "
            "UNWIND relationships(p) AS r "
            "WITH DISTINCT r, startNode(r) AS s, endNode(r) AS e "
            "OPTIONAL MATCH (s)-[:involvedIn]->(vs) OPTIONAL MATCH (e)-[:involvedIn]->(ve) "
            "RETURN id(r) AS triple_id, id(s) AS from_uid, s.label AS from_label, id(e) AS to_uid, "
            "e.label AS to_label, r.weight AS n_txn, r.valid_from AS first_date, "
            "count(DISTINCT vs) > 0 AS from_flagged, count(DISTINCT ve) > 0 AS to_flagged "
            "ORDER BY n_txn DESC LIMIT $limit")


def sql_sanctions_review(uid: Optional[str], min_confidence: Optional[float], limit: int) -> str:
    """Hàng đợi duyệt O8: cặp khách ~ thực thể OpenSanctions confidence [0.6, 0.9), chưa thành sameAs; không chứa PII."""
    try:
        lo = 0.6 if min_confidence is None else float(min_confidence)
    except (TypeError, ValueError):
        raise ToolError("min_confidence phai la so") from None
    if not 0.0 <= lo <= 1.0:
        raise ToolError("min_confidence phai trong [0, 1]")
    who = f" AND (r.uid_a = '{_uid(uid)}' OR r.uid_b = '{uid}')" if uid else ""
    return f"""
SELECT r.uid_a, ea.class_iri AS class_a, ea.label AS label_a, ea.source_system AS source_a,
       r.uid_b, eb.class_iri AS class_b, eb.label AS label_b, eb.source_system AS source_b,
       r.confidence, r.rule_id, r.evidence
FROM {DB}.same_as_review r
JOIN {DB}.entity ea ON ea.uid = r.uid_a
JOIN {DB}.entity eb ON eb.uid = r.uid_b
WHERE r.confidence >= {lo:.4f}{who}
ORDER BY r.confidence DESC, r.uid_a LIMIT {max(1, min(int(limit), 100))}""".strip()


def check_readonly_sql(sql: str, read_dbs: tuple = READ_DBS) -> str:
    s = sql.strip().rstrip(";")
    if ";" in s:
        raise ToolError("chi mot cau lenh")
    if not re.match(r"^(select|with)\b", s, re.IGNORECASE):
        raise ToolError("chi cho SELECT / WITH")
    if FORBIDDEN.search(s):
        raise ToolError("cau lenh co tu khoa ghi/DDL")
    dbs = {m.lower() for m in re.findall(r"\b([a-z_][a-z0-9_]*)\.[a-z_][a-z0-9_]*\b", s, re.IGNORECASE)}
    tables_dbs = {d for d in dbs if d.startswith(("track_", "silver_", "raw_"))}
    if tables_dbs - set(read_dbs):
        raise ToolError(f"chi doc duoc {read_dbs}, cau co {sorted(tables_dbs - set(read_dbs))}")
    if not re.search(r"\blimit\s+\d+\s*$", s, re.IGNORECASE):
        s += f" LIMIT {MAX_ROWS}"
    return s


# ---------------------------------------------------------------- định nghĩa tool cho Claude

def _obj(props: Dict[str, Any], required: List[str]) -> Dict[str, Any]:
    # strict: true đòi additionalProperties false và MỌI trường trong required; trường tuỳ chọn = nullable
    return {"type": "object", "properties": props, "required": required, "additionalProperties": False}


_S = {"type": "string"}
_NS = {"type": ["string", "null"]}

TOOL_SPECS: List[Dict[str, Any]] = [
    {"name": "lineage", "strict": True,
     "description": "Dong du lieu cua mot bang hoac lop ontology: du lieu den tu dau (entry nguon -> landing -> entry silver -> bang), "
                    "job nao ghi (Glue job, cach kich, lich), cau hinh o dau (bang job_config + khoa, file YAML, --TRANSFORM, "
                    "mapping), ai dung tiep (transform, bang gold / pre-train / ontology, trang app) va lop ontology nao dung tu "
                    "bang. term = ten bang (silver_berka.loan hoac loan) hoac IRI lop (fin:Loan). direction: both | upstream | "
                    "downstream. Moi chang co ref_id de trich [ref:<id>].",
     "input_schema": _obj({"term": _S, "direction": {"type": "string", "enum": ["both", "upstream", "downstream"]}},
                          ["term", "direction"])},
    {"name": "describe", "strict": True,
     "description": "Tra nghia mot khai niem cua ontology FinGraph theo ten tieng Viet/Anh, IRI (fin:Loan) hoac ma "
                    "nguon (santander:ind_tjcr_fin_ult1). Tra ve dinh nghia, lop cha/con, ma nguon, nguon co du lieu. "
                    "Goi truoc khi dung mot lop trong tool khac neu chua chac IRI.",
     "input_schema": _obj({"term": _S}, ["term"])},
    {"name": "find_entity", "strict": True,
     "description": "Tim node theo nhan (vd 'Khach 2', 'Tai khoan 10', 'Praha'). Tra uid de dung cho tool khac. "
                    "class_iri (tuy chon) loc theo lop, vd fin:Customer.",
     "input_schema": _obj({"text": _S, "class_iri": _NS, "limit": {"type": ["integer", "null"]}},
                          ["text", "class_iri", "limit"])},
    {"name": "customer_360", "strict": True,
     "description": "Ho so mot khach (uid): san pham dang giu, tai khoan so huu / duoc uy quyen, vi tri. as_of "
                    "(YYYY-MM-DD, tuy chon) = trang thai tai ngay do. Moi dong co triple_id de trich dan.",
     "input_schema": _obj({"uid": _S, "as_of": _NS}, ["uid", "as_of"])},
    {"name": "neighborhood", "strict": True,
     "description": "Cac canh mot buoc quanh mot node (uid). predicate_iri tuy chon (vd fin:transfersTo); "
                    "direction out | in | both. Dung de giai thich lien ket giua hai thuc the.",
     "input_schema": _obj({"uid": _S, "predicate_iri": _NS, "direction": {"type": "string", "enum": ["out", "in", "both"]},
                           "limit": {"type": ["integer", "null"]}}, ["uid", "predicate_iri", "direction", "limit"])},
    {"name": "count_holders", "strict": True,
     "description": "Dem so khach giu san pham thuoc mot lop (GOM MOI LOP CON, vd fin:CreditProduct gom the va vay), "
                    "tuy chon loc theo vung (nhan vung) va ngay as_of. Chia theo lop la va nguon du lieu.",
     "input_schema": _obj({"product_class": _S, "region": _NS, "as_of": _NS}, ["product_class", "region", "as_of"])},
    {"name": "query", "strict": True,
     "description": "SQL CHI DOC (Athena/Trino) tren track_a_onto (entity, triple, class, property, subclass, concept, "
                    "same_as, same_as_review, closure, product_transition) va track_a_gold. Chi dung khi cac tool "
                    "tren khong du. Toi da 200 dong.",
     "input_schema": _obj({"sql": _S}, ["sql"])},
    {"name": "explain_link", "strict": True,
     "description": "Duong di NGAN NHAT giua hai node (uid_a, uid_b) tren do thi Neptune, qua chuyen tien, so huu, "
                    "tham gia vu rua tien, trung thuc the... toi da max_hops buoc (<= 6). Moi canh co triple_id. "
                    "Neptune chi chua VUNG DIEU TRA AML; khong thay duong thi noi ro la khong thay trong vung do.",
     "input_schema": _obj({"uid_a": _S, "uid_b": _S, "max_hops": {"type": ["integer", "null"]}},
                          ["uid_a", "uid_b", "max_hops"])},
    {"name": "aml_subgraph", "strict": True,
     "description": "Ho so dieu tra AML cua mot tai khoan (uid): vu rua tien + kieu hinh (FAN-OUT, CYCLE...), "
                    "chu so huu, va luoi chuyen tien quanh no trong hops buoc (1 hoac 2), danh dau doi tac da nam "
                    "trong vu nao.",
     "input_schema": _obj({"uid": _S, "hops": {"type": ["integer", "null"]}, "limit": {"type": ["integer", "null"]}},
                          ["uid", "hops", "limit"])},
    {"name": "sanctions_review", "strict": True,
     "description": "Ung vien TRUNG TEN khach noi bo ~ doi tuong cam van (OpenSanctions) DANG CHO NGUOI DUYET "
                    "(confidence 0.6-0.9, CHUA xac nhan, chua thanh canh sameAs). uid (tuy chon) loc theo mot "
                    "khach/thuc the; evidence cho biet ten khop chinh xac hay gan dung, nam sinh, quoc gia. "
                    "Bat buoc noi 'kha nang trung X%', khong ket luan khach la doi tuong cam van.",
     "input_schema": _obj({"uid": _NS, "min_confidence": {"type": ["number", "null"]},
                           "limit": {"type": ["integer", "null"]}}, ["uid", "min_confidence", "limit"])},
    {"name": "recommend", "strict": True,
     "description": "Goi y san pham tiep theo cho MOT khach (he goi y v2, khach core banking o thang moi nhat): hang, "
                    "san pham, xac suat da hieu chinh, tieu de, LY DO CO CAU TRUC (gia tri that, so voi khach khac, "
                    "san pham dang giu kem triple_id tren do thi, luat du dieu kien), loi chao, nhom thu nghiem, phien "
                    "ban model. customer = client_id (so, vd Khach 2 -> '2') HOAC uid khach (32 hex). Trich [uid:<rec_uid>] cho goi y "
                    "va [uid:<reason_uid>] / [triple:<evidence_triple_id>] cho tung ly do. Chi neu ly do co trong ket "
                    "qua. Khong co dong = khong co goi y phu hop -> dung why_not de giai thich.",
     # MỘT tham số bắt buộc (không nullable): Bedrock giới hạn tổng số tham số union của mọi tool strict (<= 16)
     "input_schema": _obj({"customer": _S}, ["customer"])},
    {"name": "why_not", "strict": True,
     "description": "Vi sao KHONG chao san pham X cho khach: khach da giu, khong qua luat du dieu kien (kem gia tri "
                    "hien tai va nguong), dang trong thoi gian cho sau phan hoi, hoac kha nang qua thap. Neu X DA duoc "
                    "goi y thi tra hang va xac suat. product = ma (loan, card_classic, card_junior, card_gold) hoac IRI "
                    "(fin:GoldCard). Trich [uid:<reason_uid>].",
     "input_schema": _obj({"client_id": _S, "product": _S}, ["client_id", "product"])},
    {"name": "product_catalog", "strict": True,
     "description": "Danh muc san pham ma he goi y duoc chao (tu ontology: ma, lop, nhan, gia tri gia dinh, loi chao, "
                    "luat du dieu kien kem nguong). Dung cho cau hoi 'ngan hang chao nhung san pham nao', 'dieu kien "
                    "the vang la gi'. Trich [metric:<cite_id>].",
     "input_schema": _obj({}, [])},
    {"name": "metric", "strict": True,
     "description": "THONG KE TONG HOP co dinh nghia san (tang chi so), doc silver/gold duoi quyen persona. Dung cho cau "
                    "hoi dem / ti le / trung binh theo nhom (vd ti le dang ky tien gui theo nghe nghiep, so vu rua tien "
                    "theo kieu hinh, so doanh nghiep MBD mua ca 4 san pham, precision/recall rule gian lan the). "
                    "by: toi da 2 chieu; filters: [{name, value}] (bo loc dang co thi value 'true'). Ket qua co cite_id "
                    "va source_tables: trich [metric:<cite_id>] va neu ten bang nguon. Chi so: " + MT.spec_text(),
     "input_schema": _obj({"metric": {"type": "string", "enum": sorted(MT.METRICS)},
                           "by": {"type": ["array", "null"], "items": {"type": "string"}},
                           "filters": {"type": ["array", "null"], "items": _obj({"name": _S, "value": _S}, ["name", "value"])}},
                          ["metric", "by", "filters"])},
]


class Tools:
    """Thực thi tool. Ghi lại mọi id đã trả về trong phiên -> dữ liệu cho kiểm grounding."""

    def __init__(self, backend: Backend, cat: Optional[Dict[str, Any]] = None,
                 log: Optional[Callable[[Dict[str, Any]], None]] = None, graph: Optional[GraphBackend] = None,
                 asker: Optional[str] = None, persona: Optional[str] = None):
        self.backend = backend
        self.graph = graph
        self.cat = cat if cat is not None else C.load()
        self.seen_ids: set = set()
        self.log = log or (lambda rec: None)
        # Nhật ký kiểm toán (checklist O11): người hỏi, persona, tool, id trả về. Mặc định persona = workgroup Athena.
        self.asker = asker or os.environ.get("FINGRAPH_ASKER") or getpass.getuser()
        self.persona = persona or getattr(backend, "workgroup", None)
        self.audit_path = os.environ.get("FINGRAPH_AGENT_AUDIT")   # JSONL; không đặt thì chỉ gọi self.log

    def _rows(self, sql: str) -> List[Dict[str, Any]]:
        rows = self.backend.run_sql(sql)
        for r in rows:
            for k in ("uid", "triple_id", "item_uid", "other_uid", "subject_uid", "object_uid"):
                v = r.get(k)
                if isinstance(v, str) and UID.match(v):
                    self.seen_ids.add(v)
        return rows

    def _collect(self, obj: Any) -> None:
        """Thu MỌI id 32 hex trong kết quả lồng nhau (đường đi, danh sách cạnh) cho kiểm grounding."""
        if isinstance(obj, dict):
            for v in obj.values():
                self._collect(v)
        elif isinstance(obj, list):
            for v in obj:
                self._collect(v)
        elif isinstance(obj, str) and UID.match(obj):
            self.seen_ids.add(obj)

    def _cypher(self, query: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        if self.graph is None:
            raise ToolError("Neptune chua bat (scripts/neptune-session.ps1 start); dung neighborhood (Athena) thay the")
        rows = self.graph.run_cypher(query, params)
        self._collect(rows)
        return rows

    def call(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        t0 = time.monotonic()
        try:
            out = self._dispatch(name, args)
            ok = True
        except ToolError as e:
            out, ok = {"error": str(e)}, False
        ids: set = set()
        if ok:
            _ids_in(out, ids)
            self.seen_ids |= ids
        rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "asker": self.asker, "persona": self.persona, "tool": name,
               "args": args, "ok": ok, "rows": len(out.get("rows", [])) if ok else 0,
               "ids": sorted(ids)[:50], "ms": int((time.monotonic() - t0) * 1000)}
        self.log(rec)
        if self.audit_path:
            with open(self.audit_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
        return out if ok else {**out, "_is_error": True}

    def _client_id(self, a: Dict[str, Any]) -> str:
        """client_id trực tiếp, hoặc tra từ uid khách (Berka hay corebank: cùng client_id, nối bằng fin:sameAs)."""
        v = str(a.get("customer") or "").strip()
        if not v:
            raise ToolError("can customer = client_id hoac uid khach")
        if not UID.match(v):
            return _cid(v)
        ent = self._rows(sql_entity(v))
        nk = str(ent[0].get("natural_key") or "") if ent else ""
        if not ent or ent[0].get("class_iri") != "fin:Customer" or not nk.startswith("client_id="):
            raise ToolError("uid khong phai khach hang co client_id")
        return _cid(nk.split("=", 1)[1])

    def _recommend(self, cid: str) -> Dict[str, Any]:
        recs = self.backend.run_sql(sql_reco(cid))
        reasons = self.backend.run_sql(sql_reco_reasons(cid))
        shown = [r for r in reasons if r.get("status") == "shown"]
        # bằng chứng "đang giữ" trên đồ thị: triple_id của cạnh hasHolding thật + ngày bắt đầu giữ
        held = sorted({r["evidence_uid"] for r in shown if r.get("evidence_kind") == "held_product" and r.get("evidence_uid")})
        ev = {}
        if recs and held:
            for h in self._rows(sql_holding_evidence(recs[0]["customer_uid"], held)):
                ev.setdefault(h["product_uid"], h)
        for r in shown:
            h = ev.get(r.get("evidence_uid"))
            if h:
                r["evidence_triple_id"], r["held_since"] = h["triple_id"], h["valid_from"]
        for rec in recs:
            rec["reasons"] = [{k: v for k, v in r.items() if k not in ("rec_uid", "product", "status")}
                              for r in shown if r.get("rec_uid") == rec["rec_uid"]]
        out = {"client_id": cid, "rows": recs, "source_tables": ["track_a_gold.reco_topk", "track_a_gold.reco_reason"],
               "note": "p_calibrated la xac suat da hieu chinh (0.004 = 0,4%). rec_uid / reason_uid la uid node tren "
                       "do thi. population_pct = % khach co gia tri THAP hon."}
        if not recs:
            out["why_none"] = [r["text_vi"] for r in reasons if r.get("status") == "blocked"]
        return out

    def _why_not(self, cid: str, product: str) -> Dict[str, Any]:
        from transforms.onto import tbox as TB

        offers = TB.offers()
        p = str(product).strip()
        code = next((o["code"] for o in offers if p in (o["code"], o["iri"]) or p.lower() == o["label_vi"].lower()), None)
        if code is None:
            raise ToolError(f"san pham khong co trong danh muc chao: {[o['code'] for o in offers]}")
        rows = self.backend.run_sql(sql_reco_reasons(cid, code))
        blocked = [r for r in rows if r.get("status") == "blocked"]
        if blocked:
            return {"client_id": cid, "product": code, "recommended": False, "rows": blocked}
        recs = [r for r in self.backend.run_sql(sql_reco(cid)) if r["product"] == code]
        if recs:
            return {"client_id": cid, "product": code, "recommended": True, "rows": recs,
                    "note": "san pham NAY DANG duoc goi y; dung recommend de xem ly do"}
        return {"client_id": cid, "product": code, "recommended": False, "rows": [],
                "note": "khong co du lieu cham diem cho khach nay (khach moi hoac ngoai thang cham)"}

    def _dispatch(self, name: str, a: Dict[str, Any]) -> Dict[str, Any]:
        if name == "lineage":
            from .lineage_tool import lineage

            return lineage(_text(a["term"], 120), a.get("direction") or "both")
        if name == "describe":
            return {"rows": C.describe(self.cat, _text(a["term"], 120).replace("''", "'"))}
        if name == "find_entity":
            return {"rows": self._rows(sql_find_entity(a["text"], a.get("class_iri"), a.get("limit") or 10))}
        if name == "customer_360":
            ent = self._rows(sql_entity(a["uid"]))
            if not ent:
                raise ToolError("khong co node voi uid nay")
            out = {"entity": ent[0], "rows": self._rows(sql_customer_360(a["uid"], a.get("as_of")))}
            nk = str(ent[0].get("natural_key") or "")
            if ent[0].get("class_iri") == "fin:Customer" and nk.startswith("client_id="):
                recs = self.backend.run_sql(sql_reco(nk.split("=", 1)[1]))      # gợi ý hiện tại (cùng bảng recommend)
                out["recommendations"] = [{k: r[k] for k in ("rank", "product_label", "p_calibrated", "headline_vi",
                                                             "rec_uid", "scored_month")} for r in recs]
            return out
        if name == "neighborhood":
            return {"rows": self._rows(sql_neighborhood(a["uid"], a.get("predicate_iri"), a["direction"],
                                                        a.get("limit") or 50))}
        if name == "count_holders":
            return {"rows": self._rows(sql_count_holders(a["product_class"], a.get("region"), a.get("as_of")))}
        if name == "query":
            return {"rows": self._rows(check_readonly_sql(a["sql"]))}
        if name == "recommend":
            return self._recommend(self._client_id(a))
        if name == "why_not":
            return self._why_not(_cid(a["client_id"]), a["product"])
        if name == "product_catalog":
            from transforms.onto import tbox as TB

            offers = TB.offers()
            cite = hashlib.md5(json.dumps(offers, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
            self.seen_ids.add(cite)
            return {"rows": [{"code": o["code"], "iri": o["iri"], "label": o["label_vi"], "assumed_value_czk": o["value"],
                              "pitch": o["pitch_vi"], "rules": [r["text_vi"] for r in o["rules"]]} for o in offers],
                    "cite_id": cite, "source": "ontology/fingraph.ttl (fin:offerCode, fin:EligibilityRule)",
                    "note": "gia tri la GIA DINH de tinh gia tri ky vong, khong phai so do"}
        if name == "metric":
            filters = {f["name"]: f["value"] for f in (a.get("filters") or [])}
            try:
                out = MT.run(self.backend, a["metric"], a.get("by"), filters)
            except MT.MetricError as e:
                raise ToolError(str(e)) from None
            self.seen_ids.add(out["cite_id"])
            return out
        if name == "sanctions_review":
            rows = self._rows(sql_sanctions_review(a.get("uid"), a.get("min_confidence"), a.get("limit") or 20))
            self._collect(rows)
            return {"rows": rows, "note": "ung vien CHUA duyet: chi la kha nang trung, khong phai ket luan"}
        if name == "explain_link":
            ua, ub = _uid(a["uid_a"]), _uid(a["uid_b"])
            top = max(1, min(int(a.get("max_hops") or 4), MAX_LINK_HOPS))
            for h in range(1, top + 1):          # tang dan do dai = duong ngan nhat (Neptune khong co shortestPath)
                rows = self._cypher(cypher_explain_link(h), {"a": ua, "b": ub})
                if rows:
                    return {"hops": h, "rows": rows}
            return {"hops": None, "rows": [], "note": f"khong co duong <= {top} buoc trong vung do thi tren Neptune"}
        if name == "aml_subgraph":
            u = _uid(a["uid"])
            cases = self._cypher(CYPHER_AML_CASES, {"uid": u})
            if not cases:
                raise ToolError("khong co node nay tren Neptune (ngoai vung dieu tra?)")
            lim = max(1, min(int(a.get("limit") or 50), 200))
            transfers = self._cypher(cypher_aml_transfers(a.get("hops") or 1), {"uid": u, "limit": lim})
            return {"node": cases[0], "rows": transfers}
        raise ToolError(f"khong co tool {name}")


class AthenaBackend:
    """Chạy SQL qua Athena bằng credential và workgroup của persona người hỏi (Lake Formation lọc ở tầng lưu trữ)."""

    def __init__(self, workgroup: str, session=None, region: str = "ap-southeast-1", timeout_s: int = 60):
        import boto3

        self.athena = (session or boto3.Session()).client("athena", region_name=region)
        self.workgroup, self.timeout_s = workgroup, timeout_s

    def run_sql(self, sql: str) -> List[Dict[str, Any]]:
        qid = self.athena.start_query_execution(QueryString=sql, WorkGroup=self.workgroup)["QueryExecutionId"]
        deadline = time.monotonic() + self.timeout_s
        while True:
            st = self.athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
            if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            if time.monotonic() > deadline:
                self.athena.stop_query_execution(QueryExecutionId=qid)
                raise ToolError(f"truy van qua {self.timeout_s}s, hay thu hep dieu kien")
            time.sleep(0.5)
        if st["State"] != "SUCCEEDED":
            raise ToolError(f"Athena {st['State']}: {st.get('StateChangeReason', '')[:300]}")
        res = self.athena.get_query_results(QueryExecutionId=qid, MaxResults=MAX_ROWS + 1)
        rows = res["ResultSet"]["Rows"]
        head = [c.get("VarCharValue") for c in rows[0]["Data"]] if rows else []
        return [dict(zip(head, [c.get("VarCharValue") for c in r["Data"]])) for r in rows[1:]]


class NeptuneBackend:
    """openCypher qua Lambda `<prefix>-neptune-ops` (action `query`, chặn từ khoá ghi): agent chạy ngoài VPC vẫn
    dùng được Neptune mà không mở cổng 8182. Quyền cần: lambda:InvokeFunction trên đúng hàm này."""

    def __init__(self, function_name: str = "fingraph-dev-neptune-ops", session=None, region: str = "ap-southeast-1"):
        import boto3

        self.fn = function_name
        self.lam = (session or boto3.Session()).client("lambda", region_name=region)

    def run_cypher(self, query: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        import json

        r = self.lam.invoke(FunctionName=self.fn, Payload=json.dumps(
            {"action": "query", "cypher": query, "params": params}).encode())
        body = json.loads(r["Payload"].read() or b"{}")
        if "results" not in body:
            raise ToolError(f"Neptune loi: {json.dumps(body, ensure_ascii=False)[:300]}")
        return body["results"]
