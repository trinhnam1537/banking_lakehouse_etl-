"""Dòng dữ liệu đầu cuối: nguồn -> landing -> silver -> transform (gold / pre-train / ontology) -> trang trên app.

Nối từ ba chỗ:
  - entry src / slv trong bảng job_config (dataset nguồn ghi ra, dataset silver đọc, bảng silver ghi);
  - TRANSFORMS dưới đây: transform đọc / ghi bảng nào. Khai tay vì tên bảng trong code dựng động (f"{gold}.{name}");
    riêng onto.build_graph lấy bảng đọc từ transforms/onto/mappings.json (bản biên dịch mapping, có trong image) nên luôn khớp;
  - APP_PAGES: trang nào trên app đọc bảng nào (câu SQL trong apps/portal/data.py, apps/web/risk.py).
Test tests/web/test_lineage.py kiểm mọi bảng khai ở đây có trong danh sách bảng của Glue lúc chụp (12-26).

Mã nút: src:<job>, slv:<job>, tbl:<db>.<bảng>, xfm:<transform>, app:<trang>. Bảng landing là `landing/<dataset>`.
"""
from __future__ import annotations

import json
import pathlib
import re
from collections import deque
from typing import Any, Dict, Iterable, List, Optional, Set

G, P, O = "track_a_gold", "track_a_pretrain", "track_a_onto"

TRANSFORMS: Dict[str, Dict[str, List[str]]] = {
    "gold.berka_uc2": {"reads": [f"silver_berka.{t}" for t in ("account", "card", "client", "disp", "district", "loan", "trans")],
                       "writes": [f"{G}.berka_client_month", f"{G}.berka_product_event"]},
    "gold.corebank_uc2": {"reads": [f"silver_corebank.{t}" for t in ("account", "card", "client", "disp", "district", "loan", "trans")],
                          "writes": [f"{G}.corebank_client_month", f"{G}.corebank_product_event"]},
    "gold.corebank_customer_card": {"reads": ["silver_corebank.client", "silver_corebank.disp", "silver_corebank.account"],
                                    "writes": [f"{G}.corebank_customer_card"]},
    "gold.card_baseline": {"reads": ["silver_cards.card_authorization"],
                           "writes": [f"{G}.card_spend_baseline", f"{G}.card_category_baseline"]},
    "gold.card_fraud_eval": {"reads": ["silver_cards.card_authorization", "silver_cards.chargeback"],
                             "writes": [f"{G}.card_rule_eval_txn", f"{G}.card_rule_eval_daily", f"{G}.card_rule_eval_summary"]},
    "gold.aml_detect": {"reads": ["silver_aml.transfer", "silver_aml.laundering_attempt", "silver_aml.label"],
                        "writes": [f"{G}.aml_alert", f"{G}.aml_alert_txn", f"{G}.aml_rule_eval_summary", f"{G}.aml_rule_eval_typology"]},
    "pretrain.uc2_next_product": {"reads": [f"{G}.berka_client_month", f"{G}.berka_product_event"],
                                  "writes": [f"{P}.uc2_next_product", f"{P}.uc2_next_product_stats"]},
    "pretrain.uc2_next_product_corebank": {"reads": [f"{G}.corebank_client_month", f"{G}.corebank_product_event"],
                                           "writes": [f"{P}.uc2_next_product_corebank", f"{P}.uc2_next_product_corebank_stats",
                                                      f"{P}.uc2_next_product_corebank_live", f"{P}.uc2_next_product_corebank_live_stats"]},
    "pretrain.uc2_next_product_santander": {"reads": ["silver_santander.customer_month"],
                                            "writes": [f"{P}.uc2_next_product_santander", f"{P}.uc2_next_product_santander_stats",
                                                       f"{P}.uc2_next_product_santander_quality"]},
    "onto.load_schema": {"reads": [], "writes": [f"{O}.class", f"{O}.subclass", f"{O}.property", f"{O}.concept"]},
    "onto.build_graph": {"reads": [],   # + bảng trong mappings.json (mapping_tables)
                         "writes": [f"{O}.entity", f"{O}.triple", f"{O}.same_as", f"{O}.same_as_review"]},
    "onto.derive": {"reads": [f"{O}.triple", f"{O}.entity", f"{O}.subclass"], "writes": [f"{O}.closure", f"{O}.product_transition"]},
    "onto.export_neptune": {"reads": [f"{O}.entity", f"{O}.triple"], "writes": []},
    # Không phải transform Glue: vòng gợi ý hằng tuần (recsys/v2, Fargate) đọc pre-train, ghi bảng gợi ý
    "recsys.weekly": {"reads": [f"{P}.uc2_next_product_corebank", f"{P}.uc2_next_product_corebank_live"],
                      "writes": [f"{G}.reco_score", f"{G}.reco_topk", f"{G}.reco_reason", f"{G}.reco_fallback"]},
}
TRANSFORM_LABEL = {"recsys.weekly": "Vòng gợi ý hằng tuần (Fargate)"}

APP_PAGES: Dict[str, Dict[str, Any]] = {
    "tu-van": {"label": "Tư vấn khách", "path": "/khach",
               "reads": [f"{G}.reco_topk", f"{G}.reco_score", f"{G}.reco_reason", f"{G}.corebank_customer_card", f"{G}.corebank_client_month"]},
    "chien-dich": {"label": "Chiến dịch", "path": "/chien-dich", "reads": [f"{G}.reco_score", f"{G}.corebank_customer_card"]},
    "tuan-thu": {"label": "Tổng quan tuân thủ", "path": "/tuan-thu", "reads": [f"{G}.aml_alert", f"{G}.aml_rule_eval_summary",
                                                                               f"{G}.card_rule_eval_summary", f"{O}.same_as_review"]},
    "canh-bao": {"label": "Cảnh báo rửa tiền", "path": "/canh-bao",
                 "reads": [f"{G}.aml_alert", f"{G}.aml_alert_txn", f"{G}.aml_rule_eval_typology", "silver_aml.account"]},
    "cam-van": {"label": "Trùng tên cấm vận", "path": "/aml", "reads": [f"{O}.same_as_review", f"{O}.entity", f"{O}.triple"]},
    "gian-lan": {"label": "Gian lận thẻ", "path": "/gian-lan", "reads": [f"{G}.card_rule_eval_daily", f"{G}.card_rule_eval_summary"]},
    "khach-hang": {"label": "Tài khoản của tôi (khách)", "path": "/", "reads": ["silver_berka.account", "silver_berka.trans", "silver_berka.loan"]},
}

_TABLE = re.compile(r"\b((?:silver_[a-z0-9_]+|track_a_[a-z]+)\.[a-z0-9_]+)\b")


def mapping_tables(path: Optional[pathlib.Path] = None) -> List[str]:
    """Bảng silver mà onto.build_graph đọc: mọi `db.bảng` trong mappings.json (không có file thì rỗng)."""
    try:
        import transforms.onto as _o
        path = path or pathlib.Path(_o.__file__).with_name("mappings.json")
        return sorted(set(_TABLE.findall(json.dumps(json.loads(path.read_text(encoding="utf-8"))))))
    except Exception:  # noqa: BLE001
        return []


def transforms(extra_onto_reads: Optional[Iterable[str]] = None) -> Dict[str, Dict[str, List[str]]]:
    out = {k: {"reads": list(v["reads"]), "writes": list(v["writes"])} for k, v in TRANSFORMS.items()}
    reads = mapping_tables() if extra_onto_reads is None else list(extra_onto_reads)
    out["onto.build_graph"]["reads"] = sorted(set(out["onto.build_graph"]["reads"]) | set(reads))
    return out


def graph(entries: List[Dict[str, Any]], xfms: Optional[Dict[str, Dict[str, List[str]]]] = None) -> Dict[str, Any]:
    """Thuần. entries = WS.entries_view(...)["entries"]. Trả nút + cạnh (from -> to) của cả hệ."""
    xfms = transforms() if xfms is None else xfms
    nodes: Dict[str, Dict[str, Any]] = {}
    edges: Set[tuple] = set()

    def node(nid: str, kind: str, label: str, **kw: Any) -> str:
        nodes.setdefault(nid, {"id": nid, "kind": kind, "label": label, **kw})
        return nid

    def table(name: str) -> str:
        db = name.split(".")[0] if "." in name else "landing"
        layer = ("landing" if name.startswith("landing/") else "silver" if db.startswith("silver_") or db == "track_a_silver"
                 else "gold" if db == G else "pretrain" if db == P else "onto" if db == O else "other")
        return node(f"tbl:{name}", "table", name, layer=layer)

    for e in entries:
        if e["layer"] == "src":
            s = node(f"src:{e['name']}", "src", e["name"], entry=e["id"], enabled=e.get("enabled", True))
            if e.get("dataset"):
                edges.add((s, table(f"landing/{e['dataset']}")))
        elif e["layer"] == "slv":
            s = node(f"slv:{e['name']}", "slv", e["name"], entry=e["id"], enabled=e.get("enabled", True))
            if e.get("dataset"):
                edges.add((table(f"landing/{e['dataset']}"), s))
            if e.get("target"):
                edges.add((s, table(e["target"])))
    for name, io in xfms.items():
        x = node(f"xfm:{name}", "transform", TRANSFORM_LABEL.get(name, name), job=None if name.startswith("recsys.") else f"xfm.{name}")
        for t in io["reads"]:
            edges.add((table(t), x))
        for t in io["writes"]:
            edges.add((x, table(t)))
    for pid, p in APP_PAGES.items():
        a = node(f"app:{pid}", "app", p["label"], path=p["path"])
        for t in p["reads"]:
            edges.add((table(t), a))
    return {"nodes": list(nodes.values()), "edges": [{"from": a, "to": b} for a, b in sorted(edges)]}


def around(g: Dict[str, Any], center: str, depth: int = 6) -> Dict[str, Any]:
    """Thuần. Phần đồ thị đi qua `center`: tổ tiên (ngược cạnh) + con cháu (xuôi cạnh), mỗi nút kèm `level`
    (âm = phía nguồn, dương = phía dùng) để vẽ theo cột."""
    up: Dict[str, List[str]] = {}
    down: Dict[str, List[str]] = {}
    for e in g["edges"]:
        down.setdefault(e["from"], []).append(e["to"])
        up.setdefault(e["to"], []).append(e["from"])
    if center not in {n["id"] for n in g["nodes"]}:
        return {"center": center, "nodes": [], "edges": []}
    level = {center: 0}
    for adj, sign in ((up, -1), (down, 1)):
        q = deque([center])
        while q:
            cur = q.popleft()
            if abs(level[cur]) >= depth:
                continue
            for nxt in adj.get(cur, []):
                if nxt not in level:
                    level[nxt] = level[cur] + sign
                    q.append(nxt)
    keep = set(level)
    nodes = [{**n, "level": level[n["id"]]} for n in g["nodes"] if n["id"] in keep]
    edges = [e for e in g["edges"] if e["from"] in keep and e["to"] in keep
             and (level[e["to"]] - level[e["from"]] == 1)]
    return {"center": center, "nodes": sorted(nodes, key=lambda n: (n["level"], n["kind"], n["label"])), "edges": edges}


# ------------------------------------------------------------------ flow bên trong một job (tab Flow trên trang job)

PROFILE_LABEL = {"src-shell": "Glue Python shell dùng chung", "src-vpc": "Glue Python shell trong VPC (tới Postgres corebank)",
                 "src-spark": "Glue Spark dùng chung", "edge": "máy Kafka (systemd timer fingraph-kafka-sink, không qua Glue)"}
CDC_LABEL = {"cdc1": "tăng dần theo mốc (chỉ đọc phần mới)", "cdc5": "chụp toàn bộ mỗi lần (không có mốc)"}
_HIDE = re.compile(r"pass|token|secret_value|headers|cookie", re.I)
_FROM = re.compile(r"\bFROM\s+([\w.\"]+)", re.I)


def _scalars(block: Any, limit: int = 8) -> List[str]:
    """Các khoá đơn giản của khối nguồn (bỏ mật khẩu / header), dạng `khoá: giá trị`."""
    out = []
    for k, v in (block or {}).items():
        if _HIDE.search(k) or k == "query":
            continue
        if isinstance(v, dict):
            v = ", ".join(f"{a}={b}" for a, b in list(v.items())[:4])
        elif isinstance(v, list):
            v = ", ".join(map(str, v[:3])) + (" …" if len(v) > 3 else "")
        out.append(f"{k}: {v}")
    return out[:limit]


def _uses(tables: Iterable[str], xfms: Dict[str, Dict[str, List[str]]]) -> List[Dict[str, Any]]:
    """Transform và trang app đọc các bảng này."""
    tables = set(tables)
    out = [{"label": TRANSFORM_LABEL.get(n, n), "job": None if n.startswith("recsys.") else f"xfm.{n}",
            "detail": ", ".join(sorted(tables & set(io["reads"])))} for n, io in xfms.items() if tables & set(io["reads"])]
    out += [{"label": p["label"], "path": p["path"], "detail": ", ".join(sorted(tables & set(p["reads"])))}
            for p in APP_PAGES.values() if tables & set(p["reads"])]
    return out


def _table_link(name: str) -> Dict[str, str]:
    db, _, t = name.partition(".")
    return {"table": f"/du-lieu/bang/{db}/{t}", "sql": f"SELECT * FROM {name} LIMIT 100"}


def job_flow(layer: str, name: str, conf: Dict[str, Any], entries: List[Dict[str, Any]],
             xfms: Optional[Dict[str, Dict[str, List[str]]]] = None) -> Dict[str, Any]:
    """Thuần. Các chặng dữ liệu đi qua MỘT job, theo đúng entry đang chạy (conf = config JSON trong job_config).
    entries = WS.entries_view(...)["entries"] (nối nguồn -> silver qua dataset). Mỗi chặng: kind, title, lines, links."""
    xfms = transforms() if xfms is None else xfms
    steps: List[Dict[str, Any]] = []
    if layer == "src":
        st = conf.get("source_type") or "?"
        block = conf.get(st) or {}
        lines = _scalars(block)
        q = block.get("query") if isinstance(block, dict) else None
        if q:
            lines.insert(0, f"bảng: {', '.join(dict.fromkeys(m.strip(chr(34)) for m in _FROM.findall(q)))}")
        steps.append({"kind": "source", "title": f"Nguồn {st}", "lines": lines, "query": q})
        cdc = conf.get("cdc") or {}
        mode = cdc.get("mode") or "cdc1"
        mark = ("offset từng partition (Kafka)" if st == "kafka" else
                f"cột {cdc.get('watermark_column')} ({cdc.get('watermark_type', '?')}), bắt đầu từ {cdc.get('initial_watermark', '–')}"
                if cdc.get("watermark_column") else "không có")
        steps.append({"kind": "checkpoint", "title": "Đọc tăng dần", "lines": [f"{mode}: {CDC_LABEL.get(mode, mode)}", f"mốc: {mark}"],
                      "tab": "checkpoint" if mode != "cdc5" else None})
        rt, sch = conf.get("runtime") or {}, conf.get("schedule") or {}
        prof = rt.get("profile") or "src-shell"
        steps.append({"kind": "run", "title": "Chạy", "lines": [
            PROFILE_LABEL.get(prof, prof), f"lịch: {sch.get('expression', '–')} ({'bật' if sch.get('enabled') else 'tắt / chạy tay'})",
            f"timeout {rt.get('timeout_minutes', '–')} phút"] + ([f"{rt['workers']} × {rt.get('worker_type', '')}"] if rt.get("workers") else [])})
        ds = (conf.get("target") or {}).get("dataset")
        steps.append({"kind": "landing", "title": "Ghi landing", "lines": [
            f"s3://…/landing/{ds}/ingest_date=…/ (ndjson.gz)" if ds else "chưa khai target.dataset",
            "manifest _manifests/… (1 file / lần chạy) → silver đọc theo manifest"]
            + ([f"tối đa {conf['target']['max_records_per_file']:,} bản ghi / file"] if (conf.get("target") or {}).get("max_records_per_file") else [])})
        silvers = [e for e in entries if e["layer"] == "slv" and ds and e.get("dataset") == ds]
        steps.append({"kind": "silver", "title": "Kích silver (orchestrator)", "lines": [] if silvers else ["không entry silver nào đọc dataset này"],
                      "links": [{"label": e["name"], "job": e["id"], "detail": e.get("target") or ""} for e in silvers]})
        targets = [e["target"] for e in silvers if e.get("target")]
        steps.append({"kind": "uses", "title": "Dùng tiếp", "links": [{"label": t, **_table_link(t)} for t in targets] + _uses(targets, xfms)})
    elif layer == "slv":
        src = conf.get("source") or {}
        ds = src.get("dataset")
        ups = [e for e in entries if e["layer"] == "src" and ds and e.get("dataset") == ds]
        steps.append({"kind": "landing", "title": "Đọc manifest landing", "lines": [f"landing/{ds}" if ds else "chưa khai source.dataset",
                      "mỗi manifest (một lần chạy nguồn) một lần chạy silver"],
                      "links": [{"label": e["name"], "job": e["id"], "detail": e.get("kind") or ""} for e in ups]})
        cols, tech = conf.get("columns") or [], conf.get("technical") or {}
        steps.append({"kind": "transform", "title": "Chuyển cột", "lines": [
            f"{len(cols)} cột khai báo", f"khoá: {', '.join(tech.get('keys') or []) or '–'}", f"partition: {tech.get('partition_date', '–')}"]})
        ql = conf.get("quality") or {}
        steps.append({"kind": "quality", "title": "Kiểm chất lượng", "tab": "quality", "lines": [
            f"not null: {len(ql.get('not_null') or [])} cột", f"trùng khoá: {ql.get('duplicate_keys', '–')}",
            f"tỷ lệ lỗi ép kiểu tối đa: {ql.get('max_cast_error_ratio', '–')}", f"số dòng tối thiểu: {ql.get('min_rows', '–')}"]})
        tg, wr = conf.get("target") or {}, conf.get("writer") or {}
        table = f"{tg.get('database')}.{tg.get('table')}" if tg.get("table") else None
        steps.append({"kind": "table", "title": "Ghi bảng silver (Iceberg)", "lines": [f"writer: {wr.get('type', 'simple')} / {wr.get('mode', '–')}"],
                      "links": [{"label": table, **_table_link(table)}] if table else []})
        steps.append({"kind": "uses", "title": "Dùng tiếp", "links": _uses([table] if table else [], xfms)})
    else:
        io = xfms.get(name) or {"reads": [], "writes": []}
        steps.append({"kind": "table", "title": "Đọc", "links": [{"label": t, **_table_link(t)} for t in io["reads"]],
                      "lines": [] if io["reads"] else ["không đọc bảng lake (vd. nạp schema từ file)"]})
        steps.append({"kind": "transform", "title": f"Transform {name}", "lines": ["Glue job dùng chung, --TRANSFORM " + name]})
        steps.append({"kind": "table", "title": "Ghi", "links": [{"label": t, **_table_link(t)} for t in io["writes"]]})
        steps.append({"kind": "uses", "title": "Dùng tiếp", "links": _uses(io["writes"], xfms)})
    return {"layer": layer, "name": name, "steps": steps}
