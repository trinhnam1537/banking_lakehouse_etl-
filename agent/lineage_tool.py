"""Tool `lineage` của trợ lý dữ liệu: bảng X đến từ đâu, job nào ghi, cấu hình ở đâu, ai dùng tiếp, lớp ontology nào dựng từ nó.

Dựng cùng đồ thị với trang Dòng dữ liệu trên app (apps/web/lineage.py), từ YAML entry trong repo (sourcing_etl/sources,
silver_etl/entries). CI đồng bộ đúng các file này vào bảng job_config, nên không cần quyền DynamoDB và agent chạy local
cũng có cùng kết quả. Cầu nối ontology: transforms/onto/mappings.json (lớp / sản phẩm nào dựng từ bảng silver nào).

Mỗi chặng trả `ref_id` (32 hex, ổn định theo hai đầu chặng) để trích [ref:<id>] như uid / triple.
"""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
from functools import lru_cache
from typing import Any, Dict, List, Optional, Tuple

ROOT = pathlib.Path(__file__).resolve().parents[1]
MAX_HOPS = 6
MAX_TABLES = 4
_TBL = re.compile(r"\{((?:silver_[a-z0-9_]+|track_a_[a-z]+)\.[a-z0-9_]+)\}")


def ref_id(*parts: str) -> str:
    return hashlib.md5(("lineage|" + "|".join(parts)).encode()).hexdigest()


def repo_configs(root: pathlib.Path = ROOT) -> Dict[str, List[Dict[str, Any]]]:
    """Item job_config (như CI ghi) từ YAML trong repo. Không có thư mục (image thiếu) thì rỗng."""
    from deploy import config_sync as CS

    out: Dict[str, List[Dict[str, Any]]] = {"src": [], "slv": []}
    for layer, sub, fields in (("src", "sourcing_etl/sources", CS.sourcing_fields), ("slv", "silver_etl/entries", CS.silver_fields)):
        d = root / sub
        if d.is_dir():
            out[layer] = [{**fields(raw, path), "job_name": name} for name, (raw, path) in CS._read_yaml_paths(str(d)).items()]
    return out


def onto_sources(path: Optional[pathlib.Path] = None) -> Dict[str, List[Dict[str, str]]]:
    """bảng silver -> [{kind: entity|edge|holding, iri, mapping, source_system}] từ mappings.json."""
    path = path or ROOT / "transforms" / "onto" / "mappings.json"
    try:
        m = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    out: Dict[str, List[Dict[str, str]]] = {}
    for sysname, spec in m.items():
        for kind, key, iri_key in (("entity", "entities", "class"), ("edge", "edges", "predicate"), ("holding", "holdings", "product")):
            for it in spec.get(key) or []:
                for t in sorted(set(_TBL.findall(json.dumps(it)))):
                    out.setdefault(t, []).append({"kind": kind, "iri": it.get(iri_key) or "", "mapping": it.get("id") or "",
                                                  "source_system": sysname})
    return out


@lru_cache(maxsize=1)
def _graph() -> Tuple[Dict[str, Any], Dict[str, List[Dict[str, str]]]]:
    from apps.web import lineage as LN
    from apps.web import workspace as WS

    prefix = f"fingraph-{os.environ.get('FINGRAPH_ENV', 'dev')}"
    g = LN.graph(WS.entries_view(repo_configs())["entries"], prefix=prefix, region=os.environ.get("AWS_REGION", "ap-southeast-1"))
    return g, onto_sources()


_KEEP_LINK = ("YAML ", "Glue job ", "Code ", "Mapping ")


def _hop(e: Dict[str, Any], label: Dict[str, str]) -> Dict[str, Any]:
    """Một chặng, gọn: bỏ trường rỗng; link chỉ giữ YAML / Glue job / code / mapping (đủ để mở, ít token)."""
    job, cfg = e.get("job") or {}, e.get("config") or {}
    h = {"ref_id": ref_id(e["from"], e["to"]), "from": label.get(e["from"], e["from"]), "to": label.get(e["to"], e["to"]),
         "step": e["step_label"], "job": job.get("label"), "job_id": job.get("id"), "glue_job": job.get("glue_job"),
         "runner": job.get("runner"), "config": (f"{cfg['table']} ({cfg.get('key')})" if cfg.get("table") else None),
         "yaml": cfg.get("path") if cfg.get("table") else None, "args": cfg.get("args"), "schedule": cfg.get("schedule"),
         "disabled": True if cfg.get("enabled") is False else None, "code": e.get("code"),
         "links": [{"label": lk["label"], "href": lk["href"]} for lk in e.get("links") or [] if lk["label"].startswith(_KEEP_LINK)]}
    return {k: v for k, v in h.items() if v not in (None, [], "")}


def _upstream(g: Dict[str, Any], start: str) -> List[Dict[str, Any]]:
    """Cạnh phía nguồn theo BFS ngược, tối đa MAX_HOPS bước."""
    adj: Dict[str, List[Dict[str, Any]]] = {}
    for e in g["edges"]:
        adj.setdefault(e["to"], []).append(e)
    seen, out, frontier = {start}, [], [start]
    for _ in range(MAX_HOPS):
        nxt = []
        for n in frontier:
            for e in adj.get(n, []):
                out.append(e)
                if e["from"] not in seen:
                    seen.add(e["from"])
                    nxt.append(e["from"])
        frontier = nxt
    return out


def _downstream(g: Dict[str, Any], start: str, label: Dict[str, str]) -> List[Dict[str, Any]]:
    """Ai đọc bảng (một bước) và transform đó ghi bảng nào: gom theo nơi dùng, không lan tiếp."""
    out = []
    for e in g["edges"]:
        if e["from"] != start:
            continue
        h = _hop(e, label)
        h["writes"] = sorted(label.get(x["to"], x["to"]) for x in g["edges"] if x["from"] == e["to"])
        if not h["writes"]:
            h.pop("writes")
        out.append(h)
    return out


def resolve(term: str, g: Dict[str, Any], onto: Dict[str, List[Dict[str, str]]]) -> Tuple[List[str], Optional[str]]:
    """term -> danh sách bảng (db.bảng). Lớp ontology (fin:X) quy ra bảng silver mà mapping dùng để dựng nó."""
    t = term.strip().strip("`\"'").lower()
    tables = sorted(n["label"] for n in g["nodes"] if n["kind"] == "table" and not n["label"].startswith("landing/"))
    tables = sorted(set(tables) | set(onto))
    if t.startswith("fin:"):
        hit = sorted({tb for tb, srcs in onto.items() if any(s["iri"].lower() == t for s in srcs)})
        return hit, (None if hit else f"khong co bang silver nao dung de dung {term} trong mappings.json")
    if t in tables:
        return [t], None
    short = [tb for tb in tables if tb.split(".", 1)[-1] == t]
    if short:
        return short, None
    part = [tb for tb in tables if t in tb]
    return part[:5], (None if part else f"khong thay bang '{term}' trong so do dong du lieu")


def lineage(term: str, direction: str = "both") -> Dict[str, Any]:
    g, onto = _graph()
    tables, err = resolve(term, g, onto)
    if not tables:
        return {"term": term, "tables": [], "note": err}
    label = {n["id"]: n["label"] for n in g["nodes"]}
    out: List[Dict[str, Any]] = []
    for tb in tables[:MAX_TABLES]:
        nid = f"tbl:{tb}"
        row: Dict[str, Any] = {"table": tb}
        if direction in ("both", "upstream"):
            row["upstream"] = [_hop(e, label) for e in _upstream(g, nid)]
        if direction in ("both", "downstream"):
            row["downstream"] = _downstream(g, nid, label)
            row["ontology"] = [{"ref_id": ref_id(tb, s["kind"], s["iri"], s["mapping"]), **s}
                               for s in onto.get(tb, [])]   # dựng bởi transform onto.build_graph
        if not any(row.get(k) for k in ("upstream", "downstream", "ontology")):
            row["note"] = "bang co trong catalog nhung khong co chang nao da khai (entry / transform / mapping / trang app)"
        out.append(row)
    more = len(tables) - MAX_TABLES
    return {"term": term, "tables": out, **({"more_tables": tables[MAX_TABLES:]} if more > 0 else {}),
            "source": "YAML entry trong repo (CI dong bo vao job_config) + apps/web/lineage.py + transforms/onto/mappings.json"}
