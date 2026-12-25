"""Chấm 20 câu hỏi năng lực (ontology/competency_questions.yml) trên đồ thị thật -> fingraph-docs/etl/cq-coverage.md.

Một câu "trả lời được trên dữ liệu" khi MỌI khái niệm nó dùng vừa được khai trong TBox vừa có dữ liệu trong đồ thị:
- lớp sản phẩm (con của fin:Product): có ProductHolding trỏ tới lớp đó hoặc lớp con (node đại diện sinh từ ontology không tính);
- lớp có cá thể nằm trong TBox (luật fin:EligibilityRule): đếm cá thể trong tbox.json;
- lớp khác: có node (class_iri hoặc also_types, gồm lớp con; kể cả cá thể SKOS như fin:Typology);
- `optional_concepts` của một câu được báo cáo nhưng không quyết định kết quả;
- quan hệ / thuộc tính: có cạnh trong `triple`, hoặc (thuộc tính giá trị) có khoá tương ứng trong `entity.attributes`.
Câu giai đoạn 1 hỏi về chính từ vựng, nên chỉ cần TBox. Chỉ đọc: 4 câu Athena.
    python scripts/cq_coverage.py --profile fg-de-mcp
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import re
import sys
from collections import defaultdict
from typing import Dict, List

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def docs_dir() -> pathlib.Path:
    """Repo tai lieu fingraph-docs (thu muc etl/): bien FINGRAPH_DOCS, mac dinh nam canh repo code."""
    base = os.environ.get("FINGRAPH_DOCS") or str(ROOT.parent / "fingraph-docs")
    return pathlib.Path(base) / "etl"

DB = "track_a_onto"
CQ_PATH = ROOT / "ontology" / "competency_questions.yml"

SQL = {
    "classes": f"SELECT class_iri AS k, count(*) AS n FROM {DB}.entity GROUP BY 1",
    "also": f"SELECT t AS k, count(*) AS n FROM {DB}.entity CROSS JOIN UNNEST(also_types) AS u(t) GROUP BY 1",
    "predicates": f"SELECT predicate_iri AS k, count(*) AS n FROM {DB}.triple GROUP BY 1",
    "attributes": f"SELECT a AS k, count(*) AS n FROM {DB}.entity CROSS JOIN UNNEST(map_keys(attributes)) AS u(a) GROUP BY 1",
    "holdings": (f"SELECT p.class_iri AS k, count(*) AS n FROM {DB}.triple t JOIN {DB}.entity p ON p.uid = t.object_uid "
                 f"WHERE t.predicate_iri = 'fin:ofProduct' GROUP BY 1"),
}


def snake(iri: str) -> str:
    """fin:birthYear -> birth_year (khoá trong entity.attributes)."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", iri.split(":", 1)[1]).lower()


def evaluate(cqs: List[Dict], tbox: Dict, counts: Dict[str, Dict[str, int]]) -> List[Dict]:
    from transforms.onto import tbox as T

    classes = {c["iri"] for c in tbox["classes"]}
    props = {p["iri"]: p["kind"] for p in tbox["properties"]}
    desc = defaultdict(set)                      # lớp -> chính nó + mọi lớp con
    for r in T.subclass_closure(tbox):
        desc[r["ancestor_iri"]].add(r["class_iri"])
    products = desc["fin:Product"]
    in_tbox = {"fin:EligibilityRule": sum(len(o.get("rules", [])) for o in tbox.get("offers", []))}

    def concept(c: str) -> Dict:
        if c in classes:
            if c in in_tbox:
                return {"concept": c, "kind": "lớp", "declared": True, "n": in_tbox[c], "where": "cá thể trong TBox"}
            if c in products:
                n = sum(counts["holdings"].get(x, 0) for x in desc[c])
                where = "ProductHolding → ofProduct"
            else:
                n = sum(counts["classes"].get(x, 0) + counts["also"].get(x, 0) for x in desc[c])
                where = "node"
            return {"concept": c, "kind": "lớp", "declared": True, "n": n, "where": where}
        if c in props:
            n = counts["predicates"].get(c, 0)
            where = "cạnh"
            if not n and props[c] == "datatype":
                n, where = counts["attributes"].get(snake(c), 0), f"attributes.{snake(c)}"
            return {"concept": c, "kind": "quan hệ" if props[c] == "object" else "thuộc tính", "declared": True,
                    "n": n, "where": where}
        return {"concept": c, "kind": "?", "declared": False, "n": 0, "where": ""}

    out = []
    for q in cqs:
        cs = [concept(c) for c in q.get("concepts", [])]
        opt = [dict(concept(c), optional=True) for c in q.get("optional_concepts", [])]
        tbox_only = int(q.get("phase", 0)) == 1
        missing_decl = [c["concept"] for c in cs if not c["declared"]]
        missing_data = [c["concept"] for c in cs if c["declared"] and not c["n"]]
        if missing_decl:
            verdict = "chưa khai báo"
        elif tbox_only:
            verdict = "trả lời bằng TBox"
        elif missing_data:
            verdict = "thiếu dữ liệu"
        else:
            verdict = "trả lời được"
        out.append({"id": q["id"], "question": q["question"], "phase": q.get("phase"), "purpose": q.get("purpose", []),
                    "verdict": verdict, "missing_declared": missing_decl,
                    "missing_data": [] if tbox_only else missing_data, "concepts": cs + opt})
    return out


def render(res: List[Dict], meta: Dict) -> str:
    n = len(res)
    by = defaultdict(list)
    for r in res:
        by[r["verdict"]].append(r["id"])
    ok = len(by["trả lời được"]) + len(by["trả lời bằng TBox"])
    md = [f"# Độ phủ câu hỏi năng lực trên đồ thị ({meta['date']})", "",
          f"Sinh bởi `scripts/cq_coverage.py` (chỉ đọc, persona `{meta['profile']}`), ontology {meta['ontology']}, "
          f"đồ thị run `{meta['run_id']}`.", "",
          f"**{ok}/{n} câu trả lời được** ({len(by['trả lời được'])} trên dữ liệu, {len(by['trả lời bằng TBox'])} bằng "
          f"TBox); {len(by['thiếu dữ liệu'])} câu thiếu dữ liệu, {len(by['chưa khai báo'])} câu có khái niệm chưa khai báo.",
          "", "Cách chấm: câu trả lời được khi mọi lớp / quan hệ nó dùng đều có trong TBox và có dữ liệu trong đồ thị "
          "(lớp sản phẩm tính bằng số ProductHolding; thuộc tính giá trị tính cả khoá trong `attributes`). Câu giai đoạn 1 "
          "hỏi về từ vựng nên chỉ cần TBox. Đây là điều kiện CẦN: có dữ liệu chưa chắc câu trả lời đúng, phần đúng / sai "
          "đo ở đánh giá agent (fingraph-docs/etl/AI-AGENT.md).", "",
          "| Câu | Câu hỏi | Mục đích | Kết quả | Thiếu |", "|---|---|---|---|---|"]
    for r in res:
        miss = ", ".join(f"`{c}`" for c in r["missing_declared"] + r["missing_data"])
        md.append(f"| {r['id']} | {r['question']} | {', '.join(r['purpose'])} | {r['verdict']} | {miss} |")
    md += ["", "## Chi tiết khái niệm", "", "| Câu | Khái niệm | Loại | Số bản ghi | Đếm ở |", "|---|---|---|---:|---|"]
    for r in res:
        for c in r["concepts"]:
            tag = " (tuỳ chọn)" if c.get("optional") else ""
            md.append(f"| {r['id']} | `{c['concept']}`{tag} | {c['kind']} | {c['n']:,} | {c['where']} |")
    return "\n".join(md) + "\n"


def main(argv=None) -> int:
    import boto3
    import yaml

    from agent.tools import AthenaBackend
    from transforms.onto import tbox as T

    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default="fg-de-mcp")
    ap.add_argument("--workgroup", default="fingraph-dev-data-engineer")
    ap.add_argument("--out", default=str(docs_dir() / "cq-coverage.md"))
    a = ap.parse_args(argv)
    sys.stdout.reconfigure(encoding="utf-8")
    be = AthenaBackend(a.workgroup, session=boto3.Session(profile_name=a.profile), timeout_s=300)
    counts = {k: {r["k"]: int(r["n"]) for r in be.run_sql(sql)} for k, sql in SQL.items()}
    run = be.run_sql(f"SELECT max(run_id) AS r, max(ontology_version) AS v FROM {DB}.entity")[0]
    tbox = T.load()
    cqs = yaml.safe_load(CQ_PATH.read_text(encoding="utf-8"))
    res = evaluate(cqs, tbox, counts)
    meta = {"date": dt.date.today().isoformat(), "profile": a.profile, "run_id": run["r"],
            "ontology": f"TBox {tbox['version']}, dữ liệu {run['v']}"}
    out = pathlib.Path(a.out)
    out.write_text(render(res, meta), encoding="utf-8")
    out.with_suffix(".json").write_text(json.dumps({"meta": meta, "results": res}, ensure_ascii=False, indent=1),
                                        encoding="utf-8")
    for r in res:
        print(f"{r['id']:5} {r['verdict']:18} {', '.join(r['missing_declared'] + r['missing_data'])}")
    print(f"-> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
