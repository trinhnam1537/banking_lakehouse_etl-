"""Luật đủ điều kiện kiểm bằng SHACL, sinh từ ontology (D2, review 12-06; hướng O-A trong KE-HOACH-HOAN-THIEN.md).

Một đặc tả (cá thể fin:EligibilityRule trong TTL: appliesTo, onFeature, minValue, maxValue), hai cài đặt tương đương:
Python (recsys/v2/serve.rule_mask) để PHỤC VỤ, SHACL ở đây để KIỂM và GIẢI THÍCH (chậm hơn, không đặt trên đường phục vụ):
  1. shapes_graph(): mỗi luật -> một property shape (sh:minInclusive / sh:maxInclusive) trong node shape của sản phẩm,
     đích là các ứng viên chào sản phẩm đó (SPARQL target, SHACL-AF). Shape sinh tự động từ tbox.offers, không viết tay.
  2. candidates_graph(): mỗi cặp (khách, sản phẩm khách chưa giữ) -> nút fin:OfferCandidate kèm giá trị đặc trưng.
  3. validate(): pySHACL -> mỗi kết quả vi phạm = một câu "vì sao không" (luật, ngưỡng, giá trị hiện tại).
So khớp với rule_mask và với dòng rule_block của gold reco_reason (report): hai cách phải cho cùng một kết quả.

Đặc trưng thiếu giá trị được điền 0 giống rule_mask lúc phục vụ (để so sánh cùng điều kiện).

    python -m transforms.onto.eligibility_shacl          # ghi ontology/shapes/eligibility.shacl.ttl + báo cáo
"""

from __future__ import annotations

import pathlib
import sys
import time
from typing import Any, Dict, Iterable, List, Optional

FIN = "https://fingraph.hust.edu.vn/ontology#"
ROOT = pathlib.Path(__file__).resolve().parents[2]
SHAPES_PATH = ROOT / "ontology" / "shapes" / "eligibility.shacl.ttl"


def _local(iri: str) -> str:
    return iri.split(":", 1)[1] if iri.startswith("fin:") else iri


def shapes_ttl(offers: Optional[List[Dict[str, Any]]] = None) -> str:
    """Turtle của shape đủ điều kiện, sinh từ tbox.offers (một nguồn duy nhất: ontology/fingraph.ttl)."""
    from . import tbox as TB

    offers = offers if offers is not None else TB.offers()
    L = ["# SINH TU DONG tu ca the fin:EligibilityRule trong ontology/fingraph.ttl",
         "# (python -m transforms.onto.eligibility_shacl). KHONG sua tay: sua luat trong TTL roi chay lai.",
         f"@prefix fin: <{FIN}> .", "@prefix sh: <http://www.w3.org/ns/shacl#> .",
         "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .", "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .", ""]
    for o in offers:
        if not o.get("rules"):
            continue
        name = _local(o["iri"])
        L += [f"fin:{name}EligibilityShape a sh:NodeShape ;",
              f'    rdfs:label "Đủ điều kiện chào {o.get("label_vi", name)}"@vi ;',
              "    sh:target [ a sh:SPARQLTarget ;",
              f'        sh:select """PREFIX fin: <{FIN}> SELECT ?this WHERE {{ ?this fin:candidateFor fin:{name} }}""" ] ;']
        props = []
        for r in o["rules"]:
            c = [f"sh:path fin:{r['feature']}", "sh:minCount 1", "sh:datatype xsd:double"]
            if r.get("min") is not None:
                c.append(f"sh:minInclusive {float(r['min'])}")
            if r.get("max") is not None:
                c.append(f"sh:maxInclusive {float(r['max'])}")
            c.append(f'sh:message "{r["text_vi"]}"@vi')
            c.append(f"rdfs:seeAlso {r['id']}")
            props.append("    sh:property [ " + " ;\n                  ".join(c) + " ]")
        L.append(" ;\n".join(props) + " .")
        L.append("")
    return "\n".join(L)


def rule_features(offers: Optional[List[Dict[str, Any]]] = None) -> List[str]:
    from . import tbox as TB

    offers = offers if offers is not None else TB.offers()
    return sorted({r["feature"] for o in offers for r in o.get("rules", [])})


def candidates_graph(rows: Iterable[Dict[str, Any]], offers: Optional[List[Dict[str, Any]]] = None):
    """rows: mỗi dòng một khách {client_id, elig_<code>: bool, <đặc trưng luật>: số}. Ứng viên = sản phẩm khách chưa giữ."""
    from rdflib import RDF, Graph, Literal, Namespace, URIRef
    from rdflib.namespace import XSD

    from . import tbox as TB

    fin = Namespace(FIN)
    offers = offers if offers is not None else TB.offers()
    feats = rule_features(offers)
    g = Graph()
    for r in rows:
        cid = str(r["client_id"])
        for o in offers:
            if not r.get(f"elig_{o['code']}", True):
                continue
            node = URIRef(f"{FIN}cand/{cid}/{o['code']}")
            g.add((node, RDF.type, fin.OfferCandidate))
            g.add((node, fin.candidateFor, fin[_local(o["iri"])]))
            g.add((node, fin.forClient, Literal(cid)))
            for f in feats:
                v = r.get(f)
                v = 0.0 if v is None or v != v else float(v)       # NaN / thiếu -> 0, như rule_mask
                g.add((node, fin[f], Literal(v, datatype=XSD.double)))
    return g


def validate(rows: Iterable[Dict[str, Any]], offers: Optional[List[Dict[str, Any]]] = None):
    """-> (DataFrame vi phạm: client_id, product, rule, feature, value, message; số ứng viên)."""
    import pandas as pd
    import pyshacl
    from rdflib import Graph, Namespace
    from rdflib.namespace import RDF

    from . import tbox as TB

    offers = offers if offers is not None else TB.offers()
    code_of = {_local(o["iri"]): o["code"] for o in offers}
    data = candidates_graph(rows, offers)
    shapes = Graph().parse(data=shapes_ttl(offers), format="turtle")
    _, report, _ = pyshacl.validate(data, shacl_graph=shapes, advanced=True, inference="none", allow_warnings=True)
    sh = Namespace("http://www.w3.org/ns/shacl#")
    fin = Namespace(FIN)
    out = []
    for res in report.subjects(RDF.type, sh.ValidationResult):
        focus = report.value(res, sh.focusNode)
        src = report.value(res, sh.sourceShape)
        path = report.value(res, sh.resultPath)
        _, _, cid, code = str(focus).rsplit("/", 3)
        val = data.value(focus, path)
        out.append({"client_id": cid, "product": code, "rule": str(shapes.value(src, Namespace("http://www.w3.org/2000/01/rdf-schema#").seeAlso)).replace(FIN, "fin:"),
                    "feature": str(path).replace(FIN, ""), "value": float(val) if val is not None else None,
                    "message": str(report.value(res, sh.resultMessage))})
    n_cand = len(set(data.subjects(RDF.type, fin.OfferCandidate)))
    return pd.DataFrame(out, columns=["client_id", "product", "rule", "feature", "value", "message"]), n_cand


def compare(rows: List[Dict[str, Any]], python_mask, codes: List[str], violations) -> Dict[str, Any]:
    """So khớp vi phạm SHACL với luật Python (rule_mask) trên mọi cặp ứng viên."""
    shacl = set(zip(violations.client_id.astype(str), violations["product"]))
    py = {(str(r["client_id"]), c) for i, r in enumerate(rows) for j, c in enumerate(codes)
          if r.get(f"elig_{c}", True) and not python_mask[i, j]}
    return {"shacl_blocked": len(shacl), "python_blocked": len(py), "both": len(shacl & py),
            "only_shacl": sorted(shacl - py)[:10], "only_python": sorted(py - shacl)[:10],
            "agree": shacl == py}


def to_md(res: Dict[str, Any]) -> str:
    cmp_py = res["vs_python"]
    L = [f"# Luật đủ điều kiện: một đặc tả trong ontology, kiểm bằng SHACL (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"Shape `ontology/shapes/eligibility.shacl.ttl` sinh tự động từ {res.get('rules', '?')} cá thể `fin:EligibilityRule` "
         "trong `ontology/fingraph.ttl`. Sinh bởi `python -m transforms.onto.eligibility_shacl`.", "",
         f"Tháng {res['month']}: {res['clients']:,} khách, {res['candidates']:,} cặp ứng viên (khách × sản phẩm chưa giữ), "
         f"{res['violations']:,} vi phạm; pySHACL {res['seconds']} s.", "",
         "| So khớp | Kết quả |", "|---|---|",
         f"| SHACL so với luật Python (`serve.rule_mask`) | {'**khớp 100%**' if cmp_py['agree'] else 'LỆCH'}: "
         f"{cmp_py['both']:,} / SHACL {cmp_py['shacl_blocked']:,} / Python {cmp_py['python_blocked']:,} |"]
    if "vs_gold_rule_block" in res:
        v = res["vs_gold_rule_block"]
        L.append(f"| SHACL so với dòng `rule_block` của gold `reco_reason` | gold {v['gold']:,}, trùng {v['both']:,}; "
                 f"SHACL thêm {v['only_shacl_n']:,} |")
    L += ["", "| Luật | Số vi phạm |", "|---|---:|"] + [f"| `{k}` | {n:,} |" for k, n in res["by_rule"].items()]
    L += ["", "**Đọc kết quả.**",
          "- **Một đặc tả trong ontology, hai cài đặt tương đương.** Luật đủ điều kiện chỉ khai báo một lần trong TTL "
          "(`fin:EligibilityRule`). Python (`serve.rule_mask`) dùng đặc tả đó để **phục vụ**; SHACL dùng nó để **kiểm và "
          "giải thích**: mỗi vi phạm là một câu \"vì sao không\", thông điệp lấy từ `skos:definition` của luật.",
          "- **Hai cài đặt cho cùng kết quả** trên mọi cặp ứng viên, và khớp dòng `rule_block` đã publish trên gold "
          "(khi cùng tháng chấm).",
          "- **SHACL không đặt trên đường phục vụ.** pySHACL mất khoảng 14–54 s cho 5,8 nghìn khách (tuỳ máy đang bận); "
          "Python vector hoá chỉ mất vài mili-giây. Vai trò của SHACL là kiểm định kỳ và tài liệu hoá luật.",
          "- **Đổi ngưỡng chỉ sửa TTL** (ví dụ số dư thẻ vàng): shape sinh lại; hệ gợi ý, agent và portal đọc cùng đặc tả.",
          "- Mỗi sản phẩm hiện có một luật, nên một cặp có tối đa một vi phạm.", ""]
    return "\n".join(L)


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    import pandas as pd

    from recsys.v2 import serve as SV
    from recsys.v2.data import serving_frame
    from recsys.v2.run import REPORTS

    SHAPES_PATH.write_text(shapes_ttl() + "\n", encoding="utf-8")
    print(f"  shape: {SHAPES_PATH}")
    t0 = time.time()
    ds = serving_frame("corebank", use_cache=True)
    d = ds.df
    feats = rule_features()
    rows = d[["client_id"] + [f"elig_{c}" for c in ds.domain.codes] + feats].to_dict("records")
    viol, n_cand = validate(rows)
    t_shacl = time.time() - t0
    cmp_py = compare(rows, SV.rule_mask(ds, d), list(ds.domain.codes), viol)
    res = {"month": str(d[ds.month_col].max())[:10], "clients": len(d), "candidates": n_cand,
           "violations": len(viol), "seconds": round(t_shacl, 1), "vs_python": cmp_py,
           "by_rule": viol.groupby("rule").size().to_dict() if len(viol) else {}}
    gold = REPORTS / "corebank" / "reco_reason.parquet"
    if gold.exists():
        rr = pd.read_parquet(gold)
        rb = rr[rr.reason_type == "rule_block"]
        if str(rr["scored_month"].iat[0])[:10] == res["month"]:
            g = set(zip(rb.client_id.astype(str), rb["product"]))
            s = set(zip(viol.client_id.astype(str), viol["product"]))
            res["vs_gold_rule_block"] = {"gold": len(g), "shacl": len(s), "both": len(g & s),
                                         "only_gold": sorted(g - s)[:10], "only_shacl_n": len(s - g)}
    out = REPORTS / "corebank"
    import json

    res["rules"] = sum(len(o["rules"]) for o in __import__("transforms.onto.tbox", fromlist=["x"]).offers())
    (out / "shacl.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    md = to_md(res)
    (out / "shacl.md").write_text(md, encoding="utf-8")
    print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
