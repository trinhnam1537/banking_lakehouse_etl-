"""Kiểm grounding sau khi sinh (không dùng LLM): id trích phải có trong kết quả tool của phiên, câu nói về dữ liệu phải có trích dẫn."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import List, Set

CITE = re.compile(r"\[(uid|triple|metric|ops|ref):([0-9a-f]{32})\]")
LOOKS_FACTUAL = re.compile(r"\d|Khách |Tài khoản |Doanh nghiệp ")


@dataclass
class Report:
    ok: bool
    cited: List[str] = field(default_factory=list)
    unknown: List[str] = field(default_factory=list)
    reason: str = ""


def check(answer: str, seen_ids: Set[str]) -> Report:
    cited = [m.group(2) for m in CITE.finditer(answer)]
    unknown = sorted({c for c in cited if c not in seen_ids})
    if unknown:
        return Report(False, cited, unknown, f"{len(unknown)} id khong co trong ket qua tool cua phien")
    if not cited and seen_ids and LOOKS_FACTUAL.search(answer):
        return Report(False, cited, [], "cau tra loi neu du lieu nhung khong trich dan id nao")
    return Report(True, cited)
