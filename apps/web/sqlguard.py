"""Phân loại câu SQL ở chế độ GHI của trang Dữ liệu (nhóm data-platform, đã xác thực lại).

Chính sách "toàn lake, có chặn":
- Được: CREATE TABLE / CTAS / VIEW / DATABASE, INSERT, MERGE, UPDATE, DELETE, ALTER TABLE, OPTIMIZE, VACUUM, MSCK REPAIR,
  DROP VIEW, DROP TABLE trong database sandbox.
- Chặn: DROP DATABASE, DROP TABLE ngoài sandbox, GRANT / REVOKE (quyền do Lake Formation + Terraform quản),
  UNLOAD (ghi file ra S3 ngoài bảng), nhiều câu một lần.
- Phải gõ lại tên bảng: DELETE / UPDATE không có WHERE (xoá / sửa cả bảng).
Lake Formation vẫn là lớp quyết định cuối; đây là lớp chặn nhầm tay và để hộp xác nhận ghi đúng bảng đích.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

SANDBOX = "sandbox"
_STR = re.compile(r"'(?:[^']|'')*'")
_COMMENT = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
_NAME = r'((?:"[^"]+"|`[^`]+`|[\w$]+)(?:\.(?:"[^"]+"|`[^`]+`|[\w$]+)){0,2})'

RULES = [   # (loại, regex trên câu đã bỏ chuỗi + chú thích)
    ("drop_database", re.compile(r"^drop\s+(database|schema)\b", re.I)),
    ("grant", re.compile(r"^(grant|revoke)\b", re.I)),
    ("unload", re.compile(r"^unload\b", re.I)),
    ("drop_table", re.compile(rf"^drop\s+table\s+(?:if\s+exists\s+)?{_NAME}", re.I)),
    ("drop_view", re.compile(rf"^drop\s+view\s+(?:if\s+exists\s+)?{_NAME}", re.I)),
    ("create_database", re.compile(rf"^create\s+(?:database|schema)\s+(?:if\s+not\s+exists\s+)?{_NAME}", re.I)),
    ("create_view", re.compile(rf"^create\s+(?:or\s+replace\s+)?view\s+{_NAME}", re.I)),
    ("create_table", re.compile(rf"^create\s+(?:external\s+)?table\s+(?:if\s+not\s+exists\s+)?{_NAME}", re.I)),
    ("insert", re.compile(rf"^insert\s+(?:into|overwrite)\s+(?:table\s+)?{_NAME}", re.I)),
    ("merge", re.compile(rf"^merge\s+into\s+{_NAME}", re.I)),
    ("update", re.compile(rf"^update\s+{_NAME}", re.I)),
    ("delete", re.compile(rf"^delete\s+from\s+{_NAME}", re.I)),
    ("alter", re.compile(rf"^alter\s+table\s+{_NAME}", re.I)),
    ("optimize", re.compile(rf"^optimize\s+{_NAME}", re.I)),
    ("vacuum", re.compile(rf"^vacuum\s+{_NAME}", re.I)),
    ("msck", re.compile(rf"^msck\s+repair\s+table\s+{_NAME}", re.I)),
]
LABEL = {"drop_table": "Xoá bảng", "drop_view": "Xoá view", "create_database": "Tạo database", "create_view": "Tạo / thay view",
         "create_table": "Tạo bảng", "insert": "Thêm dòng", "merge": "MERGE (upsert)", "update": "Sửa dòng", "delete": "Xoá dòng",
         "alter": "Đổi cấu trúc bảng", "optimize": "Gộp file (OPTIMIZE)", "vacuum": "Dọn snapshot (VACUUM)", "msck": "Nạp lại phân vùng"}


def clean(sql: str) -> str:
    """Bỏ chú thích và nội dung chuỗi (để từ khoá trong chuỗi không bị tính), gọn khoảng trắng."""
    s = _COMMENT.sub(" ", sql or "")
    s = _STR.sub("''", s)
    return re.sub(r"\s+", " ", s).strip().rstrip(";").strip()


def _unquote(name: str) -> str:
    return ".".join(p.strip('"`') for p in name.split("."))


def classify(sql: str) -> Dict[str, Any]:
    """{kind, label, target, database, blocked, confirm}. blocked = lý do từ chối (None = cho chạy);
    confirm = chuỗi người dùng phải gõ lại (None = chỉ cần bấm xác nhận)."""
    s = clean(sql)
    if not s:
        return {"kind": None, "label": None, "target": None, "database": None, "blocked": "Câu lệnh trống", "confirm": None}
    if ";" in s:
        return {"kind": None, "label": None, "target": None, "database": None, "blocked": "Chỉ một câu lệnh mỗi lần", "confirm": None}
    for kind, rx in RULES:
        m = rx.match(s)
        if not m:
            continue
        target = _unquote(m.group(1)) if m.groups() and m.group(m.lastindex or 1) and kind not in ("drop_database", "grant", "unload") else None
        db = target.split(".")[-2] if target and target.count(".") >= 1 else None
        out = {"kind": kind, "label": LABEL.get(kind, kind), "target": target, "database": db, "blocked": None, "confirm": None}
        if kind == "drop_database":
            out["blocked"] = "Không xoá database từ app (database do Terraform quản)."
        elif kind == "grant":
            out["blocked"] = "Quyền do Lake Formation + Terraform quản, không cấp / thu từ app."
        elif kind == "unload":
            out["blocked"] = "UNLOAD ghi file ra S3 ngoài bảng: không cho từ app. Dùng CREATE TABLE AS trong sandbox."
        elif kind == "drop_table" and (db or "").lower() != SANDBOX:
            out["blocked"] = f"Chỉ xoá bảng trong database {SANDBOX}. Bảng pipeline: xoá qua Terraform / job, có review."
        elif kind == "drop_table" and not db:
            out["blocked"] = f"Ghi đủ tên {SANDBOX}.<bảng>."
        elif kind in ("delete", "update") and not re.search(r"\bwhere\b", s, re.I):
            out["confirm"] = target
        return out
    return {"kind": "read", "label": "Đọc", "target": None, "database": None, "blocked": None, "confirm": None}


def check(sql: str, typed: Optional[str] = None) -> Dict[str, Any]:
    """Ném ValueError nếu bị chặn hoặc thiếu xác nhận; trả kết quả phân loại nếu được chạy."""
    c = classify(sql)
    if c["blocked"]:
        raise ValueError(c["blocked"])
    if c["confirm"] and (typed or "").strip().lower() != c["confirm"].lower():
        raise ValueError(f"{c['label']} không có WHERE (ảnh hưởng cả bảng): gõ lại tên bảng {c['confirm']} để xác nhận.")
    return c


def targets(cs: List[Dict[str, Any]]) -> List[str]:
    return sorted({c["target"] for c in cs if c.get("target")})
