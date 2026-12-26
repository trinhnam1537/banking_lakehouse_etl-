"""Sửa entry YAML ngay trên app (hotfix / test tay) và đồng bộ lại từ main.

- Kiểm tra bằng đúng bộ kiểm của CI: sourcing.config.from_dict / silver.config.from_dict.
- Item ghi xuống bảng job_config dựng bằng đúng hàm của CI (deploy/config_sync.sourcing_fields / silver_fields),
  nên job đọc bản hotfix y như bản CI đồng bộ.
- Ghi có điều kiện `config_sha = bản đang xem`: hai người sửa cùng lúc thì người sau nhận 409, không đè mất.
- Main là nguồn sự thật: lần deploy sau, CI ghi đè bản hotfix (in cảnh báo) và xoá dấu hotfix.
- "Bản trên main" = file YAML đóng gói trong image portal (image dựng từ main mỗi lần deploy).

Lịch chạy (EventBridge) và cỡ máy Glue do Terraform dựng từ YAML lúc apply: hotfix không đổi được hai thứ đó.
"""

from __future__ import annotations

import datetime as dt
import difflib
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from deploy import config_sync as CS

ROOT = Path(os.environ.get("FINGRAPH_ENTRIES_ROOT") or Path(__file__).resolve().parents[2])
DIRS = {"src": "sourcing_etl/sources", "slv": "silver_etl/entries"}
# Cột app được ghi khi hotfix (session policy giới hạn đúng danh sách này, xem workspace.config_policy)
FIELDS = {
    "src": ("config_path", "enabled", "source_type", "cdc_mode", "schedule_enabled", "schedule_expression", "owner", "description",
            "config", "config_sha"),
    "slv": ("config_path", "enabled", "source_dataset", "writer", "target_table", "owner", "description", "config", "config_sha"),
}
MARKS = ("config_origin", *CS.HOTFIX_ATTRS)
NOT_HOTFIXABLE = ("schedule", "runtime")      # Terraform đọc lúc apply; đổi trên app không có tác dụng


class Invalid(ValueError):
    """YAML sai cú pháp hoặc không qua bộ kiểm của CI: trả 422 kèm danh sách lỗi."""

    def __init__(self, errors: List[Dict[str, Any]]):
        super().__init__("; ".join(e["message"] for e in errors))
        self.errors = errors


class Conflict(RuntimeError):
    """Bản trong bảng đã đổi kể từ lúc mở trình sửa."""


def parse(text: str) -> Dict[str, Any]:
    import yaml

    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as e:
        mark = getattr(e, "problem_mark", None)
        raise Invalid([{"message": f"YAML sai cú pháp: {getattr(e, 'problem', None) or e}",
                        "line": mark.line + 1 if mark else None}]) from None
    if not isinstance(raw, dict):
        raise Invalid([{"message": "Entry phải là một khối YAML dạng key: value", "line": 1}])
    return raw


def validate(layer: str, name: str, raw: Dict[str, Any]) -> List[str]:
    """Lỗi theo bộ kiểm của CI (rỗng = hợp lệ) + cảnh báo các khối hotfix không đổi được."""
    if (raw.get("name") or name) != name:
        raise Invalid([{"message": f"`name` phải giữ là {name} (trùng tên file; job khác sẽ đọc nhầm cấu hình)", "line": None}])
    try:
        if layer == "src":
            from sourcing.config import from_dict
        else:
            from silver.config import from_dict
        from_dict(dict(raw), default_name=name)
    except Invalid:
        raise
    except Exception as e:  # noqa: BLE001  (ConfigError, hay lỗi kiểu dữ liệu trong khối con)
        raise Invalid([{"message": str(e), "line": None}]) from None
    return []


def warnings(raw: Dict[str, Any], current: Dict[str, Any]) -> List[str]:
    out = []
    for k in NOT_HOTFIXABLE:
        if (raw.get(k) or None) != (current.get(k) or None):
            out.append(f"Khối `{k}` do Terraform đọc lúc apply: sửa ở đây không đổi lịch / cỡ máy thật. Sửa qua pull request.")
    if raw.get("enabled", True) is False and current.get("enabled", True) is not False:
        out.append("Đặt enabled: false thì trigger từ chối chạy job này cho tới khi bật lại.")
    return out


def fields(layer: str, raw: Dict[str, Any], path: str) -> Dict[str, Any]:
    return CS.sourcing_fields(raw, path) if layer == "src" else CS.silver_fields(raw, path)


def main_entry(layer: str, name: str, root: Path = ROOT) -> Optional[Tuple[Dict[str, Any], str]]:
    """(nội dung, đường dẫn trong repo) của entry trên main đóng gói trong image; None nếu main không có."""
    import yaml

    base = root / DIRS[layer]
    for ext in (".yml", ".yaml"):
        hits = sorted(base.rglob(f"{name}{ext}"))
        if hits:
            return (yaml.safe_load(hits[0].read_text(encoding="utf-8")) or {}), hits[0].relative_to(root).as_posix()
    return None


def dump(raw: Dict[str, Any], sort: bool = False) -> str:
    import yaml

    return yaml.safe_dump(raw, allow_unicode=True, sort_keys=sort, width=120)


def diff(a: str, b: str, a_name: str, b_name: str) -> List[str]:
    return list(difflib.unified_diff(a.splitlines(), b.splitlines(), a_name, b_name, lineterm="", n=2))


def view(layer: str, name: str, item: Dict[str, Any], root: Path = ROOT) -> Dict[str, Any]:
    """Trạng thái cấu hình để hiện trình sửa: bản đang chạy, bản trên main, lệch nhau thế nào, có đang hotfix."""
    import json

    try:
        cur = json.loads(item.get("config") or "{}")
    except ValueError:
        cur = {}
    main = main_entry(layer, name, root)
    cur_text = dump(cur)
    out = {"yaml": cur_text, "sha": item.get("config_sha"), "path": item.get("config_path") or (main[1] if main else None),
           "origin": item.get("config_origin") or "main", "hotfix_by": item.get("hotfix_by"), "hotfix_at": item.get("hotfix_at"),
           "main_yaml": None, "main_sha": None, "differs": False, "diff_main": []}
    if main:
        main_text = dump(main[0])
        out.update(main_yaml=main_text, main_sha=CS._sha(main[0]), path=out["path"] or main[1])
        out["differs"] = CS._sha(main[0]) != CS._sha(cur)
        # Bảng lưu JSON đã sắp khoá: so hai bản cùng thứ tự khoá để chỉ thấy khác biệt thật
        out["diff_main"] = diff(dump(main[0], True), dump(cur, True), "main", "đang chạy") if out["differs"] else []
    return out


def check(layer: str, name: str, text: str, item: Dict[str, Any]) -> Dict[str, Any]:
    """Kiểm một bản sửa (không ghi): lỗi theo CI, cảnh báo, khác biệt so với bản đang chạy."""
    import json

    raw = parse(text)
    validate(layer, name, raw)
    try:
        cur = json.loads(item.get("config") or "{}")
    except ValueError:
        cur = {}
    new_sha = CS._sha(raw)
    return {"ok": True, "sha": new_sha, "changed": new_sha != item.get("config_sha"), "warnings": warnings(raw, cur),
            "diff": diff(dump(cur, True), dump(raw, True), "đang chạy", "bản sửa"), "raw": raw}


def _write(table, name: str, values: Dict[str, Any], expect_sha: Optional[str], remove: Tuple[str, ...] = ()) -> None:
    from botocore.exceptions import ClientError

    names = {f"#f{i}": k for i, k in enumerate(values)}
    vals = {f":v{i}": v for i, v in enumerate(values.values())}
    expr = "SET " + ", ".join(f"#f{i} = :v{i}" for i in range(len(values)))
    if remove:
        names.update({f"#r{i}": k for i, k in enumerate(remove)})
        expr += " REMOVE " + ", ".join(f"#r{i}" for i in range(len(remove)))
    names["#sha"] = "config_sha"
    vals[":expect"] = expect_sha or ""
    try:
        table.update_item(Key={"job_name": name}, UpdateExpression=expr, ExpressionAttributeNames=names, ExpressionAttributeValues=vals,
                          ConditionExpression="attribute_exists(job_name) AND #sha = :expect", ReturnValues="NONE")
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            raise Conflict("Cấu hình vừa được người khác (hoặc CI) đổi. Tải lại rồi sửa trên bản mới.") from None
        raise


def save_hotfix(table, layer: str, name: str, text: str, item: Dict[str, Any], who: str, expect_sha: str,
                now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    chk = check(layer, name, text, item)
    if not chk["changed"]:
        return {"ok": True, "changed": False, "sha": chk["sha"]}
    main = main_entry(layer, name)
    path = item.get("config_path") or (main[1] if main else f"{DIRS[layer]}/{name}.yml")
    values = fields(layer, chk["raw"], path)
    origin = "main" if main and CS._sha(main[0]) == chk["sha"] else "hotfix"     # sửa trùng main = hết hotfix
    marks = {"config_origin": origin}
    remove: Tuple[str, ...] = ()
    if origin == "hotfix":
        marks.update(hotfix_by=who, hotfix_at=(now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds"),
                     hotfix_base_sha=CS._sha(main[0]) if main else "")
    else:
        remove = CS.HOTFIX_ATTRS
    _write(table, name, {**values, **marks}, expect_sha, remove)
    return {"ok": True, "changed": True, "sha": chk["sha"], "origin": origin, "old_sha": item.get("config_sha"), "warnings": chk["warnings"]}


def resync(table, layer: str, name: str, item: Dict[str, Any], expect_sha: str) -> Dict[str, Any]:
    main = main_entry(layer, name)
    if main is None:
        raise LookupError("Main không có entry này (entry chỉ có trong bảng cấu hình). Không đồng bộ được.")
    raw, path = main
    validate(layer, name, raw)
    values = fields(layer, raw, path)
    _write(table, name, {**values, "config_origin": "main"}, expect_sha, CS.HOTFIX_ATTRS)
    return {"ok": True, "sha": values["config_sha"], "old_sha": item.get("config_sha"), "origin": "main"}
