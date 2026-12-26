"""Entry YAML -> bảng job_config: kiểm tra trước khi ghi, chỉ UpdateItem thuộc tính mình sở hữu, entry bị xoá thì enabled=false."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

ConfigFields = Dict[str, Any]


@dataclass
class SyncReport:
    table: str
    created: List[str] = field(default_factory=list)
    updated: List[str] = field(default_factory=list)
    unchanged: List[str] = field(default_factory=list)
    disabled: List[str] = field(default_factory=list)
    hotfix_reset: List[str] = field(default_factory=list)

    def summary(self) -> str:
        return (f"{self.table}: +{len(self.created)} tao, ~{len(self.updated)} sua, "
                f"={len(self.unchanged)} giu, -{len(self.disabled)} tat")


# ---------- đọc YAML ----------


def _read_yaml_tree(directory: str) -> Dict[str, Dict[str, Any]]:
    return {name: raw for name, (raw, _path) in _read_yaml_paths(directory).items()}


def _read_yaml_paths(directory: str) -> Dict[str, Any]:
    """name -> (nội dung, đường dẫn file tính từ gốc repo, dấu /). Gốc repo = thư mục cha của cha
    (sourcing_etl/sources, silver_etl/entries); app dùng đường dẫn này để mở file trên GitHub."""
    import yaml

    base = os.path.dirname(os.path.dirname(os.path.abspath(directory)))
    out: Dict[str, Any] = {}
    for root, dirs, files in os.walk(directory):
        dirs.sort()
        for fname in sorted(files):
            if fname.endswith((".yml", ".yaml")):
                full = os.path.join(root, fname)
                with open(full, encoding="utf-8") as f:
                    raw = yaml.safe_load(f) or {}
                out[os.path.splitext(fname)[0]] = (raw, os.path.relpath(full, base).replace(os.sep, "/"))
    return out


def _config_json(raw: Dict[str, Any]) -> str:
    # default=str: YAML tu doi `2026-01-01` thanh date
    return json.dumps(raw, ensure_ascii=False, sort_keys=True, default=str)


def _sha(raw: Dict[str, Any]) -> str:
    return hashlib.sha256(_config_json(raw).encode("utf-8")).hexdigest()


def sourcing_fields(raw: Dict[str, Any], path: str) -> ConfigFields:
    """Item bảng src job_config từ một entry (dùng chung cho CI và hotfix trên app)."""
    sched = raw.get("schedule") or {}
    return {
        "config_path": path,
        "enabled": bool(raw.get("enabled", True)),
        "source_type": raw.get("source_type", "unknown"),
        "cdc_mode": (raw.get("cdc") or {}).get("mode", "cdc1"),
        "schedule_enabled": bool(sched.get("enabled", False)),
        "schedule_expression": sched.get("expression", ""),
        "owner": raw.get("owner", ""),
        "description": raw.get("description", ""),
        "config": _config_json(raw),
        "config_sha": _sha(raw),
    }


def load_sourcing(directory: str) -> Dict[str, ConfigFields]:
    """Item cho bảng src job_config. load_all() kiểm tra trùng tên, name = tên file."""
    from sourcing.config import load_all

    load_all(directory)  # nem ConfigError neu bat ky entry nao sai
    return {name: sourcing_fields(raw, path) for name, (raw, path) in _read_yaml_paths(directory).items()}


def silver_fields(raw: Dict[str, Any], path: str) -> ConfigFields:
    target = raw.get("target") or {}
    return {
        "config_path": path,
        "enabled": bool(raw.get("enabled", True)),
        "source_dataset": (raw.get("source") or {}).get("dataset", ""),
        "writer": (raw.get("writer") or {}).get("type", "simple"),
        "target_table": f"{target.get('database', 'track_a_silver')}.{target.get('table', '')}",
        "owner": raw.get("owner", ""),
        "description": raw.get("description", ""),
        "config": _config_json(raw),
        "config_sha": _sha(raw),
    }


def load_silver(directory: str) -> Dict[str, ConfigFields]:
    from silver.config import load_all

    load_all(directory)
    return {name: silver_fields(raw, path) for name, (raw, path) in _read_yaml_paths(directory).items()}


# Hotfix trên app (apps/web/entries.py) ghi thẳng bảng cấu hình và đánh dấu các cột này. Main là nguồn sự thật:
# lần đồng bộ sau ghi đè bản hotfix, in cảnh báo và xoá dấu.
HOTFIX_ATTRS = ("hotfix_by", "hotfix_at", "hotfix_base_sha")


# ---------- ghi ----------


def _same(current: Dict[str, Any], desired: ConfigFields) -> bool:
    for k, v in desired.items():
        if k == "config_sha":
            continue  # sha cua Terraform tinh khac -> khong dung de so
        if k == "config":
            try:
                if json.loads(current.get("config") or "{}") != json.loads(v):
                    return False
            except ValueError:
                return False
        elif current.get(k) != v:
            return False
    return True


def sync(table_name: str, desired: Dict[str, ConfigFields], dry_run: bool = False,
         dynamodb=None, log: Callable[[str], None] = print) -> SyncReport:
    import boto3

    table = (dynamodb or boto3.resource("dynamodb")).Table(table_name)
    existing: Dict[str, Dict[str, Any]] = {}
    kwargs: Dict[str, Any] = {}
    while True:
        page = table.scan(**kwargs)
        for it in page.get("Items", []):
            existing[it["job_name"]] = it
        if "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    report = SyncReport(table_name)

    def update(name: str, fields: ConfigFields, remove: tuple = ()) -> None:
        if dry_run:
            return
        names = {f"#f{i}": k for i, k in enumerate(fields)}
        values = {f":v{i}": v for i, v in enumerate(fields.values())}
        expr = "SET " + ", ".join(f"#f{i} = :v{i}" for i in range(len(fields)))
        if remove:
            names.update({f"#r{i}": k for i, k in enumerate(remove)})
            expr += " REMOVE " + ", ".join(f"#r{i}" for i in range(len(remove)))
        table.update_item(Key={"job_name": name}, UpdateExpression=expr,
                          ExpressionAttributeNames=names, ExpressionAttributeValues=values)

    for name, fields in sorted(desired.items()):
        cur = existing.get(name)
        if cur is None:
            update(name, {**fields, "config_origin": "main"})
            report.created.append(name)
            continue
        hotfix = cur.get("config_origin") == "hotfix"
        if hotfix:
            report.hotfix_reset.append(name)
            log(f"  CANH BAO: {name} dang chay ban hotfix cua {cur.get('hotfix_by', '?')} ({cur.get('hotfix_at', '?')}); "
                f"ghi lai ban tren main. Muon giu thay doi thi dua vao YAML qua pull request.")
        same = _same(cur, fields)
        if same and not hotfix:
            report.unchanged.append(name)
        else:
            update(name, {**fields, "config_origin": "main"}, HOTFIX_ATTRS if hotfix else ())
            (report.unchanged if same else report.updated).append(name)

    for name, cur in sorted(existing.items()):
        if name not in desired and cur.get("enabled", True):
            update(name, {"enabled": False})
            report.disabled.append(name)

    for kind in ("created", "updated", "disabled"):
        names = getattr(report, kind)
        if names:
            log(f"  {kind}: {', '.join(names)}")
    log(("[dry-run] " if dry_run else "") + report.summary())
    return report

