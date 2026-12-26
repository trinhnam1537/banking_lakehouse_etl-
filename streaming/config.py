"""Cấu hình job streaming: YAML streaming_etl/jobs/<job>.yml (đóng gói trong release, máy Kafka chạy đúng bản release)
+ hotfix trên app (src-job-log, job_name = stm.<job>, run_key = CONFIG#HOTFIX).

Main là nguồn sự thật: hotfix chỉ dùng khi `base_sha` của nó trùng sha bản YAML đang có trong code. Deploy đổi YAML thì hotfix
tự hết tác dụng (giống hotfix entry sourcing bị config-sync ghi đè). Không import thư viện ngoài (yaml import trong hàm).
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
DIR = "streaming_etl/jobs"
HOTFIX_KEY = "CONFIG#HOTFIX"
TOPICS = ("card.authorizations",)              # user Kafka fingraph-lake-sink chỉ có ACL đọc các topic này

# Khoá được phép: đường dẫn -> (kiểu, nhỏ nhất, lớn nhất)
SCHEMA: Dict[str, Dict[str, Tuple[type, Any, Any]]] = {
    "card_events_iceberg": {
        "topic": (str, None, None), "group": (str, None, None),
        "batch.max_records": (int, 1, 100_000), "batch.max_seconds": (float, 1, 3600),
        "report_seconds": (float, 30, 86_400),
        "housekeeping.every_seconds": (float, 60, 86_400), "housekeeping.retention_days": (int, 1, 90),
        "housekeeping.snapshot_keep_hours": (int, 1, 24 * 30),
    },
    "card_profile_dynamo": {
        "max_rows": (int, 100, 2_000_000), "workers": (int, 1, 32), "overlap_minutes": (float, 0, 120),
        "first_run_hours": (float, 1, 24 * 14), "window_hours": (float, 1, 24 * 7), "ttl_days": (int, 1, 365),
    },
}
META = ("name", "description", "owner")


class ConfigError(ValueError):
    pass


def jobs() -> Tuple[str, ...]:
    return tuple(SCHEMA)


def sha(raw: Dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(raw, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def _flat(raw: Dict[str, Any], pre: str = "") -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in raw.items():
        p = f"{pre}{k}"
        if isinstance(v, dict):
            out.update(_flat(v, p + "."))
        else:
            out[p] = v
    return out


def validate(job: str, raw: Dict[str, Any]) -> Dict[str, Any]:
    """Kiểm (tên khoá, kiểu, khoảng) và trả bản đã chuẩn kiểu. Ném ConfigError kèm mọi lỗi."""
    if job not in SCHEMA:
        raise ConfigError(f"Không có job streaming {job}.")
    if not isinstance(raw, dict):
        raise ConfigError("Cấu hình phải là khối YAML dạng key: value.")
    errs = []
    if (raw.get("name") or job) != job:
        errs.append(f"`name` phải là {job} (trùng tên file).")
    spec = SCHEMA[job]
    flat = {k: v for k, v in _flat(raw).items() if k not in META}
    for k in flat:
        if k not in spec:
            errs.append(f"Khoá lạ `{k}` (có: {', '.join(sorted(spec))}).")
    for k, (t, lo, hi) in spec.items():
        if k not in flat:
            errs.append(f"Thiếu `{k}`.")
            continue
        v = flat[k]
        if t in (int, float) and (isinstance(v, bool) or not isinstance(v, (int, float)) or (t is int and not float(v).is_integer())):
            errs.append(f"`{k}` phải là số{' nguyên' if t is int else ''}, nhận {v!r}.")
            continue
        if t is str and not isinstance(v, str):
            errs.append(f"`{k}` phải là chuỗi.")
            continue
        if lo is not None and (v < lo or v > hi):
            errs.append(f"`{k}` = {v} ngoài khoảng {lo}..{hi}.")
    if job == "card_events_iceberg":
        if flat.get("topic") not in TOPICS:
            errs.append(f"`topic` chỉ được là {', '.join(TOPICS)} (ACL của user Kafka).")
        if not str(flat.get("group") or "").startswith("fingraph-src-"):
            errs.append("`group` phải bắt đầu bằng fingraph-src- (ACL của user Kafka).")
    if errs:
        raise ConfigError(" ".join(errs))
    out = copy.deepcopy(raw)
    for k, (t, _lo, _hi) in spec.items():
        node, *path = k.split(".")
        cur = out
        for p in [node, *path][:-1]:
            cur = cur[p]
        cur[k.split(".")[-1]] = t(cur[k.split(".")[-1]])
    return out


def _scalar(v: str) -> Any:
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
        return v[1:-1]
    low = v.lower()
    if low in ("true", "false"):
        return low == "true"
    if low in ("null", "~", ""):
        return None
    for t in (int, float):
        try:
            return t(v.replace("_", ""))
        except ValueError:
            pass
    return v


def mini_yaml(text: str) -> Dict[str, Any]:
    """Đọc dạng YAML các file job dùng (map lồng nhau thụt 2 dấu cách, giá trị đơn, chú thích #).
    venv streaming trên máy Kafka không có PyYAML; test bảo đảm kết quả trùng yaml.safe_load với mọi file trong repo."""
    root: Dict[str, Any] = {}
    stack = [(-1, root)]
    for n, line in enumerate(text.splitlines(), 1):
        body = line.split(" #", 1)[0].rstrip() if not line.lstrip().startswith("#") else ""
        if not body.strip():
            continue
        ind = len(body) - len(body.lstrip(" "))
        key, sep, val = body.strip().partition(":")
        if not sep or key.startswith("- "):
            raise ConfigError(f"Dòng {n}: chỉ hỗ trợ `khoá: giá trị`.")
        while stack[-1][0] >= ind:
            stack.pop()
        cur = stack[-1][1]
        if val.strip():
            cur[key.strip()] = _scalar(val.strip())
        else:
            cur[key.strip()] = {}
            stack.append((ind, cur[key.strip()]))
    return root


def load_yaml(text: str) -> Any:
    try:
        import yaml
    except ImportError:
        return mini_yaml(text)
    return yaml.safe_load(text)


def main_entry(job: str, root: Path = ROOT) -> Tuple[Dict[str, Any], str]:
    p = root / DIR / f"{job}.yml"
    if not p.exists():
        raise ConfigError(f"Không có {DIR}/{job}.yml trong code.")
    return (load_yaml(p.read_text(encoding="utf-8")) or {}), p.relative_to(root).as_posix()


def hotfix_item(log_table, job: str) -> Optional[Dict[str, Any]]:
    if log_table is None:
        return None
    return log_table.get_item(Key={"job_name": f"stm.{job}", "run_key": HOTFIX_KEY}).get("Item")


def effective(job: str, log_table=None, root: Path = ROOT) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """(cấu hình dùng để chạy, thông tin nguồn {origin, sha, main_sha, note}). Hotfix lỗi / lệch main -> dùng main."""
    raw, path = main_entry(job, root)
    main = validate(job, raw)
    msha = sha(raw)
    info = {"origin": "main", "sha": msha, "main_sha": msha, "path": path, "note": None}
    try:
        it = hotfix_item(log_table, job)
    except Exception as e:  # noqa: BLE001  (không đọc được bảng: chạy bằng main)
        info["note"] = f"không đọc được hotfix: {type(e).__name__}"
        return main, info
    if not it:
        return main, info
    if it.get("base_sha") != msha:
        info["note"] = f"bỏ hotfix của {it.get('by')} ({it.get('at')}): main đã đổi từ lúc hotfix"
        return main, info
    try:
        hot = json.loads(it.get("config") or "{}")
        cfg = validate(job, hot)
    except (ValueError, ConfigError) as e:
        info["note"] = f"bỏ hotfix lỗi: {e}"
        return main, info
    info.update(origin="hotfix", sha=sha(hot), by=it.get("by"), at=it.get("at"))
    return cfg, info
