"""Giao diện chung của mọi reader: mọi khác biệt giữa các nguồn gói sau một phương thức `read()`."""

from __future__ import annotations

import datetime as dt
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional

from ..config import CdcMode, SourceConfig
from ..state import Checkpoint


@dataclass
class Batch:
    """Một lô bản ghi kèm mốc SAU KHI đọc hết lô (runner chỉ ghi mốc khi lô đã nằm trên S3); `partition` cho nhiều mốc độc lập."""

    records: List[Dict[str, Any]]
    watermark: Optional[str] = None
    partition: str = "default"
    meta: Dict[str, Any] = field(default_factory=dict)

    def __len__(self) -> int:
        return len(self.records)


def _as_utc(value: str) -> Optional[dt.datetime]:
    """Chuỗi ISO 8601 -> datetime UTC; không múi giờ thì coi là UTC. Lỗi -> None."""
    try:
        ts = dt.datetime.fromisoformat(value.replace("Z", "+00:00").replace(" ", "T", 1))
    except ValueError:
        return None
    return ts.replace(tzinfo=dt.timezone.utc) if ts.tzinfo is None else ts


class Reader(ABC):
    """Lớp cha của mọi reader: CDC1 dùng checkpoint và trả watermark mỗi Batch; CDC5 bỏ qua checkpoint, kéo trọn bộ."""

    def __init__(self, cfg: SourceConfig):
        self.cfg = cfg
        self.is_full_snapshot = cfg.cdc.mode is CdcMode.CDC5

    @abstractmethod
    def read(self, checkpoint: Optional[Checkpoint]) -> Iterator[Batch]:
        """Sinh ra từng lô bản ghi (generator: nguồn có thể lớn hơn bộ nhớ, runner ghi từng lô ngay)."""
        raise NotImplementedError

    def close(self) -> None:
        """Đóng kết nối. Mặc định không làm gì."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    # ---------- tiện ích dùng chung cho lớp con ----------

    def effective_since(
        self, checkpoint: Optional[Checkpoint], partition: str = "default"
    ) -> Optional[str]:
        """Mốc thực sự dùng để lọc, đã trừ lookback (chồng lấn để bắt bản ghi muộn, đổi lại bronze phải khử trùng)."""
        if self.is_full_snapshot:
            return None

        raw = None
        if checkpoint is not None:
            raw = checkpoint.get(partition)
        if raw is None:
            raw = self.cfg.cdc.initial_watermark
        if raw is None:
            return None

        lb = self.cfg.cdc.lookback_seconds
        if lb <= 0 or self.cfg.cdc.watermark_type != "timestamp":
            return raw

        base = dt.datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if base.tzinfo is None:
            base = base.replace(tzinfo=dt.timezone.utc)
        return (base - dt.timedelta(seconds=lb)).isoformat(timespec="seconds")

    def max_watermark(self, current: Optional[str], value: Any) -> Optional[str]:
        """Mốc lớn hơn trong hai giá trị (dạng chuỗi), so theo `watermark_type` vì so chuỗi trần làm mốc int đi lùi ("9" > "10")."""
        if value is None:
            return current
        sv = value.isoformat() if hasattr(value, "isoformat") else str(value)
        if current is None:
            return sv
        if self.cfg.cdc.watermark_type == "int":
            return sv if int(sv) > int(current) else current
        if self.cfg.cdc.watermark_type == "timestamp":
            # So theo THỜI ĐIỂM, không so chuỗi: mốc có/không múi giờ khác định dạng, so chuỗi sẽ sai.
            a, b = _as_utc(sv), _as_utc(current)
            if a is not None and b is not None:
                return sv if a > b else current
        return sv if sv > current else current

    def stamp(self, rec: Dict[str, Any]) -> Dict[str, Any]:
        """Gắn metadata truy vết `_src_*` vào từng bản ghi để lần ngược về job và lần chạy."""
        rec["_src_job"] = self.cfg.name
        rec["_src_type"] = self.cfg.source_type.value
        rec["_src_cdc"] = self.cfg.cdc.mode.value
        rec["_src_ingest_ts"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        return rec
