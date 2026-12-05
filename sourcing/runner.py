"""Luồng chung source → raw: ghi dữ liệu TRƯỚC, tiến mốc SAU; mốc chỉ tiến ở PARTIAL/SUCCESS, không bao giờ từ phần đọc dở của lần FAILED.
Hệ quả có chủ ý: at-least-once, tầng sau khử trùng theo khoá nghiệp vụ."""

from __future__ import annotations

import os
import time
import traceback
from dataclasses import dataclass, field
from typing import Dict, Optional

from .config import CdcMode, SourceConfig
from .readers import build_reader
from .state import PARTIAL_EVERY_N_BATCHES, Checkpoint, JobLogStore, RunStats
from .writer import RawWriter


@dataclass
class RunResult:
    job_name: str
    run_id: str
    status: str
    stats: RunStats
    watermarks: Dict[str, str] = field(default_factory=dict)
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.status in ("SUCCESS", "NO_DATA")


class SourceRunner:
    def __init__(
        self,
        cfg: SourceConfig,
        raw_bucket: str,
        joblog_table: str,
        run_id: Optional[str] = None,
        dry_run: bool = False,
    ):
        self.cfg = cfg
        self.raw_bucket = raw_bucket
        self.dry_run = dry_run
        self.log = JobLogStore(joblog_table)
        # Step Functions sinh run_id rồi truyền vào, để bản ghi mà SFN cập
        # nhật lúc kết thúc trùng đúng bản ghi mà job đã tạo lúc bắt đầu.
        self.run_id = run_id or JobLogStore.new_run_id()

    def _config_summary(self) -> dict:
        """Ảnh chụp cấu hình lưu kèm nhật ký, để biết cấu hình lúc chạy cũ."""
        return {
            "source_type": self.cfg.source_type.value,
            "cdc_mode": self.cfg.cdc.mode.value,
            "watermark_column": self.cfg.cdc.watermark_column or "",
            "lookback_seconds": self.cfg.cdc.lookback_seconds,
            "raw_path": self.cfg.raw_path,
            "engine": self.cfg.runtime.engine.value,
        }

    def _raw_mode(self) -> str:
        """Hình dạng dòng raw, để silver biết cách bóc mà không phải đoán."""
        if self.cfg.api is not None:
            return self.cfg.api.raw_mode
        return {"kafka": "kafka_message", "jdbc": "records", "s3file": "records",
                "httpfile": "records"}.get(self.cfg.source_type.value, "records")

    def run(self) -> RunResult:
        stats = RunStats()
        t0 = time.monotonic()
        pending: Dict[str, str] = {}  # moc da doc nhung chua ghi anh chup

        run_key = self.log.start_run(self.cfg.name, self.run_id, self._config_summary())
        print(f"[{self.cfg.name}] run_id={self.run_id} "
              f"mode={self.cfg.cdc.mode.value} type={self.cfg.source_type.value}")

        writer = RawWriter(self.cfg, self.raw_bucket, self.run_id)

        try:
            checkpoint = Checkpoint(job_name=self.cfg.name)
            if self.cfg.cdc.mode is CdcMode.CDC1:
                checkpoint = self.log.read_checkpoint(self.cfg.name)
                print(f"[{self.cfg.name}] moc truoc: "
                      f"{checkpoint.watermarks or '(chua co)'} "
                      f"(tu {checkpoint.source_status or 'khong co'} "
                      f"luc {checkpoint.updated_at or '-'})")

            observed_columns = None
            with build_reader(self.cfg, checkpoint=checkpoint) as reader:
                for batch in reader.read(checkpoint):
                    stats.records_read += len(batch)
                    stats.batches += 1
                    if batch.meta.get("page"):
                        stats.pages_fetched = max(stats.pages_fetched, batch.meta["page"])

                    if self.dry_run:
                        print(f"[{self.cfg.name}] DRY-RUN: bo qua {len(batch)} ban ghi "
                              f"(partition={batch.partition})")
                        continue

                    writer.write(batch.records)

                    if batch.watermark and self.cfg.cdc.mode is CdcMode.CDC1:
                        pending[batch.partition] = batch.watermark

                    # Ảnh chụp PARTIAL định kỳ cho job backlog lớn; flush() TRƯỚC để giữ "ghi trước, tiến mốc sau".
                    if pending and stats.batches % PARTIAL_EVERY_N_BATCHES == 0:
                        writer.flush()
                        self.log.advance_checkpoint(
                            self.cfg.name, self.run_id, pending, "PARTIAL"
                        )
                        print(f"[{self.cfg.name}] PARTIAL sau {stats.batches} lo: {pending}")
                        pending = {}
                observed_columns = getattr(reader, "observed_columns", None)

            writer.flush()
            stats.records_written = writer.result.records
            stats.bytes_written = writer.result.bytes_out
            stats.files_written = writer.result.files

            status = "SUCCESS" if stats.records_read else "NO_DATA"

            # Mốc cuối cùng chỉ được ghi Ở ĐÂY, sau khi toàn bộ dữ liệu đã
            # nằm trên S3 và không còn ngoại lệ nào có thể xảy ra.
            if pending and not self.dry_run:
                self.log.advance_checkpoint(self.cfg.name, self.run_id, pending, "SUCCESS")

            # Manifest SAU moc (la trigger cua silver); ghi manifest loi -> FAILED, lan sau keo chong va silver khu trung theo ds_key.
            mkey = None
            if not self.dry_run:
                extra = {"raw_mode": self._raw_mode(), "etl_release": os.environ.get("ETL_RELEASE", "")}
                if observed_columns:
                    # Schema drift: silver so cot giua hai manifest ma khong doc file
                    extra["columns"] = list(observed_columns)
                mkey = writer.write_manifest(status, extra)
                if mkey:
                    print(f"[{self.cfg.name}] manifest s3://{self.raw_bucket}/{mkey}")
                    if self.cfg.cdc.mode is CdcMode.CDC5:
                        # Anh chup moi da du (manifest la bang chung) -> moi xoa cai cu
                        n_old = writer.cleanup_superseded()
                        if n_old:
                            print(f"[{self.cfg.name}] CDC5: xoa {n_old} file cua lan chay truoc trong ngay")

            # Bao cho orchestrator; loi o day KHONG lam hong lan chay (chi mat event noi sang silver, chay tay lai duoc).
            try:
                self.log.record_orch_result(self.cfg.name, self.run_id,
                                            "DRY_RUN" if self.dry_run else status, mkey)
            except Exception as e:  # noqa: BLE001
                print(f"[{self.cfg.name}] CANH BAO: khong ghi duoc ORCH#{self.run_id}: {e}")

            final = self.log.read_checkpoint(self.cfg.name).watermarks
            self.log.finish_run(self.cfg.name, run_key, status, stats, watermarks=final)

            print(f"[{self.cfg.name}] {status} doc={stats.records_read} "
                  f"ghi={stats.records_written} file={stats.files_written} "
                  f"lo={stats.batches} {time.monotonic() - t0:.1f}s")
            return RunResult(self.cfg.name, self.run_id, status, stats, final)

        except Exception as e:  # noqa: BLE001
            err = f"{type(e).__name__}: {e}\n{traceback.format_exc()[-2000:]}"
            stats.records_written = writer.result.records
            stats.bytes_written = writer.result.bytes_out
            stats.files_written = writer.result.files

            # KHÔNG ghi `pending` vào mốc: phần đọc dở của lần chạy hỏng không tính là xong (trừ PARTIAL đã ghi).
            partial = self.log.read_checkpoint(self.cfg.name).watermarks
            self.log.finish_run(self.cfg.name, run_key, "FAILED", stats,
                                watermarks=partial, error=err)

            print(f"[{self.cfg.name}] FAILED sau {time.monotonic() - t0:.1f}s: {e}")
            print(f"[{self.cfg.name}] moc giu nguyen o: {partial or '(chua co)'}")
            raise
