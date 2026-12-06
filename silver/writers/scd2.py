"""SCD2 [ds_valid_from, ds_valid_to): một MERGE (nhân đôi dòng _merge_key) đóng bản cũ + chèn I/U/D, giống hệt thì bỏ qua.
Chạy lại hoàn tác theo ngày (snapshot) hoặc theo ds_source (delta); lô trễ không phải chạy lại thì TỪ CHỐI (--REBUILD_FROM)."""

from __future__ import annotations

from typing import Dict

from ..transform import OPEN_END
from .base import Writer


class OutOfOrderError(RuntimeError):
    pass


class Scd2Writer(Writer):
    def _rollback_from(self, d) -> int:
        """Xoá phiên bản từ ngày d, mở lại bản bị chúng đóng (hai commit, không nguyên tử nhưng idempotent)."""
        n = self.sql(f"SELECT count(*) FROM {self.table} WHERE ds_valid_from >= DATE'{d}'").collect()[0][0]
        if n:
            self.sql(f"DELETE FROM {self.table} WHERE ds_valid_from >= DATE'{d}'")
            self.sql(f"""
                UPDATE {self.table}
                SET ds_valid_to = DATE'{OPEN_END}', ds_is_current = true
                WHERE ds_valid_to >= DATE'{d}' AND ds_valid_to <> DATE'{OPEN_END}'
            """)
        return n

    def _rollback_source(self, lo) -> int:
        """Hoàn tác phiên bản do CHÍNH manifest này ghi (delta), chỉ khi nó là lô cuối đụng các key đó; ngược lại từ chối."""
        t, lbl = self.table, self._lit(self.source_label)
        mine = self.sql(f"""SELECT ds_key, min(ds_etl_timestamp) AS ts FROM {t}
                            WHERE ds_source = {lbl} GROUP BY ds_key""").localCheckpoint(eager=True)
        n = mine.count()
        if n == 0:
            return 0
        mine.createOrReplaceTempView("_x_scd2_mine")
        later = self.sql(f"""SELECT count(*) FROM {t} x JOIN _x_scd2_mine m ON x.ds_key = m.ds_key
                             WHERE x.ds_source <> {lbl} AND x.ds_etl_timestamp > m.ts""").collect()[0][0]
        if later:
            raise OutOfOrderError(
                f"[{self.cfg.name}] manifest {self.source_label} da duoc ap, sau do {later} phien ban "
                f"tu manifest khac da ghi len cung key. Khong hoan tac rieng duoc: dung lai bang "
                f"(--REBUILD_FROM {lo}) roi ap lai cac manifest theo thu tu.")
        self.sql(f"DELETE FROM {t} WHERE ds_source = {lbl}")
        self.sql(f"""
            MERGE INTO {t} x
            USING (
                SELECT ds_key, ds_valid_from, ds_etl_timestamp FROM (
                    SELECT y.ds_key, y.ds_valid_from, y.ds_etl_timestamp, y.ds_is_current,
                           row_number() OVER (PARTITION BY y.ds_key
                                              ORDER BY y.ds_valid_from DESC, y.ds_etl_timestamp DESC) AS rn
                    FROM {t} y JOIN _x_scd2_mine m ON y.ds_key = m.ds_key)
                WHERE rn = 1 AND NOT ds_is_current) s
            ON x.ds_key = s.ds_key AND x.ds_valid_from = s.ds_valid_from
               AND x.ds_etl_timestamp = s.ds_etl_timestamp
            WHEN MATCHED THEN UPDATE SET x.ds_valid_to = DATE'{OPEN_END}', x.ds_is_current = true
        """)
        return n

    def write(self, df, rebuild_from=None) -> Dict[str, int]:
        from pyspark.sql import functions as F

        rng = df.agg(F.min("ds_partition_date"), F.max("ds_partition_date")).collect()[0]
        lo, hi = rng[0], rng[1]
        if lo is None:
            return {"inserted": 0, "updated": 0, "deleted": 0, "unchanged": 0, "rolled_back": 0}
        if self.cfg.writer.snapshot and lo != hi:
            raise RuntimeError(f"[{self.cfg.name}] snapshot=true nhung lo co nhieu ngay {lo}..{hi}")

        table_max = self.sql(f"SELECT max(ds_valid_from) FROM {self.table}").collect()[0][0]
        rolled = 0
        if table_max is not None and table_max > hi and rebuild_from is None:
            raise OutOfOrderError(
                f"[{self.cfg.name}] lo ngay {lo}..{hi} den tre: bang da co phien ban ngay "
                f"{table_max}. Chay lai theo thu tu tu ngay {lo} (--REBUILD_FROM {lo}).")
        if rebuild_from is not None:
            rolled = self._rollback_from(rebuild_from)
        elif self.cfg.writer.snapshot:
            # Anh chup: lo cua ngay D THAY THE moi thu cua ngay D -> hoan tac ca ngay
            if table_max is not None and table_max >= lo:
                rolled = self._rollback_from(lo)
        else:
            # Delta (CDC1): nhieu manifest trong mot ngay CHONG len nhau. Chi hoan
            # tac dung manifest nay neu no da duoc ap (retry / chay lai tay).
            rolled = self._rollback_source(lo)

        cols = df.columns
        cur = (self.spark.table(self.table).where("ds_is_current")
               .select(*cols))

        inc = df.alias("i")
        how = "full_outer" if self.cfg.writer.snapshot else "left"
        j = inc.join(cur.alias("c"), F.col("i.ds_key") == F.col("c.ds_key"), how)

        i_, c_ = F.col("i.ds_key"), F.col("c.ds_key")
        c_status, i_status = F.col("c.ds_record_status"), F.col("i.ds_record_status")
        kind = (
            F.when(i_.isNull() & (c_status != "D"), "gone")                   # vang mat (snapshot)
             .when(i_.isNull(), "skip")                                        # vang + da D
             .when((i_status == "D") & c_.isNull(), "skip")                    # xoa key chua tung co
             .when((i_status == "D") & (c_status == "D"), "skip")              # xoa lan hai
             .when(i_status == "D", "delete")                                  # nguon bao xoa
             .when(c_.isNull(), "new")
             .when(c_status == "D", "reappear")
             .when(F.col("i.ds_hash") != F.col("c.ds_hash"), "change")
             .otherwise("same"))
        j = j.withColumn("_kind", kind)

        # Phien ban moi: lay gia tri cua lo; rieng "gone" lay gia tri ban hien hanh
        new_status = (F.when(F.col("_kind").isin("new", "reappear"), "I")
                       .when(F.col("_kind") == "change", "U").otherwise("D"))
        from_cur = F.col("_kind") == "gone"
        batch_date = F.lit(hi).cast("date")
        meta = df.select("ds_etl_job_id").first()[0]

        def pick(c):
            if c == "ds_record_status":
                return new_status.alias(c)
            if c == "ds_partition_date":
                return F.when(from_cur, batch_date).otherwise(F.col(f"i.{c}")).alias(c)
            if c == "ds_etl_timestamp":
                return F.current_timestamp().alias(c)
            if c == "ds_etl_job_id":
                return F.lit(meta).alias(c)
            if c == "ds_source":
                return F.lit(self.source_label).alias(c)
            return F.when(from_cur, F.col(f"c.{c}")).otherwise(F.col(f"i.{c}")).alias(c)

        # localCheckpoint EAGER (khong cache lazy): lazy thi sau MERGE tinh lai tren bang da doi -> so lieu ra 0.
        changes = (j.where(~F.col("_kind").isin("same", "skip"))
                   .select(*[pick(c) for c in cols],
                           (F.col("_kind") != "new").alias("_close"))
                   .withColumn("ds_valid_from", F.col("ds_partition_date"))
                   .withColumn("ds_valid_to", F.lit(OPEN_END).cast("date"))
                   .withColumn("ds_is_current", F.lit(True))
                   .localCheckpoint(eager=True))
        counts = self._counts_by_status(changes)
        counts["unchanged"] = j.where("_kind = 'same'").count()
        counts["rolled_back"] = rolled

        staged = (changes.withColumn("_merge_key", F.lit(None).cast("string"))
                  .unionByName(changes.where("_close").withColumn("_merge_key", F.col("ds_key"))))
        staged.drop("_close").createOrReplaceTempView("_x_scd2_staged")

        all_cols = cols + ["ds_valid_from", "ds_valid_to", "ds_is_current"]
        col_list = ", ".join(f"`{c}`" for c in all_cols)
        val_list = ", ".join(f"s.`{c}`" for c in all_cols)
        self.sql(f"""
            MERGE INTO {self.table} t
            USING _x_scd2_staged s
            ON t.ds_key = s._merge_key AND t.ds_is_current = true
            WHEN MATCHED THEN UPDATE SET
                t.ds_valid_to = s.ds_valid_from,
                t.ds_is_current = false
            WHEN NOT MATCHED AND s._merge_key IS NULL THEN
                INSERT ({col_list}) VALUES ({val_list})
        """)

        return counts
