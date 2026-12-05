"""GOLD UC2 cho core banking: cùng logic berka_uc2 trên silver_corebank (Berka +24 năm + simulator), tháng live chỉ để chấm điểm."""

from __future__ import annotations

from typing import Dict

from . import berka_uc2


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    # ÉP nguồn / prefix (không để args ghi đè): Glue job gold-spark có DefaultArguments --SOURCE_DB=silver_berka,
    # nên {**mặc_định, **args} sẽ lặng lẽ chạy lại Berka. Muốn đổi nguồn thì dùng COREBANK_SOURCE_DB.
    return berka_uc2.run(spark, {**args, "SOURCE_DB": args.get("COREBANK_SOURCE_DB", "silver_corebank"),
                                 "TABLE_PREFIX": "corebank"})
