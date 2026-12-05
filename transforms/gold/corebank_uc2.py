"""GOLD — UC2 cho CORE BANKING: cùng logic transforms.gold.berka_uc2, nguồn silver_corebank.

    aws glue start-job-run --job-name fingraph-dev-gold-spark --arguments '{"--TRANSFORM":"gold.corebank_uc2"}'

silver_corebank = Berka dời +24 năm + simulator sinh giao dịch / khách mới từ 2023-01 (docs/sourcing/corebank.md).
Bảng ra: track_a_gold.corebank_product_event, corebank_client_month (ảnh chụp cuối tháng tới tháng LIVE mới nhất).
Simulator KHÔNG tạo vay / thẻ mới cho khách cũ: nhãn mua sau 2022-12 gần như toàn 0, nên pre-train cắt nhãn ở
LABEL_END (transforms.pretrain.uc2_next_product); tháng live chỉ dùng để CHẤM ĐIỂM.
"""

from __future__ import annotations

from typing import Dict

from . import berka_uc2


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    # ÉP nguồn / prefix (không để args ghi đè): Glue job gold-spark có DefaultArguments --SOURCE_DB=silver_berka,
    # nên {**mặc_định, **args} sẽ lặng lẽ chạy lại Berka. Muốn đổi nguồn thì dùng COREBANK_SOURCE_DB.
    return berka_uc2.run(spark, {**args, "SOURCE_DB": args.get("COREBANK_SOURCE_DB", "silver_corebank"),
                                 "TABLE_PREFIX": "corebank"})
