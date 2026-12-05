"""PRE-TRAIN — UC2 cho CORE BANKING: cùng logic transforms.pretrain.uc2_next_product trên gold corebank_*.

    aws glue start-job-run --job-name fingraph-dev-pretrain-spark --arguments '{"--TRANSFORM":"pretrain.uc2_next_product_corebank"}'

Mốc chia tập = mốc Berka dời +24 năm (cùng dữ liệu gốc): train < 2021-07-01 <= valid < 2022-01-01 <= test.
LABEL_END = 2022-12-01: từ 2023-01 dữ liệu do simulator sinh, không có sự kiện mua vay / thẻ của khách cũ.
Ra: track_a_pretrain.uc2_next_product_corebank (+ _stats).
"""

from __future__ import annotations

from typing import Dict

from . import uc2_next_product

COREBANK_DEFAULTS = {"VALID_START": "2021-07-01", "TEST_START": "2022-01-01", "LABEL_END": "2022-12-01"}


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    # Ép prefix / bảng ra (Glue DefaultArguments có thể mang giá trị của Berka); mốc thời gian cho phép ghi đè
    # bằng tham số riêng COREBANK_<TÊN> để không bị --VALID_START mặc định của Berka đè mất.
    over = {k: args.get(f"COREBANK_{k}", v) for k, v in COREBANK_DEFAULTS.items()}
    # COREBANK_OUT_TABLE: bộ dữ liệu của challenger (recsys/v2/retrain.py) ghi bảng riêng, không đè bảng của champion
    out = args.get("COREBANK_OUT_TABLE", "uc2_next_product_corebank")
    if not out.replace("_", "").isalnum():
        raise ValueError("COREBANK_OUT_TABLE chi gom chu, so, gach duoi")
    return uc2_next_product.run(spark, {**args, **over, "SOURCE_PREFIX": "corebank", "OUT_TABLE": out})
