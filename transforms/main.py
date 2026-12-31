"""Điểm vào Glue job gold-spark / pretrain-spark: --TRANSFORM chọn logic trong REGISTRY, --LAYER chặn chạy nhầm tầng."""

from __future__ import annotations

import importlib
import os
import sys
import time
from typing import Dict, List, Optional

REGISTRY = {
    "gold.berka_uc2": "transforms.gold.berka_uc2",
    # Cung logic tren silver_corebank (Berka doi +24 nam + simulator): goi y cho thang LIVE
    "gold.corebank_uc2": "transforms.gold.corebank_uc2",
    # Ten da che + so tai khoan de nhan vien nhan ra khach tren portal
    "gold.corebank_customer_card": "transforms.gold.corebank_customer_card",
    # Baseline the cho rule realtime ClickHouse (repo ha tang modules/kafka/realtime)
    "gold.card_baseline": "transforms.gold.card_baseline",
    # Precision/recall rule gian lan the: backtest tren silver + nhan chargeback (den tre 20 ngay)
    "gold.card_fraud_eval": "transforms.gold.card_fraud_eval",
    # Phat hien rua tien theo kieu hinh do thi tren silver_aml + danh gia voi nhan IBM (chay tay, nhu card_fraud_eval)
    "gold.aml_detect": "transforms.gold.aml_detect",
    "pretrain.uc2_next_product": "transforms.pretrain.uc2_next_product",
    "pretrain.uc2_next_product_corebank": "transforms.pretrain.uc2_next_product_corebank",
    # Santander (Kaggle): nhan = san pham them moi thang sau, lich su nam giu nen bitmask
    "pretrain.uc2_next_product_santander": "transforms.pretrain.uc2_next_product_santander",
    # CineGraph (app phim mon He goi y, TACH RIENG app FinGraph): danh muc + tuong tac hop nhat MovieLens/app, chia thoi gian
    "gold.movies": "transforms.gold.movies",
    "pretrain.movies": "transforms.pretrain.movies",
    # Tang ontology (fingraph-docs/etl/ONTOLOGY-BUILD.md): job onto-spark, --LAYER onto
    "onto.load_schema": "transforms.onto.load_schema",
    "onto.build_graph": "transforms.onto.build_graph",
    "onto.export_neptune": "transforms.onto.export_neptune",
    "onto.derive": "transforms.onto.derive",
    # Bao tri Iceberg (gom file nho, delete file, het han snapshot, file mo coi): chay trong job cua DUNG tang
    "gold.iceberg_maintenance": "transforms.ops.iceberg_maintenance",
    "pretrain.iceberg_maintenance": "transforms.ops.iceberg_maintenance",
    "onto.iceberg_maintenance": "transforms.ops.iceberg_maintenance",
    # So lieu van hanh cho trang "Van hanh he thong" cua portal: job, tai nguyen Spark, chi phi, do moi bang
    "ops.collect": "transforms.ops.collect",
}


def parse_args(argv: Optional[List[str]] = None) -> Dict[str, str]:
    """`--KHOA value` viết hoa -> dict. Bỏ qua cờ của Glue (--job-bookmark-option...)."""
    argv = sys.argv[1:] if argv is None else argv
    out: Dict[str, str] = {}
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok.startswith("--") and tok[2:].replace("_", "").isupper() and i + 1 < len(argv):
            out[tok[2:]] = argv[i + 1]
            i += 2
            continue
        i += 1
    return out


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    name = args.get("TRANSFORM")
    if name not in REGISTRY:
        raise SystemExit(f"--TRANSFORM {name!r} khong co. Co: {sorted(REGISTRY)}")
    layer = args.get("LAYER")
    if layer and not name.startswith(layer + "."):
        raise SystemExit(f"Job tang {layer!r} khong chay {name!r}")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(name).getOrCreate()
    t0 = time.monotonic()
    print(f"[{name}] ETL_RELEASE={os.environ.get('ETL_RELEASE', '?')} args={args}")
    result = importlib.import_module(REGISTRY[name]).run(spark, args)
    print(f"[{name}] XONG sau {time.monotonic() - t0:.1f}s: {result}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
