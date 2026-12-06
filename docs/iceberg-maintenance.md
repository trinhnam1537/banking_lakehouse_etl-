# Bảo trì Iceberg (2026-12-06)

Sinh bởi `python scripts/iceberg_maintenance.py`. Mỗi bảng: rewrite_data_files → rewrite_position_delete_files → expire_snapshots (giữ 7 ngày, tối thiểu 5 bản) → remove_orphan_files (cũ hơn 3 ngày). Code: `transforms/ops/iceberg_maintenance.py`.

| Tầng | Trạng thái | Bảng | File dữ liệu trước → sau | Delete file | Snapshot | Dung lượng MB | Bước lỗi | Thời gian |
|---|---|---:|---|---|---|---|---:|---:|
| silver | SUCCEEDED | 34 | 882 → 671 | 44 → 0 | 205 → 163 | 7,756.4 → 7,742.0 | 0 | 407 s |
| gold | SUCCEEDED | 15 | 59 → 28 | 31 → 0 | 111 → 110 | 39.1 → 24.5 | 0 | 180 s |
| pretrain | SUCCEEDED | - | - | - | - | - | - | 126 s |
| onto | SUCCEEDED | 10 | 474 → 469 | 0 → 0 | 55 → 27 | 588.1 → 588.0 | 0 | 176 s |

## Bảng thay đổi nhiều nhất (số file dữ liệu)

| Bảng | File trước → sau | Cỡ file TB MB | Snapshot |
|---|---|---|---|
| `silver_cards.card_authorization` | 461 → 322 | 0.244 → 0.324 | 18 → 11 |
| `silver_corebank.account` | 15 → 1 | 0.461 → 2.8 | 19 → 14 |
| `silver_corebank.client` | 15 → 1 | 0.076 → 0.904 | 19 → 14 |
| `silver_corebank.disp` | 15 → 1 | 0.042 → 0.548 | 19 → 14 |
| `silver_corebank.card` | 14 → 1 | 0.033 → 0.36 | 19 → 14 |
| `silver_aml.transfer` | 52 → 39 | 63.743 → 84.965 | 2 → 8 |
| `track_a_gold.reco_topk` | 12 → 1 | 0.357 → 0.411 | 23 → 24 |
| `track_a_gold.reco_reason` | 11 → 1 | 1.044 → 1.129 | 21 → 22 |
| `track_a_gold.reco_score` | 11 → 1 | 0.041 → 0.052 | 21 → 22 |
| `silver_corebank.loan` | 10 → 1 | 0.038 → 0.202 | 19 → 14 |
| `silver_corebank.trans` | 95 → 89 | 1.64 → 1.75 | 30 → 19 |
| `track_a_onto.closure` | 6 → 1 | 0.023 → 0.108 | 8 → 4 |
| `silver_aml.account` | 4 → 2 | 43.681 → 86.98 | 2 → 3 |
| `silver_corebank.district` | 1 → 1 | 0.016 → 0.016 | 6 → 5 |
| `silver_corebank.reco_event` | 1 → 1 | 0.007 → 0.007 | 2 → 2 |
