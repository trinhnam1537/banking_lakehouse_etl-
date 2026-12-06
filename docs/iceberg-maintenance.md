# Bảo trì Iceberg (2026-12-06)

Sinh bởi `python scripts/iceberg_maintenance.py`. Mỗi bảng: rewrite_data_files → rewrite_position_delete_files → expire_snapshots (giữ 7 ngày, tối thiểu 5 bản) → remove_orphan_files (cũ hơn 3 ngày); số dòng phải khớp trước / sau. Code: `transforms/ops/iceberg_maintenance.py`.

| Tầng | Trạng thái | Bảng | Số dòng trước → sau | File dữ liệu | Delete file | Snapshot | MB | Bước lỗi | Thời gian |
|---|---|---:|---|---|---|---|---|---:|---:|
| silver | SUCCEEDED | 34/34 | 84,177,483 → 84,177,483 (khớp) | 671 → 671 | 0 → 0 | 163 → 166 | 7,742.0 → 7,742.0 | 0 | 241 s |
| gold | SUCCEEDED | 15/15 | 595,609 → 595,609 (khớp) | 28 → 28 | 0 → 0 | 110 → 110 | 24.5 → 24.5 | 0 | 142 s |
| pretrain | SUCCEEDED | 6/6 | 2,586,636 → 2,586,636 (khớp) | 12 → 12 | 0 → 0 | 6 → 6 | 101.8 → 101.8 | 0 | 94 s |
| onto | SUCCEEDED | 10/10 | 11,867,842 → 11,867,842 (khớp) | 474 → 469 | 0 → 0 | 33 → 34 | 588.4 → 588.3 | 0 | 168 s |

## Truy vấn Athena trước / sau (workgroup data engineer, một lần chạy mỗi câu)

| Câu | Thời gian engine trước → sau (ms) | Dữ liệu quét trước → sau (MB) |
|---|---|---|
| `card_authorization` | 1059 → 1097 | 2.24 → 2.24 |
| `triple` | 387 → 320 | 0.0 → 0.0 |
| `reco_topk` | 750 → 778 | 0.01 → 0.01 |

Một lần chạy mỗi câu nên thời gian dao động theo tải Athena; lượng quét là chỉ số ổn định hơn. Nếu bảo trì đã chạy gần đây, chênh lệch nhỏ là kỳ vọng.

## Bảng thay đổi nhiều nhất (số file dữ liệu)

| Bảng | Số dòng | File trước → sau | Cỡ file TB MB | Snapshot |
|---|---:|---|---|---|
| `track_a_onto.closure` | 5,209 | 6 → 1 | 0.023 → 0.108 | 5 → 6 |
| `silver_corebank.account` | 51,650 | 1 → 1 | 2.8 → 2.8 | 14 → 14 |
| `silver_corebank.card` | 3,374 | 1 → 1 | 0.36 → 0.36 | 14 → 14 |
| `silver_corebank.client` | 7,754 | 1 → 1 | 0.904 → 0.904 | 14 → 14 |
| `silver_corebank.disp` | 6,731 | 1 → 1 | 0.548 → 0.548 | 14 → 14 |
| `silver_corebank.district` | 77 | 1 → 1 | 0.016 → 0.016 | 5 → 5 |
| `silver_corebank.loan` | 2,531 | 1 → 1 | 0.202 → 0.202 | 14 → 14 |
| `silver_corebank.reco_event` | 6 | 1 → 1 | 0.007 → 0.007 | 2 → 2 |
| `silver_corebank.standing_order` | 6,471 | 1 → 1 | 0.563 → 0.563 | 13 → 13 |
| `silver_corebank.trans` | 1,612,206 | 89 → 89 | 1.75 → 1.75 | 19 → 19 |
| `silver_cards.card_authorization` | 733,744 | 322 → 322 | 0.324 → 0.324 | 11 → 11 |
| `silver_cards.chargeback` | 150,340 | 4 → 4 | 3.212 → 3.212 | 2 → 2 |
| `silver_berka.account` | 4,500 | 1 → 1 | 0.329 → 0.329 | 1 → 1 |
| `silver_berka.card` | 892 | 1 → 1 | 0.069 → 0.069 | 1 → 1 |
| `silver_berka.client` | 5,369 | 2 → 2 | 0.198 → 0.198 | 1 → 1 |

## Đánh đổi có chủ ý: `silver_cards.card_authorization`

Bảng chia partition **theo ngày** và mỗi ngày rất ít dữ liệu, nên sau compaction file vẫn chỉ khoảng 0,3 MB: `rewrite_data_files` không gộp file qua ranh giới partition. Đổi sang `months(txn_date)` là partition evolution trên bảng đang có kafka-sink ghi mỗi 5 phút. Rủi ro (lần ghi đồng thời, câu truy vấn theo ngày đang dùng) không đáng trước hạn báo cáo, nên giữ nguyên và ghi là giới hạn đã biết. Với khối lượng thật (hàng triệu giao dịch / ngày), partition ngày lại là lựa chọn đúng.

## Lịch sử chạy

| Lần | Tầng | File dữ liệu | Delete file | Snapshot | Ghi chú |
|---|---|---|---|---|---|
| **12-07 lần 1 (lần đầu)** | silver (34 bảng) | 882 → 671 | 44 → 0 | 205 → 163 | Tác dụng chính: gom file nhỏ của các bảng SCD2 corebank (15 → 1 file mỗi bảng), xoá delete file merge-on-read |
| | gold (15) | 59 → 28 | 31 → 0 | 111 → 110 | `reco_*` publish bằng DELETE + INSERT: 11–12 file → 1 |
| | onto (10) | 474 → 469 | 0 → 0 | 55 → 27 | Hết hạn snapshot cũ của mỗi lần dựng đồ thị |
| | pretrain (6) | job SUCCEEDED | | | Dòng tổng kết mất trong log (lỗi đọc log, đã sửa) |
| **12-07 lần 2** | cả 4 tầng | bảng trên | 0 | | Đã gom ở lần 1 nên gần như không đổi; **số dòng khớp tuyệt đối** (khoảng 99 triệu dòng), Athena trước / sau không đổi |

Lịch tự động: Chủ nhật 19:00 UTC (Glue trigger `fingraph-dev-*-iceberg-maintenance`, ACTIVATED 12-07).
