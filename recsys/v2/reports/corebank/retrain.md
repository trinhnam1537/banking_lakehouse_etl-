# Huấn luyện lại có kiểm soát: champion và ứng viên (corebank, 2026-12-11)

Ứng viên học thêm các tháng live tới mốc nhãn 2023-09-01 (train < 2022-07-01 <= valid < 2023-01-01 <= test). Tập test live: 25,471 dòng, tháng 2023-01-01, 2023-02-01, 2023-03-01, 2023-04-01, 2023-05-01, 2023-06-01; số lượt mua theo sản phẩm {'loan': 1223, 'card_classic': 540, 'card_junior': 551, 'card_gold': 338}.

Đã bỏ các cặp được chào trong cửa sổ nhãn (thiên lệch phản hồi): {'loan': 7081, 'card_classic': 18195, 'card_junior': 5761, 'card_gold': 12862, 'rows_dropped': 2491}; và các tháng có nhãn lấn sang tập sau: {'train': 9000, 'valid': 8836}. Sinh bởi `python -m recsys.v2.retrain`.

| Mô hình | Hit@1 | MAP@3 | NDCG@3 | Số dòng có mua |
|---|---:|---:|---:|---:|
| Champion `v2-20261205-1600` | 0.6634 | 0.8096 | 0.8545 | 2,540 |
| Ứng viên `v2-20261211-1257` | 0.6689 | 0.8139 | 0.8583 | 2,540 |
| Độ phổ biến | 0.6287 | 0.7898 | 0.8390 | 2,540 |

| Điều kiện thay champion | Đo được | Đạt |
|---|---|---|
| MAP@3 tốt hơn champion (cận dưới CI 95% > 0) | +0.0045 [-0.0030; +0.0123] | **Không** |
| Sai số hiệu chỉnh không tăng quá 0.005 | 0.0442 → 0.0428 | Có |
| Không nhóm khách nào giảm MAP@3 quá 0.02 | xấu nhất vung: north Bohemia: -0.0179 | Có |

**Kết luận: giữ champion.** CI tính bằng bootstrap theo khách.
