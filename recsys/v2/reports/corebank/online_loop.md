# Đánh giá online trên vòng phản hồi khép kín (2026-12-06)

Lần chấm 2023-02-01, mô hình `v2-20261205-1600`: 4,056 lời chào, 445 gợi ý thuộc nhóm holdout (không chào). 702 lượt mua trong cửa sổ. Lượt mua do simulator core banking sinh, đi qua sourcing -> silver -> gold như dữ liệu thật (sinh bởi `python -m recsys.v2.online_loop`).

## 1. A/B chính sách (đơn vị: khách)

| Nhóm | Khách được chào | Khách mua sản phẩm được chào | Tỉ lệ |
|---|---:|---:|---:|
| control (độ phổ biến) | 1,198 | 162 | 13.52% |
| treatment (v2) | 1,200 | 180 | 15.00% |

Chênh lệch +0.0148, CI 95% [-0.0132; +0.0428], p = 0.3009.

## 2. Tác động gia tăng của việc chào (được chào / holdout, cùng hạng gợi ý)

| Hạng | Cặp được chào | Tỉ lệ mua | Cặp holdout | Tỉ lệ mua | Hệ số (CI 95%, bootstrap theo khách) | Hệ số thật của simulator |
|---:|---:|---:|---:|---:|---|---:|
| 1 | 2,398 | 10.26% | 269 | 5.58% | 1.84 [1.20; 3.62] | 2.50 |
| 2 | 1,277 | 7.28% | 140 | 2.86% | 2.55 [1.21; 10.57] | 1.90 |
| 3 | 381 | 8.66% | 36 | 0.00% | - - | 1.60 |

Hệ số thật chỉ BIẾT được vì đây là thế giới giả lập: phép đo đúng khi hệ số ước lượng gần hệ số thật.

## 3. Dự đoán trên holdout (không can thiệp)

269 khách holdout, 30 khách có mua trong cửa sổ; gợi ý hạng 1 trúng sản phẩm khách tự mua ở 50.00% số khách có mua.
