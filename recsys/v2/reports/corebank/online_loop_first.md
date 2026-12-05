# Đánh giá online trên vòng phản hồi khép kín (2026-12-06)

Lần chấm 2023-02-01 .. 2023-09-01 (7 lần chào), mô hình `v2-20261205-1600`: 6,315 lời chào, 724 gợi ý thuộc nhóm holdout (không chào). 3,178 lượt mua trong cửa sổ. Lượt mua do simulator core banking sinh, đi qua sourcing -> silver -> gold như dữ liệu thật (sinh bởi `python -m recsys.v2.online_loop`).

## 1. A/B chính sách (đơn vị: khách)

| Nhóm | Khách được chào | Khách mua sản phẩm được chào | Tỉ lệ |
|---|---:|---:|---:|
| control (độ phổ biến) | 2,110 | 200 | 9.48% |
| treatment (v2) | 2,127 | 215 | 10.11% |

Chênh lệch +0.0063, CI 95% [-0.0116; +0.0242], p = 0.4907.
Gộp nhiều tháng: đơn vị là khách × tháng; CI bootstrap theo KHÁCH THẬT (4,237 khách): [-0.0112; +0.0243]. Kiểm định z ở trên coi các tháng độc lập nên lạc quan hơn.

## 2. Tác động gia tăng của việc chào (được chào / holdout, cùng hạng gợi ý)

| Hạng | Cặp được chào | Tỉ lệ mua | Cặp holdout (khách, lượt mua) | Tỉ lệ mua | Hệ số (CI 95%, bootstrap theo khách thật) | Hệ số thật của simulator |
|---:|---:|---:|---:|---:|---|---:|
| 1 | 4,237 | 7.39% | 492 (492, 18) | 3.66% | 2.02 [1.38; 3.71] | 2.50 |
| 2 | 1,666 | 6.00% | 191 (191, 4) | 2.09% | 2.87 [1.33; 11.81] | 1.90 |
| 3 | 412 | 8.01% | 41 (41, 0) | 0.00% | - - | 1.60 |

Hệ số thật chỉ BIẾT được vì đây là thế giới giả lập: phép đo đúng khi hệ số ước lượng gần hệ số thật. Hạng có rất ít lượt mua ở holdout (dưới khoảng 10) thì tỉ số không ổn định, CI bootstrap không đáng tin.

## 3. Dự đoán trên holdout (không can thiệp)

492 khách holdout, 40 khách có mua trong cửa sổ; gợi ý hạng 1 trúng sản phẩm khách tự mua ở 45.00% số khách có mua.
