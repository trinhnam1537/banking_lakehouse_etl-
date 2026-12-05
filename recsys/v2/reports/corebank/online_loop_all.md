# Đánh giá online trên vòng phản hồi khép kín (2026-12-06)

Lần chấm 2023-02-01 .. 2023-09-01 (7 lần chào), mô hình `v2-20261205-1600`: 34,866 lời chào, 4,555 gợi ý thuộc nhóm holdout (không chào). 3,178 lượt mua trong cửa sổ. Lượt mua do simulator core banking sinh, đi qua sourcing -> silver -> gold như dữ liệu thật (sinh bởi `python -m recsys.v2.online_loop`).

## 1. A/B chính sách (đơn vị: khách)

| Nhóm | Khách được chào | Khách mua sản phẩm được chào | Tỉ lệ |
|---|---:|---:|---:|
| control (độ phổ biến) | 9,690 | 637 | 6.57% |
| treatment (v2) | 9,842 | 710 | 7.21% |

Chênh lệch +0.0064, CI 95% [-0.0007; +0.0135], p = 0.07749.
Gộp nhiều tháng: đơn vị là khách × tháng; CI bootstrap theo KHÁCH THẬT (4,237 khách): [-0.0009; +0.0141]. Kiểm định z ở trên coi các tháng độc lập nên lạc quan hơn.

## 2. Tác động gia tăng của việc chào (được chào / holdout, cùng hạng gợi ý)

| Hạng | Cặp được chào | Tỉ lệ mua | Cặp holdout (khách, lượt mua) | Tỉ lệ mua | Hệ số (CI 95%, bootstrap theo khách thật) | Hệ số thật của simulator |
|---:|---:|---:|---:|---:|---|---:|
| 1 | 19,532 | 4.68% | 2,391 (492, 57) | 2.38% | 1.97 [1.53; 2.64] | 2.50 |
| 2 | 11,012 | 3.34% | 1,480 (366, 34) | 2.30% | 1.45 [1.08; 2.12] | 1.90 |
| 3 | 4,322 | 2.78% | 684 (196, 2) | 0.29% | 9.50 [3.28; 22.07] | 1.60 |

Hệ số thật chỉ BIẾT được vì đây là thế giới giả lập: phép đo đúng khi hệ số ước lượng gần hệ số thật. Hạng có rất ít lượt mua ở holdout (dưới khoảng 10) thì tỉ số không ổn định, CI bootstrap không đáng tin.

## 3. Dự đoán trên holdout (không can thiệp)

2,391 khách holdout, 144 khách có mua trong cửa sổ; gợi ý hạng 1 trúng sản phẩm khách tự mua ở 39.58% số khách có mua.
