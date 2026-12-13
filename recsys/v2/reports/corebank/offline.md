# Đánh giá offline hệ gợi ý v2: corebank (2026-12-05)

Mô hình `v2-20261205-1600`; tập test 40,310 dòng (khách × tháng), tháng 2022-01-01, 2022-02-01, 2022-03-01, 2022-04-01, 2022-05-01, 2022-06-01, 2022-07-01, 2022-08-01, 2022-09-01.
Sinh bởi `python -m recsys.v2.run evaluate`. Giải thích từng nhóm chỉ số: fingraph-docs/etl/RECSYS-V2.md mục 4.

## 1. Độ chính xác xếp hạng (từng khách, dòng có ít nhất 1 sản phẩm được mua)

| model | rows | hit@1 | mrr | map@3 | ndcg@3 | recall@3 |
|---|---|---|---|---|---|---|
| v2 (xep theo calibrated, so sanh) | 1369 | 0.8203 | 0.9051 | 0.9046 | 0.9288 | 0.9978 |
| v2 (xep theo raw, champion) | 1369 | 0.8042 | 0.8962 | 0.8943 | 0.9199 | 0.9927 |
| popularity | 1369 | 0.3514 | 0.6376 | 0.6180 | 0.6972 | 0.9233 |
| cooccurrence | 1369 | 0.3514 | 0.6376 | 0.6180 | 0.6972 | 0.9233 |
| random (trong san pham du dieu kien, TB 50 lan) | 1369 | 0.2658 | 0.5370 | 0.4824 | 0.5608 | 0.7872 |

**Bootstrap ghép cặp 1000 lần, chênh lệch so với `popularity` (CI 95%):**

| Mô hình | Δ Hit@1 | Δ MAP@3 [CI 95%] | Δ NDCG@3 |
|---|---:|---|---:|
| v2 (xep theo raw, champion) | +0.4533 | +0.2765 [+0.2600; +0.2932] | +0.2227 |
| v2 (xep theo calibrated, so sanh) | +0.4698 | +0.2869 [+0.2711; +0.3039] | +0.2318 |
| cooccurrence | +0.0000 | +0.0000 [+0.0000; +0.0000] | +0.0000 |

**Độ khó của bài toán** (đọc mọi con số ở trên so với mức này, không so với 0):

- Số sản phẩm đủ điều kiện mỗi dòng được chấm: trung bình 3.85 (3 sản phẩm: 207 dòng, 4 sản phẩm: 1,162 dòng).
- 0.0% số dòng chỉ có 1 sản phẩm đủ điều kiện: mọi mô hình đều đúng ở dòng này.
- Trung bình 1.01 sản phẩm được mua mỗi dòng; Hit@1 kỳ vọng của đoán ngẫu nhiên = 0.2661.

Mọi dòng được chấm đều có ít nhất 2 sản phẩm đủ điều kiện: bảng trên đã là bài toán xếp hạng thật sự.


## 2. Nhắm khách theo sản phẩm (v2)

| product | pos | rate | roc_auc | pr_auc | lift@1% | recall@5% |
|---|---|---|---|---|---|---|
| loan | 338 | 0.0097 | 0.9429 | 0.1739 | 26.6 | 0.6598 |
| card_classic | 770 | 0.0212 | 0.8702 | 0.0891 | 5.8366 | 0.2584 |
| card_junior | 151 | 0.0038 | 0.9773 | 0.1257 | 39.7 | 0.8940 |
| card_gold | 129 | 0.0032 | 0.9327 | 0.0391 | 16.3 | 0.5891 |

## 3. Hiệu chỉnh xác suất (trước / sau isotonic)

| Sản phẩm | Tỉ lệ thật | p TB trước | p TB sau | Brier trước | Brier sau | Brier tham chiếu | ECE trước | ECE sau |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| loan | 0.9691% | 0.8056% | 1.0792% | 0.00862 | 0.00857 | 0.00960 | 0.00331 | 0.00143 |
| card_classic | 2.1181% | 0.8094% | 1.4451% | 0.02030 | 0.01985 | 0.02073 | 0.01375 | 0.00673 |
| card_junior | 0.3835% | 0.2148% | 0.2023% | 0.00363 | 0.00354 | 0.00382 | 0.00299 | 0.00181 |
| card_gold | 0.3237% | 0.1701% | 0.2268% | 0.00317 | 0.00320 | 0.00323 | 0.00239 | 0.00097 |

Brier tham chiếu = dự đoán hằng số bằng tỉ lệ nền. ECE tính theo 10 bin phân vị.

## 4. Ngoài độ chính xác (gợi ý top-1)

| Mô hình | Độ phủ | Gini hiển thị | Độ mới | Cá nhân hoá | Tỉ trọng hiển thị theo sản phẩm |
|---|---:|---:|---:|---:|---|
| v2 (xep theo raw, champion) | 1.00 | 0.444 | - | 0.580 | 54%, 35%, 6%, 5% |
| v2 (xep theo calibrated, so sanh) | 1.00 | 0.422 | - | 0.602 | 54%, 31%, 4%, 12% |
| popularity | 0.75 | 0.674 | - | 0.239 | 87%, 12%, 2%, 0% |
| cooccurrence | 0.75 | 0.674 | - | 0.239 | 87%, 12%, 2%, 0% |

## 5. Phân khúc (v2)

**tham nien** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.896):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| 13-24 | 524 | 0.8149 | 0.8985 | 0.9229 |
| 7-12 | 326 | 0.7546 | 0.8650 | 0.8961 |
| <=6 thang | 82 | 0.6707 | 0.8272 | 0.8721 |
| >24 | 437 | 0.8535 | 0.9237 | 0.9430 |

**gioi tinh** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.987):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| nam | 690 | 0.7986 | 0.8884 | 0.9147 |
| nu | 679 | 0.8100 | 0.9003 | 0.9252 |

**vung** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.862):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| Prague | 222 | 0.7883 | 0.8889 | 0.9177 |
| central Bohemia | 181 | 0.8232 | 0.9061 | 0.9304 |
| east Bohemia | 159 | 0.8113 | 0.8973 | 0.9208 |
| north Bohemia | 152 | 0.6645 | 0.8136 | 0.8584 |
| north Moravia | 191 | 0.7696 | 0.8656 | 0.8924 |
| south Bohemia | 130 | 0.8692 | 0.9308 | 0.9487 |
| south Moravia | 200 | 0.8400 | 0.9192 | 0.9403 |
| west Bohemia | 134 | 0.8881 | 0.9440 | 0.9587 |

**so du** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.965):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| cao | 1078 | 0.7904 | 0.8879 | 0.9156 |
| thap | 59 | 0.8644 | 0.9096 | 0.9241 |
| vua | 232 | 0.8534 | 0.9203 | 0.9388 |

## 6. Ổn định theo thời gian

| month | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| 2022-01-01 | 124 | 0.8145 | 0.8965 | 0.9193 |
| 2022-02-01 | 131 | 0.7710 | 0.8740 | 0.9028 |
| 2022-03-01 | 136 | 0.7647 | 0.8750 | 0.9056 |
| 2022-04-01 | 154 | 0.8247 | 0.9026 | 0.9245 |
| 2022-05-01 | 155 | 0.8387 | 0.9097 | 0.9298 |
| 2022-06-01 | 169 | 0.7811 | 0.8817 | 0.9108 |
| 2022-07-01 | 161 | 0.8012 | 0.8934 | 0.9210 |
| 2022-08-01 | 173 | 0.8208 | 0.9056 | 0.9301 |
| 2022-09-01 | 166 | 0.8133 | 0.9046 | 0.9295 |

PSI phân bố điểm train -> test: loan 0.075, card_classic 0.015, card_junior 0.004, card_gold 0.001 (< 0,1 ổn định; 0,1-0,25 theo dõi; > 0,25 trôi).

## 7. Giá trị kinh doanh (chiến dịch một sản phẩm; giá trị và chi phí liên hệ là GIẢ ĐỊNH, CZK)

**Khoản vay** (giá trị 6,000, chi phí liên hệ 60):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 349 | 90.0 | 3.3821 | 26.6 | 24.8 | -0.0309 | 78.4 |
| 5% | 1744 | 223.0 | 16.9 | 13.2 | 11.8 | -0.0309 | 234.8 |
| 10% | 3488 | 273.0 | 33.8 | 8.0765 | 6.8268 | -0.0309 | 312.6 |

**Thẻ classic** (giá trị 1,500, chi phí liên hệ 60):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 364 | 45.0 | 7.7100 | 5.8366 | 2.0907 | -0.4705 | 44.0 |
| 5% | 1818 | 199.0 | 38.5 | 5.1678 | 1.7365 | -0.4705 | 160.9 |
| 10% | 3635 | 356.0 | 77.0 | 4.6238 | 1.4484 | -0.4705 | 285.3 |

**Thẻ junior** (giá trị 800, chi phí liên hệ 60):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 394 | 60.0 | 1.5110 | 39.7 | 1.0305 | -0.9489 | 32.4 |
| 5% | 1969 | 135.0 | 7.5510 | 17.9 | -0.0858 | -0.9489 | 68.2 |
| 10% | 3938 | 143.0 | 15.1 | 9.4690 | -0.5158 | -0.9489 | 75.4 |

**Thẻ vàng** (giá trị 4,000, chi phí liên hệ 60):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 399 | 21.0 | 1.2915 | 16.3 | 2.5088 | -0.7842 | 19.6 |
| 5% | 1993 | 76.0 | 6.4508 | 11.8 | 1.5422 | -0.7842 | 64.0 |
| 10% | 3986 | 104.0 | 12.9 | 8.0610 | 0.7394 | -0.7842 | 78.9 |

## 8. Đánh giá ngoại tuyến chính sách (off-policy)

Log mô phỏng: chính sách cũ = sản phẩm phổ biến nhất, thăm dò ε = 0.3; 40,310 khách; giá trị chính sách cũ 0.0166. Giá trị THẬT của chính sách mới (top-1 v2) = 0.0273.

| Bộ ước lượng | Ước lượng | Độ chệch |
|---|---:|---:|
| IPS | 0.0286 | +0.0013 |
| SNIPS | 0.0283 | +0.0010 |
| DM | 0.0206 | -0.0067 |
| DR | 0.0285 | +0.0012 |

## 9. Đặc trưng quan trọng (gain)

`product` 0.209, `outflow_3m` 0.089, `tenure_months` 0.082, `inflow_3m` 0.076, `age` 0.071, `avg_balance_3m` 0.069, `cash_wd_cnt_3m` 0.051, `avg_balance` 0.041, `end_balance` 0.036, `inflow` 0.031, `min_balance_3m` 0.029, `cash_wd_cnt` 0.025, `moy` 0.022, `txn_cnt_3m` 0.021, `district_unemployment_96` 0.020
