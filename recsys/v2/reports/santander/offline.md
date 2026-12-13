# Đánh giá offline hệ gợi ý v2: santander (2026-12-10)

Mô hình `v2-20261210-2201`; tập test 184,885 dòng (khách × tháng), tháng 2016-04-01.
Sinh bởi `python -m recsys.v2.run evaluate`. Giải thích từng nhóm chỉ số: fingraph-docs/etl/RECSYS-V2.md mục 4.

## 1. Độ chính xác xếp hạng (từng khách, dòng có ít nhất 1 sản phẩm được mua)

| model | rows | hit@1 | mrr | map@3 | ndcg@3 | recall@3 |
|---|---|---|---|---|---|---|
| kaggle_multiclass | 5644 | 0.8212 | 0.8861 | 0.8641 | 0.8825 | 0.9193 |
| v2 (xep theo calibrated, champion) | 5644 | 0.8134 | 0.8815 | 0.8577 | 0.8778 | 0.9182 |
| v2 (xep theo raw, so sanh) | 5644 | 0.8108 | 0.8784 | 0.8547 | 0.8737 | 0.9114 |
| repeat | 5644 | 0.7082 | 0.8003 | 0.7625 | 0.7867 | 0.8351 |
| popularity | 5644 | 0.4495 | 0.6452 | 0.5947 | 0.6446 | 0.7581 |
| random (trong san pham du dieu kien, TB 50 lan) | 5644 | 0.0654 | 0.2085 | 0.0949 | 0.1159 | 0.1536 |

**Bootstrap ghép cặp 1000 lần, chênh lệch so với `kaggle_multiclass` (CI 95%):**

| Mô hình | Δ Hit@1 | Δ MAP@3 [CI 95%] | Δ NDCG@3 |
|---|---:|---|---:|
| v2 (xep theo calibrated, champion) | -0.0077 | -0.0064 [-0.0104; -0.0026] | -0.0047 |
| v2 (xep theo raw, so sanh) | -0.0104 | -0.0095 [-0.0126; -0.0062] | -0.0088 |
| popularity | -0.3718 | -0.2695 [-0.2799; -0.2601] | -0.2380 |
| repeat | -0.1129 | -0.1016 [-0.1091; -0.0943] | -0.0957 |

### 1a. MAP@7 (thước đo của bài Kaggle)

| model | rows | map@7 | recall@7 | map@7_all |
|---|---|---|---|---|
| kaggle_multiclass | 5644 | 0.8841 | 0.9839 | 0.0270 |
| v2 (xep theo calibrated, champion) | 5644 | 0.8782 | 0.9842 | 0.0268 |
| v2 (xep theo raw, so sanh) | 5644 | 0.8759 | 0.9806 | 0.0267 |
| repeat | 5644 | 0.7935 | 0.9604 | 0.0242 |
| popularity | 5644 | 0.6474 | 0.9552 | 0.0198 |

`map@7`: chỉ dòng có mua. `map@7_all`: chia cho MỌI khách (khách không mua tính 0), cùng cách tính với bảng xếp hạng Kaggle, nhưng tháng chấm khác (Kaggle chấm 2016-06, nhãn không công bố) nên không so trực tiếp được.


**Độ khó của bài toán** (đọc mọi con số ở trên so với mức này, không so với 0):

- Số sản phẩm đủ điều kiện mỗi dòng được chấm: trung bình 19.57 (11 sản phẩm: 2 dòng, 12 sản phẩm: 3 dòng, 13 sản phẩm: 11 dòng, 14 sản phẩm: 50 dòng, 15 sản phẩm: 131 dòng, 16 sản phẩm: 232 dòng, 17 sản phẩm: 371 dòng, 18 sản phẩm: 543 dòng, 19 sản phẩm: 931 dòng, 20 sản phẩm: 1,139 dòng, 21 sản phẩm: 1,769 dòng, 22 sản phẩm: 462 dòng).
- 0.0% số dòng chỉ có 1 sản phẩm đủ điều kiện: mọi mô hình đều đúng ở dòng này.
- Trung bình 1.28 sản phẩm được mua mỗi dòng; Hit@1 kỳ vọng của đoán ngẫu nhiên = 0.0659.

Mọi dòng được chấm đều có ít nhất 2 sản phẩm đủ điều kiện: bảng trên đã là bài toán xếp hạng thật sự.


## 2. Nhắm khách theo sản phẩm (v2)

| product | pos | rate | roc_auc | pr_auc | lift@1% | recall@5% |
|---|---|---|---|---|---|---|
| cco | 775 | 0.0106 | 0.9210 | 0.3190 | 39.0 | 0.7148 |
| cder | 1 | 0.0000 | 0.5000 | 0.0000 | 0.0000 | 0.0000 |
| cno | 440 | 0.0026 | 0.9427 | 0.3921 | 57.7 | 0.7250 |
| ctju | 7 | 0.0000 | 0.7857 | 0.1143 | 57.1 | 0.5714 |
| ctma | 108 | 0.0006 | 0.9825 | 0.0922 | 81.5 | 0.9352 |
| ctop | 55 | 0.0003 | 0.9170 | 0.0930 | 52.7 | 0.6909 |
| ctpp | 24 | 0.0001 | 0.8782 | 0.0321 | 45.8 | 0.5000 |
| deco | 0 | 0.0000 |  |  | nan | nan |
| deme | 0 | 0.0000 |  |  | nan | nan |
| dela | 9 | 0.0001 | 0.9635 | 0.0044 | 66.7 | 0.7778 |
| ecue | 516 | 0.0030 | 0.9447 | 0.2836 | 53.5 | 0.6705 |
| fond | 13 | 0.0001 | 0.8523 | 0.0010 | 15.4 | 0.6154 |
| hip | 1 | 0.0000 | 0.4984 | 0.0000 | 0.0000 | 0.0000 |
| plan | 8 | 0.0000 | 0.7418 | 0.0004 | 12.5 | 0.1250 |
| pres | 2 | 0.0000 | 0.5000 | 0.0000 | 0.0000 | 0.0000 |
| reca | 61 | 0.0003 | 0.8623 | 0.0024 | 11.5 | 0.3770 |
| tjcr | 841 | 0.0047 | 0.9695 | 0.2727 | 57.9 | 0.8133 |
| valo | 45 | 0.0002 | 0.8415 | 0.0334 | 31.1 | 0.4000 |
| viv | 3 | 0.0000 | 0.9372 | 0.0001 | 0.0000 | 0.0000 |
| nomina | 1106 | 0.0063 | 0.9607 | 0.4314 | 60.1 | 0.7875 |
| nom_pens | 1111 | 0.0064 | 0.9522 | 0.4398 | 59.0 | 0.7804 |
| recibo | 2083 | 0.0128 | 0.9561 | 0.4155 | 42.2 | 0.7470 |

## 3. Hiệu chỉnh xác suất (trước / sau isotonic)

| Sản phẩm | Tỉ lệ thật | p TB trước | p TB sau | Brier trước | Brier sau | Brier tham chiếu | ECE trước | ECE sau |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cco | 1.0626% | 1.4323% | 1.1361% | 0.00833 | 0.00825 | 0.01051 | 0.00378 | 0.00087 |
| cder | 0.0005% | 0.0009% | 0.0000% | 0.00001 | 0.00001 | 0.00001 | 0.00001 | 0.00000 |
| cno | 0.2581% | 0.3081% | 0.2649% | 0.00182 | 0.00182 | 0.00257 | 0.00053 | 0.00028 |
| ctju | 0.0038% | 0.0064% | 0.0059% | 0.00004 | 0.00005 | 0.00004 | 0.00003 | 0.00002 |
| ctma | 0.0590% | 0.0586% | 0.0462% | 0.00056 | 0.00055 | 0.00059 | 0.00007 | 0.00013 |
| ctop | 0.0334% | 0.0358% | 0.0201% | 0.00032 | 0.00031 | 0.00033 | 0.00007 | 0.00013 |
| ctpp | 0.0135% | 0.0233% | 0.0113% | 0.00017 | 0.00013 | 0.00013 | 0.00010 | 0.00002 |
| deco | 0.0000% | 0.0085% | 0.0000% | 0.00000 | 0.00000 | 0.00000 | 0.00008 | 0.00000 |
| deme | 0.0000% | 0.0012% | 0.0000% | 0.00000 | 0.00000 | 0.00000 | 0.00001 | 0.00000 |
| dela | 0.0050% | 0.1025% | 0.0073% | 0.00007 | 0.00005 | 0.00005 | 0.00097 | 0.00002 |
| ecue | 0.3031% | 0.2514% | 0.2677% | 0.00239 | 0.00240 | 0.00302 | 0.00058 | 0.00042 |
| fond | 0.0071% | 0.0181% | 0.0076% | 0.00007 | 0.00007 | 0.00007 | 0.00011 | 0.00000 |
| hip | 0.0005% | 0.0006% | 0.0011% | 0.00001 | 0.00001 | 0.00001 | 0.00000 | 0.00001 |
| plan | 0.0044% | 0.0057% | 0.0032% | 0.00004 | 0.00004 | 0.00004 | 0.00001 | 0.00002 |
| pres | 0.0011% | 0.0011% | 0.0000% | 0.00001 | 0.00001 | 0.00001 | 0.00001 | 0.00000 |
| reca | 0.0347% | 0.0497% | 0.0965% | 0.00035 | 0.00035 | 0.00035 | 0.00017 | 0.00062 |
| tjcr | 0.4729% | 0.5567% | 0.4294% | 0.00386 | 0.00380 | 0.00471 | 0.00084 | 0.00051 |
| valo | 0.0249% | 0.0464% | 0.0171% | 0.00025 | 0.00024 | 0.00025 | 0.00022 | 0.00008 |
| viv | 0.0016% | 0.0007% | 0.0011% | 0.00002 | 0.00002 | 0.00002 | 0.00001 | 0.00001 |
| nomina | 0.6296% | 0.6790% | 0.5398% | 0.00424 | 0.00429 | 0.00626 | 0.00073 | 0.00090 |
| nom_pens | 0.6358% | 0.7126% | 0.5888% | 0.00432 | 0.00430 | 0.00632 | 0.00103 | 0.00047 |
| recibo | 1.2813% | 1.4597% | 1.2029% | 0.00913 | 0.00907 | 0.01265 | 0.00181 | 0.00078 |

Brier tham chiếu = dự đoán hằng số bằng tỉ lệ nền. ECE tính theo 10 bin phân vị.

## 4. Ngoài độ chính xác (gợi ý top-1)

| Mô hình | Độ phủ | Gini hiển thị | Độ mới | Cá nhân hoá | Tỉ trọng hiển thị theo sản phẩm |
|---|---:|---:|---:|---:|---|
| v2 (xep theo calibrated, champion) | 0.82 | 0.816 | - | 0.769 | 31%, 0%, 1%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 8%, 0%, 0%, 0%, 0%, 2%, 8%, 0%, 0%, 2%, 14%, 34% |
| v2 (xep theo raw, so sanh) | 0.91 | 0.863 | - | 0.642 | 33%, 0%, 1%, 0%, 0%, 0%, 0%, 0%, 0%, 4%, 2%, 0%, 0%, 0%, 0%, 0%, 5%, 0%, 0%, 1%, 4%, 49% |
| popularity | 0.41 | 0.905 | - | 0.546 | 39%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 6%, 54% |
| repeat | 0.95 | 0.891 | - | 0.576 | 37%, 0%, 1%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 1%, 0%, 0%, 0%, 7%, 53% |
| kaggle_multiclass | 1.00 | 0.846 | - | 0.672 | 32%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 0%, 5%, 2%, 0%, 0%, 0%, 0%, 0%, 5%, 0%, 0%, 3%, 5%, 46% |

## 5. Phân khúc (v2)

**phan khuc** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.915):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| 01 - TOP | 621 | 0.7762 | 0.8517 | 0.8765 |
| 02 - PARTICULARES | 3790 | 0.8179 | 0.8579 | 0.8767 |
| 03 - UNIVERSITARIO | 947 | 0.8321 | 0.8774 | 0.8975 |
| khong ro | 286 | 0.7727 | 0.8025 | 0.8302 |

**hoat dong** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.928):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| hoat dong | 5086 | 0.8181 | 0.8638 | 0.8830 |
| khong hoat dong | 558 | 0.7706 | 0.8018 | 0.8298 |

**tuoi** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.965):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| 25-35 | 1219 | 0.8154 | 0.8594 | 0.8780 |
| 36-50 | 2479 | 0.8249 | 0.8633 | 0.8822 |
| 51-65 | 1062 | 0.7966 | 0.8492 | 0.8709 |
| <=24 | 527 | 0.8159 | 0.8614 | 0.8850 |
| >65 | 357 | 0.7731 | 0.8329 | 0.8560 |

**gioi tinh** (tỉ số MAP@3 xấu nhất / tốt nhất = 0.995):

| segment | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| H | 2244 | 0.8124 | 0.8602 | 0.8807 |
| V | 3400 | 0.8141 | 0.8560 | 0.8759 |

## 6. Ổn định theo thời gian

| month | rows | hit@1 | map@3 | ndcg@3 |
|---|---|---|---|---|
| 2016-04-01 | 5644 | 0.8134 | 0.8577 | 0.8778 |

PSI phân bố điểm train -> test: cco 0.007, cder 0.000, cno 0.025, ctju 0.000, ctma 0.004, ctop 0.000, ctpp 0.005, deco 0.000, deme 0.000, dela 0.000, ecue 0.006, fond 0.000, hip 0.000, plan 0.000, pres 0.000, reca 0.006, tjcr 0.027, valo 0.008, viv 0.000, nomina 0.014, nom_pens 0.014, recibo 0.015 (< 0,1 ổn định; 0,1-0,25 theo dõi; > 0,25 trôi).

## 7. Giá trị kinh doanh (chiến dịch một sản phẩm; giá trị và chi phí liên hệ là GIẢ ĐỊNH, EUR (giả định))

**Tài khoản vãng lai** (giá trị 40, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 729 | 302.0 | 7.7462 | 39.0 | 15.6 | -0.5750 | 342.3 |
| 5% | 3647 | 554.0 | 38.8 | 14.3 | 5.0762 | -0.5750 | 604.8 |
| 10% | 7294 | 624.0 | 77.5 | 8.0512 | 2.4220 | -0.5750 | 669.0 |

**Phái sinh** (giá trị 150, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1848 | 0.0000 | 0.0100 | 0.0000 | -1.0000 | -0.9992 | 0.0000 |
| 5% | 9242 | 0.0000 | 0.0500 | 0.0000 | -1.0000 | -0.9992 | 0.0000 |
| 10% | 18483 | 0.0000 | 0.1000 | 0.0000 | -1.0000 | -0.9992 | 0.0000 |

**Tài khoản lương** (giá trị 60, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1705 | 254.0 | 4.4003 | 57.7 | 7.9384 | -0.8452 | 268.8 |
| 5% | 8524 | 319.0 | 22.0 | 14.5 | 1.2454 | -0.8452 | 342.6 |
| 10% | 17049 | 365.0 | 44.0 | 8.2954 | 0.2845 | -0.8452 | 390.2 |

**Tài khoản trẻ em** (giá trị 20, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1834 | 4.0000 | 0.0700 | 57.1 | -0.9564 | -0.9992 | 10.8 |
| 5% | 9170 | 4.0000 | 0.3500 | 11.4 | -0.9913 | -0.9992 | 10.8 |
| 10% | 18340 | 4.0000 | 0.7000 | 5.7144 | -0.9956 | -0.9992 | 10.8 |

**Tài khoản Más particular** (giá trị 40, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1832 | 88.0 | 1.0802 | 81.5 | 0.9214 | -0.9764 | 66.2 |
| 5% | 9158 | 101.0 | 5.3999 | 18.7 | -0.5589 | -0.9764 | 77.8 |
| 10% | 18316 | 104.0 | 10.8 | 9.6298 | -0.7729 | -0.9764 | 79.7 |

**Tài khoản particular** (giá trị 40, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1646 | 29.0 | 0.5501 | 52.7 | -0.2953 | -0.9866 | 24.0 |
| 5% | 8229 | 38.0 | 2.7499 | 13.8 | -0.8153 | -0.9866 | 28.1 |
| 10% | 16458 | 46.0 | 5.4999 | 8.3638 | -0.8882 | -0.9866 | 31.7 |

**Tài khoản particular Plus** (giá trị 50, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1781 | 11.0 | 0.2400 | 45.8 | -0.6912 | -0.9933 | 11.7 |
| 5% | 8907 | 12.0 | 1.2000 | 9.9997 | -0.9326 | -0.9933 | 16.3 |
| 10% | 17814 | 13.0 | 2.4001 | 5.4165 | -0.9635 | -0.9933 | 16.8 |

**Tiền gửi ngắn hạn** (giá trị 50, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1848 | 0.0000 | 0.0000 | None | -1.0000 | -1.0000 | 0.0000 |
| 5% | 9241 | 0.0000 | 0.0000 | None | -1.0000 | -1.0000 | 0.0000 |
| 10% | 18481 | 0.0000 | 0.0000 | None | -1.0000 | -1.0000 | 0.0000 |

**Tiền gửi trung hạn** (giá trị 80, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1847 | 0.0000 | 0.0000 | None | -1.0000 | -1.0000 | 0.0000 |
| 5% | 9234 | 0.0000 | 0.0000 | None | -1.0000 | -1.0000 | 0.0000 |
| 10% | 18468 | 0.0000 | 0.0000 | None | -1.0000 | -1.0000 | 0.0000 |

**Tiền gửi dài hạn** (giá trị 120, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1783 | 6.0000 | 0.0900 | 66.7 | -0.5962 | -0.9939 | 8.2613 |
| 5% | 8917 | 7.0000 | 0.4500 | 15.6 | -0.9058 | -0.9939 | 9.8281 |
| 10% | 17834 | 7.0000 | 0.9000 | 7.7777 | -0.9529 | -0.9939 | 11.1 |

**Tài khoản điện tử** (giá trị 30, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1702 | 276.0 | 5.1592 | 53.5 | 3.8649 | -0.9091 | 224.9 |
| 5% | 8511 | 346.0 | 25.8 | 13.4 | 0.2196 | -0.9091 | 295.5 |
| 10% | 17023 | 411.0 | 51.6 | 7.9650 | -0.2757 | -0.9091 | 355.1 |

**Quỹ đầu tư** (giá trị 150, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1820 | 2.0000 | 0.1300 | 15.4 | -0.8352 | -0.9893 | 2.6428 |
| 5% | 9100 | 8.0000 | 0.6500 | 12.3 | -0.8681 | -0.9893 | 9.7108 |
| 10% | 18200 | 10.0 | 1.3000 | 7.6921 | -0.9176 | -0.9893 | 13.8 |

**Vay mua nhà** (giá trị 1,500, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1840 | 0.0000 | 0.0100 | 0.0000 | -1.0000 | -0.9918 | 1.9422 |
| 5% | 9199 | 0.0000 | 0.0500 | 0.0000 | -1.0000 | -0.9918 | 1.9422 |
| 10% | 18398 | 0.0000 | 0.1000 | 0.0000 | -1.0000 | -0.9918 | 1.9422 |

**Quỹ hưu trí** (giá trị 150, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1834 | 1.0000 | 0.0800 | 12.5 | -0.9182 | -0.9935 | 3.1298 |
| 5% | 9168 | 1.0000 | 0.4000 | 2.5000 | -0.9836 | -0.9935 | 4.4022 |
| 10% | 18336 | 3.0000 | 0.8000 | 3.7500 | -0.9755 | -0.9935 | 5.1365 |

**Vay cá nhân** (giá trị 400, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1845 | 0.0000 | 0.0200 | 0.0000 | -1.0000 | -0.9957 | 0.0000 |
| 5% | 9224 | 0.0000 | 0.1000 | 0.0000 | -1.0000 | -0.9957 | 0.0000 |
| 10% | 18448 | 0.0000 | 0.2000 | 0.0000 | -1.0000 | -0.9957 | 0.0000 |

**Nộp thuế qua tài khoản** (giá trị 10, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1757 | 7.0000 | 0.6099 | 11.5 | -0.9602 | -0.9965 | 24.0 |
| 5% | 8787 | 23.0 | 3.0501 | 7.5406 | -0.9738 | -0.9965 | 71.4 |
| 10% | 17573 | 37.0 | 6.0999 | 6.0656 | -0.9789 | -0.9965 | 109.0 |

**Thẻ tín dụng** (giá trị 80, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1778 | 487.0 | 8.4090 | 57.9 | 20.9 | -0.6216 | 439.4 |
| 5% | 8891 | 684.0 | 42.0 | 16.3 | 5.1545 | -0.6216 | 614.4 |
| 10% | 17782 | 755.0 | 84.1 | 8.9775 | 2.3967 | -0.6216 | 672.7 |

**Chứng khoán** (giá trị 120, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1806 | 14.0 | 0.4501 | 31.1 | -0.0698 | -0.9701 | 16.5 |
| 5% | 9028 | 18.0 | 2.2500 | 8.0001 | -0.7607 | -0.9701 | 24.7 |
| 10% | 18056 | 25.0 | 4.5000 | 5.5556 | -0.8339 | -0.9701 | 26.3 |

**Tài khoản nhà ở** (giá trị 40, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1842 | 0.0000 | 0.0300 | 0.0000 | -1.0000 | -0.9993 | 0.1613 |
| 5% | 9212 | 0.0000 | 0.1500 | 0.0000 | -1.0000 | -0.9993 | 0.8067 |
| 10% | 18424 | 1.0000 | 0.3000 | 3.3334 | -0.9978 | -0.9993 | 1.6135 |

**Trả lương qua tài khoản** (giá trị 60, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1757 | 665.0 | 11.1 | 60.1 | 21.7 | -0.6222 | 550.5 |
| 5% | 8783 | 871.0 | 55.3 | 15.8 | 4.9501 | -0.6222 | 751.1 |
| 10% | 17566 | 958.0 | 110.6 | 8.6616 | 2.2722 | -0.6222 | 834.7 |

**Nhận lương hưu** (giá trị 60, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1747 | 655.0 | 11.1 | 59.0 | 21.5 | -0.6185 | 605.2 |
| 5% | 8737 | 867.0 | 55.6 | 15.6 | 4.9540 | -0.6185 | 817.4 |
| 10% | 17474 | 952.0 | 111.1 | 8.5686 | 2.2689 | -0.6185 | 909.3 |

**Ghi nợ tự động** (giá trị 15, chi phí liên hệ 1):

| top | contacts | conversions | random_conversions | lift | roi | roi_random | expected_conversions_model |
|---|---|---|---|---|---|---|---|
| 1% | 1626 | 879.0 | 20.8 | 42.2 | 7.1089 | -0.8078 | 903.8 |
| 5% | 8128 | 1,556.0 | 104.1 | 14.9 | 1.8716 | -0.8078 | 1,535.6 |
| 10% | 16257 | 1,767.0 | 208.3 | 8.4828 | 0.6304 | -0.8078 | 1,720.4 |

## 8. Đánh giá ngoại tuyến chính sách (off-policy)

Log mô phỏng: chính sách cũ = sản phẩm phổ biến nhất, thăm dò ε = 0.3; 184,885 khách; giá trị chính sách cũ 0.0101. Giá trị THẬT của chính sách mới (top-1 v2) = 0.0248.

| Bộ ước lượng | Ước lượng | Độ chệch |
|---|---:|---:|
| IPS | 0.0254 | +0.0006 |
| SNIPS | 0.0251 | +0.0003 |
| DM | 0.0236 | -0.0013 |
| DR | 0.0249 | +0.0001 |

## 9. Đặc trưng quan trọng (gain)

`own_since` 0.415, `product` 0.237, `own_cnt` 0.058, `relation_type_code` 0.056, `seniority_months` 0.039, `age` 0.020, `join_channel_code` 0.018, `prev_relation_type_code` 0.016, `held_cno` 0.015, `held_recibo` 0.014, `is_active` 0.014, `n_held_lag1` 0.011, `own_lag1` 0.009, `n_added_recent` 0.009, `n_dropped_recent` 0.007
