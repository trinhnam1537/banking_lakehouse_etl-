# Trôi dữ liệu corebank: lịch sử -> tháng live (2026-12-06)

Mô hình `v2-20261205-1600`; lịch sử = tập test 2022-01-01 .. 2022-09-01; tháng live 2023-04-01 (4,898 khách). Sinh bởi `python -m recsys.v2.refresh`.

Tháng live do simulator sinh (từ 2023-01): không có nhãn mua, nên không đo được độ chính xác ở đây; PSI cho biết phân phối đầu vào và điểm có còn giống lúc đánh giá không.

| Sản phẩm | Điểm TB lịch sử | Điểm TB live | PSI điểm | Đánh giá |
|---|---:|---:|---:|---|
| loan | 0.0108 | 0.0090 | 0.835 | trôi đáng kể |
| card_classic | 0.0145 | 0.0179 | 0.405 | trôi đáng kể |
| card_junior | 0.0020 | 0.0028 | 0.201 | theo dõi |
| card_gold | 0.0023 | 0.0067 | 0.282 | trôi đáng kể |

| Đặc trưng | PSI | Đánh giá |
|---|---:|---|
| `avg_balance_3m` | 0.529 | trôi đáng kể |
| `inflow_3m` | 0.248 | theo dõi |
| `outflow_3m` | 0.424 | trôi đáng kể |
| `cash_wd_cnt_3m` | 0.082 | ổn định |
| `tenure_months` | 1.341 | trôi đáng kể |
| `n_products` | 0.045 | ổn định |
