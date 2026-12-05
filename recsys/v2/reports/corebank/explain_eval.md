# Chất lượng lý do gợi ý: corebank (2026-12-05)

Mô hình `v2-20261205-1600`, tháng chấm 2023-01-01: 4,534 khách, 4,168 gợi ý. Sinh bởi `python -m recsys.v2.explain_eval`.

| Câu hỏi | Chỉ số | Kết quả | Yêu cầu |
|---|---|---:|---|
| Độ phủ | gợi ý có >= 1 lý do (không tính luật) | 99.6% | báo cáo |
| | gợi ý có >= 2 lý do | 91.0% | báo cáo |
| | khách có đủ "vì sao không" cho mọi sản phẩm không chào | 100.0% | 100% |
| Trung thực | lý do hành vi có SHAP > 0 cho đúng sản phẩm | 100.0% | 100% |
| | con số trong lý do = giá trị đặc trưng | 100.0% | 100% |
| Công bằng | lý do dùng đặc trưng nhạy cảm | 0 | 0 |
| | tỉ trọng SHAP nhạy cảm / bối cảnh (gợi ý hạng 1) | 30.8% | báo cáo |
| Thử xoá | xác suất giảm khi xoá đặc trưng lý do (TB) | 0.0205 | > ngẫu nhiên |
| | xác suất giảm khi xoá cùng số đặc trưng ngẫu nhiên (TB) | 0.0007 | |
| | % gợi ý mà xoá lý do giảm nhiều hơn xoá ngẫu nhiên | 90.3% | > 50% |
| Ổn định | khách giữ nguyên sản phẩm hạng 1 so với 2022-12-01 | 72.1% | báo cáo |
| | Jaccard tập đặc trưng lý do (cùng khách, cùng sản phẩm) | 0.76 | báo cáo |

Loại lý do hiện: behaviour 8,738, holding 2,847, rule_pass 1,879, peer_region 410.
Loại "vì sao không": low_probability 7,881, rule_block 4,453, already_held 1,583, lower_rank 51.
Đặc trưng hay làm lý do hành vi nhất: `avg_balance_3m` 3,158, `min_balance_3m` 2,045, `avg_balance` 1,003, `end_balance` 943, `tenure_months` 534, `inflow` 520, `inflow_3m` 276, `inflow_trend` 118.
