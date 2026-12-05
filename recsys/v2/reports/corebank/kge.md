# KG embedding theo lát thời gian cho hệ gợi ý (corebank, 2026-12-05)

Đồ thị: 9,924 cạnh giữ sản phẩm, 5,403 vị trí, 5,403 tài khoản, 34 cạnh subClassOf. TransE 32 chiều, huấn luyện lại mỗi 6 tháng chỉ trên cạnh trước mốc (chống rò rỉ). Sinh bởi `python -m recsys.v2.kge`.

## 1. Mô hình chính + đặc trưng KG (3 seed)

| Chỉ số | Không KG | + KG embedding | + KG embedding, bỏ taxonomy ontology |
|---|---:|---:|---:|
| hit@1 | 0.8101 ± 0.0012 | 0.7884 ± 0.0208 | 0.7952 ± 0.0062 |
| map@3 | 0.8985 ± 0.0007 | 0.8807 ± 0.0192 | 0.8896 ± 0.0042 |
| ndcg@3 | 0.9236 ± 0.0006 | 0.9077 ± 0.0182 | 0.9164 ± 0.0036 |
| PR-AUC loan | 0.1751 ± 0.0071 | 0.1678 ± 0.0041 | 0.1616 ± 0.0046 |
| PR-AUC card_classic | 0.0879 ± 0.0017 | 0.0872 ± 0.0011 | 0.0869 ± 0.0009 |
| PR-AUC card_junior | 0.1310 ± 0.0087 | 0.0999 ± 0.0063 | 0.1017 ± 0.0204 |
| PR-AUC card_gold | 0.0380 ± 0.0032 | 0.0398 ± 0.0052 | 0.0430 ± 0.0017 |
| Tỉ trọng gain của own_kge | 0.0000 ± 0.0000 | 0.0385 ± 0.0093 | 0.0419 ± 0.0070 |

## 2. Bộ gợi ý thuần KG (dự đoán liên kết, không mô hình hành vi)

| Bộ xếp hạng | Hit@1 | MAP@3 |
|---|---:|---:|
| TransE (có taxonomy) | 0.5442 | 0.7033 |
| TransE (bỏ taxonomy) | 0.3528 | 0.6185 |
| Độ phổ biến | 0.3514 | 0.6180 |
| Ngẫu nhiên | 0.2658 | 0.4824 |
