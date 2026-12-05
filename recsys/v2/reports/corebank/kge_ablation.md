# Ablation bộ gợi ý thuần KG (corebank, 2026-12-06)

TransE theo lát 6 tháng, 3 seed mỗi biến thể; cùng tập test với `compare.md`. Dòng thiếu embedding lùi về độ phổ biến; hoà điểm phá theo độ phổ biến. Sinh bởi `python -m recsys.v2.kge --ablation`.

| Biến thể | Hit@1 | MAP@3 | Hạng 1 khác độ phổ biến |
|---|---:|---:|---:|
| Đầy đủ (giữ SP + vị trí + tài khoản + taxonomy) | 0.5493 ± 0.0156 | 0.7074 ± 0.0166 | 64.7% |
| Bỏ taxonomy | 0.4246 ± 0.0890 | 0.6544 ± 0.0442 | 28.6% |
| Chỉ giữ SP + taxonomy (bỏ vị trí, tài khoản) | 0.3903 ± 0.1080 | 0.6263 ± 0.0679 | 55.1% |
| Taxonomy + cạnh giữ SP bị XÁO | 0.4332 ± 0.0871 | 0.6542 ± 0.0432 | 30.8% |
| Chỉ giữ SP (bỏ taxonomy, vị trí, tài khoản) | 0.4371 ± 0.0673 | 0.6585 ± 0.0308 | 29.2% |
| Độ phổ biến | 0.3514 | 0.6180 | 0% |
| Ngẫu nhiên | 0.2658 | 0.4824 | - |
