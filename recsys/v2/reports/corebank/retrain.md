# Huấn luyện lại có kiểm soát: champion và challenger (corebank, 2026-12-06)

Challenger học thêm các tháng live tới mốc nhãn 2023-09-01 (train < 2022-07-01 <= valid < 2023-01-01 <= test). Tập test live: 25,471 dòng, tháng 2023-01-01, 2023-02-01, 2023-03-01, 2023-04-01, 2023-05-01, 2023-06-01; số lượt mua theo sản phẩm {'loan': 1223, 'card_classic': 540, 'card_junior': 551, 'card_gold': 338}.

Đã bỏ các cặp được chào trong cửa sổ nhãn (thiên lệch phản hồi): {'loan': 7081, 'card_classic': 18195, 'card_junior': 5761, 'card_gold': 12862, 'rows_dropped': 2491}. Sinh bởi `python -m recsys.v2.retrain`.

| Mô hình | Hit@1 | MAP@3 | NDCG@3 | Số dòng có mua |
|---|---:|---:|---:|---:|
| Champion `v2-20261205-1600` | 0.6634 | 0.8096 | 0.8545 | 2,540 |
| Challenger `v2-20261206-0323` | 0.6642 | 0.8125 | 0.8579 | 2,540 |
| Độ phổ biến | 0.6287 | 0.7898 | 0.8390 | 2,540 |

Chênh lệch challenger − champion (bootstrap, CI 95%): MAP@3 +0.0031 [-0.0032; +0.0094], Hit@1 +0.0013 [-0.0102; +0.0134].

**Quyết định: giữ champion** (luật: cận dưới CI 95% MAP@3 > 0).
