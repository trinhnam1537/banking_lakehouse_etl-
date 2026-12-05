# So sánh các họ thuật toán gợi ý (corebank, 2026-12-06)

Cùng tập test thời gian (2022-01-01 .. 2022-09-01; 40,310 dòng khách × tháng; train 93,744 dòng). Sản phẩm chào: loan, card_classic, card_junior, card_gold; trung bình 3.73 sản phẩm đủ điều kiện mỗi dòng. Chỉ số tính trên dòng có ít nhất một lượt mua. Sinh bởi `python -m recsys.v2.compare`.

Siêu tham số chọn trên tập valid (không nhìn test): {'ease_lambda': 10.0, 'als_k': 3, 'als_alpha': 1.0, 'als_reg': 100.0}.

## 1. Toàn bộ tập test

Cột "hạng 1 khác độ phổ biến": % dòng có mua mà sản phẩm hạng 1 của mô hình khác của độ phổ biến. Bằng 0% thì mô hình **suy biến** về độ phổ biến (không áp dụng được cho bài toán này), không phải "ngang độ phổ biến". "Đồng thuận seed": % dòng mà mọi seed chọn cùng hạng 1.

| Mô hình | Họ | Hit@1 | MAP@3 | NDCG@3 | Hạng 1 khác độ phổ biến | Đồng thuận seed | MAP@3 so với độ phổ biến (CI 95%) |
|---|---|---:|---:|---:|---:|---:|---|
| LightGBM + đặc trưng hành vi (hệ thống) | học có giám sát trên đặc trưng | 0.8042 | 0.8943 | 0.9199 | 54.1% | - | +0.2765 [+0.2610; +0.2932] |
| TransE trên KG đầy đủ (giữ SP, vị trí, tài khoản, taxonomy) | đồ thị tri thức | 0.5493 ± 0.0156 | 0.7074 ± 0.0166 | 0.7607 ± 0.0145 | 64.7% | - | - |
| TransE trên KG, bỏ taxonomy ontology | đồ thị tri thức | 0.4246 ± 0.0890 | 0.6544 ± 0.0442 | 0.7240 ± 0.0326 | 28.6% | - | - |
| Độ phổ biến | không cá nhân hoá | 0.3514 | 0.6180 | 0.6972 | 0.0% | - | +0.0000 [+0.0000; +0.0000] |
| ItemKNN (cosine) | lọc cộng tác | 0.3514 | 0.6180 | 0.6972 | 0.0% (suy biến) | - | +0.0000 [+0.0000; +0.0000] |
| EASE | lọc cộng tác | 0.3514 | 0.6180 | 0.6972 | 0.0% (suy biến) | - | +0.0000 [+0.0000; +0.0000] |
| Markov trên tập sản phẩm đang giữ | trạng thái / tuần tự | 0.3514 | 0.6180 | 0.6972 | 0.0% (suy biến) | - | +0.0000 [+0.0000; +0.0000] |
| ALS (fold-in) | lọc cộng tác | 0.3514 | 0.6180 | 0.6972 | 0.0% (suy biến) | 100.0% | +0.0000 [+0.0000; +0.0000] |
| LightGCN | đồ thị | 0.3302 ± 0.0233 | 0.5954 ± 0.0163 | 0.6750 ± 0.0148 | 15.5% | 76.8% | -0.0459 [-0.0594; -0.0332] |
| Ngẫu nhiên (trong sản phẩm đủ điều kiện) | không cá nhân hoá | 0.2658 | 0.4824 | 0.5608 | - | - | - |

## 2. Dòng có ít nhất 2 sản phẩm đủ điều kiện (40,310 dòng: bài toán xếp hạng thật sự)

| Mô hình | Hit@1 | MAP@3 | NDCG@3 |
|---|---:|---:|---:|
| LightGBM + đặc trưng hành vi (hệ thống) | 0.8042 | 0.8943 | 0.9199 |
| TransE trên KG đầy đủ (giữ SP, vị trí, tài khoản, taxonomy) | 0.5493 | 0.7074 | 0.7607 |
| TransE trên KG, bỏ taxonomy ontology | 0.4246 | 0.6544 | 0.7240 |
| Độ phổ biến | 0.3514 | 0.6180 | 0.6972 |
| ItemKNN (cosine) | 0.3514 | 0.6180 | 0.6972 |
| EASE | 0.3514 | 0.6180 | 0.6972 |
| Markov trên tập sản phẩm đang giữ | 0.3514 | 0.6180 | 0.6972 |
| ALS (fold-in) | 0.3514 | 0.6180 | 0.6972 |
| LightGCN | 0.3302 | 0.5954 | 0.6750 |
| Ngẫu nhiên (trong sản phẩm đủ điều kiện) | 0.2658 | 0.4824 | 0.5608 |

## 3. Đọc kết quả

- **ItemKNN, EASE và Markov suy biến hoàn toàn về độ phổ biến** (hạng 1 khác độ phổ biến ở ~0% dòng có mua): 75% dòng test không giữ sản phẩm chào nào, phần còn lại chỉ có household, mà household đồng xuất hiện với mọi sản phẩm theo đúng tỉ lệ nền. Các mô hình này **không áp dụng được** cho bài toán, không phải "ngang độ phổ biến".
- **ALS cũng suy biến.** Với phạt nhỏ, nhân tử của thẻ junior (1,2%) và thẻ vàng (0,3%) không xác định được: hạng 1 đổi theo khởi tạo, MAP@3 dao động ± 0,10 (chẩn đoán 12-06). Khi chọn phạt trên valid theo trung bình 3 seed (reg = 100), ALS co về độ phổ biến và cả 3 seed đồng thuận 100%.
- **LightGCN trên đồ thị khách – sản phẩm thuần cũng không hơn**, vì đồ thị không có gì ngoài chính các tương tác đó.
- **KG đầy đủ (giữ sản phẩm, vị trí, tài khoản, cạnh subClassOf) vượt độ phổ biến ổn định** (3 seed, độ lệch nhỏ). Bỏ bất kỳ thành phần nào thì kết quả dao động mạnh giữa các seed (xem `kge_ablation.md`), nên **chưa tách được** phần đóng góp riêng của taxonomy.
- **Mô hình của hệ thống thắng xa vì bài toán ngân hàng là dự đoán xu hướng (ai sẽ mua), không phải tìm sản phẩm tương tự.** Tín hiệu nằm ở hành vi giao dịch, số dư và vòng đời khách. Đây là lý do chọn học có giám sát trên đặc trưng lakehouse thay vì lọc cộng tác.

Dòng TransE lấy từ `kge_ablation.json` (3 seed, cùng tập test); các dòng khác tính trong lần chạy này.

LightGCN có vector cho 85.1% dòng test (khách đã có trong train); dòng còn lại lùi về độ phổ biến, đúng như cách mô hình transductive vận hành với khách mới.
