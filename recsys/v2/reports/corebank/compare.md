# So sánh các họ thuật toán gợi ý (corebank, 2026-12-06)

Cùng tập test thời gian (2022-01-01 .. 2022-09-01; 40,310 dòng khách × tháng; train 93,744 dòng). Sản phẩm chào: loan, card_classic, card_junior, card_gold; trung bình 3.73 sản phẩm đủ điều kiện mỗi dòng. Chỉ số tính trên dòng có ít nhất một lượt mua. Sinh bởi `python -m recsys.v2.compare`.

Siêu tham số chọn trên tập valid (không nhìn test): {'ease_lambda': 10.0, 'als_k': 4, 'als_alpha': 40.0}.

## 1. Toàn bộ tập test

| Mô hình | Họ | Hit@1 | MAP@3 | NDCG@3 | MAP@3 so với độ phổ biến (CI 95%) |
|---|---|---:|---:|---:|---|
| LightGBM + đặc trưng hành vi (hệ thống) | học có giám sát trên đặc trưng | 0.8042 | 0.8943 | 0.9199 | +0.2765 [+0.2610; +0.2932] |
| TransE trên KG có taxonomy ontology (kge.py) | đồ thị tri thức | 0.5442 | 0.7033 | 0.7577 | - |
| TransE trên KG, bỏ taxonomy ontology | đồ thị tri thức | 0.3528 | 0.6185 | 0.6975 | - |
| Độ phổ biến | không cá nhân hoá | 0.3514 | 0.6180 | 0.6972 | +0.0000 [+0.0000; +0.0000] |
| ItemKNN (cosine) | lọc cộng tác | 0.3514 | 0.6180 | 0.6972 | +0.0000 [+0.0000; +0.0000] |
| EASE | lọc cộng tác | 0.3514 | 0.6180 | 0.6972 | +0.0000 [+0.0000; +0.0000] |
| Markov trên tập sản phẩm đang giữ | trạng thái / tuần tự | 0.3514 | 0.6180 | 0.6972 | +0.0000 [+0.0000; +0.0000] |
| LightGCN | đồ thị | 0.3302 ± 0.0233 | 0.5954 ± 0.0163 | 0.6750 ± 0.0148 | -0.0459 [-0.0594; -0.0332] |
| ALS (fold-in) | lọc cộng tác | 0.2773 ± 0.1502 | 0.5508 ± 0.0975 | 0.6358 ± 0.0828 | +0.0699 [+0.0506; +0.0912] |
| Ngẫu nhiên (trong sản phẩm đủ điều kiện) | không cá nhân hoá | 0.2658 | 0.4824 | 0.5608 | - |

## 2. Dòng có ít nhất 2 sản phẩm đủ điều kiện (40,310 dòng: bài toán xếp hạng thật sự)

| Mô hình | Hit@1 | MAP@3 | NDCG@3 |
|---|---:|---:|---:|
| LightGBM + đặc trưng hành vi (hệ thống) | 0.8042 | 0.8943 | 0.9199 |
| TransE trên KG có taxonomy ontology (kge.py) | 0.5442 | 0.7033 | 0.7577 |
| TransE trên KG, bỏ taxonomy ontology | 0.3528 | 0.6185 | 0.6975 |
| Độ phổ biến | 0.3514 | 0.6180 | 0.6972 |
| ItemKNN (cosine) | 0.3514 | 0.6180 | 0.6972 |
| EASE | 0.3514 | 0.6180 | 0.6972 |
| Markov trên tập sản phẩm đang giữ | 0.3514 | 0.6180 | 0.6972 |
| LightGCN | 0.3302 | 0.5954 | 0.6750 |
| ALS (fold-in) | 0.2773 | 0.5508 | 0.6358 |
| Ngẫu nhiên (trong sản phẩm đủ điều kiện) | 0.2658 | 0.4824 | 0.5608 |

## 3. Đọc kết quả

- **Lọc cộng tác thuần (ItemKNN, EASE, Markov) trùng độ phổ biến; ALS chỉ hơn một chút và rất bất ổn giữa các seed.** Với 6 sản phẩm, khi số chiều ẩn gần số sản phẩm thì fold-in chỉ chép lại sản phẩm đang giữ, nên ALS đổi kết quả mạnh theo seed và siêu tham số. Danh mục chỉ có 4 sản phẩm chào, và phần lớn khách giữ cùng một tổ hợp. Thông tin "khách giữ gì" gần như không đổi được thứ tự giữa các sản phẩm: tỉ lệ mua nền của từng sản phẩm lấn át.
- **LightGCN trên đồ thị khách – sản phẩm thuần cũng không hơn**, vì đồ thị không có gì ngoài chính các tương tác đó.
- **KG có ontology (vị trí, tài khoản, cạnh subClassOf) vượt hẳn đồ thị thuần cộng tác.** Ngữ cảnh mà KG mang theo mới là thứ tạo khác biệt; bỏ taxonomy thì tụt về mức độ phổ biến.
- **Mô hình của hệ thống thắng xa vì bài toán ngân hàng là dự đoán xu hướng (ai sẽ mua), không phải tìm sản phẩm tương tự.** Tín hiệu nằm ở hành vi giao dịch, số dư và vòng đời khách. Đây là lý do chọn học có giám sát trên đặc trưng lakehouse thay vì lọc cộng tác.

Dòng TransE lấy từ `kge.json` (một lần chạy, cùng tập test); các dòng khác tính trong lần chạy này.

LightGCN có vector cho 85.1% dòng test (khách đã có trong train); dòng còn lại lùi về độ phổ biến, đúng như cách mô hình transductive vận hành với khách mới.
