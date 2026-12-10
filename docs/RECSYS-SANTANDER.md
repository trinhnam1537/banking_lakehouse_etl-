# Hệ gợi ý trên Santander: kế hoạch, xử lý dữ liệu, huấn luyện

Tài liệu này mô tả việc đưa bộ Santander Product Recommendation (Kaggle 2016) vào hệ gợi ý v2: vì sao cần, dữ liệu đi qua
những bước nào, mô hình học gì, và cách chạy. Phương pháp đánh giá chung nằm ở [RECSYS-V2.md](RECSYS-V2.md) mục 4.

> **Trạng thái (10-12-2026): mã đã xong, CHƯA có kết quả trên dữ liệu thật.** File `train_ver2.csv` phải do chủ tài khoản
> Kaggle tải về (mục 2). Mọi lần chạy tới nay dùng file tổng hợp đúng định dạng, chỉ để kiểm tra luồng.

## 1. Vì sao thêm Santander

Trước tài liệu này hệ gợi ý huấn luyện trên ba miền, không có miền nào vừa lớn vừa biết tên sản phẩm:

| Miền | Khách | Sản phẩm được gợi ý | Hạn chế |
|---|---|---|---|
| `berka` | khoảng 5 nghìn | 4 (vay, 3 loại thẻ) | Rất ít mẫu dương |
| `corebank` | Berka dời năm + mô phỏng | 4, như Berka | Một phần hành vi là mô phỏng |
| `mbd` | 100 nghìn | 4, ẩn danh | Không biết là sản phẩm gì |
| **`santander`** | khoảng 950 nghìn | **22** | Chỉ có 17 tháng, không có giao dịch |

Santander là bộ chuẩn công khai của bài toán này. Sản phẩm của nó đã có sẵn trong ontology (`skos:notation
"santander:ind_*"`), nên mỗi gợi ý vẫn trỏ về cùng danh mục `fin:` với các miền khác.

## 2. Lấy dữ liệu (việc của chủ tài khoản Kaggle)

1. Đăng nhập Kaggle, mở cuộc thi `santander-product-recommendation`, bấm chấp nhận luật thi.
2. Tải `train_ver2.csv.zip` và đặt vào `data/santander/`. Thư mục `data/` đã nằm trong `.gitignore`. Luật thi cấm phân phối lại,
   nên không commit và không để file ở bucket công khai.

```powershell
pip install kaggle       # token: kaggle.com > Settings > API > Create New Token
kaggle competitions download -c santander-product-recommendation -f train_ver2.csv.zip -p data/santander
```

## 3. Các bước xử lý

```
train_ver2.csv ─▶ raw ─▶ silver_santander.customer_month ─▶ track_a_pretrain.uc2_next_product_santander ─▶ recsys/santander.py ─▶ recsys.v2
   48 cột, chuỗi         ép kiểu, cổng chất lượng            nhãn + lịch sử nén, một dòng (khách, tháng)    đặc trưng, lấy mẫu      train / evaluate
```

### 3.1 Silver: lỗi của nguồn và cách xử lý

| Lỗi của nguồn | Xử lý |
|---|---|
| Thiếu giá trị ghi `NA`, có đệm khoảng trắng | `null_values: ["NA"]` (khả năng mới của silver): thành NULL trước khi ép kiểu. Giá trị sai thật vẫn làm hỏng job |
| Số nguyên có đuôi `.0` (`indrel_1mes` = `1` và `1.0`) | Bỏ đuôi trước khi ép kiểu |
| `antiguedad = -999999` | NULL |
| Cờ `S` / `N` | Boolean |
| Cờ lương / lương hưu bị thiếu | Silver giữ NULL; pre-train coi là không giữ |
| Nạp nhầm file cắt bớt | Dừng nếu dưới 13 triệu dòng hoặc trùng (khách, tháng) |

### 3.2 Pre-train: nhãn và lịch sử

- **Nhãn:** sản phẩm khách chưa giữ ở tháng *m* và có giữ ở tháng *m+1*. Đúng định nghĩa của bài Kaggle.
- **Khách vắng mặt ở tháng *m+1*:** không biết kết quả, nên dòng đó không có nhãn (`unlabeled`), không tính là "không mua".
- **Lịch sử:** mỗi sản phẩm một số nguyên `hist_<sp>`, bit thứ *i* bằng 1 nếu khách giữ sản phẩm ở tháng thứ *i*. Số này chỉ cộng
  dồn tới tháng *m*, nên không chứa thông tin tương lai. Một cột thay cho hàng chục cột trễ.
- **Bảng phụ:** `_stats` (khách giữ / thêm / bỏ theo tháng × sản phẩm) và `_quality` (giá trị thiếu), là nguồn của báo cáo dữ liệu.

### 3.3 Chia tập theo thời gian

| Tập | Tháng đặc trưng | Tháng nhãn | Cách lấy dòng |
|---|---|---|---|
| train | 2015-06 .. 2016-02 | 2015-07 .. 2016-03 | Mọi dòng có mua + 5% dòng không mua (trọng số 20) |
| valid | 2016-03 | 2016-04 | 10% khách |
| test | 2016-04 | 2016-05 | 20% khách |
| live | 2016-05 | chưa có | Để chấm điểm |

Train bắt đầu từ 2015-06 vì mọi dòng đều cần đủ 6 tháng nhìn lại. Nếu lấy cả các tháng sớm hơn thì "số tháng từng giữ" ở
đầu và cuối chuỗi mang nghĩa khác nhau. Valid và test chọn khách bằng hàm băm, không nhìn nhãn, nên vẫn đại diện cho tổng thể.

## 4. Mô hình

Giữ kiến trúc champion của v2: một LightGBM đa nhiệm trên bảng dài (khách × sản phẩm), hiệu chỉnh isotonic theo sản phẩm.
Những điểm riêng của Santander:

- **22 sản phẩm:** bỏ `ahor` (tiết kiệm) và `aval` (bảo lãnh) vì gần như không có lượt thêm mới. Báo cáo dữ liệu kiểm lại điều này.
- **Đặc trưng:** hồ sơ khách, 24 sản phẩm đang giữ, và lịch sử 6 tháng của chính sản phẩm đang xét (giữ ở 1, 2, 3 tháng trước; số
  tháng giữ; bỏ từ bao lâu; số lần mở lại và đóng).
- **Giới tính không vào mô hình.** Nó chỉ làm phân khúc để đo chênh lệch giữa các nhóm.
- **Không dùng tháng dương lịch:** train chưa đủ một năm nên không tách được mùa vụ.

| Đối chứng | Nội dung |
|---|---|
| `popularity` | Tỉ lệ thêm mới của từng sản phẩm, có trọng số |
| `repeat` | Sản phẩm vừa bỏ hoặc từng giữ thì gợi ý lại |
| `kaggle_multiclass` | Công thức phổ biến của các lời giải đầu bảng: softmax chỉ trên dòng có mua. Là mốc so sánh chính |

Ngoài bảy nhóm chỉ số của v2, báo cáo có thêm **MAP@7**. Cột `map@7_all` chia cho mọi khách như bảng xếp hạng Kaggle, nhưng
**không so trực tiếp được** với bảng đó: Kaggle chấm tháng 2016-06 (nhãn không công bố), ở đây chấm tháng 2016-05.

Giá trị sản phẩm và chi phí liên hệ trong `recsys/v2/config.py` là giả định, chỉ dùng để so các chính sách với nhau.

## 5. Cách chạy

### 5.1 Trên máy, không cần AWS

Dùng đúng entry silver và transform của Glue. Cần Java 17/21, pyspark 3.5 cho bước 1 và `recsys/requirements.txt` cho bước 2, 3.

```powershell
python -m local.santander data/santander/train_ver2.csv.zip        # 1. silver + pre-train -> data/santander/lake
$env:SANTANDER_LAKE = "data/santander/lake"
python -m recsys.santander                                         # 2. recsys/v2/reports/santander/data.md
python -m recsys.v2.run all --domain santander                     # 3. huấn luyện, đánh giá, mô phỏng A/B
```

### 5.2 Trên AWS

Thứ tự quan trọng: Lake Formation chỉ cấp quyền được cho database đã tồn tại.

1. Chép CSV đã giải nén vào `s3://<bucket>/landing/_inbox/santander/train/`.
2. Đặt `enabled: true` trong `santander_train.yml`, merge để CI deploy, rồi kích `src.santander_train`. Silver chạy nối tiếp.
3. Ở repo hạ tầng thêm `"silver_santander"` vào `pipeline_databases` (`envs/dev/terraform.tfvars`) rồi apply, để job pre-train đọc được.
4. Chạy pre-train:
   ```powershell
   aws glue start-job-run --job-name fingraph-dev-pretrain-spark --arguments '{\"--TRANSFORM\":\"pretrain.uc2_next_product_santander\"}'
   ```
5. Không đặt `SANTANDER_LAKE`, chạy bước 2 và 3 của mục 5.1. Dữ liệu đọc qua Athena bằng persona data engineer.

### 5.3 Thử luồng bằng file tổng hợp

```powershell
python -m simulators.santander.synth --clients 20000
python -m local.santander data/santander-synthetic/train_ver2.csv --out data/santander-synthetic/lake --min-rows 1000
```

`--min-rows` đánh dấu đầu ra là dữ liệu tổng hợp. Khi đó mô hình và báo cáo được ghi cạnh dữ liệu, không vào `registry/` hay `reports/`.

## 6. Việc còn lại

| # | Việc | Ai | Xong khi |
|---|---|---|---|
| 1 | Chấp nhận luật thi, tải file | Chủ tài khoản Kaggle | Có `data/santander/train_ver2.csv.zip` |
| 2 | Chạy mục 5.1, đọc `data.md` trước khi tin kết quả mô hình | Nhóm dữ liệu | Các giả định ở mục 3, 4 khớp dữ liệu thật |
| 3 | Ghi kết quả thật vào tài liệu này và RECSYS-V2 mục 8 | Nhóm dữ liệu | Có so sánh với `kaggle_multiclass` kèm khoảng tin cậy |
| 4 | Nạp lên AWS (mục 5.2) | Nhóm dữ liệu | Bảng pre-train đọc được qua Athena |
| 5 | Đưa 0→1 vào đồ thị tri thức (`ProductHolding`) | Sau | Lớp `fin:Fund`, `fin:Mortgage`... có nguồn dữ liệu |
