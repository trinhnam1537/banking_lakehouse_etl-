# Hệ gợi ý trên Santander: kế hoạch, xử lý dữ liệu, huấn luyện

Tài liệu này mô tả việc đưa bộ Santander Product Recommendation (Kaggle 2016) vào hệ gợi ý v2: vì sao cần, dữ liệu đi qua
những bước nào, mô hình học gì, và cách chạy. Phương pháp đánh giá chung nằm ở [RECSYS-V2.md](RECSYS-V2.md) mục 4.

> **Trạng thái (10-12-2026):** đã huấn luyện và đánh giá trên dữ liệu thật (mục 6). Raw, silver và pre-train đã chạy trên AWS;
> bảng pre-train trên AWS khớp tuyệt đối bản chạy trên máy (số dòng, tổng nhãn, lịch sử, khoá lấy mẫu theo từng tập).

## 1. Vì sao thêm Santander

Trước tài liệu này hệ gợi ý huấn luyện trên ba miền, không có miền nào vừa lớn vừa biết tên sản phẩm:

| Miền | Khách | Sản phẩm được gợi ý | Hạn chế |
|---|---|---|---|
| `berka` | khoảng 5 nghìn | 4 (vay, 3 loại thẻ) | Rất ít mẫu dương |
| `corebank` | Berka dời năm + mô phỏng | 4, như Berka | Một phần hành vi là mô phỏng |
| `mbd` | 100 nghìn | 4, ẩn danh | Không biết là sản phẩm gì |
| **`santander`** | 931 nghìn (tháng cuối) | **22** | Chỉ có 17 tháng, không có giao dịch |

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

### 5.4 Tạo file nộp Kaggle

```powershell
$env:SANTANDER_LAKE = "data/santander/lake"
python -m recsys.santander_submit data/santander/test_ver2.csv.zip      # -> data/santander/submission/santander_<mô hình>.csv.gz
```

Dự đoán cho 2016-06 từ lịch sử tới 2016-05, mỗi mô hình một file. Trước khi ghi, mã tự xuất dự đoán cho tháng test nội bộ rồi chấm
lại từ chuỗi; nếu không ra đúng MAP@7 của báo cáo offline thì dừng. Điểm Kaggle trả về so được trực tiếp với bảng xếp hạng.

## 6. Kết quả trên dữ liệu thật (10-12-2026)

Mô hình `v2-20261210-2201`. Báo cáo đầy đủ: [data.md](../recsys/v2/reports/santander/data.md),
[offline.md](../recsys/v2/reports/santander/offline.md), [online_sim.md](../recsys/v2/reports/santander/online_sim.md).

### 6.1 Dữ liệu

- 13.647.309 dòng, 17 tháng, không trùng khoá, không có giá trị sai kiểu. Giá trị thiếu đáng kể duy nhất là thu nhập (20,5%).
- Mỗi tháng chỉ khoảng 3% đến 5% khách thêm sản phẩm. Năm sản phẩm `recibo`, `nom_pens`, `nomina`, `tjcr`, `cco` chiếm 80% lượt thêm.
- `ahor` và `aval` có 2 và 4 lượt thêm trong toàn bộ dữ liệu, nên việc bỏ chúng là đúng.
- Số khách tăng từ 632 nghìn lên 830 nghìn ở tháng 7-2015. Đây là thay đổi của nguồn, không phải tăng trưởng đều.

### 6.2 Xếp hạng sản phẩm cho từng khách

Tập test: 184.885 khách, tháng nhãn 2016-05; 5.644 khách có thêm sản phẩm; trung bình 19,6 sản phẩm để chọn.

| Mô hình | Hit@1 | MAP@3 | MAP@7 | MAP@7 trên mọi khách |
|---|---:|---:|---:|---:|
| `kaggle_multiclass` | **0,821** | **0,864** | **0,884** | **0,0270** |
| v2 (đang dùng) | 0,813 | 0,858 | 0,878 | 0,0268 |
| `repeat` (gợi ý lại thứ từng giữ) | 0,708 | 0,763 | 0,794 | 0,0242 |
| `popularity` | 0,450 | 0,595 | 0,647 | 0,0198 |
| Ngẫu nhiên | 0,065 | 0,095 | | |

- **v2 thua `kaggle_multiclass`:** MAP@3 thấp hơn 0,0064, khoảng tin cậy 95% [0,0026; 0,0104]. Chênh lệch nhỏ nhưng có ý nghĩa thống kê.
- **v2 cho thêm xác suất mua đã hiệu chỉnh** (sai số hiệu chỉnh ECE dưới 0,001 ở cả 22 sản phẩm), cần cho chọn khách chiến dịch và
  tính giá trị kỳ vọng. Mô hình softmax chỉ cho biết "nếu khách mua thì mua gì".
- **Nhắm khách:** top 1% khách theo v2 mua thẻ tín dụng gấp 58 lần chọn ngẫu nhiên; lương qua tài khoản gấp 60 lần.

### 6.3 Giới hạn khi đọc kết quả

- **Phần lớn là mở lại sản phẩm cũ.** `own_since` (bỏ từ bao lâu) chiếm 41% độ quan trọng, và luật `repeat` đơn giản đã đạt Hit@1
  0,71. Con số cao không có nghĩa là mô hình giỏi tìm nhu cầu mới.
- **Sản phẩm hiếm chưa đánh giá được:** 9 sản phẩm có dưới 10 lượt thêm trong test (`cder`, `ctju`, `deco`, `deme`, `dela`, `hip`, `plan`,
  `pres`, `viv`). Vay cá nhân và vay mua nhà nằm trong số này, nên không thay thế được miền Berka cho bài toán vay.
- **Chỉ một tháng test**, nên chưa biết kết quả dao động thế nào theo mùa.
- **Mô phỏng A/B so với `repeat` không có ý nghĩa thống kê** (p = 0,31 với khoảng 10 nghìn khách mỗi nhóm).

## 7. Việc còn lại

| # | Việc | Xong khi |
|---|---|---|
| 1 | Mô hình cho bài nộp Kaggle: thêm nhãn tháng 6-2015 (nộp thuế `reca` tăng vọt) và hai tháng mới nhất | Private Score cao hơn bản hiện tại |
| 2 | Thử kết hợp xếp hạng softmax với xác suất của v2, chọn trên **valid** | Không còn thua `kaggle_multiclass` mà vẫn giữ hiệu chỉnh |
| 3 | Tách riêng kết quả cho lần mua đầu tiên và lần mở lại | Biết mô hình tìm nhu cầu mới tốt tới đâu |
| 4 | Đưa 0→1 vào đồ thị tri thức (`ProductHolding`) | Lớp `fin:Fund`, `fin:Mortgage`... có nguồn dữ liệu |
