# Kế hoạch hoàn thiện (2 tuần tới báo cáo môn hệ gợi ý; đồ án: chỉn chu mọi mặt)

Tài liệu này gồm: các lỗ hổng còn lại, việc làm trong 2 tuần, và **ba luận điểm** đồ án cần chứng minh bằng số liệu
(dữ liệu lớn, giá trị doanh nghiệp, ontology).

Hiện trạng các lớp: [ARCHITECTURE-ROLES.md](ARCHITECTURE-ROLES.md). Hệ gợi ý: [RECSYS-V2.md](RECSYS-V2.md) mục 12.

## 1. Lỗ hổng (đánh giá 05-12)

| # | Lỗ hổng | Hội đồng sẽ hỏi |
|---|---|---|
| G1 | KG chưa giúp mô hình chính xác hơn (chỉ có thí nghiệm đặc trưng thủ công, kết quả âm) | "KG giúp gợi ý thế nào?" |
| G2 | Một họ mô hình, 4 sản phẩm, ít mẫu dương | "Sao không so với CF / mô hình chuỗi / mô hình dựa trên đồ thị?" |
| G3 | Vòng phản hồi chưa khép: tháng live không có nhãn, sự kiện ở file cục bộ, không huấn luyện lại | "Hệ thống có chạy thật không, đo tác động ra sao?" |
| G4 | Chưa có đánh giá người dùng thật | "Lý do có giúp người dùng không?" |
| G5 | 31% đóng góp SHAP là tuổi / giới / vùng (đã ẩn khỏi lý do, nhưng mô hình vẫn dùng) | "Có phân biệt đối xử không?" |
| G6 | Agent mới chạy 1 lượt, chưa so đối chứng ở câu gợi ý | "Kết quả có ổn định không?" |
| G7 | Registry mô hình chỉ trên máy; Neptune chưa nạp đồ thị mới | "Tái lập được không?" |
| G8 | Kịch bản demo phần gợi ý lỗi thời | — |

## 2. Việc trong 2 tuần

| Mục | Nội dung | Kết quả mong đợi |
|---|---|---|
| **P0-1** | Kịch bản demo gợi ý bản corebank | KICH-BAN-DEMO mục 5 |
| **P0-2** | Thí nghiệm công bằng: mô hình không dùng tuổi / giới / vùng / quận (`recsys/v2/fairness.py`) | Cái giá về độ chính xác, độ chênh giữa nhóm khách, tỉ trọng SHAP nhạy cảm |
| **P0-3** | Agent: 3 lượt câu gợi ý + đối chứng text-to-SQL; rubric chấm câu giải thích | Tỉ lệ đúng có khoảng tin cậy |
| **P0-4** | Registry lên S3; nạp lại Neptune; dọn sự kiện test | Tái lập |
| **P1-5** | **KG embedding theo lát thời gian** (TransE, PyTorch) làm đặc trưng + bộ gợi ý dự đoán liên kết thuần KG (`recsys/v2/kge.py`) | Trả lời G1 bằng thí nghiệm chặt chẽ, chống rò rỉ thời gian |
| **P1-6** | **Khép vòng phản hồi:** simulator mua sản phẩm theo xu hướng ẩn + hiệu ứng khi được chào; danh sách chào xuất lên S3; đo A/B trên kết quả thật qua toàn pipeline (`simulators/corebank/purchase.py`, `recsys/v2/online_loop.py`) | Đo tác động (uplift) của gợi ý bằng sự kiện mua thật đi qua sourcing → silver → gold |
| P1-7 | Pilot người thật (người dùng tổ chức) | SUS, độ hữu ích của lý do |

## 3. Ba luận điểm của đồ án và bằng chứng

### 3.1 Dữ liệu lớn

Hệ thống phải *cần* kiến trúc dữ liệu lớn, không chỉ dùng cho có. Bằng chứng đã có và cần trình bày:

| Đặc tính | Bằng chứng | Nơi đo |
|---|---|---|
| Khối lượng | 36 bảng Iceberg silver; đồ thị 3,24 triệu node / 8,07 triệu cạnh; nạp Neptune 15,07 triệu bản ghi; PaySim 6,36 triệu giao dịch; MBD 1,2 triệu dòng × 100 nghìn khách | onto-acceptance.md, SETUP-LOG |
| Tốc độ | Kafka → ClickHouse độ trễ vài giây, khoảng 40–80 sự kiện/phút; micro-batch 5 phút xuống lake; cảnh báo gian lận realtime | STREAMING.md, Grafana |
| Đa dạng | 12 nguồn: JDBC, HTTP, S3, API, OneDrive, Kafka; dữ liệu bảng, đồ thị, sự kiện | DEMO-KIEN-TRUC.md |
| Tính xác thực | Đối soát số dòng, bất biến đồ thị, SCD2 / SCD4a, chống rò rỉ thời gian, đối soát Kafka ↔ silver theo giờ | build_graph, lake.v_reconcile_hourly |
| Mở rộng ngang | Dựng đồ thị: 2 × G.1X hết đĩa; 4 × G.2X chạy 10 phút. Tăng worker thay vì viết lại code | SETUP-LOG 11-22 |
| Chi phí theo dùng | Neptune / streaming bật theo phiên; báo cáo Cost Explorer | cost_report.py |

**Cần bổ sung:** bảng "khối lượng × thời gian × chi phí" cho từng job (Glue DPU-giờ, Athena GB quét, USD) và một phép
đo thời gian theo cỡ dữ liệu (ví dụ dựng đồ thị với 1, 2, 4 nguồn) để thấy cách hệ thống mở rộng.

### 3.2 Giá trị doanh nghiệp

| Giá trị | Cách đo | Trạng thái |
|---|---|---|
| Chiến dịch hiệu quả hơn | Lift so với chọn ngẫu nhiên: top 1% khách vay, 27 lần; trang Chiến dịch tính ROI kỳ vọng | Có (giá trị và chi phí là giả định, ghi rõ) |
| **Tác động thật của gợi ý** | A/B trên vòng khép kín (P1-6): tỉ lệ khách mua sau khi được chào, nhóm treatment so với control, khoảng tin cậy | P1-6 |
| Năng suất RM | Một trang có gợi ý, lý do, lời chào, "vì sao không", nên không phải tự tra 5 hệ thống | Demo, pilot (P1-7) |
| Tuân thủ và giải thích được | Mọi gợi ý có lý do trung thực (100%), không dùng đặc trưng nhạy cảm làm lý do, truy vết tới mô hình và dữ kiện trên KG; khách xem được lý do của mình (quyền giải thích quyết định tự động) | explain_eval, Lake Formation |
| Quản trị dữ liệu | Một danh mục sản phẩm và luật (ontology) cho mọi kênh; phân quyền ở tầng dữ liệu (17/17) | lf-check |
| Chi phí vận hành | Một lệnh làm mới; theo dõi trôi; dashboard | refresh.py, drift.md |

### 3.3 Ontology: từ "có" đến "cần"

Ontology hiện đang làm 6 việc; việc nào cũng có bằng chứng:
1. Từ vựng chung cho 12 nguồn (`skos:notation`).
2. Kiểm tra mapping theo domain/range trước khi dựng đồ thị.
3. Catalog ngữ nghĩa cho agent: đúng 90% so với 68% của text-to-SQL.
4. **Danh mục sản phẩm và luật đủ điều kiện là nguồn duy nhất** (1.1.0).
5. Lớp `Reason` / `Recommendation` cho kiểm toán gợi ý.
6. Căn chỉnh FIBO.

**Hướng làm sâu (đề xuất, chọn 1–2 cho đồ án):**

| Hướng | Nội dung | Vì sao có giá trị nghiên cứu |
|---|---|---|
| O-A. Luật đủ điều kiện bằng SHACL | Viết luật thành SHACL shape, chạy pySHACL trên đồ thị con của khách. Kết quả vi phạm chính là "vì sao không", sinh từ ontology thay vì code | Một đặc tả trong ontology, hai cài đặt tương đương (Python phục vụ, SHACL kiểm và giải thích) |
| O-B. Suy diễn OWL / RDFS phục vụ gợi ý | Gợi ý theo LỚP (khách giữ `CreditCard` → chào `Loan`); `count_holders` theo bao đóng lớp; đo khi nào suy diễn đổi kết quả | Chứng minh giá trị của taxonomy |
| O-C. KG embedding có ngữ nghĩa ontology | Embedding (P1-5) có thêm cạnh `subClassOf` của taxonomy; so có / không có tầng ontology | Đo trực tiếp "ontology giúp mô hình" |
| O-D. Đo độ phủ câu hỏi năng lực | Tự động chạy CQ1–CQ20 trên đồ thị, báo bao nhiêu câu trả lời được | Đánh giá ontology theo phương pháp chuẩn |
| O-E. Tiến hoá ontology | 1.0 → 1.1 (thêm danh mục và luật) không phải dựng lại dữ liệu; uid ổn định; quy tắc semver | Vận hành ontology trong hệ thống thật |
