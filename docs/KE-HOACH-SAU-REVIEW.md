# Kế hoạch xử lý theo review ngày 2026-12-06

Review chia ba phần: kiến trúc cloud, endpoint, và AI / ontology / KG. Tài liệu này:
- ghi lại điểm nào đã kiểm lại và còn đúng, điểm nào đã cũ;
- nêu việc cần làm, theo thứ tự hạn: báo cáo môn Hệ gợi ý (khoảng 12-20), rồi bảo vệ đồ án.

## 0. Kiểm lại nhận định của review (12-06)

| Nhận định | Kiểm | Kết luận |
|---|---|---|
| Postgres mở `0.0.0.0/0:5432` | `terraform.tfvars:34` | **Đúng.** Đã cân nhắc và bỏ phương án trong VPC hôm 10-14 vì chi phí |
| `terraform/bootstrap/terraform.tfstate` bị commit | `git ls-files` | **Đúng** |
| Role CI có PowerUserAccess | `bootstrap/main.tf:129` | **Đúng** |
| Chưa có bảo trì Iceberg | Chỉ có ghi chú ở `silver/ddl.py:36` | **Đúng** |
| ItemKNN / EASE / Markov trùng độ phổ biến | Đo: hạng 1 khác độ phổ biến ở **0,0%** số dòng có mua (EASE 0,1% trên mọi dòng) | **Đúng và nặng hơn.** Ba mô hình suy biến hoàn toàn về độ phổ biến; phải ghi "không áp dụng được" |
| ALS thấp hơn ngẫu nhiên | Sau khi chọn trên valid: 0,277 ± 0,150 (một seed 0,21). Hạng 1 khác độ phổ biến ở 63% số dòng; test tổng hợp xếp đúng chiều | **Chưa sạch.** Không công bố tới khi chẩn đoán xong (A1) |
| Reco API "mới là thiết kế" | Đã chạy: 5 endpoint, phía server 7–15 ms | **Đã cũ.** Còn thiếu khoá idempotency, mức chi tiết "vì sao không" theo vai trò, fallback (B1–B3, A6) |
| `/events` sinh file nhỏ | Lambda ghi một object mỗi request vào `_inbox`; sourcing `reco_events` gom theo lô trước khi vào Iceberg | **Một phần.** File nhỏ chỉ nằm ở `_inbox`, không vào bảng. Ghi rõ trong tài liệu; Firehose để mục tương lai |
| Đối chứng agent khác ở bốn chỗ cùng lúc | `agent/baseline.py`: persona DE, prompt khác, không grounding | **Đúng.** Phải chạy lại có tách biến (A5) |

## 1. Việc trước báo cáo môn Hệ gợi ý (12-06 → 12-17)

### A. Làm sạch con số và cách trình bày (P0)

| Mã | Việc | Đầu ra |
|---|---|---|
| **A1** | `compare.py`: thêm cột "% dòng hạng 1 khác độ phổ biến". Mô hình nào bằng 0% thì ghi "suy biến, không áp dụng được". Chẩn đoán ALS: chiều điểm, fold-in so với tái tạo, nhiều seed / k. Còn dao động thì bỏ khỏi bảng chính, đưa vào phụ lục kèm lý do | `compare.md` sạch |
| **A2** | Ablation KGE: (i) giữ taxonomy, xáo cạnh giữ sản phẩm; (ii) bỏ cạnh vị trí và tài khoản; (iii) chỉ taxonomy + giữ sản phẩm. Quy 19 điểm Hit@1 về đúng nguồn | `kge.md` mục 3 |
| **A3** | Đổi cách trình bày R2 thành **chứng minh pipeline MLOps chạy được** (phát hiện trôi → gom nhãn → challenger → cổng thăng hạng), **không phải** mô hình tốt lên. Trôi là do simulator sinh hành vi khác lịch sử | RECSYS-V2 mục 14.3, slide |
| **A4** | Bảng "mức tin cậy của bằng chứng" (MBD thật / Berka / corebank / simulator / rule gian lận) ở đầu chương đánh giá. MBD-mini là bằng chứng chính trên tín hiệu thật: MAP@3 0,697 so với 0,650 của luật "mua lại" | BAO-CAO-KY-THUAT, slide |
| **A5** | Agent, chạy lại có tách biến (Bedrock, tuần tự, khoảng 4–6 USD): (a) đối chứng dùng persona analyst + cùng prompt chính sách + có grounding; (b) agent ontology bỏ catalog, giữ tool; (c) kiểm grounding cả **con số**: mọi số trong câu trả lời phải có trong kết quả tool. Tách "+67 điểm" thành phần của ontology, của tool và của quản trị | `aggregate-*.md`, AI-AGENT.md |
| **A6** | Fallback khi khách không có gợi ý: TransE thuần KG (khởi động lạnh), rồi tới độ phổ biến. Trả trường `source` (`model` / `kg_cold_start` / `popularity`) qua API và trên portal. Sửa truth của D09 | `serve.py`, Reco API, D09 chấm được |

### B. Hoàn thiện Reco API (P0–P1)

| Mã | Việc |
|---|---|
| **B1** | `POST /v1/events` nhận `idempotency_key`; `event_id = sha256(caller_role, idempotency_key)`, nên gửi lại không nhân đôi. Silver đã khoá theo `event_id`. Bắt buộc gửi `rec_uid` cho sự kiện click / accept / dismiss |
| **B2** | Mức chi tiết "vì sao không" theo vai trò: role khách nhận lý do khái quát, không có ngưỡng chính sách tín dụng; RM nhận đầy đủ |
| **B3** | Ghi vào SAN-PHAM-CUOI: hai đối tượng người dùng, hai cơ chế phân quyền. Nội bộ: IAM + Lake Formation. Khách thật: IdP (Cognito) cấp JWT → API Gateway HTTP API với JWT authorizer → `client_id` lấy từ claim → DynamoDB khoá `client_id`. Mỗi khách một role IAM + data cell filter chỉ dùng cho demo, không mở rộng được. **Chỉ thiết kế, không làm** |
| B4 | Lambda khởi tạo client ở pha init (khởi động lạnh 3,2 giây hiện nay); thêm `Cache-Control` theo `scored_month` |

### C. Vận hành lakehouse (P1)

| Mã | Việc |
|---|---|
| **C1** | Job bảo trì Iceberg `ops.iceberg_maintenance` (Glue Spark, hằng tuần): `rewrite_data_files`, `rewrite_position_delete_files`, `expire_snapshots` (giữ 7 ngày, tối thiểu 5 bản), `remove_orphan_files`. Đo số file, dung lượng, thời gian truy vấn trước và sau trên `silver_cards.card_authorization` (kafka-sink 5 phút/lô) và `track_a_onto.triple` |
| **C2** | Vệ sinh repo hạ tầng: `git rm --cached terraform/bootstrap/terraform.tfstate` (state giữ local, ghi chỗ lưu dự phòng); viết lại README (bỏ hứa luồng B Databricks, ghi hiện trạng) |
| C3 | Chương luận văn "giới hạn và đường lên sản xuất": máy EC2 spot là điểm chết duy nhất, gọi đúng tên "môi trường thí nghiệm"; bảng chi phí khi gấp 100 lần (lấy từ review); đường HA (MSK, RDS, tách máy). Giảm rủi ro rẻ: `pg_dump` hằng ngày lên S3 |

### D. Ontology và KG: gọi đúng tên, thêm giá trị (P1)

| Mã | Việc |
|---|---|
| **D1** | Gọi đúng tên "lightweight ontology (RDFS + SKOS, căn chỉnh FIBO)". Suy diễn = bao đóng tính bằng SQL |
| **D2** | O1 (SHACL): luật đủ điều kiện thành shape. pySHACL chạy trên đồ thị con của khách; kết quả vi phạm = "vì sao không", so khớp 100% với `rule_block` của hệ gợi ý. Thêm `owl:disjointWith` giữa các lớp sản phẩm và kiểm vi phạm trên KG |
| D3 | Mô tả thật thành phần KG: 88% node là AML tổng hợp; các vũ trụ dữ liệu tách rời có chủ đích (A13 / B08 kiểm việc từ chối nối); `frequentlyFollowedBy` = 0. Neptune là bản chiếu: sau mỗi lần nạp, đối chiếu số node / cạnh với Iceberg |

## 2. Sau báo cáo môn (trước bảo vệ)

| Mã | Việc | Cần quyết |
|---|---|---|
| E1 | Postgres ra khỏi Internet: profile Glue có Connection vào subnet private + gateway endpoint S3 / DynamoDB (miễn phí) + interface endpoint Secrets Manager (khoảng 7–8 USD/tháng); Berka CTU giữ `src-shell` | **Có** (chi phí) |
| E2 | Portal (S1), xem lại theo review: **không** đặt chung máy Kafka. Máy riêng t4g.small (spot khoảng 4 USD/tháng). Role máy = analyst duy nhất, khoá persona khi deploy; kênh khách đi qua Reco API | **Có** (đổi quyết định 12-06) |
| E3 | Gold / KG tăng dần: `MERGE` theo tháng mới cho `corebank_client_month`; KG dựng lại theo partition nguồn thay đổi; dựng toàn bộ chỉ khi mapping đổi. Ít nhất đo thời gian dựng theo cỡ dữ liệu để có đường cong mở rộng (B1 cũ) | |
| E4 | Thu hẹp quyền CI: thay PowerUserAccess bằng danh sách dịch vụ thật sự dùng (Glue, S3 prefix, SSM `platform/*`, Lambda `fingraph-*`) | |
| E5 | Firehose cho `/events` nếu cần độ trễ dưới giờ; hiện sourcing gom theo giờ là đủ cho chấm theo tháng | |

## 3. Lịch

| Ngày | Việc |
|---|---|
| 12-06 → 12-07 | R2 đang chạy (6 vòng) → retrain, trình bày theo A3; A1; A2 |
| 12-08 → 12-09 | A6 (fallback) + B1 + B2 + B4; deploy Lambda; dựng lại KG khớp bản publish cuối |
| 12-10 | C2; tắt Neptune nếu tự bật |
| 12-11 → 12-13 | A5 (agent tách biến); D2 (SHACL) |
| 12-14 → 12-17 | A4 + slide và báo cáo môn; C1 nếu còn thời gian (không thì chuyển sau) |
| Sau 12-20 | E1–E5, C1, C3, D3 |
