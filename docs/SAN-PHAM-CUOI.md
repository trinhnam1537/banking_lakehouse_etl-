# Sản phẩm cuối của FinGraph: định nghĩa, tính năng, ứng dụng, endpoint

Bản phân tích ngày 2026-12-06, sau khi xong P0 và P1-5, P1-6 (`docs/KE-HOACH-HOAN-THIEN.md`). Mục đích của tài liệu:
- chốt "sản phẩm cuối" là gì;
- liệt kê thành phần nào đã có, thành phần nào còn thiếu để thành một sản phẩm hoàn chỉnh;
- nêu việc cần làm trong thời gian còn lại.

> **Cập nhật 12-12.** Các mục 2–7 bên dưới giữ nguyên bản phân tích 12-06 để làm lịch sử; trạng thái mới ở bảng mục 6.
> Đã xong từ 12-06:
> - **S2, S3:** Reco API (Lambda + DynamoDB, IAM) và sự kiện phản hồi lên lake (`silver_corebank.reco_event`).
> - **R1:** so sánh họ mô hình, `recsys/v2/reports/corebank/compare.md`.
> - **R2:** vòng huấn luyện lại hằng tuần trên Fargate, có cổng champion / challenger và người duyệt (`docs/MLOPS.md`).
> - **S1:** portal chạy như production trên EC2 riêng, sau CloudFront + Cognito (MFA).
> - **App nhân viên mới** (React + FastAPI, `apps/web`): cùng image và cùng link với portal; link phục vụ giao diện nào là do con trỏ SSM quyết định.
> - **Trang demo "Ưu đãi cho bạn"** (kênh số) trong app web: mô phỏng app ngân hàng cho vài khách mẫu, ghi sự kiện kênh `customer_app`.
> Checklist kiểm thủ công sau khi deploy: `docs/KIEM-THU-APP.md`.

## 1. Định nghĩa sản phẩm cuối

> **FinGraph là nền tảng dữ liệu cho ngân hàng bán lẻ.** Lakehouse trên AWS cộng đồ thị tri thức có ontology.
> Nền tảng gom dữ liệu từ 12 nguồn và cung cấp ba dịch vụ thông minh cho người dùng nghiệp vụ, qua một cổng web và một API:
> 1. **Gợi ý sản phẩm tiếp theo có giải thích** (next-best-offer) cho RM, bộ phận marketing và chính khách hàng;
> 2. **Điều tra rửa tiền / cấm vận** trên đồ thị quan hệ;
> 3. **Cảnh báo gian lận thẻ theo thời gian thực.**
>
> Một trợ lý AI trả lời câu hỏi trên cùng dữ liệu, và câu trả lời nào cũng có trích dẫn kiểm chứng được.

Ba tính từ phải chứng minh được khi bảo vệ:

| Tính từ | Nghĩa cụ thể | Bằng chứng |
|---|---|---|
| **Dữ liệu lớn** | Lô và luồng cùng một lake; mở rộng bằng thêm worker, không viết lại code | 3,28 triệu node / 8,16 triệu cạnh; Kafka → ClickHouse vài giây; Glue 4 × G.2X |
| **Có ích cho doanh nghiệp** | Mức tăng mua có thể đo được; giải thích được với khách và kiểm toán; phân quyền ở tầng dữ liệu | Mức tăng mua 1,84 lần [1,20; 3,62]; 100% lý do trung thực; 17/17 kiểm tra phân quyền |
| **Có ontology thật** | Ontology là đặc tả duy nhất của danh mục sản phẩm, luật đủ điều kiện và từ vựng của agent; luật được kiểm bằng SHACL sinh từ chính ontology | Một nguồn danh mục duy nhất; agent 100% so với đối chứng 33%; KG thuần (đầy đủ, 3 seed) vượt độ phổ biến khoảng 20 điểm Hit@1; phần riêng của taxonomy chưa tách được |

## 2. Người dùng và việc họ làm

| Người dùng | Việc cần làm | Dùng gì |
|---|---|---|
| **RM (chuyên viên quan hệ khách hàng)** | Biết nên chào gì, vì sao, và vì sao không chào sản phẩm khác; ghi lại kết quả cuộc gọi | Portal: Gợi ý cho khách (RM), Khách hàng 360 |
| **Marketing / quản lý sản phẩm** | Chọn tệp khách cho chiến dịch, ước tính ROI, xem chiến dịch có hiệu quả thật không | Portal: Chiến dịch gợi ý, Giám sát gợi ý |
| **Chuyên viên AML** | Xem hàng đợi khớp cấm vận, tìm đường liên hệ giữa hai thực thể | Portal: Điều tra AML (Neptune) |
| **Chuyên viên chống gian lận** | Thấy giao dịch nghi ngờ trong vài giây; xem chất lượng luật | Grafana realtime; Portal: Gian lận thẻ |
| **Chuyên viên phân tích** | Hỏi đáp tự do, SQL có kiểm soát | Portal: Trợ lý AI, Truy vấn SQL; MCP trong Claude |
| **Khách hàng** | Xem tài khoản và ưu đãi dành cho mình, kèm lý do | Portal persona khách: Tài khoản của tôi, Ưu đãi cho bạn |
| **Kênh số** (app ngân hàng, tổng đài, email) | Lấy gợi ý theo khách, gửi lại sự kiện hiển thị / nhấp / chấp nhận | **Reco API** (12-06: có); minh hoạ bằng trang demo "Ưu đãi cho bạn" của app web và `recsys/v2/api_client.py` |
| **Data engineer** | Vận hành pipeline, theo dõi chi phí, trôi dữ liệu, nghiệm thu | Step Functions, `refresh.py`, `onto_acceptance.py`, `cost_report.py` |

## 3. Hiện trạng: đã có gì, chạy ở đâu, truy cập thế nào

| Thành phần | Chạy ở đâu | Truy cập | Vấn đề |
|---|---|---|---|
| **Portal** (Streamlit; 10 trang nội bộ + 2 trang khách) | **Máy cá nhân** (`localhost:8501`) | Profile AWS của từng persona, cần MFA | Không ai khác mở được; tắt máy là mất |
| **Grafana** (2 dashboard: realtime, lake micro-batch) | EC2 Kafka | SSM port forward 3000 | Ổn, nhưng phải chạy lệnh riêng |
| **Redpanda Console** | EC2 Kafka | SSM port forward 8080 | Chỉ cho kỹ thuật |
| **ClickHouse** (`rt.*`) | EC2 Kafka | Qua Grafana hoặc `clickhouse-client` trên máy | Không có giao diện riêng, không cần thêm |
| **Trợ lý AI** | Trong portal + MCP server stdio | Trang Trợ lý AI; `claude mcp add fingraph` | MCP chỉ chạy trên máy có code |
| **Hệ gợi ý** | CLI `recsys.v2.refresh` trên máy cá nhân | Kết quả ở gold `reco_topk` / `reco_reason`; lời chào ở S3 | **Không có endpoint phục vụ**: kênh khác phải tự đọc Athena (vài giây mỗi truy vấn) |
| **Sự kiện phản hồi gợi ý** | File `recsys/v2/events/berka.jsonl` **trên máy cá nhân** | Portal ghi vào đó | Không lên lake, không chia sẻ được, dễ lẫn dữ liệu thử |
| **Pipeline lô** | Glue + Step Functions + EventBridge | Console AWS | Ổn. Lịch sourcing corebank tắt từ 10-20 nên phải chạy tay `--source` |
| **Neptune** | Cụm theo phiên (bật / tắt) | Lambda `neptune-ops` | Đang tắt; đồ thị trên Neptune vẫn là bản 11-22 |
| **Simulator corebank** | EC2 Kafka, timer 17:00 UTC | SSM | Ổn (sau PR #26) |

**Kết luận về hiện trạng.**
- Phần dữ liệu và trí tuệ đã đủ sâu: pipeline, KG, mô hình, đánh giá.
- Phần sản phẩm còn rời rạc. Portal chạy trên laptop, hệ gợi ý không có API, phản hồi người dùng nằm trong file cục bộ.
- Hội đồng sẽ hỏi: "người dùng thật truy cập vào đâu?" và "app ngân hàng lấy gợi ý thế nào?". Hiện chưa có câu trả lời.

## 4. Kiến trúc sản phẩm cuối

```
                    ┌──────────────────────── NGƯỜI DÙNG ────────────────────────┐
                    │ RM / Marketing / AML / Phân tích / Khách     Kênh số (app, CRM)│
                    └──────┬──────────────────────────────┬────────────────────────┘
                           │ HTTPS qua SSM (1 lệnh)        │ HTTPS, ký SigV4 (IAM)
          ┌────────────────▼──────────────┐   ┌──────────▼────────────────────────┐
 ỨNG DỤNG │ FinGraph Portal  :8501        │   │ Reco API (Lambda + Function URL)   │
          │ Grafana :3000 (realtime)      │   │ GET  /v1/recommendations/{client} │
          │ Trợ lý AI (trong portal, MCP) │   │ GET  /v1/why-not/{client}/{prod}  │
          └───────┬───────────────┬───────┘   │ GET  /v1/catalog                   │
                  │ role persona  │           │ POST /v1/events                    │
                  │               │           └──────┬──────────────┬─────────────┘
 PHỤC VỤ  ┌───────▼─────┐  ┌──────▼──────┐   ┌──────▼──────┐  ┌────▼──────────────┐
          │ Athena + LF │  │ Neptune     │   │ DynamoDB    │  │ S3 landing        │
          │ (truy vấn)  │  │ (nhiều bước)│   │ reco_serving│  │ reco_events → gold│
          └───────┬─────┘  └──────▲──────┘   └──────▲──────┘  └────┬──────────────┘
                  │               │ nạp           │ đẩy khi publish │ hằng ngày
 LAKE     ┌───────▼───────────────┴───────────────┴─────────────────▼──────────────┐
          │ S3 Iceberg: bronze → silver → gold → pretrain → onto (entity/triple)   │
          │ Glue Spark · Step Functions · Lake Formation · Ontology (TBox 1.1.0)   │
          └───────▲──────────────────────────────────────────▲─────────────────────┘
 NGUỒN    12 nguồn lô (JDBC, HTTP, S3, OneDrive…)     Kafka (thẻ, realtime) → ClickHouse
```

**Nguyên tắc: tách lớp tính toán khỏi lớp phục vụ (kiến trúc lambda thu gọn).**
- **Lớp lô** (Glue, Athena, LightGBM) chấm điểm theo tháng, ghi gold.
- **Lớp phục vụ** (DynamoDB) giữ bản chấm mới nhất theo khoá `client_id`, trả lời trong vài mili-giây.
- **Lớp tốc độ** (Kafka → ClickHouse) lo gian lận thẻ.
- **Sự kiện từ kênh** quay về lake qua S3 rồi vào gold, khép vòng phản hồi bằng dữ liệu thật thay vì file cục bộ.

Đây là luận điểm dữ liệu lớn rõ nhất: mỗi lớp chọn công nghệ theo yêu cầu độ trễ và khối lượng của nó.

## 5. Danh mục endpoint cuối

### 5.1 Endpoint cho người (giao diện)

| Endpoint | Đối tượng | Xác thực | Trạng thái → việc cần làm |
|---|---|---|---|
| `http://localhost:8501` → **FinGraph Portal** | Mọi persona | Persona chọn trong portal; credential là role AWS của persona | Có, nhưng chạy trên laptop → **chuyển lên EC2** (mục 6, việc S1) |
| `http://localhost:3000` → **Grafana** (thư mục FinGraph) | Chống gian lận, quản lý | Tài khoản Grafana | Có |
| `http://localhost:8080` → Redpanda Console | Kỹ thuật | Chỉ đọc | Có |
| Claude Desktop / Claude Code + `fingraph` MCP | Phân tích nâng cao | Profile analyst | Có (máy có code) |

Cả ba cổng đều mở bằng **một lệnh** `scripts/demo.ps1 open` qua SSM port forward. Không mở cổng ra Internet, nên
không cần ALB / Cognito và không tốn thêm chi phí. Truy cập thật cho ngân hàng sẽ đi qua VPN hoặc mạng nội bộ; khi
bảo vệ, ghi rõ đó là bước triển khai sản xuất.

### 5.2 Endpoint cho máy (Reco API, mới)

Một Lambda `fingraph-dev-reco-api`, Function URL với `AuthType = AWS_IAM`, nên kênh gọi phải ký SigV4 bằng role được
cấp. Lambda đọc DynamoDB `fingraph-dev-reco-serving` (khoá `client_id`, giá trị là top-k + lý do + "vì sao không" +
`rec_uid`), ghi sự kiện vào S3.

| Phương thức + đường dẫn | Trả về / nhận | Nguồn | Ghi chú |
|---|---|---|---|
| `GET /v1/recommendations/{client_id}` | `{scored_month, model_version, variant, items:[{rank, product, label, p, expected_value, headline, reasons:[{type, text, evidence_uid}], rec_uid}]}` | DynamoDB | Nhóm holdout trả `items: []` và `holdout: true`, giữ thiết kế đo gia tăng |
| `GET /v1/why-not/{client_id}/{product}` | `{blocked:[{rule, threshold, value, text}], lower_rank:{rank, ev_gap}}` | DynamoDB | Cùng nội dung tool `why_not` của agent |
| `GET /v1/catalog` | Danh mục sản phẩm + luật từ `tbox.offers` | File trong gói Lambda | Ontology là nguồn duy nhất |
| `POST /v1/events` | `{client_id, rec_uid, event: impression\|click\|accept\|dismiss, channel, ts}` | → S3 `landing/reco_events/` | Thay file `events/berka.jsonl`; job silver nạp vào bảng `reco_event` |
| `GET /v1/health` | `{model_version, scored_month, items}` | DynamoDB | Kiểm sau mỗi lần publish |

**Vì sao không gọi Athena trực tiếp:** mỗi truy vấn mất 2–5 giây và tính tiền theo lượng quét, không hợp cho
app ngân hàng. DynamoDB on-demand với khoảng 5.000 item gần như miễn phí, độ trễ dưới 10 ms.

**Ghi DynamoDB:** `serve.publish` thêm một bước `push_serving()`: ghi đè theo `client_id`, trường `scored_month`
dùng để kiểm phiên bản. Bước này chạy ngay sau khi ghi gold và xuất lời chào.

### 5.3 Endpoint vận hành (đã có, chỉ cần ghi gọn vào tài liệu)

| Endpoint | Dùng để |
|---|---|
| Lambda `fingraph-dev-trigger` | Kích hoạt chuỗi sourcing → silver |
| Step Functions `fingraph-dev-*` | Theo dõi pipeline |
| Lambda `neptune-ops` | Truy vấn / nạp Neptune |
| `python -m recsys.v2.refresh [--source] [--gold] [--retrain]` | Một lệnh làm mới hệ gợi ý |
| S3 `_exports/reco_offers/` | Danh sách chào cho kênh lô (email, tổng đài) |
| S3 `_ops/recsys/registry/` | Kho mô hình (tái lập) |

## 6. Tính năng của hệ thống cuối, theo phân hệ

Ký hiệu: ✅ có và đã kiểm · 🟡 có nhưng cần sửa · ⬜ chưa có.

### 6.1 Nền tảng dữ liệu

| Tính năng | TT | Ghi chú |
|---|---|---|
| Sourcing 12 nguồn, cấu hình YAML, chạy theo chuỗi | ✅ | Lịch corebank đang tắt, chạy tay |
| Silver Iceberg, SCD2 / SCD4a, đối soát | ✅ | |
| Gold theo use case, pretrain chống rò rỉ thời gian | ✅ | |
| Lake Formation: che cột PII, lọc dòng theo khách | ✅ | 17/17 |
| Streaming Kafka → ClickHouse → Grafana; micro-batch xuống lake | ✅ | Bật theo phiên |
| Báo cáo chi phí (Cost Explorer, CUR) | ✅ | |
| Bảng khối lượng × thời gian × chi phí từng job | ⬜ | Luận điểm dữ liệu lớn (KE-HOACH mục 3.1) |

### 6.2 Ontology và KG

| Tính năng | TT | Ghi chú |
|---|---|---|
| TBox 1.1.0, căn chỉnh FIBO, danh mục sản phẩm + luật là nguồn duy nhất | ✅ | |
| Dựng KG bằng Spark từ mapping YAML, uid tất định, nghiệm thu O1–O10 | ✅ | 11/11 ngày 12-06 |
| Suy diễn (bao đóng vùng, sameAs) truy vết được về luật | ✅ | |
| Gợi ý và lý do là node trên KG, cùng uid với gold | ✅ | 100% khớp |
| Neptune cho truy vấn nhiều bước | 🟡 | Cần nạp lại bản 12-06 trước buổi bảo vệ |
| Luật đủ điều kiện chạy bằng SHACL (O-A) | ⬜ | Đề xuất cho đồ án |
| Đo độ phủ CQ tự động (O-D) | ⬜ | |

### 6.3 Hệ gợi ý

| Tính năng | TT | Ghi chú |
|---|---|---|
| LightGBM đa nhiệm + hiệu chỉnh + lớp chính sách (luật, cool-down, giá trị kỳ vọng) | ✅ | |
| Lý do có cấu trúc, "vì sao không", không dùng đặc trưng nhạy cảm | ✅ | |
| Đánh giá offline, công bằng, KGE, trôi, vòng phản hồi có holdout | ✅ | RECSYS-V2 mục 12–13 |
| A/B gán theo băm, holdout 10% | ✅ | |
| So sánh với họ mô hình chuẩn (lọc cộng tác, mô hình chuỗi, mô hình đồ thị) | ✅ | `reports/corebank/compare.md` (12-06) |
| Huấn luyện lại khi trôi + so champion / challenger | ✅ | Vòng hằng tuần trên Fargate, cổng so sánh + người duyệt (12-11); lịch tạm tắt tới sau demo |
| **Phục vụ qua API** (mục 5.2) | ✅ | Lambda + DynamoDB, IAM SigV4 (12-06) |
| **Sự kiện phản hồi lên lake** | ✅ | `POST /v1/events` → S3 → `silver_corebank.reco_event` (12-06) |

### 6.4 Trợ lý AI

| Tính năng | TT | Ghi chú |
|---|---|---|
| 13 tool trên KG / gold, kiểm trích dẫn bắt buộc | ✅ | |
| Persona khách: chỉ thấy dữ liệu của mình (LF) | ✅ | |
| Đánh giá nhiều lượt + đối chứng + rubric | ✅ | 18/18 so với 6/18 |
| MCP server cho Claude Desktop / Code | ✅ | |
| D09 (khách không có gợi ý tháng này) | 🟡 | Sửa truth để chấp nhận câu "không có gợi ý" |

### 6.5 Portal

| Trang | TT | Ghi chú |
|---|---|---|
| Tổng quan, Khách hàng 360, Điều tra AML, Gian lận thẻ, Truy vấn SQL, Trợ lý AI | ✅ | |
| Gợi ý cho khách (RM), Chiến dịch, Giám sát, Đánh giá mù (pilot) | ✅ | Có `FINGRAPH_RECO_API_URL` thì sự kiện ghi qua Reco API và đọc từ `reco_event` |
| Khách: Tài khoản của tôi, Ưu đãi cho bạn | ✅ | |
| `page_mbd_reco` (khách MBD) | 🟡 | Có hàm nhưng không còn trong menu: xoá, hoặc ghi rõ là phần cũ |
| Chạy trên máy chủ, không phụ thuộc laptop | ✅ | EC2 t4g.small, CloudFront + Cognito MFA (12-07 / 12-10) |
| Trợ lý AI ẩn khách nhóm đối chứng (dùng chung `StaffTools` với app web) | ✅ | 12-12 |
| **App nhân viên React + FastAPI** (`apps/web`): tư vấn khách, trợ lý, chiến dịch, rủi ro, vòng đời mô hình (gồm báo cáo đánh giá / độ lệch) | ✅ code, ⬜ chuyển link | Chờ apply hạ tầng PR #43 rồi `portal.ps1 ui web` |
| **Trang demo "Ưu đãi cho bạn"** (kênh số, app web) | ✅ code | Chỉ khách mẫu (`FINGRAPH_DEMO_CLIENTS`); không lộ xác suất, câu mở lời của RM hay "vì sao không" |

## 7. Việc cần làm (thứ tự theo hạn)

Hạn 1: **báo cáo môn Hệ gợi ý sau khoảng 2 tuần.** Hạn 2: bảo vệ đồ án.

| Mã | Việc | Phục vụ | Công | Phụ thuộc |
|---|---|---|---|---|
| **R1** | So sánh với họ mô hình chuẩn: ItemKNN / ALS, mô hình chuỗi (GRU4Rec rút gọn hoặc Markov), LightGCN trên đồ thị khách–sản phẩm; cùng tập test thời gian | Môn gợi ý | 2–3 ngày | Không |
| **R2** | Huấn luyện lại vì trôi 2023-04: `refresh --retrain`, so champion / challenger, chỉ thăng hạng khi tốt hơn | Môn gợi ý | 0,5 ngày | Không |
| **S2** | **Reco API**: DynamoDB serving + Lambda Function URL (5 endpoint), `push_serving()` khi publish, test hợp đồng JSON | Môn gợi ý + đồ án | 2 ngày | Terraform (MFA) |
| **S3** | **Sự kiện qua API**: `POST /v1/events` → S3 → silver `reco_event`; portal và `online.py` đọc bảng này; bỏ file jsonl | Môn gợi ý + đồ án | 1 ngày | S2 |
| **S1** | Portal chạy trên EC2 Kafka (systemd), role máy assume các role persona; `scripts/demo.ps1 open` mở 8501 / 3000 / 8080 | Đồ án (demo) | 1 ngày | Terraform (MFA): trust policy persona |
| R3 | Slide + báo cáo môn | Môn gợi ý | 2 ngày | R1, R2, S2 |
| O1 | SHACL cho luật đủ điều kiện (O-A): "vì sao không" sinh từ ontology | Đồ án | 2 ngày | Không |
| O2 | Độ phủ CQ tự động (O-D) | Đồ án | 1 ngày | Không |
| B1 | Bảng khối lượng × thời gian × chi phí; thời gian dựng đồ thị theo số nguồn | Đồ án | 1 ngày | Không |
| D1 | Nạp Neptune bản 12-06; sửa D09; dọn `page_mbd_reco`; cập nhật ARCHITECTURE-ROLES, AI-AGENT | Đồ án | 0,5 ngày | |

**Lịch đề xuất.**
- **Tuần 1:** R2 → R1 → S2 → S3. Hết tuần này, hệ gợi ý thành sản phẩm có API, có sự kiện thật, có so sánh mô hình.
- **Tuần 2:** R3 (báo cáo môn), S1, rồi O1, O2, B1, D1 cho đồ án.

## 8. Tiêu chí "xong" của sản phẩm cuối

1. Một người khác, có quyền IAM được cấp, mở được portal và Grafana bằng một lệnh mà không cần máy của tác giả.
2. `curl` có ký SigV4 tới `/v1/recommendations/874` trả về gợi ý kèm lý do trong dưới 300 ms, và `rec_uid` có trên KG.
3. Một cú nhấp "Chấp nhận" trên portal hoặc qua API xuất hiện trong `silver.reco_event` ở lần chạy kế tiếp, và
   trang Giám sát đếm được nó.
4. Bảng so sánh mô hình có ít nhất 3 họ thuật toán chuẩn, cùng tập test thời gian, có khoảng tin cậy.
5. Một lệnh `refresh` chạy toàn bộ: sourcing → gold → chấm → publish → DynamoDB + S3 → báo cáo trôi.
6. Kịch bản demo (`KICH-BAN-DEMO.md`) đi hết ba luồng (gợi ý, AML, gian lận) trên các endpoint ở mục 5.

## 9. Quyết định cần chốt

| Câu hỏi | Đề xuất | Phương án khác |
|---|---|---|
| Portal chạy ở đâu? | **Đổi sau review 12-06 (E2):** máy riêng t4g.small, role máy = persona analyst duy nhất (khoá persona khi deploy), truy cập bằng SSM port forward; kênh khách đi qua Reco API. Đặt chung máy Kafka bị bỏ: máy phải giữ credential của mọi persona và ai mở được SSM là chọn được persona bất kỳ | ALB + Cognito + HTTPS công khai: khoảng 20 USD/tháng |
| Reco API lưu ở đâu? | DynamoDB on-demand | Đọc file JSON trên S3 theo khách: rẻ, đơn giản, nhưng không truy vấn được |
| Xác thực API? | IAM (SigV4): không cần quản lý khoá | API key qua API Gateway: dễ demo bằng `curl` hơn |
| Mô hình so sánh nào? | ALS + ItemKNN + LightGCN + Markov | Thêm SASRec nếu còn thời gian |

## 10. Hai đối tượng người dùng, hai cơ chế danh tính (B3, chỉ thiết kế)

| | Nhân viên nội bộ (RM, analyst, AML, DE) | Khách hàng thật (app, web) |
|---|---|---|
| Danh tính | IAM: role persona, assume qua SSO / MFA | IdP: Amazon Cognito user pool (hoặc IdP của ngân hàng) cấp JWT |
| Kênh | Portal (máy nội bộ, SSM), Athena, MCP | App → **API Gateway HTTP API + JWT authorizer** → Lambda Reco API |
| Lọc dữ liệu | **Lake Formation**: che cột PII, lọc dòng theo persona, ở tầng lưu trữ | API lấy `client_id` từ **claim của JWT** (không nhận từ đường dẫn); DynamoDB đọc đúng partition `client_id` |
| Mở rộng | Vài chục persona: ổn | Hàng triệu khách: không tạo role IAM hay data cell filter cho từng khách |

**Hiện trạng demo.** Mỗi khách demo là một role IAM cộng một data cell filter Lake Formation cho mỗi cặp khách × bảng
(`setproduct(customers, tables)`). Cách này chỉ dùng được với vài khách. Lake Formation không lọc dòng động theo thuộc tính
phiên đăng nhập.

**Đường lên sản xuất.**
- Giữ Lake Formation cho người dùng nội bộ.
- Kênh khách chỉ đọc qua API. Trong Lambda, `client_id` lấy từ `requestContext.authorizer.jwt.claims`, giống cách
  `CUSTOMER_ROLES` hiện ánh xạ role sang `client_id`.
- Function URL với `AWS_IAM` giữ cho gọi giữa các dịch vụ (CRM backend ký SigV4). App di động không ký SigV4 được, nên
  cần API Gateway.

