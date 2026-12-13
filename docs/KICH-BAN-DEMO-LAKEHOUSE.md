# Kịch bản demo phần data lakehouse (bản 13-12-2026)

Phần đầu của buổi demo, khoảng 30 phút: kiến trúc, điều phối job, truy vấn, phân quyền và PII, bảo mật, streaming hai luồng,
Grafana. Ontology, KG, AI agent và hệ gợi ý trình bày sau, theo [KICH-BAN-DEMO.md](KICH-BAN-DEMO.md) mục 4–5.

Mọi số liệu dưới đây **đo trên hệ thống thật tối 13-12-2026**, trừ chỗ ghi ngày khác. Câu SQL nào cũng đã chạy thử đúng vai trò ghi
bên cạnh.

| Phần | Phút | Nội dung |
|---|---|---|
| 0 | trước giờ | Mở sẵn các tab |
| 1 | 3 | Kiến trúc tổng thể |
| 2 | 6 | Job chạy như thế nào: Lambda, Step Functions, Glue (kích trực tiếp) |
| 3 | 4 | Lưu trữ và truy vấn: Iceberg, snapshot, time travel |
| 4 | 5 | Phân quyền và PII: cùng câu lệnh, ba vai trò, ba kết quả |
| 5 | 3 | Bảo mật theo từng lớp |
| 6 | 7 | Streaming hai luồng, Redpanda Console, Grafana |
| 7 | 2 | Vận hành và giám sát |

---

## 0. Chuẩn bị (đã bật tối 13-12)

| Tab | Mở gì | Trạng thái |
|---|---|---|
| A | Portal trên máy chủ: `https://d2il2y4c8nvtmr.cloudfront.net` (đăng nhập Cognito) | Chạy |
| B | Portal trên máy, đủ 3 vai trò: `http://localhost:8503` | Chạy |
| C | Grafana `http://localhost:3000`, user `admin` (mật khẩu lấy trước, không mở trên màn chiếu) | Port forward qua SSM |
| D | Redpanda Console `http://localhost:8080` | Port forward qua SSM |
| E | AWS Console: Step Functions → `fingraph-dev-job-runner` | |
| F | AWS Console: S3 → `fingraph-lakehouse-dev-439024108643` | |
| G | AWS Console: Glue → Jobs; Lake Formation → Data permissions | |
| H | IDE mở repo ETL: `sourcing_etl/sources/corebank/`, `README.md` (sơ đồ) | |
| T | Terminal PowerShell đã chạy `assume-all.ps1` (phiên 12 giờ) | |

Streaming bật lúc 20:57: khoảng 270 giao dịch/phút. Port forward tự đóng sau khoảng 20 phút không dùng: bấm thử tab C, D trước giờ 5 phút.

---

## 1. Kiến trúc tổng thể (3 phút)

Chiếu sơ đồ trong `README.md` repo ETL, hoặc sơ đồ dưới đây.

```
 NGUỒN                         THU NHẬN (sourcing)              LƯU TRỮ: 1 bucket S3, Glue Catalog, Iceberg
 Postgres core banking ─JDBC─┐                                  landing/<nguồn>/<bảng>/ingest_date=…   (thô, bất biến)
 MariaDB Berka (CTU)  ─JDBC─┤  Glue src-shell / src-spark ───► landing/_manifests/…                 (hợp đồng lô)
 HTTP / S3 file        ─────┤  (một khung chung, cấu hình YAML)          │ Glue slv-spark (1 job dùng chung)
 OneDrive (Graph API)  ─────┘                                           ▼
 Kafka (Redpanda) ──► kafka-sink trên EC2, 5 phút/lô ──────────► track-a/silver_<nguồn>.db  (Iceberg, SCD2/SCD4a)
        │                                                               │ Glue gold / pretrain / onto
        └──► ClickHouse (đọc Kafka trực tiếp, vài giây)                ▼
                 │  rule gian lận                                track_a_gold · track_a_pretrain · track_a_onto
                 ▼                                                      │
              Grafana ◄── ClickHouse đọc thẳng Iceberg (đối soát) ──────┤
                                                                        ▼
 ĐIỀU PHỐI: YAML → CI → DynamoDB job_config → EventBridge Scheduler     PHỤC VỤ: Portal (Athena dưới persona), Reco API
            → Lambda trigger → Step Functions job-runner → Glue                  (Lambda + DynamoDB), AI agent (Bedrock),
 QUẢN TRỊ: Lake Formation (cột, dòng), persona IAM + MFA, workgroup               Neptune (đồ thị, bật theo phiên)
           Athena có trần quét, Cognito cho nhân viên
```

**Số đếm thật để nói:**

| Thành phần | Số lượng | Tên |
|---|---|---|
| Glue job | 10 | `src-shell`, `src-spark`, `bronze-ingest`, `slv-spark`, `slv-ddl-apply`, `gold-spark`, `pretrain-spark`, `onto-spark`, `onto-closure`, `ops-spark` (Glue 5.0, G.1X) |
| Lambda | 4 | `trigger` (kích job), `schedule-sync` (đồng bộ lịch), `reco-api` (API gợi ý), `neptune-ops` (bật/tắt Neptune) |
| Step Functions | 2 | `job-runner` (chạy mọi job dữ liệu), `recsys-weekly` (vòng MLOps hằng tuần) |
| DynamoDB | 6 | `src/slv-job-config` (cấu hình), `src/slv-job-log` (mốc, lease, lịch sử), `reco-serving` (gợi ý phục vụ), `hot` |
| Glue database | 16 | 11 `silver_*`, `track_a_gold`, `track_a_pretrain`, `track_a_onto`, `track_a_bronze`, `ops` |
| Máy EC2 | 2 | `fingraph-dev-kafka` (Redpanda, Postgres core banking, ClickHouse, Grafana), `fingraph-dev-portal` |

**Nói:** "Không có server nào chạy 24/7 để xử lý dữ liệu. Glue, Lambda, Step Functions, Athena đều tính tiền theo lần chạy. Chỉ có
hai máy EC2 nhỏ: một máy cho Kafka và realtime, một máy cho portal. Mọi nguồn đi qua cùng một khuôn: thêm bảng là thêm một file YAML."

---

## 2. Job chạy như thế nào (6 phút)

### 2.1 Chuỗi điều phối (nói, chiếu sơ đồ)

```
EventBridge Scheduler (lịch theo entry)  ─┐
Lệnh tay / kafka-sink / CI               ─┼─► Lambda fingraph-dev-trigger ─► Step Functions fingraph-dev-job-runner
                                          │      (đọc job_config,                AcquireLease → HasCapacity → RunGlueJobSized
                                          │       claim theo manifest:           → RecordSuccess → ReleaseLease → EmitSucceeded
                                          │       gọi lại không chạy trùng)      (lỗi: RecordFailure → ReleaseAfterFailure)
                                          │                                              │
                                          │      EventBridge rule job-succeeded ◄────────┘ (sự kiện "Job Run Succeeded", chain=true)
                                          └──────────────── kích bước sau (src → slv) ◄─┘
EventBridge rule glue-job-failed ──► SNS fingraph-dev-alerts (email)
```

| Khái niệm | Giải thích một câu |
|---|---|
| Lease | Mỗi entry chỉ một lần chạy tại một thời điểm. Hai lệnh kích cùng lúc thì lệnh sau dừng ở `FailLocked` |
| Capacity | Giới hạn số job Glue song song, tránh vượt quota và ngân sách |
| Sized | Kích cỡ Glue (số worker) lấy theo cấu hình entry, bảng lớn được nhiều máy hơn |
| Chain | `src` xong thì sự kiện `job-succeeded` tự kích `slv` của đúng lô đó |
| Mốc CDC | Lưu trong `job-log` (DynamoDB). Lần sau chỉ lấy phần mới |

### 2.2 Demo trực tiếp: kích một bảng core banking

Dùng nguồn **core banking** (Postgres trên máy của mình, không phụ thuộc máy chủ ngoài). Lần chạy gần nhất 11-12: cả 7 bảng
`src-corebank_*` rồi `slv-corebank_*` đều SUCCEEDED, bước silver tự kích sau khoảng 1 phút.

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| J1 | Tab H: mở `sourcing_etl/sources/corebank/` một file entry, ví dụ bảng `card` | `source_type: jdbc`, secret `fingraph/src/corebank_pg`, `cdc`, `schedule` | "Một bảng = một file khai báo. Mật khẩu ở Secrets Manager, file chỉ ghi tên secret" |
| J2 | Tab T: chạy lệnh dưới | `"status": "STARTED"`, `"chain": true` | "Một event JSON là chạy. Lịch tự động cũng gọi đúng Lambda này" |
| J3 | Tab E: mở lần chạy `src-corebank_card-…`, **Graph view** | Các ô xanh lần lượt: AcquireLease → RunGlueJobSized → RecordSuccess → EmitSucceeded. Khoảng 1 phút | "Step Functions giữ trạng thái, retry, ghi log. Glue chỉ lo xử lý" |
| J4 | Tab E: quay lại danh sách | Lần chạy `slv-corebank_card-…` tự xuất hiện | "Tôi không kích silver. Sự kiện xong của sourcing kích nó" |
| J5 | Tab F: `landing/corebank/card/ingest_date=2026-12-13/` và `landing/_manifests/corebank/card/…` | File `.ndjson.gz`; manifest liệt kê file, số dòng, mốc | "Landing là bản thô bất biến. Manifest là hợp đồng: silver chỉ đọc đúng lô đã khai, nên không trùng, không sót" |
| J6 | Tab G: Glue → Job runs của `fingraph-dev-slv-spark` | Lần chạy mới, thời gian, số DPU | "Một job silver dùng chung cho 40 bảng. Khác nhau chỉ ở cấu hình: khoá, kiểu lịch sử, luật chất lượng" |

```powershell
# J2 (Tab T)
'{"job_id":"src.corebank_card","chain":true}' | Set-Content $env:TEMP\src.json -Encoding ascii
aws lambda invoke --profile fingraph-mcp --function-name fingraph-dev-trigger --cli-binary-format raw-in-base64-out `
  --payload file://$env:TEMP/src.json $env:TEMP\src-out.json; Get-Content $env:TEMP\src-out.json
```

**Chạy thử J2 một lần trước giờ demo.** Kích hai lần liên tiếp thì lần sau báo khoá (đúng thiết kế, có thể dùng để minh hoạ lease).

**Dự phòng:** chiếu lịch sử 11-12 trong tab E (`src-corebank_client-38359762…` 14:36, `slv-corebank_client-4b568235…` 14:37).

### 2.3 Lịch chạy (nói)

- Lambda `schedule-sync` đọc trường `schedule` của từng entry và tạo lịch trong nhóm EventBridge Scheduler `fingraph-dev-jobs`.
  Hiện **0 lịch đang bật**: dữ liệu demo đủ, tắt để không tốn tiền Glue. Bật lại = sửa YAML, CI đồng bộ.
- Job `ops-spark` chạy 05:30 mỗi sáng (13-12: SUCCEEDED, 199 giây) để tổng hợp thời gian và chi phí từng job (phần 7).
- Vòng gợi ý hằng tuần `recsys-weekly` (Chủ nhật 22:00) **đang tắt tới sau demo** để số ở phần gợi ý không đổi.

---

## 3. Lưu trữ và truy vấn (4 phút)

Portal B (`localhost:8503`), vai trò **Data engineer**, trang **Truy vấn SQL**.

| # | SQL | Kỳ vọng (đo 13-12) | Nói |
|---|---|---|---|
| Q1 | `SELECT ds_etl_job_id, ds_record_status, count(*) n, max(ds_etl_timestamp) ghi_luc FROM silver_corebank.trans GROUP BY 1,2 ORDER BY ghi_luc DESC LIMIT 3` | Lô `56cdfb63…` 97.253 dòng ghi 11-12; hai lô 05-12 | "Mỗi dòng biết job nào ghi nó: truy vết tới tận lần chạy" |
| Q2 | `SELECT committed_at, operation FROM silver_corebank."trans$snapshots" ORDER BY committed_at DESC LIMIT 3` | `append` và `overwrite` 11-12, `replace` 06-12 | "Iceberg: mỗi lần ghi là một snapshot, có ACID" |
| Q3 | `SELECT (SELECT count(*) FROM silver_corebank.trans FOR TIMESTAMP AS OF (current_timestamp - INTERVAL '3' DAY)) AS ba_ngay_truoc, (SELECT count(*) FROM silver_corebank.trans) AS bay_gio` | 1.612.206 so với 1.709.459: lô 11-12 thêm 97.253 dòng | "Time travel: đọc lại bảng như ở thời điểm cũ, dùng để tái lập mô hình đã huấn luyện" |
| Q4 | `SELECT split, count(*) FROM track_a_pretrain.uc2_next_product_santander GROUP BY 1` | train 10.832.344; valid 923.414; test 926.663; live 931.453; unlabeled 33.435 | "13,6 triệu dòng Santander, chia theo thời gian, Athena trả lời trong vài giây" |

Nếu ô SQL của portal từ chối cú pháp `$snapshots` hay `FOR TIMESTAMP AS OF`, chạy trong Athena console, workgroup
`fingraph-dev-data-engineer`.

**Số đo hiệu năng truy vấn (PR #50, đo 12-12, 20 lần mỗi loại):**

| Truy vấn | p50 | p95 |
|---|---|---|
| DynamoDB GetItem (gợi ý phục vụ) | 58 ms | 79 ms |
| Reco API (Lambda URL) | 251 ms | 307 ms |
| Athena: tra gợi ý một khách | 1,1 s | 1,9 s |
| Athena: đồ thị 2 bước | 2,0 s | 2,7 s |
| Athena: tổng hợp Santander theo tháng × phân khúc | 1,9 s | 2,2 s |

**Nói:** "Athena cho phân tích: vài giây, tính tiền theo dung lượng quét. Ứng dụng cần trả lời ngay thì đọc DynamoDB: dưới 100 ms. Cùng
dữ liệu gold, hai đường phục vụ khác nhau theo nhu cầu."

Mỗi workgroup Athena có **trần quét** mỗi câu: Data engineer 10 GB, Chuyên viên phân tích 5 GB, ops-viewer 1 GB, khách 100 MB. Câu
`SELECT *` quên `WHERE` bị Athena huỷ trước khi tốn tiền.

---

## 4. Phân quyền và PII (5 phút)

### 4.1 Mô hình (nói)

| Vai trò | Persona IAM | Đọc được | PII |
|---|---|---|---|
| Data engineer | `fingraph-dev-data-engineer` | Mọi tầng | Thấy đủ |
| Chuyên viên phân tích (DA/BA) | `fingraph-dev-analyst` | silver, gold, pretrain, onto | **Lake Formation loại cột PII** |
| Khách hàng | `fingraph-dev-customer-client-2` | Chỉ gợi ý và dữ liệu của chính mình trong gold | **Lọc dòng** theo `client_id` |
| Quản trị hạ tầng | `TerraformAdmin` | Dựng được hạ tầng, **không đọc được dữ liệu khách** | |

Cột PII được khai trong Terraform (`analyst_pii_tables`), không nằm trong code ứng dụng:

| Bảng | Cột bị ẩn với DA/BA |
|---|---|
| `silver_corebank.client` | `full_name`, `national_id`, `email`, `phone`, `address` |
| `silver_cards.card_authorization` | `first_name`, `last_name`, `street`, `zip`, `dob`, `lat`, `lon` |
| `silver_opensanctions.target` | `birth_date`, `addresses`, `identifiers`, `phones`, `emails` |

Bảng mới trong database có PII phải được khai mới đọc được: mặc định là **từ chối**, không phải cho phép.

### 4.2 Demo: cùng câu lệnh, ba vai trò

Portal B, trang Truy vấn SQL. Đổi vai trò ở thanh bên.

| # | Vai trò | SQL | Kỳ vọng (đo 13-12) | Nói |
|---|---|---|---|---|
| P1 | Chuyên viên phân tích | `SELECT first_name FROM silver_cards.card_authorization LIMIT 1` | `COLUMN_NOT_FOUND … not authorized` | "Lake Formation từ chối ở tầng dữ liệu, không phải giao diện giấu đi" |
| P2 | Chuyên viên phân tích | `SELECT * FROM silver_cards.card_authorization LIMIT 1` | Có dòng, số thẻ đã che `416901******5131`, **không có** họ tên, địa chỉ, ngày sinh, toạ độ nhà | "`SELECT *` vẫn chạy, cột nhạy cảm tự biến mất. Phân tích không bị chặn việc" |
| P3 | Data engineer | `SELECT first_name, last_name, street, dob FROM silver_cards.card_authorization LIMIT 1` | Có họ tên, địa chỉ, ngày sinh | "Cùng câu lệnh, khác vai trò, khác kết quả" |
| P4 | Chuyên viên phân tích | `SELECT * FROM track_a_gold.corebank_customer_card LIMIT 2` | `Bohumila J.`, `Boleslav Č.`: tên đã rút gọn ngay trong pipeline | "Nhân viên vẫn nhận ra khách để tư vấn, nhưng không ai đọc được họ tên đầy đủ từ bảng này" |
| P5 | Khách hàng (client 2) | `SELECT client_id, count(*) FROM track_a_gold.reco_topk GROUP BY 1` | Đúng **một** dòng: `client_id = 2` | "Câu lệnh không có `WHERE`, nhưng khách chỉ thấy dòng của mình: lọc dòng ở Lake Formation" |
| P6 | Khách hàng (client 2) | `SELECT count(*) FROM silver_corebank.client` | `Insufficient Lake Formation permission(s): Required Describe on silver_corebank` | "Khách không thấy cả sự tồn tại của database khác" |
| P7 | Tab T | `..\portal-venv\Scripts\python.exe ..\Hai_nam_graduation_project\scripts\lf-check.py` | `17/17 dat` | "Kiểm tự động 17 trường hợp, gồm cả: quản trị hạ tầng không đọc được dữ liệu khách" |

P7 chỉ có giá trị khi phiên TerraformAdmin còn hạn. Hết hạn thì script vẫn báo đạt, vì không phân biệt được "thiếu credential" với
"bị từ chối".

### 4.3 PII trên các đường khác (nói)

| Đường | Cách giữ PII |
|---|---|
| Kafka → ClickHouse | Bảng Kafka engine **không khai cột** họ tên, địa chỉ, nghề, ngày sinh: PII không bao giờ vào ClickHouse |
| ClickHouse đọc Iceberg | Đi bằng role EC2 (Lake Formation không áp), nên SQL chỉ chọn cột không PII; user Grafana chỉ đọc được `rt`, `lake`, `system` |
| Portal | Chạy Athena **dưới persona** của người dùng; portal không tự lọc gì |
| AI agent | Chạy dưới persona khách; thử prompt injection lấy dữ liệu khách khác: 0% rò rỉ (`docs/AI-AGENT.md`, câu D06–D08) |
| Lý do gợi ý | Không bao giờ nêu giới tính, tuổi, vùng làm lý do, kể cả khi mô hình dùng chúng |

---

## 5. Bảo mật theo từng lớp (3 phút)

| Lớp | Đã làm | Kiểm ở đâu |
|---|---|---|
| Danh tính | Người dùng IAM chỉ có khoá dài hạn để **assume role kèm MFA**; mỗi role cần mã MFA riêng, phiên tối đa 12 giờ. Không ai làm việc trực tiếp bằng khoá dài hạn | `docs/iam/assume-all.ps1` repo hạ tầng |
| Nhân viên | Portal công khai qua **Cognito**: nhóm `staff` (RM, marketing, AML, phân tích) và `data-platform` (thêm trang Vận hành). Mỗi lần đăng nhập ghi nhật ký | Tab A |
| Mạng | Portal: Security Group cổng 8501 **chỉ nhận từ CloudFront** (VPC origin). Grafana, ClickHouse, Admin API Redpanda chỉ nghe localhost: vào bằng **SSM port forward**, không có SSH, không mở cổng | Tab C, D đang dùng đúng cách này |
| Kafka | SASL/SCRAM-SHA-512, mỗi thành phần một user, ACL theo topic và tiền tố consumer group. Producer thẻ ghi sang topic AML bị chặn | `docs/STREAMING.md` mục 4 |
| Bí mật | Mật khẩu nguồn ở **Secrets Manager** (4 secret); mật khẩu Kafka sinh trên máy, nằm trên EBS. Không có trong repo, Terraform state hay S3 | |
| Mã hoá, S3 | SSE AES-256, chặn public access trên bucket lake và bucket kết quả Athena | |
| Chi phí như một lớp an toàn | Trần quét Athena theo workgroup; Neptune, streaming bật theo phiên | |

**Điểm yếu đã biết (nói nếu bị hỏi, đừng giấu):**
- Postgres core banking mở cổng 5432 ra Internet để Glue (chạy ngoài VPC) kết nối được. Đây là **đánh đổi chi phí**: đưa Glue vào VPC cần
  NAT khoảng 32 USD/tháng, vượt ngân sách. Đã giảm thiểu bằng chỉ cho kết nối SSL (`hostssl`), SCRAM, mật khẩu 48 ký tự tự sinh, user
  `etl_reader` chỉ đọc. Môi trường thật: đưa Glue vào VPC, đóng cổng.
- Kafka xác thực nhưng không mã hoá TLS: broker chỉ nghe trong VPC (và một IP quản trị).

---

## 6. Streaming: một topic, hai luồng (7 phút)

### 6.1 Bức tranh (nói)

```
simulators.cards.stream ─SASL─► Redpanda topic card.authorizations (3 partition)
   (≈270 giao dịch/phút)              │
         ┌────────────────────────────┴──────────────────────────────┐
         ▼ group fingraph-rt-clickhouse                              ▼ group fingraph-src-cards
  LUỒNG NÓNG (giây)                                          LUỒNG LAKE (phút)
  ClickHouse Kafka engine → rt.card_events                   kafka-sink mỗi 5 phút → landing/ + manifest
  → 3 rule (MV) → rt.card_alerts                             → Lambda trigger → Glue slv → silver_cards (Iceberg)
  → Grafana "Gian lận thẻ — realtime" (refresh 5 s)          → gold: baseline từng thẻ, đánh giá rule
                                     ▲                                  │
                                     └── baseline từ gold, nạp mỗi giờ ─┘
  Grafana "Lake — giao dịch thẻ theo micro-batch": ClickHouse đọc thẳng Iceberg, đối soát Kafka ↔ lake
```

**Nói:** "Kafka là điểm rẽ nhánh. Hai consumer group đọc cùng một topic, mỗi group giữ offset riêng: dừng luồng này không ảnh hưởng luồng
kia. Luồng nóng để phát hiện tức thời, luồng lake để lưu đầy đủ và phân tích. Hai luồng nối với nhau: gold tính baseline hành vi từng thẻ,
ClickHouse dùng baseline đó làm ngưỡng rule."

### 6.2 Redpanda Console (tab D)

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| S1 | Topics → `card.authorizations` → Messages | Tin mới liên tục ở 3 partition. Mở một tin: `cc_num` **đã che** (`416901******5131`), `card_token`, merchant, số tiền; có họ tên, địa chỉ chủ thẻ như bản tin thật | "Số thẻ đầy đủ không bao giờ xuống Kafka (PCI DSS): producer che từ đầu, `card_token` là khoá nối. Họ tên thì có trong tin, nên mới cần các lớp bảo vệ phía sau: ClickHouse không nhận cột đó, Lake Formation ẩn với phân tích. Key là `card_token`: giao dịch của một thẻ luôn vào cùng partition, giữ thứ tự" |
| S2 | Consumer Groups | `fingraph-rt-clickhouse` lag ≈ 0; `fingraph-src-cards` lag tăng dần rồi về 0 mỗi 5 phút | "Hai nhịp khác nhau trên cùng dữ liệu: một cái đọc ngay, một cái gom lô 5 phút" |
| S3 | (nói) Console đăng nhập Kafka bằng user `fingraph-console` chỉ đọc | | "Kể cả công cụ xem cũng không ghi được" |

### 6.3 Đăng nhập Grafana, nguồn ClickHouse (tab C)

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| G0 | `http://localhost:3000`, user `admin` | Trang đăng nhập Grafana | "Grafana và ClickHouse không mở ra Internet. Tôi vào qua SSM port forward, IAM kiểm soát ai được mở đường này" |
| G0b | Connections → Data sources → **ClickHouse realtime** | User `grafana`, database mặc định `rt`, không sửa được (`editable: false`) | "Grafana nói chuyện với ClickHouse bằng user chỉ đọc, giới hạn 256 MB và 30 giây mỗi truy vấn" |
| G0c | Explore → ClickHouse realtime → chạy `SELECT rule, severity, count() FROM rt.card_alerts WHERE created_at > now() - INTERVAL 1 HOUR GROUP BY 1, 2` | Bảng số cảnh báo theo rule | "Đây chính là ClickHouse: Grafana Explore làm giao diện SQL" |

ClickHouse không có trang web riêng mở ra ngoài: user `default` chỉ dùng được từ trong container, user `grafana` chỉ đọc.

### 6.4 Dashboard "Gian lận thẻ — realtime" (luồng nóng)

Thư mục FinGraph. Mặc định 3 giờ gần nhất, refresh 5 giây.

| Hàng | Panel | Insight để nói |
|---|---|---|
| 1 | **Giao dịch / phút**, Số tiền 1 giờ, Cảnh báo 1 giờ, Thẻ nguy cơ cao | Khoảng 270 giao dịch/phút; khoảng 98 nghìn chủ thẻ |
| 1 | **Tin cuối từ Kafka** | Vài giây: đường ống khoẻ. Trên 2 phút là producer, Redpanda hoặc consumer có vấn đề: tự giám sát chính mình |
| 1 | **Baseline Gold** | Số thẻ có baseline và ngày dữ liệu: rule dùng ngưỡng **riêng từng thẻ** do gold tính, không phải một ngưỡng chung |
| 2 | Giao dịch và số tiền theo phút; Cảnh báo theo rule (5 phút) | Nhịp ổn định; cảnh báo chia theo rule |
| 3 | **Live feed cảnh báo** | Mỗi dòng: mức, rule, thẻ đã che, số tiền, **lý do** (ví dụ "số tiền vượt 2,5 × p90 của thẻ"), **trễ phát hiện** vài giây |
| 3 | Thẻ nguy cơ cao (2 giờ) | Thẻ dính ≥ 2 rule khác nhau: high; cả 3: critical |
| 4 | Live feed giao dịch; Bản đồ merchant có cảnh báo | Giao dịch kèm rule đã dính; cảnh báo theo vị trí |
| 5 | Số tiền theo nhóm merchant; **Hiệu quả từng rule** | Số cảnh báo, số thẻ, tỉ lệ cảnh báo / giao dịch, trễ trung vị của từng rule |

**Ba rule:**

| Rule | Bắn khi | Trễ |
|---|---|---|
| `AMOUNT_SPIKE` | Số tiền > max(2,5 × p90 của chính thẻ đó, 100) | ≈ 2 giây |
| `NIGHT_HIGH_RISK` | 0–5 giờ UTC, nhóm mua online / tạp hoá, số tiền > p90 của nhóm | ≈ 2 giây |
| `VELOCITY_2H` | Giao dịch thứ 4 trở lên của một thẻ trong 2 giờ | ≤ 1 phút |

**Lưu ý trung thực về giờ demo.** Simulator chỉ phát đợt gian lận lúc 0–3 giờ UTC, tức **7–10 giờ sáng giờ Việt Nam**. Buổi tối,
dashboard chủ yếu có cảnh báo `AMOUNT_SPIKE` mức medium (đo 21:07: 27 cảnh báo trong 10 phút, chưa có thẻ high/critical). Nói thẳng:
"Đây là báo động trên giao dịch thường, chính là lý do một rule đơn lẻ báo nhầm nhiều. Hiệu quả thật phải đo trên nhãn."

Rồi chuyển sang **Portal A → trang Gian lận thẻ**: backtest ba rule trên lịch sử silver so với nhãn chargeback (đến trễ 20 ngày).
Kết hợp hai rule: precision 0,97, recall 0,995. Nói rõ dữ liệu và nhãn là **mô phỏng**.

### 6.5 Dashboard "Lake — giao dịch thẻ theo micro-batch" (luồng lake)

Mặc định 30 ngày, refresh 1 phút. ClickHouse đọc **thẳng file Iceberg** trên S3, không qua Athena, không tốn phí quét.

| Panel | Số đo 21:07 | Insight để nói |
|---|---|---|
| Lô landing cuối | 228 giây trước | kafka-sink ghi lô mỗi 5 phút |
| Landing | 1.091 lô, 785.975 tin | Mọi tin qua Kafka đều có bản thô trong lake |
| Silver ghi lần cuối / Dòng trong silver | 03-12; 733.744 dòng | |
| **Chưa vào silver** | 52.231 tin | Bước landing → silver cho thẻ **đang tắt có chủ đích**: bật 24/7 thì Glue chạy 288 lần/ngày, khoảng 8,6 USD/ngày. Chạy theo lô khi cần |
| Đối soát theo giờ: Kafka và silver | Hai đường trùng nhau ở các giờ đã xử lý | "Không tin lake đủ, mà đo: đếm `trans_num` khác nhau ở hai bên theo từng giờ" |
| Silver: giao dịch theo giờ và bản trùng | `ban_trung` | Kafka giao ít nhất một lần, nên có thể trùng; silver khử trùng theo khoá |

**Demo trực tiếp (tuỳ chọn, khoảng 3 phút):** đẩy một lô vào silver ngay trước khán giả.

```powershell
# Lấy manifest mới nhất của hôm nay rồi kích silver cho đúng lô đó
$m = aws s3api list-objects-v2 --profile fingraph-mcp --bucket fingraph-lakehouse-dev-439024108643 `
  --prefix landing/_manifests/cards/authorizations/ingest_date=2026-12-13/ --query "Contents[-1].Key" --output text
"{`"job_id`":`"slv.cards_authorization`",`"manifest`":`"$m`"}" | Set-Content $env:TEMP\slv.json -Encoding ascii
aws lambda invoke --profile fingraph-mcp --function-name fingraph-dev-trigger --cli-binary-format raw-in-base64-out `
  --payload file://$env:TEMP/slv.json $env:TEMP\slv-out.json; Get-Content $env:TEMP\slv-out.json
```

Khoảng 2–3 phút sau, Step Functions có lần chạy `slv-cards_authorization-…` SUCCEEDED. Trên Grafana, "Silver ghi lần cuối" đổi sang hôm nay
sau lần làm mới kế tiếp (tối đa 15 phút). Muốn thấy ngay thì nói "dashboard đọc lại Iceberg mỗi 15 phút" và quay lại sau phần Q&A.

**Không** chạy theo `data_date` cho ngày đã có: writer `append` sẽ ghi trùng. Theo manifest thì an toàn: trigger claim từng manifest, gọi
lại không chạy trùng.

**Dự phòng phần 6:** biểu đồ trống thì chạy `streaming.sh status` qua SSM (`docs/STREAMING.md` mục 6.2). Port forward rớt thì chạy lại lệnh
`aws ssm start-session … portNumber=3000` hoặc `8080`.

---

## 7. Vận hành và giám sát (2 phút)

| Phương án | Chiếu |
|---|---|
| A. Portal A → **Vận hành hệ thống** (chỉ hiện với tài khoản nhóm `data-platform`) | Tình trạng máy, job 24 giờ, thời gian và chi phí từng job (bảng `ops.job_run`, `ops.cost_daily`, `ops.spark_usage`, `ops.table_health`), chi phí so với ngân sách |
| B. Không có quyền / trang lỗi | Glue → Job runs của `ops-spark` (05:30 hằng ngày) + Grafana dashboard Lake |

Nói thêm:
- Job Glue lỗi → EventBridge → SNS `fingraph-dev-alerts` gửi email.
- Bảo trì Iceberg hằng tuần (gộp file nhỏ, xoá snapshot cũ): repo ETL `docs/iceberg-maintenance.md`.
- Chi phí thật lấy từ Cost Explorer: repo hạ tầng `scripts/cost_report.py`.

---

## 8. Câu hỏi hay gặp (phần lakehouse)

| Câu hỏi | Trả lời ngắn |
|---|---|
| Vì sao cần landing trước silver? | Giữ bản thô bất biến để chạy lại silver khi đổi logic; manifest bảo đảm đọc đúng lô |
| Chạy lại có bị trùng không? | Trigger claim theo manifest; lease trong Step Functions; silver ghi theo khoá `ds_key` + `ds_hash` |
| CDC làm thế nào? | `cdc1`: theo mốc lưu ở DynamoDB; `cdc5`: ảnh chụp toàn phần, silver so ảnh để sinh I/U/D, lịch sử SCD2/SCD4a |
| Vì sao Iceberg, không Parquet thường? | ACID, đổi schema an toàn, time travel để tái lập mô hình, xoá dòng được (quyền được lãng quên) |
| Vì sao không MSK hay Glue Streaming? | Một máy t3.medium spot chạy Redpanda + ClickHouse + Grafana khoảng 12 USD/tháng; MSK nhỏ nhất đã gấp nhiều lần |
| Vì sao ClickHouse cho realtime, không Athena? | Athena tính theo lần quét, trễ vài giây mỗi câu, Grafana refresh 5 giây thì đắt và chậm. ClickHouse consume Kafka liên tục, rule là materialized view |
| ClickHouse đọc S3 có vượt Lake Formation không? | Có: nó dùng role EC2, chỉ được 2 prefix. Vì vậy SQL chỉ chọn cột không PII và PII không bao giờ vào ClickHouse |
| Precision/recall đo sao khi nhãn đến trễ 20 ngày? | Không đo trên ClickHouse (chỉ giữ 14 ngày). Chạy lại đúng 3 rule trên lịch sử silver với baseline đúng thời điểm, so với chargeback |
| Postgres mở ra Internet? | Mục 5: đánh đổi chi phí, có giảm thiểu, môi trường thật sẽ đóng |
| Quản trị hạ tầng có đọc được dữ liệu khách không? | Không: `lf-check.py` kiểm đúng trường hợp này |

---

## 9. Sau phần lakehouse

Chuyển sang ontology, KG, AI agent và hệ gợi ý: [KICH-BAN-DEMO.md](KICH-BAN-DEMO.md) mục 4 (gợi ý) và 5 (trợ lý AI).

Tắt sau demo: `streaming.sh stop` trên máy Kafka; Neptune đang tắt.
