# Demo kiến trúc đầu-cuối: nguồn → lake → phục vụ

Phần này bổ sung cho [KICH-BAN-DEMO.md](KICH-BAN-DEMO.md). Thời lượng 8–10 phút. Cách làm: lần theo **một bảng thật**
(`berka_district`) từ cơ sở dữ liệu nguồn, qua landing và silver, tới nơi dữ liệu được dùng. Kích job trực tiếp trong
buổi demo, xem từng tầng trên giao diện. Mọi số liệu dưới đây đo ngày 03-12-2026.

## 1. Bức tranh tổng (chiếu đầu phần, 1 phút)

```
NGUỒN (12 nguồn, 47 entry YAML)                 SOURCING                         LƯU TRỮ: 1 bucket S3, 1 Glue Catalog
 ├─ JDBC (24): MariaDB công khai CTU (Berka),     Glue src-shell                    landing/<nguồn>/<bảng>/ingest_date=…/
 │             Postgres core banking (simulator)  · cdc1 tăng dần theo mốc            + landing/_manifests/ (lô, file, mốc)
 ├─ HTTP file (11): UCI, OpenSanctions, MBD       · cdc5 ảnh chụp toàn phần                       │
 ├─ S3 file (9): PaySim, Santander, AML                                                          ▼
 ├─ API (1): tỉ giá                               Glue slv-spark (1 job dùng chung)  track-a/silver_<nguồn>.db/  (Iceberg)
 ├─ OneDrive / SharePoint (1): CSV người dùng      · khử trùng, SCD2 / SCD4a           cột kỹ thuật ds_* (khoá, hash,
 │    upload, Microsoft Graph, refresh token       · luật chất lượng                   trạng thái I/U/D, hiệu lực)
 │    trong Secrets Manager                        · cột kỹ thuật ds_*                            │
 └─ Kafka (2): giao dịch thẻ, AML                                                                 ▼
      └─ kafka-sink trên EC2, 5 phút / lô ─────────────────────────►    track-a/gold, pretrain, onto  (Glue transforms)
                                                                         · gold: khách × tháng, baseline thẻ, đánh giá rule
ĐIỀU PHỐI                                                                · pretrain: tập huấn luyện gợi ý (chống rò rỉ)
 YAML → CI config-sync → DynamoDB job_config → EventBridge Schedule      · onto: đồ thị tri thức (entity, triple, closure)
   → Lambda trigger → Step Functions job-runner → Glue                   · gold: bảng gợi ý reco_topk / reco_score
   (claim theo manifest: gọi lại không chạy trùng; chain src → slv)                │
                                                                                     ▼
QUẢN TRỊ: Lake Formation (che cột PII, lọc dòng khách),            PHỤC VỤ
          persona IAM, workgroup Athena có trần quét, CloudTrail     · Portal (Streamlit) qua Athena dưới persona
                                                                     · AI agent (Bedrock) qua tool hẹp + ontology
                                                                     · Neptune (đồ thị AML, theo phiên)
                                                                     · ClickHouse + Grafana (realtime + đọc Iceberg)
```

**Nói:** "Mọi nguồn đi qua cùng một khuôn. Thêm nguồn hay thêm bảng chỉ là thêm một file YAML; CI đồng bộ cấu hình,
không phải viết thêm Python. Lưu trữ là một bucket S3 duy nhất, chia tầng theo prefix, bảng dạng Iceberg trong Glue
Catalog. Quyền do Lake Formation quyết ở tầng dữ liệu."

## 2. Demo trực tiếp: lần theo `berka_district` (6–7 phút)

**Giao diện mở sẵn:**
- Tab 1: AWS Console, Step Functions → `fingraph-dev-job-runner`.
- Tab 2: AWS Console, S3 → bucket `fingraph-lakehouse-dev-439024108643`.
- Tab 3: Portal, vai trò Analyst, trang "Truy vấn SQL".
- Một terminal đã nạp credential.

| # | Làm | Kỳ vọng (03-12) | Nói |
|---|---|---|---|
| D1 | Mở `sourcing_etl/sources/berka/berka_district.yml` trong IDE | `source_type: jdbc`, secret `fingraph/src/berka_ctu`, câu `query`, `cdc` | "Một nguồn = một file khai báo: kết nối, câu truy vấn, cách lấy thay đổi. Mật khẩu nằm ở Secrets Manager, không nằm trong repo" |
| D2 | Terminal: kích job (lệnh ở dưới) | `{"ok": true, "status": "STARTED", "glue_job": "fingraph-dev-src-shell", "chain": true}` | "Một event JSON là chạy được; lịch tự động dùng đúng đường này qua EventBridge" |
| D3 | Tab 1: mở lần chạy `src-berka_district-…`, xem **Graph view** | SUCCEEDED sau khoảng 61 s; ngay sau đó có `slv-berka_district-…` | "Step Functions điều phối Glue, ghi trạng thái, retry. `chain` tự kích silver khi sourcing xong" |
| D4 | Tab 2: `landing/berka/district/ingest_date=<hôm nay>/` → file `.ndjson.gz`; rồi `landing/_manifests/berka/district/…json` | File khoảng 3,8 KB; manifest liệt kê file, số dòng, mốc | "Landing giữ dữ liệu thô bất biến. Manifest là hợp đồng giữa sourcing và silver: silver chỉ đọc đúng lô đã khai" |
| D5 | Tab 1: lần chạy `slv-berka_district-…` | SUCCEEDED sau khoảng 2 phút | "Một Glue job silver dùng chung cho mọi bảng; mỗi bảng chỉ là một entry YAML: khoá, kiểu lịch sử SCD2 hay SCD4a, luật chất lượng" |
| D6 | Tab 2: `track-a/silver_berka.db/district/` → `data/` (Parquet), `metadata/` | | "Silver là bảng Iceberg: Parquet + metadata snapshot. Có ACID, đổi schema an toàn, time travel" |
| D7 | Tab 3: chạy 3 câu SQL ở dưới | Lô `d93602bc…`, 77 dòng; snapshot mới 01:13 UTC bên cạnh snapshot 17-10 | "Mỗi lần ghi là một snapshot, truy vết được tới tận job đã ghi (`ds_etl_job_id`)" |
| D8 | Portal → "Khách hàng 360", khách `2` | Hồ sơ, quận / vùng, sản phẩm đang giữ | "Quận trong silver đi tiếp lên gold (khách × tháng) và lên đồ thị tri thức (`Customer –locatedIn→ District –partOf→ Region`); hệ gợi ý và agent dùng lại đúng dữ liệu này" |

**Lệnh D2** (PowerShell, repo ETL):

```powershell
'{"job_id":"src.berka_district","chain":true}' | Set-Content $env:TEMP\src.json -Encoding ascii
aws lambda invoke --profile fingraph-mcp --function-name fingraph-dev-trigger --cli-binary-format raw-in-base64-out `
  --payload file://$env:TEMP/src.json $env:TEMP\src-out.json; Get-Content $env:TEMP\src-out.json
```

**SQL D7** (portal "Truy vấn SQL", vai trò Analyst):

```sql
SELECT ds_etl_job_id, ds_record_status, count(*) AS n, max(ds_etl_timestamp) AS ghi_luc
FROM silver_berka.district GROUP BY 1, 2 ORDER BY ghi_luc DESC LIMIT 4;

SELECT committed_at, snapshot_id, operation
FROM silver_berka."district$snapshots" ORDER BY committed_at DESC LIMIT 4;

SELECT (SELECT count(*) FROM silver_berka.district
          FOR TIMESTAMP AS OF (current_timestamp - INTERVAL '1' DAY)) AS hom_qua,
       (SELECT count(*) FROM silver_berka.district) AS bay_gio;
```

Ba câu này đã chạy thử dưới persona analyst bằng Athena (03-12). Trang "Truy vấn SQL" có bộ kiểm chỉ cho câu chỉ đọc;
nếu nó từ chối cú pháp `$snapshots` hoặc `FOR TIMESTAMP AS OF`, chạy câu đó trong terminal bằng
`python -c "from recsys.data import athena_df; print(athena_df(<sql>, profile='fg-analyst-mcp', workgroup='fingraph-dev-analyst', use_cache=False))"`.

**Dự phòng:**
- Nguồn CTU (máy chủ công khai bên ngoài) không truy cập được thì `src` báo FAILED. Khi đó chiếu lần chạy thành công
  03-12 trong lịch sử Step Functions (`src-berka_district-f9d1f377…`, `slv-berka_district-d93602bc…`) và file landing
  ngày 2026-12-03.
- Credential hết hạn (1 giờ): chạy `assume-all.ps1` trước khi vào phần này.

## 3. Các nguồn khác (nói, không chạy; 1 phút)

| Nguồn | Kiểu | Điểm đáng nói |
|---|---|---|
| Core banking (Postgres trên EC2, simulator sinh giao dịch theo timer) | JDBC, `cdc1` theo mốc thời gian | Tài khoản `etl_reader` chỉ đọc; 8 bảng; SCD2 cho khách hàng |
| OneDrive / SharePoint | Microsoft Graph | Người dùng kéo thả CSV vào thư mục chia sẻ; nạp mỗi ngày; bỏ qua file vừa sửa dưới 5 phút (đang upload); upload đè file cùng tên thì nạp lại |
| OpenSanctions, UCI Bank Marketing, MBD | HTTP file | `cdc5`: ảnh chụp toàn phần, silver SCD4a để biết "hôm nay khác hôm qua gì" |
| Giao dịch thẻ, AML | Kafka | Cùng một topic phục vụ hai đường: ClickHouse realtime (giây) và kafka-sink → landing → silver (phút) |

## 4. Câu hỏi hay gặp

| Câu hỏi | Trả lời |
|---|---|
| Vì sao có landing trước silver? | Giữ bản thô bất biến để chạy lại silver khi đổi logic; manifest bảo đảm silver đọc đúng lô, không trùng, không sót |
| Lấy thay đổi (CDC) thế nào? | `cdc1`: theo mốc (thời điểm hoặc id) lưu trong DynamoDB; `cdc5`: ảnh chụp toàn phần, silver so ảnh để sinh I/U/D |
| Chạy lại có bị trùng không? | Trigger ghi nhận theo manifest; silver dùng khoá `ds_key` + `ds_hash`, ghi đè idempotent |
| Lưu trữ tốn bao nhiêu? | Một bucket S3, Parquet nén; Athena tính tiền theo lượng quét, có trần quét theo workgroup |
| Ai đọc được gì? | Lake Formation: analyst không thấy cột PII; khách chỉ thấy dòng của mình; quản trị hạ tầng không đọc được dữ liệu (`lf-check.py` 14/14) |
