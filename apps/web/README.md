# App FinGraph (React + FastAPI): một app cho khách hàng, nhân viên và nhóm nền tảng dữ liệu

Một link, một đăng nhập Cognito. **Nhóm Cognito quyết định chế độ**, chế độ quyết định role AWS, role quyết định Lake Formation
cho xem gì. Không có ô chọn vai trò trên giao diện: muốn xem như vai trò khác thì đăng nhập tài khoản khác.

```
Trình duyệt ─▶ CloudFront ─▶ máy portal :8501 ─▶ FastAPI ─┬▶ Reco API, Athena            role analyst (nghiệp vụ, mọi nhân viên)
                                                         ├▶ Athena, Glue Catalog        role theo chế độ (trang Dữ liệu)
                                                         ├▶ DynamoDB, CloudWatch, ops.* role ops (trang Giám sát)
                                                         ├▶ Athena                      role của khách (chế độ khách, LF lọc dòng)
                                                         ├▶ agent/ ─▶ Bedrock           role máy
                                                         └▶ Step Functions, S3          role duyệt mô hình
```

## Ba chế độ

| Nhóm Cognito | Chế độ | Thấy gì | Dữ liệu chạy bằng |
|---|---|---|---|
| `customer` (+ thuộc tính `custom:client_id`) | Khách hàng | Tài khoản của tôi (số dư, giao dịch, khoản vay), Ưu đãi cho bạn | Role của chính khách đó (filter dòng Lake Formation); mã khách lấy từ tài khoản, không bao giờ từ trình duyệt |
| `staff` | Nhân viên | Trang chủ, Tư vấn khách, Trợ lý AI, Chiến dịch, Vòng đời mô hình (xem), AML, Gian lận, **Dữ liệu**, Ưu đãi (demo) | `analyst` (che cột PII) |
| `data-platform` | Nền tảng dữ liệu | Mọi trang của nhân viên + **Giám sát** + duyệt mô hình; trang Dữ liệu thấy toàn bộ catalog | `data-engineer` thu về **chỉ đọc** bằng session policy (`platform.READONLY_POLICY`) |

Thuộc nhiều nhóm thì lấy chế độ cao nhất: `data-platform` > `staff` > `customer`. Tài khoản `customer` chưa gắn `custom:client_id`
bị từ chối đăng nhập (`no_client`).

## Trang

| Trang | Làm được gì |
|---|---|
| Tư vấn khách | Tìm khách, lời chào và lý do, vì sao không chào sản phẩm khác, ghi phản hồi; hồ sơ 360 và đồ thị quan hệ |
| Trợ lý AI | Câu trả lời hiện dần. Không hiện trích dẫn, nhưng server vẫn kiểm mọi con số với kết quả tool (`agent/grounding.py`) và cảnh báo nếu lệch. Nhóm data-platform có thêm tool vận hành chỉ đọc: job, lần chạy lỗi, log, checkpoint, độ tươi, streaming, SQL lake / ClickHouse |
| Chiến dịch | Chọn khách cho một sản phẩm, ước tính kết quả, tải CSV |
| Trùng tên cấm vận, Gian lận thẻ | Hàng đợi AML; chất lượng luật cảnh báo |
| Vòng đời mô hình | Báo cáo từng lượt huấn luyện, đánh giá và độ lệch; duyệt / quay về bản cũ (chỉ `data-platform`) |
| **Dữ liệu** | Cây database → bảng → cột mà role thấy được, cạnh khung SQL (`SELECT`/`WITH`, 1.000 dòng, tải CSV). Bấm "Truy vấn" ở một bảng là có câu mẫu |
| **Giám sát** | Tổng quan (tỉ lệ job ổn, job cần chú ý, streaming, chi phí, máy, Reco API); **bảng xếp hạng job** kiểu bóng đá (thắng = thành công, hoà = không có dữ liệu mới, thua = lỗi, 5 lần gần nhất, chuỗi, lỗi gần nhất); streaming (lô 5 phút của kafka-sink, bản ghi mỗi giờ); chi phí; sức khoẻ bảng Iceberg và cỡ máy Spark |
| Ưu đãi cho bạn | Chế độ khách: ưu đãi của chính mình. Nhân viên: bản mô phỏng với khách mẫu |

Giám sát đọc nhật ký chạy trong DynamoDB (`*-job-log`, bản ghi `RUN#`) nên thấy ngay lần chạy vừa xong; chi phí và sức khoẻ bảng
đọc bảng `ops.*` (job ops-spark cập nhật mỗi ngày). Redpanda Console và Grafana không còn là công cụ hằng ngày: chỉ quản trị máy
Kafka mở qua SSM khi cần xem topic hoặc lag.

## Quy tắc giữ ở máy chủ, không dựa vào giao diện

- **Chế độ kiểm ở từng API** (`login.staff_user`, `platform_user`, `customer_user`): khách gọi API nhân viên, nhân viên gọi API giám sát đều nhận 403.
- **Khách nhóm đối chứng không bao giờ hiện lời chào**, kể cả khi hỏi trợ lý AI (`assistant.StaffTools`), ở trang demo và chế độ khách.
- **Trang demo chỉ mở khách mẫu.** `FINGRAPH_DEMO_CLIENTS` (ví dụ `2,19,25`); không đặt thì lấy 6 khách đầu không thuộc nhóm đối chứng.
- **SQL chỉ đọc hai lớp**: `readonly_sql` chặn câu ghi / DDL trước khi tới Athena; role bên dưới (analyst, hoặc data engineer bị session policy cắt) cũng không ghi được.
- **Duyệt mô hình cần biết đích danh ai bấm.** Từ chối khi lượt đó không chờ duyệt, khi bản đang phục vụ đã đổi, hoặc khi có vòng khác đang chạy.
- **Hai trợ lý, hai việc.** Trợ lý dữ liệu (`/tro-ly`) trả lời từ dữ liệu. Trợ lý sử dụng (`/huong-dan`) chỉ hướng dẫn cách dùng hệ thống và viết / kiểm câu SQL (EXPLAIN, không quét dữ liệu); người dùng tự chạy câu ở trang Dữ liệu. Tài liệu hạ tầng (`ha-tang/`, runbook) chỉ hiện cho nhóm data-platform. Hai trợ lý dùng chung hạn mức câu hỏi.
- **Trợ lý không thao tác.** Với data-platform nó đọc job, log, checkpoint, streaming và chạy SQL chỉ đọc (câu SQL của agent ghi audit `assistant_sql`); chạy, dừng, sửa checkpoint hay config vẫn chỉ qua nút trên app, có xác thực lại MFA.
- **Bản nháp của trợ lý chưa được kiểm chứng.** Chữ hiện dần là nháp; câu cuối mới qua bước kiểm số liệu và thay nháp.
- Yêu cầu ghi phải có header `x-fingraph: 1`. Phiên đăng nhập sống 12 giờ. Mỗi hành động đáng kể (kể cả mỗi câu SQL) là một dòng `[audit]`.

## Mã nguồn

| File | Việc |
|---|---|
| `main.py` | Địa chỉ API theo chế độ, lỗi, header bảo mật, phục vụ giao diện |
| `login.py` | Đăng nhập Cognito, chế độ theo nhóm |
| `service.py` | Dữ liệu khách, gợi ý, chiến dịch, rủi ro, ưu đãi của khách |
| `platform.py` | Danh mục + SQL theo vai trò, bảng xếp hạng job, streaming, chi phí, bảng; phiên chỉ đọc; dữ liệu của khách |
| `assistant.py` | Trả lời hiện dần, ẩn khách đối chứng, kiểm link (chỉ giữ link có trong kết quả tool); chọn bộ tool theo chế độ (nhân viên / data-platform) |
| `help.py` | Trợ lý sử dụng (`/huong-dan`): tìm trong tài liệu fingraph-docs (kéo vào image lúc build, `FINGRAPH_HELP_DOCS`), trang app theo chế độ, danh mục bảng, kiểm SQL bằng EXPLAIN; không đọc dữ liệu, trích `[ref:<id>]` |
| `ops_tools.py` | Tool vận hành CHỈ ĐỌC của trợ lý cho data-platform (gọi lại loader của trang Workspace / Giám sát), trích `[ops:<id>]` |
| `aws_links.py` | Tool `aws_resources` của hai trợ lý (data-platform): danh mục tài nguyên AWS đọc thật (phiên chỉ liệt kê `WS.inventory_policy`, nhớ 10 phút), link Console đúng trang, lệnh AWS CLI, lịch EventBridge Scheduler (`<prefix>-jobs/src-<job>`) và rule EventBridge, chuỗi lịch → trigger → Step Functions → Glue của từng job. `assistant.verify_links` bỏ mọi link trong câu trả lời không có trong kết quả tool |
| `mlops.py` | Đọc báo cáo, duyệt, quay về bản cũ |
| `ui/` | React + TypeScript (Vite) |

## Chạy trên máy cá nhân

```powershell
. ..\Hai_nam_graduation_project\scripts\iam\assume-all.ps1
python -m pip install -r apps\portal\requirements.txt -r apps\web\requirements.txt
cd apps\web\ui; npm ci; npm run build; cd ..\..\..
$env:FINGRAPH_RECO_EVENTS = "$env:TEMP\events.jsonl"     # không đặt thì phản hồi thử ghi vào recsys/v2/events
$env:FINGRAPH_LOCAL_MODE = "platform"                     # hoặc staff | customer (khách 2): thử từng chế độ
python -m uvicorn apps.web.main:app --port 8600
```

`FINGRAPH_LOCAL_MODE` chỉ có hiệu lực khi không bật đăng nhập (`FINGRAPH_AUTH_REQUIRED` khác 1); máy chủ luôn bật. Profile mặc định:
`fg-analyst-mcp`, `fg-de-mcp` (Dữ liệu chế độ platform, Giám sát), `fg-client2-mcp` (chế độ khách). Sửa giao diện thì chạy thêm
`npm run dev` trong `ui/` (tự chuyển `/api` sang cổng 8600). **Nút duyệt mô hình trên máy cá nhân chạy thật.**

## Máy chủ cần gì (repo hạ tầng)

- Nhóm Cognito `customer` và thuộc tính `custom:client_id` (chỉ admin ghi).
- Role máy portal được assume: `analyst`, `ops_viewer`, `data_engineer` (app tự cắt về chỉ đọc), các role `customer_<id>`.
- Biến cho container: `DE_ROLE_ARN`, `CUSTOMER_ROLES="2=arn:...customer-client-2"` (entrypoint tạo profile `fg-customer-2`).
- `FINGRAPH_AI_MODEL` / `FINGRAPH_HELP_MODEL`: model Bedrock (`bedrock-runtime`) của trợ lý dữ liệu / trợ lý sử dụng. Mặc định Opus 4.6 (`global.anthropic.claude-opus-4-6-v1`, cùng model đánh giá agent) và Haiku 4.5 (`global.anthropic.claude-haiku-4-5-20251001-v1:0`). Sáng 12-29 trợ lý dữ liệu từng chuyển sang Sonnet 4.6 rồi trả về Opus 4.6, sau khi trên app Sonnet trượt kiểm trích dẫn ở câu demo "Nên chào gì cho Khách 2" (chưa so lại hai model trên cùng dữ liệu). Haiku 4.5 không nhận adaptive thinking / effort, `agent.loop.model_params` tự bỏ. Đánh giá agent (`agent/eval`) vẫn dùng Opus 4.6.
- `FINGRAPH_APP_TABLE`: bảng DynamoDB trạng thái app (`pk`, TTL `expires_at`). Có thì hạn mức trợ lý AI đếm ở đó (đúng qua deploy, nhiều container); không có thì đếm trong bộ nhớ (máy cá nhân).
- `FINGRAPH_USER_POOL_ID`: có thì mỗi 5 phút app hỏi lại Cognito nhóm / mã khách / trạng thái khoá của người đang dùng, nên khoá tài khoản hay đổi nhóm có hiệu lực ngay, không chờ phiên 12 giờ hết.
- `ops_viewer` được đọc DynamoDB `*-job-config`, `*-job-log` (bảng xếp hạng job, streaming).

## Test

- `pytest tests/web`: API, ba chế độ và quyền từng API, mã khách lấy từ tài khoản, bảng xếp hạng, ẩn khách đối chứng, luật duyệt mô hình; không cần AWS.
- `npm test` trong `ui/`; `npm run build` gồm cả kiểm kiểu.
- CI chạy `pip-audit` và `npm audit --omit=dev --audit-level=high`; có lỗ hổng thì không merge được.
- `bash apps/portal/docker/smoke.sh <image>`: dựng image thật, kiểm app lên, không còn Streamlit (CI chạy ở mỗi PR).

## Deploy

Merge vào `main` là deploy: CI build image theo git SHA, đổi con trỏ `/fingraph/dev/etl/release`; máy portal kéo image mới trong
khoảng 2 phút. Lùi lại: đặt con trỏ về SHA cũ.
