# App nhân viên FinGraph (React + FastAPI)

Thay phần portal Streamlit mà nhân viên dùng hằng ngày. Chạy **cùng image, cùng máy, cùng link, cùng đăng nhập Cognito** với
portal. Không có quyền dữ liệu riêng: mọi truy vấn đi bằng role persona `analyst`, Lake Formation che cột và lọc dòng.

```
Trình duyệt ─▶ CloudFront ─▶ máy portal :8501 ─▶ FastAPI ─┬▶ Reco API, Athena      (role analyst)
                                                         ├▶ agent/ ─▶ Bedrock     (role máy)
                                                         └▶ Step Functions, S3    (role duyệt mô hình)
Kỹ thuật ─▶ SSM port forward ─▶ 127.0.0.1:8502 ─▶ Streamlit (SQL, danh mục dữ liệu, vận hành)
```

## Trang

| Trang | Làm được gì | Ai dùng |
|---|---|---|
| Trang chủ, Tư vấn khách | Tìm khách, lời chào và lý do, vì sao không chào sản phẩm khác, ghi phản hồi; hồ sơ 360 và đồ thị quan hệ | `staff` |
| Trợ lý AI | Câu trả lời hiện dần, trích dẫn bấm được về nguồn | `staff` |
| Chiến dịch | Chọn khách cho một sản phẩm, ước tính kết quả, tải CSV | `staff` |
| Trùng tên cấm vận, Gian lận thẻ | Hàng đợi AML; chất lượng luật cảnh báo | `staff` |
| Vòng đời mô hình | Đọc báo cáo từng lượt huấn luyện; báo cáo đánh giá và độ lệch của bản đang phục vụ | `staff` |
| | Duyệt bản mới, quay về bản cũ | chỉ `data-platform` |
| Ưu đãi cho bạn (demo) | Mô phỏng màn hình app ngân hàng của một khách mẫu: lời chào và lý do, nút Đăng ký / Tìm hiểu / Ẩn; mỗi lần bấm là sự kiện kênh `customer_app` | `staff` |

## Quy tắc giữ ở máy chủ, không dựa vào giao diện

- **Khách nhóm đối chứng không bao giờ hiện lời chào**, kể cả khi hỏi trợ lý AI (`assistant.StaffTools`) và ở trang demo.
- **Trang demo chỉ mở khách mẫu.** `FINGRAPH_DEMO_CLIENTS` (ví dụ `2,19,25`); không đặt thì lấy 6 khách đầu không thuộc nhóm đối chứng.
  Khách thấy lời chào và lý do; không thấy xác suất, giá trị kỳ vọng, câu mở lời của RM hay "vì sao không". Ẩn một ưu đãi thì không chào lại
  trong thời gian chờ (cùng chính sách với trang tư vấn).
- **Duyệt mô hình cần biết đích danh ai bấm.** Cổng nội bộ không có đăng nhập nên chỉ xem được. Từ chối khi lượt đó không chờ
  duyệt, khi bản đang phục vụ đã đổi từ lúc mở trang, hoặc khi có vòng khác đang chạy. Chỉ quay về được bản đã từng phục vụ.
- **Bản nháp của trợ lý chưa được kiểm chứng.** Chữ hiện dần là nháp; câu cuối mới qua bước kiểm trích dẫn và thay nháp.
- Yêu cầu ghi phải có header `x-fingraph: 1` (chống giả mạo từ trang khác). Phiên đăng nhập sống 12 giờ.
- Mỗi hành động đáng kể là một dòng `[audit]` trong log máy chủ: ai, lúc nào, làm gì.

## Mã nguồn

| File | Việc |
|---|---|
| `main.py` | Địa chỉ API, lỗi, header bảo mật, phục vụ giao diện |
| `login.py` | Đăng nhập Cognito, phân quyền theo nhóm |
| `service.py` | Dữ liệu khách, gợi ý, chiến dịch, rủi ro (dùng lại `apps/portal/data.py`, `reco.py`) |
| `assistant.py` | Trả lời hiện dần, ẩn khách đối chứng, gắn nguồn |
| `mlops.py` | Đọc báo cáo, duyệt, quay về bản cũ |
| `ui/` | React + TypeScript (Vite) |

## Chạy trên máy cá nhân

```powershell
. ..\Hai_nam_graduation_project\docs\iam\assume-all.ps1
python -m pip install -r apps\portal\requirements.txt -r apps\web\requirements.txt
cd apps\web\ui; npm ci; npm run build; cd ..\..\..
$env:FINGRAPH_RECO_EVENTS = "$env:TEMP\events.jsonl"     # không đặt thì phản hồi thử ghi vào recsys/v2/events
python -m uvicorn apps.web.main:app --port 8600
```

Sửa giao diện thì chạy thêm `npm run dev` trong `ui/` (tự chuyển `/api` sang cổng 8600). Muốn thử trang Vòng đời mô hình: đặt
`FINGRAPH_MLOPS_SFN` và `FINGRAPH_LAKEHOUSE_BUCKET`. **Nút duyệt trên máy cá nhân chạy thật** bằng profile `fg-de-mcp`.

## Test

- `pytest tests/web`: API, phân quyền, ẩn khách đối chứng, luật duyệt mô hình; không cần AWS.
- `npm test` trong `ui/`; `npm run build` gồm cả kiểm kiểu.
- CI chạy `pip-audit` (thư viện app) và `npm audit --omit=dev --audit-level=high`; có lỗ hổng thì không merge được.
- Kiểm thủ công sau khi deploy: [fingraph-docs/etl/KIEM-THU-APP.md](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/KIEM-THU-APP.md).
- `bash apps/portal/docker/smoke.sh <image>`: dựng image thật, chạy cả hai cách chọn giao diện (CI chạy ở mỗi PR).

## Deploy và chuyển link

Merge vào `main` là deploy, giống portal. Merge **không** đổi giao diện của link. Đổi bằng con trỏ, có hiệu lực trong khoảng
2 phút, không cần apply (repo hạ tầng): `.\scripts\portal.ps1 ui web`, quay lại bằng `.\scripts\portal.ps1 ui streamlit`.
