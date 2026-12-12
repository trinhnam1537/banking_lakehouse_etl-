# FinGraph Portal: ứng dụng cho nhân viên

> App mới (React + FastAPI) nằm ở [apps/web](../web/README.md), chạy cùng image với portal này. Link công khai phục vụ bản
> nào là do con trỏ `/fingraph/dev/portal/ui`; bản còn lại luôn mở được qua SSM. Trang truy vấn SQL, danh mục dữ liệu và
> vận hành chỉ có ở đây.

Ứng dụng web (Streamlit) để nhân viên ngân hàng dùng dữ liệu mà không cần biết Athena hay Glue. Portal **không có quyền
riêng**: chạy bằng role persona, Lake Formation che cột PII và lọc dòng ở tầng dữ liệu.

```
Nhân viên ──(SSM port forward)──▶ Portal trên EC2 (container, chỉ persona analyst)
                 ├──▶ Reco API (DynamoDB)        gợi ý, "vì sao không", ghi phản hồi
                 ├──▶ Athena ──▶ Lake Formation  hồ sơ khách, chiến dịch, AML, gian lận, SQL
                 └──▶ agent/ ──▶ Claude trên Bedrock
```

## Trang

| Công việc | Trang | Làm được gì |
|---|---|---|
| Mọi người | Trang chủ, Trợ lý AI | Tình trạng bộ gợi ý, lối tắt; hỏi đáp có trích dẫn (mỗi câu độc lập) |
| Quan hệ khách hàng | Gợi ý cho khách | Nên chào gì, lý do, vì sao không chào sản phẩm khác; ghi phản hồi của khách |
| | Khách hàng 360 | Hồ sơ, số dư, dòng tiền, gợi ý, quan hệ trên đồ thị (bấm mới tải) |
| Marketing | Chiến dịch | Chọn khách cho một sản phẩm, ước tính kết quả, tải CSV |
| | Giám sát gợi ý | Chất lượng mô hình đang phục vụ, phản hồi, báo cáo đánh giá và độ lệch |
| Rủi ro | Điều tra AML, Gian lận thẻ | Hàng đợi trùng tên cấm vận; chất lượng luật cảnh báo |
| Phân tích | Danh mục dữ liệu, Truy vấn SQL | Bảng được đọc; SELECT/WITH, tải CSV |

Ô "Công việc" chỉ rút gọn menu, không phải phân quyền.

## Quy tắc nghiệp vụ

- **Khách nhóm đối chứng (holdout, 10%) không bao giờ hiện lời chào**: ở trang gợi ý, 360 và danh sách chiến dịch. Định nghĩa
  duy nhất: `recsys.v2.online.in_holdout`.
- **Một bộ gợi ý.** Có `FINGRAPH_RECO_API_URL` thì đọc Reco API, không có thì đọc `reco_topk` / `reco_reason`; hai đường cho
  cùng nội dung (`apps/portal/reco.py`, có test).
- **Phản hồi không mất.** Gửi lỗi thì giữ trong phiên và hiện nút "Gửi lại"; `event_id` cố định nên không đếm hai lần. Đóng
  trình duyệt khi còn phản hồi chờ thì mất.
- Phản hồi lên Giám sát sau lần nạp dữ liệu kế tiếp (`recsys.v2.refresh --source`), không phải ngay.

## Dùng và deploy

Trên EC2 (repo hạ tầng): `.\scripts\portal.ps1 start | open | status | logs | stop`, rồi mở `http://localhost:8501`.

**Merge vào `main` là deploy:** CI build image theo git SHA, đổi con trỏ `/fingraph/dev/etl/release`; máy portal kéo image mới
trong khoảng 2 phút. Phiên bản hiện ở cuối thanh bên. Lùi lại: đặt con trỏ về SHA cũ.

Chạy trên máy cá nhân (đủ ba persona):

```powershell
. ..\Hai_nam_graduation_project\docs\iam\assume-all.ps1
python -m venv ..\portal-venv
..\portal-venv\Scripts\python.exe -m pip install -r apps\portal\requirements.txt
..\portal-venv\Scripts\streamlit.exe run apps\portal\app.py
```

Biến môi trường: `FINGRAPH_PERSONAS` (khoá persona), `FINGRAPH_RECO_API_URL`, `FINGRAPH_PROVIDER`, `FINGRAPH_PROFILE_*`.

## Test

`pytest tests/portal`: logic và đi qua từng trang bằng Streamlit `AppTest` với dữ liệu giả, không cần AWS. Phần `AppTest` cần
`streamlit` (có trong `portal-venv` và CI 3.12), thiếu thì tự bỏ qua.

## Hạn chế

- Cổng nội bộ (SSM) không có đăng nhập: phản hồi ghi ở đó không biết ai bấm. Link công khai thì có, qua Cognito.
- Trợ lý AI đọc thẳng `reco_topk`, **chưa ẩn khách holdout** như các trang khác (bản ở app mới đã ẩn).
- Dữ liệu các tháng gần đây do hệ thống mô phỏng sinh ra; giá trị sản phẩm và chi phí liên hệ là giả định.
- Trang khách hàng (persona customer) chỉ chạy trên máy cá nhân.
