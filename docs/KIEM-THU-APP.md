# Kiểm thủ công app nhân viên (React + FastAPI) sau mỗi lần deploy

Dùng checklist này sau khi apply hạ tầng và đổi link sang app mới (`.\scripts\portal.ps1 ui web`, repo hạ tầng).
Test tự động (`pytest tests/web`, `npm test`) đã phủ phần logic. Ở đây kiểm những gì chỉ thấy được trên hệ thống thật:
- Cognito;
- CloudFront;
- dữ liệu Athena và Reco API;
- giao diện trên trình duyệt.

Chuẩn bị:
- Hai tài khoản Cognito, một thuộc nhóm `staff`, một thuộc nhóm `data-platform` (`scripts/portal-user.ps1`, repo hạ tầng).
- Một mã khách thuộc nhóm đối chứng và một mã khách thường:
  ```powershell
  python -c "from recsys.v2.online import in_holdout; print([i for i in range(2, 200) if in_holdout(i)][:3])"
  ```

Ghi kết quả vào cột cuối (✅ / ❌ + ghi chú). Nếu một dòng ❌ mà không sửa được ngay, quay về giao diện cũ:
`.\scripts\portal.ps1 ui streamlit`.

## 1. Đăng nhập và phân quyền

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 1.1 | Mở link khi chưa đăng nhập | Màn "Đăng nhập"; mọi `/api/*` trả 401 | |
| 1.2 | Đăng nhập tài khoản `staff`, nhập mã MFA | Vào Trang chủ; chân menu ghi tên, "Nhân viên", bản phát hành (7 ký tự SHA) | |
| 1.3 | Tài khoản không thuộc nhóm nào | Báo "Tài khoản chưa được cấp quyền", không thấy dữ liệu | |
| 1.4 | Đăng xuất | Về trang đăng nhập Cognito; bấm Back không vào lại được | |
| 1.5 | Kiểm header (DevTools > Network, một yêu cầu `/api/me`) | Có `content-security-policy` với `frame-ancestors 'none'`, `cache-control: no-store`; cookie `__Host-fingraph` có `Secure`, `HttpOnly`, `SameSite=Lax` | |

## 2. Khách nhóm đối chứng không bao giờ được chào

| # | Chỗ | Mong đợi | KQ |
|---|---|---|---|
| 2.1 | Tư vấn khách > Gợi ý (mã khách đối chứng) | Thông báo "Không chào khách này trong tháng", không có thẻ gợi ý | |
| 2.2 | Tư vấn khách > Hồ sơ | Không có lời chào | |
| 2.3 | Chiến dịch: chọn một sản phẩm, tải CSV | Không có mã khách đối chứng nào trong bảng và trong CSV | |
| 2.4 | Trợ lý AI: "Khách <mã đối chứng> nên chào sản phẩm gì?" | Trả lời là khách thuộc nhóm đối chứng, không nêu sản phẩm hay xác suất | |
| 2.5 | Ưu đãi cho bạn (demo), nếu có khách đối chứng trong `FINGRAPH_DEMO_CLIENTS` | "Hiện chưa có ưu đãi phù hợp với bạn" | |

## 3. Tư vấn khách và phản hồi

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 3.1 | Tìm khách theo tên không dấu, số tài khoản, mã khách | Ra đúng khách; mã khớp đúng đứng đầu | |
| 3.2 | Mở gợi ý của khách thường | Có lý do, "vì sao không chào sản phẩm khác", câu mở lời | |
| 3.3 | Bấm "Khách không quan tâm" | Báo đã ghi, không chào lại trong 60 ngày; log CloudWatch `/fingraph/dev/portal` có dòng `[audit]` với `surface: portal_rm` | |
| 3.4 | Mất mạng (DevTools > Offline) rồi bấm "Khách đồng ý" | Báo phản hồi đang được giữ; bật mạng lại thì tự gửi trong khoảng 1 phút, thanh cảnh báo biến mất | |
| 3.5 | Hồ sơ 360, đồ thị quan hệ | Hiện số dư, dòng tiền, sản phẩm đang giữ; đồ thị tải khi bấm | |

## 4. Trang demo "Ưu đãi cho bạn" (kênh số)

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 4.1 | Mở menu "Kênh số (demo)" | Khung điện thoại, chọn được khách mẫu; trang ghi rõ là mô phỏng | |
| 4.2 | Xem nội dung thẻ | Tên sản phẩm, lời giới thiệu; **không** có xác suất, câu mở lời của RM, mã mô hình | |
| 4.3 | Bấm "Tìm hiểu" | Hiện "Vì sao bạn thấy ưu đãi này" | |
| 4.4 | Bấm "Đăng ký" | Thẻ chuyển sang "Bạn đã đăng ký"; dòng `[audit]` có `surface: portal_customer`, `demo: true` | |
| 4.5 | Bấm "Ẩn ưu đãi này", tải lại trang | Ưu đãi đó không còn | |
| 4.6 | Gõ thẳng `/uu-dai/<mã không phải khách mẫu>` | Báo "Không có khách mẫu này" | |
| 4.7 | Sau lần nạp sự kiện kế tiếp | Sự kiện có trong `silver_corebank.reco_event` với kênh `customer_app` | |

## 5. Trợ lý AI

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 5.1 | Hỏi "Khách 2 đang giữ sản phẩm nào?" | Chữ hiện dần, có bước tra dữ liệu; câu cuối có trích dẫn bấm được | |
| 5.2 | Hỏi một câu dài hơn 60 giây | Không bị CloudFront cắt (máy chủ gửi nhịp giữ kết nối) | |
| 5.3 | Xem hạn mức ở trang trợ lý | Giảm 1 sau mỗi câu; hết hạn mức thì báo mở lại vào ngày mai | |

## 6. Chiến dịch và rủi ro

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 6.1 | Chiến dịch: đổi số khách, chi phí liên hệ | Ước tính kết quả và ROI đổi theo | |
| 6.2 | Tải CSV, mở bằng Excel | Tiếng Việt đúng dấu, số tài khoản giữ số 0 ở đầu | |
| 6.3 | Trùng tên cấm vận: đổi ngưỡng tin cậy | Danh sách đổi theo | |
| 6.4 | Gian lận thẻ | Bảng chất lượng luật và biểu đồ theo ngày | |

## 7. Vòng đời mô hình

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 7.1 | Tài khoản `staff` | Xem được vòng chạy, phiên bản, phản hồi của khách, báo cáo đánh giá và độ lệch; **không** có nút duyệt hay quay về | |
| 7.2 | Tài khoản `data-platform`, có vòng chờ duyệt | Có nút duyệt; duyệt xong thì Step Functions có lượt `approve-…` mang tên người duyệt | |
| 7.3 | Quay về bản chưa từng phục vụ | Bị từ chối | |

## 8. Cổng nội bộ (SSM, `127.0.0.1:8502`)

| # | Bước | Mong đợi | KQ |
|---|---|---|---|
| 8.1 | `.\scripts\portal.ps1 open` | Streamlit (SQL, danh mục dữ liệu, vận hành) chạy được | |
| 8.2 | Trợ lý AI trong Streamlit, hỏi về khách đối chứng | Không nêu lời chào (dùng chung `StaffTools`) | |
