# apps/portal: lớp dữ liệu dùng chung của app FinGraph

Giao diện nằm ở [apps/web](../web/README.md) (React + FastAPI, một app duy nhất). Thư mục này chỉ còn phần không phụ thuộc
giao diện, được app web gọi lại:

| File | Việc |
|---|---|
| `auth.py` | Đánh giá ID token Cognito → người dùng và **chế độ** (`customer` / `staff` / `platform`), nhật ký `[audit]`, hạn mức trợ lý AI |
| `data.py` | Persona, chạy Athena, SQL chỉ đọc (`readonly_sql`), câu SQL dùng chung, dịch lỗi Lake Formation |
| `ops.py` | Câu SQL trên bảng `ops.*` (job, chi phí, Spark, sức khoẻ bảng) và hiện trạng AWS (máy, báo động) |
| `reco.py` | Gợi ý từ Reco API hoặc bảng gold cho cùng một nội dung; tạo sự kiện phản hồi |
| `docker/` | Image của app: `Dockerfile`, `entrypoint.sh` (profile AWS theo role), `healthcheck.py`, `smoke.sh` |

Portal Streamlit cũ đã bỏ ngày 20-12-2026. Mọi trang của nó (danh mục dữ liệu, SQL, vận hành, trang khách) đã chuyển sang app
web; quyền theo tài khoản đăng nhập thay cho ô chọn persona.

## Test

`pytest tests/portal tests/web`: không cần AWS.
