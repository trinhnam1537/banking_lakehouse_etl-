"""Thực nghiệm rủi ro trên tầng ngữ nghĩa: so đặc trưng phẳng (silver / gold) với đặc trưng đọc từ đồ thị track_a_onto.

credit_berka: rủi ro tín dụng Berka (khoản vay có vấn đề) tại ngày giải ngân.
aml_triage:   xếp hạng lại cảnh báo rửa tiền (gold.aml_alert) bằng ngữ cảnh đồ thị.
Chạy trên máy cá nhân (Athena, profile fg-de-mcp), chỉ đọc; báo cáo ghi ra thư mục --out (repo fingraph-docs)."""

try:  # phải trước pandas/pyarrow trên Windows (như recsys/v2/__init__.py): import sau pyarrow thì LightGBM lỗi truy cập bộ nhớ
    import lightgbm  # noqa: F401
except ImportError:  # pragma: no cover
    pass
