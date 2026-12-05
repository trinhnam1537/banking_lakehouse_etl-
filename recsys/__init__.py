"""Hệ gợi ý sản phẩm (UC2).
lightgbm PHẢI import trước pyarrow/pandas: trên Windows thứ tự ngược làm crash access violation (xung đột DLL OpenMP)."""

try:
    import lightgbm  # noqa: F401  (thu tu import co chu dich, xem tren)
except ImportError:  # portal: venv rieng khong co lightgbm, chi dung recsys.v2.online / config
    pass
