"""Hệ gợi ý sản phẩm v2 (fingraph-docs/etl/RECSYS-V2.md): champion + hiệu chỉnh, đánh giá offline/online, phục vụ, giải thích, xuất lake."""

try:  # phải trước pandas/pyarrow trên Windows (recsys/__init__.py); portal chỉ cần online/config, không cần lightgbm
    import lightgbm  # noqa: F401
except ImportError:  # pragma: no cover
    pass
