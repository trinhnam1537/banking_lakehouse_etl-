"""Đóng gói code ETL thành MỘT etl.zip tất định (chỉ *.py và file dữ liệu) dùng chung cho Glue, Lambda và máy nguồn EC2."""

from __future__ import annotations

import argparse
import pathlib
import zipfile
from typing import Iterable, List

REPO = pathlib.Path(__file__).resolve().parent.parent
PACKAGES = ("sourcing", "silver", "orchestrator", "simulators", "transforms", "streaming", "streaming_etl")
# Ngoai *.py, dong goi them file du lieu cua package (vd simulators/corebank/schema.sql:
# simulator tren may nguon AWS tu ap schema khi DB rong). Glue/Lambda khong dung toi.
DATA_SUFFIXES = (".sql", ".yml")
# File du lieu dong goi DICH DANH (khong mo cho moi .json); Glue khong co PyYAML nen dung ban bien dich .json.
DATA_FILES = ("transforms/onto/tbox.json", "transforms/onto/mappings.json")
_FIXED_TIME = (1980, 1, 1, 0, 0, 0)


def package_files(root: pathlib.Path = REPO, packages: Iterable[str] = PACKAGES) -> List[pathlib.Path]:
    files: List[pathlib.Path] = []
    for pkg in packages:
        base = root / pkg
        if not (base / "__init__.py").is_file():
            raise SystemExit(f"Thieu package {pkg}/ trong {root}")
        files.extend(p for p in base.rglob("*") if p.is_file() and "__pycache__" not in p.parts
                     and (p.suffix == ".py" or p.suffix in DATA_SUFFIXES
                          or p.relative_to(root).as_posix() in DATA_FILES))
    return sorted(files, key=lambda p: p.relative_to(root).as_posix())


def build(out: pathlib.Path, root: pathlib.Path = REPO) -> pathlib.Path:
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for f in package_files(root):
            info = zipfile.ZipInfo(f.relative_to(root).as_posix(), date_time=_FIXED_TIME)
            info.external_attr = 0o644 << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(info, f.read_bytes())
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Dong goi etl.zip")
    ap.add_argument("--out", type=pathlib.Path, default=REPO / "dist" / "etl.zip")
    path = build(ap.parse_args().out)
    print(path, path.stat().st_size, "bytes")
