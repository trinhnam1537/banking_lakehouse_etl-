"""Image portal/web chi chep mot phan package sourcing/silver/streaming (apps/portal/docker/Dockerfile).
Moi `from .x import` / `from pkg.x import` trong cac file duoc chep phai tro toi file cung duoc chep (12-27: thieu sourcing/sqltemplate.py)."""
import ast
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[2]
PKGS = ("sourcing", "silver", "streaming", "deploy")


def copied_files():
    out = set()
    for line in (ROOT / "apps/portal/docker/Dockerfile").read_text(encoding="utf-8").splitlines():
        m = re.match(r"COPY\s+(?:--\S+\s+)*(.+)\s+\S+$", line.strip())
        if m and "--from" not in line:
            out |= {p for p in m.group(1).split() if p.endswith(".py") and p.split("/")[0] in PKGS}
    return out


def test_imports_of_copied_modules_are_copied():
    files = copied_files()
    assert "sourcing/config.py" in files and "sourcing/sqltemplate.py" in files
    missing = []
    for f in sorted(files):
        if f.endswith("__init__.py"):          # __init__ chi nhac runner/state/writer trong TYPE_CHECKING + nap luoi: app khong nap
            continue
        pkg = f.split("/")[0]
        for node in ast.walk(ast.parse((ROOT / f).read_text(encoding="utf-8"))):
            if not isinstance(node, ast.ImportFrom) or not node.module:
                continue
            if node.level == 1:
                target = f"{pkg}/{node.module.replace('.', '/')}.py"
            elif node.level == 0 and node.module.split(".")[0] in PKGS and "." in node.module:
                target = f"{node.module.replace('.', '/')}.py"
            else:
                continue
            if target not in files and not (ROOT / target.replace(".py", "/__init__.py")).exists():
                missing.append(f"{f} -> {target}")
    assert not missing, missing


def test_copied_files_not_excluded_by_dockerignore():
    """Build context goc repo: .dockerignore loai ca thu muc sourcing/... roi mo ngoai le `!file`. Thieu ngoai le -> COPY bao not found."""
    lines = [l.strip() for l in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines() if l.strip() and not l.startswith("#")]
    excluded_dirs = {l for l in lines if not l.startswith("!") and "/" not in l and "*" not in l}
    allowed = {l[1:] for l in lines if l.startswith("!")}
    blocked = [f for f in sorted(copied_files())
               if f.split("/")[0] in excluded_dirs and f not in allowed and not any(f.startswith(a.rstrip("/") + "/") for a in allowed)]
    assert not blocked, blocked
