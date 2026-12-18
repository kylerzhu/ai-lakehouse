"""从 BIRD 的 dev.zip 中只取出 Agent 用到的 SQLite 数据库，放到 data/db/<db_id>/<db_id>.sqlite。可重复运行。

先下载到 data/raw/bird/dev.zip（346 MB，CC BY-SA 4.0）：
https://bird-bench.oss-cn-beijing.aliyuncs.com/dev.zip
用法：uv run python scripts/prepare_db.py
"""

import shutil
import sqlite3
import sys
import tempfile
import zipfile
from pathlib import Path

DB_IDS = ("superhero", "student_club", "formula_1")
RAW = Path("data/raw/bird/dev.zip")
OUT = Path("data/db")


def main() -> None:
    if not RAW.is_file():
        sys.exit(f"缺少 {RAW}，下载方式见本文件开头")
    with tempfile.TemporaryDirectory(dir=RAW.parent) as tmp, zipfile.ZipFile(RAW) as outer:
        inner_name = next(n for n in outer.namelist() if n.endswith("dev_databases.zip"))
        inner_path = Path(tmp) / "inner.zip"
        with outer.open(inner_name) as src, inner_path.open("wb") as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        with zipfile.ZipFile(inner_path) as inner:
            for db_id in DB_IDS:
                member = next(
                    n
                    for n in inner.namelist()
                    if n.endswith(f"/{db_id}/{db_id}.sqlite") and "__MACOSX" not in n
                )
                target = OUT / db_id / f"{db_id}.sqlite"
                target.parent.mkdir(parents=True, exist_ok=True)
                part = target.with_suffix(".part")
                with inner.open(member) as src, part.open("wb") as dst:
                    shutil.copyfileobj(src, dst, 1 << 20)
                part.replace(target)
                con = sqlite3.connect(f"{target.resolve().as_uri()}?mode=ro", uri=True)
                ok = con.execute("PRAGMA quick_check").fetchone()[0]
                n = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'").fetchone()[0]
                con.close()
                print(f"{db_id}: {target.stat().st_size / 1e6:.1f} MB, {n} 张表, 完整性检查 {ok}")
                if ok != "ok":
                    sys.exit(1)


if __name__ == "__main__":
    main()
