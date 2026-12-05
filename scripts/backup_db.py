"""Безопасный онлайн-бэкап SQLite (поддерживает WAL) с ротацией старых копий.

Пример запуска по cron (каждый день в 03:00):
    0 3 * * * /opt/momento/.venv/bin/python /opt/momento/scripts/backup_db.py
"""

import os
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("DB_PATH") or (ROOT / "data" / "momento.db"))
BACKUP_DIR = Path(os.getenv("BACKUP_DIR") or (ROOT / "backups"))
KEEP_DAYS = int(os.getenv("BACKUP_KEEP_COUNT", "14"))


def backup_sqlite(src_path: Path = DB_PATH, dst_dir: Path = BACKUP_DIR, keep: int = KEEP_DAYS) -> Path:
    if not src_path.exists():
        raise FileNotFoundError(f"База данных не найдена: {src_path}")
    dst_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dst_path = dst_dir / f"momento_{stamp}.db"

    src = sqlite3.connect(str(src_path))
    dst = sqlite3.connect(str(dst_path))
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()

    try:
        os.chmod(dst_path, 0o600)
    except OSError:
        pass

    backups = sorted(dst_dir.glob("momento_*.db"), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in backups[keep:]:
        try:
            old.unlink()
        except OSError:
            pass

    return dst_path


if __name__ == "__main__":
    try:
        out = backup_sqlite()
        print(f"Бэкап создан: {out}")
    except Exception as e:
        print(f"Ошибка бэкапа: {e}", file=sys.stderr)
        sys.exit(1)
