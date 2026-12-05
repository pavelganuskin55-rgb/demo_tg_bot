#!/usr/bin/env python3
"""Синхронизирует config.json и catalog.json в папку docs/ для статической витрины."""
import shutil
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
for name in ("config.json", "catalog.json"):
    shutil.copy2(BASE / name, BASE / "docs" / name)
    print(f"Synced {name} -> docs/{name}")
