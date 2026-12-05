#!/usr/bin/env python3
"""Скачивает все внешние фото из catalog.json локально в docs/images/bouquets/
и переписывает ссылки на локальные пути, чтобы витрина не зависела от чужих серверов.

Запуск у себя на компьютере:
    python3 scripts/download_images.py
"""
import json
import urllib.request
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
OUT_DIR = BASE / "docs" / "images" / "bouquets"
OUT_DIR.mkdir(parents=True, exist_ok=True)

catalog_path = BASE / "catalog.json"
items = json.loads(catalog_path.read_text(encoding="utf-8"))
headers = {"User-Agent": "Mozilla/5.0 (compatible; BloomyCatalogSync/1.0)"}

ok, failed = 0, 0
for item in items:
    url = str(item.get("img") or "").strip()
    if not url.startswith("http"):
        continue
    ext = ".jpg"
    low = url.lower().split("?")[0]
    for cand in (".webp", ".png", ".jpeg", ".jpg"):
        if low.endswith(cand):
            ext = cand
            break
    target = OUT_DIR / f"{item['id']}{ext}"
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = resp.read()
        if len(data) < 2000:
            raise ValueError("слишком маленький файл")
        target.write_bytes(data)
        item["img"] = f"images/bouquets/{target.name}"
        ok += 1
        print(f"OK: {item['id']} -> {item['img']}")
    except Exception as e:
        failed += 1
        print(f"SKIP ({e}): {item['id']} ({url})")

catalog_path.write_text(json.dumps(items, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
(BASE / "docs" / "catalog.json").write_text(json.dumps(items, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print(f"Готово: скачано {ok}, пропущено {failed}. Теперь сделайте git add docs/images catalog.json docs/catalog.json && git commit.")
