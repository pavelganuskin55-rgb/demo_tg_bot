"""Telegram-бот + встроенный HTTP API бэкенд цветочного магазина (v4 Full-Stack Edition).

Архитектурные улучшения v4:
- Встроенный aiohttp.web сервер на 0.0.0.0:8080:
  * GET  /health           — мониторинг (исправлен проброс порта Docker).
  * GET  /api/bootstrap    — живой конфиг + живой каталог (с учётом /stop и /price из SQLite!).
  * POST /api/validate-promo — живая проверка промокода.
  * POST /api/orders       — приём заказов с криптографической проверкой Telegram initData (HMAC-SHA256)!
                             Работает с ЛЮБОЙ точки входа (t.me/bot/app, кнопка меню, реклама, QR).
  * GET  /api/my-orders    — личный кабинет / история заказов покупателя по initData HMAC.
  * GET  /                 — раздача витрины docs/ прямо с VPS (или работа с Netlify через CORS).
- Все операции с SQLite вынесены в asyncio.to_thread() (event loop не блокируется).
- Атомарные переходы статусов в SQL + воркеры повторной доставки И флористу, И покупателю.
- Зоны доставки, промокоды (/promo_add, /promo_del, /promos) и живой каталог с синхронизацией в реальном времени.
- Подпись вебхука Google Apps Script через HMAC-SHA256 + timestamp + nonce (без открытого секрета в JSON).
"""

import argparse
import asyncio
import csv
import hashlib
import hmac
import html
import io
import json
import logging
import math
import os
import re
import secrets
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qsl
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    ErrorEvent,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    MenuButtonWebApp,
    Message,
    Update,
    WebAppInfo,
)
from dotenv import load_dotenv

from db import Database, SlotFullError

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("momento_bot")

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
CATALOG_PATH = BASE_DIR / "catalog.json"
DOCS_DIR = BASE_DIR / "docs"


def env_str(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def env_int(name: str, default: int) -> int:
    raw = env_str(name)
    return int(raw) if raw else default


def env_bool(name: str, default: bool = False) -> bool:
    raw = env_str(name).lower()
    return default if not raw else raw in ("1", "true", "yes", "on", "да")


def load_app_config(path: Path = CONFIG_PATH) -> dict[str, Any]:
    if not path.exists():
        raise RuntimeError(f"Не найден файл конфигурации {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise RuntimeError("config.json должен содержать JSON-объект")
    return data


APP_CONFIG = load_app_config()

SHOP_NAME: str = str(APP_CONFIG.get("shop_name") or "BLOOMY").strip()
TZ_NAME: str = str(APP_CONFIG.get("timezone") or "Europe/Moscow").strip()
WORK_HOURS_START: str = str(APP_CONFIG.get("work_hours_start") or "09:00").strip()
WORK_HOURS_END: str = str(APP_CONFIG.get("work_hours_end") or "22:00").strip()
DELIVERY_TIME_TEXT: str = str(APP_CONFIG.get("delivery_time_text") or "от 60 минут").strip()
DELIVERY_FEE: int = int(APP_CONFIG.get("delivery_fee", 450))
FREE_DELIVERY_FROM: int = int(APP_CONFIG.get("free_delivery_from", 5000))
DELIVERY_ZONES: dict[str, dict[str, Any]] = {
    str(z["id"]): {
        "id": str(z["id"]),
        "label": str(z["label"]),
        "fee": int(z["fee"]),
        "free_from": int(z.get("free_from", FREE_DELIVERY_FROM)),
    }
    for z in (APP_CONFIG.get("delivery_zones") or [])
    if isinstance(z, dict) and z.get("id")
}
PICKUP_ADDRESS: str = str(APP_CONFIG.get("pickup_address") or "ул. Примерная, д. 10").strip()
PAYMENT_INFO: str = str(
    APP_CONFIG.get("payment_info") or "Оплата при получении (наличными или картой курьеру) либо по согласованию с флористом."
).strip()
PAYMENT_LINK: str = str(APP_CONFIG.get("payment_link") or "").strip()
PDN_RETENTION_DAYS: int = int(APP_CONFIG.get("pdn_retention_days", 90))

MAX_ORDER_TOTAL: int = int(APP_CONFIG.get("max_order_total", 100_000))
MAX_TOTAL_ROSES: int = int(APP_CONFIG.get("max_total_roses", 301))
MAX_ITEM_QTY: int = int(APP_CONFIG.get("max_item_qty", 10))
MAX_CART_POSITIONS: int = int(APP_CONFIG.get("max_cart_positions", 20))
ALLOWED_TIME_SLOTS: set[str] = {str(s).strip() for s in (APP_CONFIG.get("time_slots") or []) if str(s).strip()}
MAX_ORDERS_PER_SLOT: int = int(APP_CONFIG.get("max_orders_per_slot", 0) or 0)
DEFAULT_HOLIDAY_MODE: bool = bool(APP_CONFIG.get("holiday_mode", False))
_broadcast_running: bool = False


def get_holiday_mode() -> bool:
    if db is not None:
        val = db.get_setting("holiday_mode", "")
        if val in ("1", "true", "on"):
            return True
        if val in ("0", "false", "off"):
            return False
    return DEFAULT_HOLIDAY_MODE

RATE_CFG: dict[str, Any] = APP_CONFIG.get("rate_limits") or {}
ORDERS_PER_HOUR: int = int(RATE_CFG.get("orders_per_hour", 3))
ORDER_COOLDOWN_SEC: float = float(RATE_CFG.get("order_cooldown_sec", 60))
QUESTIONS_PER_HOUR: int = int(RATE_CFG.get("questions_per_hour", 30))

CUSTOM_ROSE_PRICES: dict[str, tuple[str, int]] = {}
for item in APP_CONFIG.get("custom_roses") or []:
    key = str(item.get("key") or "").strip().casefold()
    label = str(item.get("label") or "").strip()
    price = int(item.get("price") or 0)
    if key and label and price > 0:
        CUSTOM_ROSE_PRICES[key] = (label, price)

CUSTOM_ROSE_NAME_RE = re.compile(r"^(.+?)\s*\((\d{1,3})\s*шт\)$", re.IGNORECASE)

BOT_TOKEN = env_str("BOT_TOKEN")
ADMIN_CHAT_ID_RAW = env_str("ADMIN_CHAT_ID")
ADMIN_USER_IDS_RAW = env_str("ADMIN_USER_IDS")
WEBAPP_URL = env_str("WEBAPP_URL")
DB_PATH = env_str("DB_PATH", str(BASE_DIR / "data" / "momento.db"))
API_HOST = env_str("API_HOST", "0.0.0.0")
from urllib.parse import urlparse as _urlparse

API_PORT = env_int("PORT", env_int("API_PORT", 8080))
_raw_cors = env_str("CORS_ALLOW_ORIGIN", "")
if _raw_cors:
    CORS_ALLOW_ORIGIN = _raw_cors
elif WEBAPP_URL:
    _u = _urlparse(WEBAPP_URL)
    CORS_ALLOW_ORIGIN = f"{_u.scheme}://{_u.netloc}" if _u.scheme and _u.netloc else "*"
else:
    CORS_ALLOW_ORIGIN = "*"
WEBHOOK_BASE_URL = (env_str("WEBHOOK_BASE_URL") or env_str("RENDER_EXTERNAL_URL")).rstrip("/")
WEBHOOK_SECRET_TOKEN = env_str("WEBHOOK_SECRET_TOKEN") or hashlib.sha256((BOT_TOKEN + ":bloomy_wh").encode()).hexdigest()[:48]
ASSORTMENT_CSV_URL = env_str("ASSORTMENT_CSV_URL") or str(APP_CONFIG.get("sheet_csv_url") or "").strip()
STRICT_CSV_CATALOG = env_bool("STRICT_CSV_CATALOG", False)
ORDERS_WEBHOOK_URL = env_str("ORDERS_WEBHOOK_URL")
ORDERS_WEBHOOK_SECRET = env_str("ORDERS_WEBHOOK_SECRET")

try:
    LOCAL_TZ = ZoneInfo(TZ_NAME)
except (ZoneInfoNotFoundError, ValueError):
    LOCAL_TZ = timezone(timedelta(hours=3))

TOKEN_RE = re.compile(r"^\d+:[A-Za-z0-9_-]{20,}$")
HTTPS_ASCII_RE = re.compile(r"^https://[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+$")
CTRL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]")
ALLOWED_PHONE_CHARS_RE = re.compile(r"^[0-9+\-\s().]+$")
WHEN_RE = re.compile(r"^(Сегодня|Завтра|\d{2}\.\d{2}\.\d{4}),\s*(.+)$")
EXACT_TIME_RE = re.compile(r"^к\s+(\d{2}):(\d{2})$")

ACK_WORDS = frozenset({
    "ок", "окей", "ok", "okay", "спасибо", "спс", "благодарю",
    "понял", "поняла", "хорошо", "ладно", "ясно", "супер", "отлично", "+", "👍",
})

COMPLAINT_RE = re.compile(
    r"(где\s+мо[яйе]|где\s+заказ|уже\s+\d+\s*(час|мин)|опозда\w*|не\s+приехал\w*|"
    r"не\s+достав\w*|завял\w*|испорч\w*|жалоб\w*|возврат\w*|ужас\w*|кошмар\w*|"
    r"проблем\w*|обман\w*|отмен\w*|претензи\w*|верните\s+деньги|плох\w*\s+букет)",
    re.IGNORECASE,
)

STATUS_PREFIX = "<b>Статус:</b>"
CATALOG_TTL_SEC = 60.0
CATALOG_MAX_STALE_SEC = 3600.0
TELEGRAM_MAX_LEN = 4000

router = Router()

ADMIN_CHAT_ID: Optional[int] = None
ADMIN_USER_IDS: set[int] = set()
db: Optional[Database] = None
_catalog_cache: dict[str, Any] = {"ts": 0.0, "data": None}
_local_catalog: Optional[dict[str, Any]] = None


# --------------------------------------------------------------------------- #
# Async обёртка для SQLite (не блокирует event loop aiogram 3!)
# --------------------------------------------------------------------------- #

async def db_call(fn, *args, **kwargs):
    return await asyncio.to_thread(fn, *args, **kwargs)


# --------------------------------------------------------------------------- #
# Криптографическая проверка Telegram WebApp initData (HMAC-SHA256)
# --------------------------------------------------------------------------- #

def verify_telegram_init_data(init_data: str, bot_token: str, max_age_sec: int = 86400) -> Optional[dict[str, Any]]:
    """Проверяет подпись Telegram Mini App initData по официальной спецификации.
    Возвращает dict с полем user ({id, username, first_name...}) или None при невалидной подписи.
    """
    if not init_data or not bot_token:
        return None
    pairs = dict(parse_qsl(init_data, keep_blank_values=True))
    received_hash = pairs.pop("hash", "")
    if not received_hash:
        return None

    auth_date_str = pairs.get("auth_date", "")
    if not auth_date_str.isdigit():
        return None
    if abs(time.time() - int(auth_date_str)) > max_age_sec:
        return None

    data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    expected_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()

    if not hmac.compare_digest(expected_hash, received_hash.lower()):
        return None

    user_raw = pairs.get("user")
    if not user_raw:
        return None
    try:
        user_obj = json.loads(user_raw)
    except Exception:
        return None
    if not isinstance(user_obj, dict) or not isinstance(user_obj.get("id"), int):
        return None
    return {"user": user_obj, "auth_date": int(auth_date_str)}


# --------------------------------------------------------------------------- #
# Подпись HMAC-SHA256 + timestamp + nonce для Google Apps Script
# --------------------------------------------------------------------------- #

def sign_sheets_envelope(payload: dict[str, Any], secret: str) -> dict[str, Any]:
    ts = int(time.time())
    nonce = secrets.token_hex(12)
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    sig = hmac.new(secret.encode("utf-8"), f"{ts}.{nonce}.{body}".encode("utf-8"), hashlib.sha256).hexdigest()
    return {"ts": ts, "nonce": nonce, "sig": sig, "body": body}


# --------------------------------------------------------------------------- #
# Утилиты и валидация
# --------------------------------------------------------------------------- #

def now_local() -> datetime:
    return datetime.now(LOCAL_TZ)



_http_session: Optional[aiohttp.ClientSession] = None


async def get_http_session() -> aiohttp.ClientSession:
    global _http_session
    if _http_session is None or _http_session.closed:
        _http_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
    return _http_session


async def close_http_session() -> None:
    global _http_session
    if _http_session is not None and not _http_session.closed:
        await _http_session.close()
    _http_session = None


def _csv_safe(val: Any) -> Any:
    if isinstance(val, (int, float)):
        return val
    s = str(val if val is not None else "")
    if s and s[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


def safe_truncate_html(text: str, limit: int = TELEGRAM_MAX_LEN) -> str:
    if len(text) <= limit:
        return text
    cut = text[: max(0, limit - 12)]
    # Убираем обрезанный незакрытый HTML-тег на конце
    last_open = cut.rfind("<")
    last_close = cut.rfind(">")
    if last_open > last_close:
        cut = cut[:last_open]
    # Закрываем возможные незакрытые <b> или <i>
    for tag in ("i", "b"):
        if cut.count(f"<{tag}>") > cut.count(f"</{tag}>"):
            cut += f"</{tag}>"
    return cut + "…"


def esc(value: Any) -> str:
    return html.escape(str(value if value is not None else "").strip(), quote=False)


def text_of(value: Any) -> str:
    if isinstance(value, bool):
        return ""
    return str(value) if isinstance(value, (str, int, float)) else ""


def one_line(value: Any, max_len: int) -> str:
    return " ".join(CTRL_RE.sub(" ", text_of(value)).split())[:max_len]


def multi_line(value: Any, max_len: int, max_lines: int = 5) -> str:
    s = text_of(value).replace("\r\n", "\n").replace("\r", "\n")
    lines = [ln for ln in (one_line(p, max_len) for p in s.split("\n")) if ln]
    return "\n".join(lines[:max_lines])[:max_len]


def to_int(value: Any, min_v: int, max_v: int) -> Optional[int]:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        num = value
    elif isinstance(value, float):
        if not math.isfinite(value) or value != int(value):
            return None
        num = int(value)
    elif isinstance(value, str):
        s = value.strip().replace(" ", "").replace("\u00a0", "")
        if not re.fullmatch(r"\d{1,9}", s):
            return None
        num = int(s)
    else:
        return None
    return num if min_v <= num <= max_v else None


def normalize_phone(raw: Any) -> Optional[str]:
    s = one_line(raw, 30)
    if not s or not ALLOWED_PHONE_CHARS_RE.match(s):
        return None
    digits = re.sub(r"\D", "", s)
    if len(digits) == 10 and digits.startswith("9"):
        return f"+7{digits}"
    if len(digits) == 11 and digits[0] in ("7", "8"):
        return f"+7{digits[1:]}"
    if s.startswith("+") and 10 <= len(digits) <= 15:
        return f"+{digits}"
    return None


def _hhmm_to_min(hhmm: str) -> Optional[int]:
    parts = hhmm.split(":")
    if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
        return None
    h, m = int(parts[0]), int(parts[1])
    return h * 60 + m if (0 <= h <= 23 and 0 <= m <= 59) else None


SLOT_RE = re.compile(r"^(\d{2}:\d{2})\s*[–-]\s*(\d{2}:\d{2})$")


def _parse_slot(slot_part: str) -> Optional[tuple[int, int]]:
    m = SLOT_RE.match(slot_part.strip())
    if not m:
        return None
    a, b = _hhmm_to_min(m.group(1)), _hhmm_to_min(m.group(2))
    return (a, b) if a is not None and b is not None else None


def _resolve_day(day_part: str, today: date) -> tuple[Optional[date], Optional[str]]:
    if day_part == "Сегодня":
        return today, None
    if day_part == "Завтра":
        return today + timedelta(days=1), None
    try:
        d, mo, y = map(int, day_part.split("."))
        target_date = date(y, mo, d)
    except ValueError:
        return None, "Указана несуществующая дата получения."
    if target_date < today:
        return None, "Нельзя оформить заказ на прошедшую дату."
    if target_date > today + timedelta(days=30):
        return None, "Заказ можно оформить не более чем на 30 дней вперёд."
    return target_date, None


def validate_when_server(when_text: str, current_dt: Optional[datetime] = None, holiday_mode: Optional[bool] = None) -> Optional[str]:
    m = WHEN_RE.match(when_text.strip())
    if not m:
        return "Некорректный формат времени получения. Выберите дату и слот в витрине."
    now_dt = current_dt or now_local()
    today = now_dt.date()
    day_part, slot_part = m.group(1), m.group(2).strip()

    target_date, day_err = _resolve_day(day_part, today)
    if day_err:
        return day_err

    cur_min = now_dt.hour * 60 + now_dt.minute
    start_min, end_min = _hhmm_to_min(WORK_HOURS_START), _hhmm_to_min(WORK_HOURS_END)

    is_holiday = get_holiday_mode() if holiday_mode is None else bool(holiday_mode)
    if slot_part == "Как можно быстрее":
        if is_holiday:
            return "В праздничный день доставка работает только по фиксированным интервалам. Выберите удобный слот."
        if target_date == today and end_min is not None and cur_min >= end_min:
            return "Сейчас магазин уже закрыт. Выберите «Завтра» или другое время."
        return None

    if slot_part in ALLOWED_TIME_SLOTS:
        if target_date == today:
            bounds = _parse_slot(slot_part)
            if bounds is not None and bounds[1] <= cur_min:
                return "Выбранный интервал на сегодня уже прошёл. Выберите другой слот или «Завтра»."
        return None

    em = EXACT_TIME_RE.match(slot_part)
    if em and is_holiday:
        return "В праздничный день точное время недоступно — выберите один из интервалов доставки."
    if not em:
        return "Выбран недопустимый интервал времени. Выберите слот в витрине."
    h, mi = int(em.group(1)), int(em.group(2))
    if not (0 <= h <= 23 and 0 <= mi <= 59):
        return "Указано некорректное точное время."
    t_min = h * 60 + mi
    if start_min is not None and end_min is not None and not (start_min <= t_min <= end_min):
        return f"Выберите время в рабочие часы магазина ({WORK_HOURS_START}–{WORK_HOURS_END})."
    if target_date == today and t_min < cur_min + 15:
        return "Выбранное время на сегодня уже прошло. Укажите более позднее время."
    return None


def compute_slot_key(when_text: str, current_dt: Optional[datetime] = None) -> str:
    """Ключ «календарная дата|интервал» для учёта лимита заказов на слот.
    «Сегодня»/«Завтра» приводятся к реальной дате (иначе «Сегодня, 12:00–15:00» из разных дней
    копилось бы в один счётчик). «Как можно быстрее» не лимитируется; точное время относится
    к тому слоту, в который оно попадает."""
    m = WHEN_RE.match(str(when_text or "").strip())
    if not m:
        return ""
    now_dt = current_dt or now_local()
    target_date, err = _resolve_day(m.group(1), now_dt.date())
    if err or target_date is None:
        return ""
    slot_part = m.group(2).strip()
    if slot_part in ALLOWED_TIME_SLOTS:
        return f"{target_date.isoformat()}|{slot_part}"
    em = EXACT_TIME_RE.match(slot_part)
    if em:
        t_min = int(em.group(1)) * 60 + int(em.group(2))
        for slot in sorted(ALLOWED_TIME_SLOTS):
            bounds = _parse_slot(slot)
            if bounds and bounds[0] <= t_min < bounds[1]:
                return f"{target_date.isoformat()}|{slot}"
    return ""


def _reject_constant(name: str):
    raise ValueError(f"недопустимая константа JSON: {name}")


def contact_html(username: str, user_id: int) -> str:
    if username:
        return f"@{esc(username)}"
    return f'<a href="tg://user?id={user_id}">Написать клиенту</a>'


# --------------------------------------------------------------------------- #
# Серверный каталог (с живыми оверрайдами /stop и /price из SQLite)
# --------------------------------------------------------------------------- #

def _parse_price(raw: Any) -> Optional[int]:
    s = re.sub(r"[^\d.,]", "", str(raw or "")).replace(",", ".")
    if not s:
        return None
    try:
        value = float(s)
    except ValueError:
        return None
    return int(round(value)) if value >= 1 else None


RU_CATEGORY_MAP = {
    "розы": "roses",
    "пионы": "peonies",
    "пионы и тюльпаны": "peonies",
    "тюльпаны": "peonies",
    "коробки": "boxes",
    "коробки и корзины": "boxes",
    "корзины": "boxes",
    "авторские": "designer",
    "авторские и сезонные": "designer",
    "сезонные": "designer",
    "дополнения": "addon",
    "допы": "addon",
}

RU_OCCASION_MAP = {
    "романтика": "romantic",
    "свидание": "romantic",
    "день рождения": "birthday",
    "спасибо": "thanks",
    "благодарность": "thanks",
    "извинение": "apology",
    "без повода": "justbecause",
    "любой": "all",
    "все": "all",
}


def _pick_col(row: dict[str, str], *keys: str) -> str:
    for k in keys:
        if k in row and row[k] != "":
            return row[k]
    return ""


def parse_assortment_csv(text: str) -> dict[str, Any]:
    by_id, by_name, items_list = {}, {}, []
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")))
    for idx, raw_row in enumerate(reader, start=1):
        row = {(k or "").strip().lower(): (v or "").strip() for k, v in raw_row.items()}
        name = _pick_col(row, "name", "название букета", "название", "букет")
        price = _parse_price(_pick_col(row, "price", "цена (₽)", "цена, ₽", "цена"))
        if not name or price is None:
            continue
        item_id = _pick_col(row, "id", "артикул", "код") or f"item-{idx}"
        raw_cat = _pick_col(row, "category", "категория").lower()
        category = RU_CATEGORY_MAP.get(raw_cat, raw_cat or "roses")
        raw_occ = _pick_col(row, "occasion", "повод").lower()
        occasion = RU_OCCASION_MAP.get(raw_occ, raw_occ or "all")
        has_stock_col = any(k in row for k in ("in_stock", "в наличии", "наличие"))
        raw_stock = _pick_col(row, "in_stock", "в наличии", "наличие")
        entry = {
            "id": item_id,
            "category": category,
            "occasion": occasion,
            "name": name,
            "desc": _pick_col(row, "desc", "описание"),
            "price": price,
            "img": _pick_col(row, "img", "ссылка на фото", "фото") or "images/red25.jpg",
            # Нет колонки «В наличии» — считаем, что всё в наличии (иначе витрина пустая)
            "in_stock": raw_stock.upper() in ("TRUE", "ИСТИНА", "1", "YES", "Y", "ДА", "+", "✓") if has_stock_col else True,
        }
        by_id[item_id.casefold()] = entry
        by_name[name.casefold()] = entry
        items_list.append(entry)
    return {"by_id": by_id, "by_name": by_name, "items": items_list}


def load_local_catalog(path: Path = CATALOG_PATH) -> Optional[dict[str, Any]]:
    if not path.exists():
        return None
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise RuntimeError("catalog.json должен содержать JSON-массив товаров")
    by_id, by_name, items_list = {}, {}, []
    for idx, row in enumerate(raw, start=1):
        if not isinstance(row, dict):
            continue
        name = str(row.get("name") or "").strip()
        price = _parse_price(row.get("price"))
        if not name or price is None:
            continue
        item_id = str(row.get("id") or f"item-{idx}").strip()
        entry = {
            "id": item_id,
            "category": str(row.get("category") or "roses").lower(),
            "occasion": str(row.get("occasion") or "all").lower(),
            "name": name,
            "desc": str(row.get("desc") or "").strip(),
            "price": price,
            "img": str(row.get("img") or "images/red25.jpg").strip(),
            "in_stock": bool(row.get("in_stock", True)),
        }
        by_id[item_id.casefold()] = entry
        by_name[name.casefold()] = entry
        items_list.append(entry)
    return {"by_id": by_id, "by_name": by_name, "items": items_list} if by_name else None


def apply_db_overrides(base_catalog: dict[str, Any], overrides: dict[str, dict[str, Any]]) -> dict[str, Any]:
    by_id, by_name, items_list = {}, {}, []
    for raw_entry in base_catalog["items"]:
        entry = dict(raw_entry)
        ov = overrides.get(entry["id"].casefold())
        if ov:
            if ov["price"] is not None:
                entry["price"] = int(ov["price"])
            if ov["in_stock"] is not None:
                # Если в Google Таблице снята галочка (False), товар остаётся скрытым; /stop скрывает всегда
                entry["in_stock"] = bool(entry["in_stock"]) and bool(ov["in_stock"])
        by_id[entry["id"].casefold()] = entry
        by_name[entry["name"].casefold()] = entry
        items_list.append(entry)
    return {"by_id": by_id, "by_name": by_name, "items": items_list}


async def load_catalog() -> Optional[dict[str, Any]]:
    overrides = await db_call(db.get_catalog_overrides) if db is not None else {}
    if not ASSORTMENT_CSV_URL:
        return apply_db_overrides(_local_catalog, overrides) if _local_catalog is not None else None

    now = time.monotonic()
    cached = _catalog_cache["data"]
    age = now - float(_catalog_cache["ts"])
    if cached is not None and age < CATALOG_TTL_SEC:
        return apply_db_overrides(cached, overrides)

    try:
        session = await get_http_session()
        async with session.get(ASSORTMENT_CSV_URL, timeout=aiohttp.ClientTimeout(total=8)) as resp:
            resp.raise_for_status()
            text = await resp.text(encoding="utf-8")
        data = parse_assortment_csv(text)
        if not data["by_name"]:
            raise ValueError("пустой CSV")
        _catalog_cache["data"] = data
        _catalog_cache["ts"] = now
        return apply_db_overrides(data, overrides)
    except Exception as e:
        logger.warning("Сбой CSV-каталога: %s", e)
        if cached is not None and age <= CATALOG_MAX_STALE_SEC:
            return apply_db_overrides(cached, overrides)
        if STRICT_CSV_CATALOG:
            return None
        return apply_db_overrides(_local_catalog, overrides) if _local_catalog is not None else None


def _verify_custom_rose_item(it: dict[str, Any]) -> tuple[Optional[bool], int]:
    m = CUSTOM_ROSE_NAME_RE.match(it["name"])
    is_custom_id = it.get("id", "").startswith("custom-")
    if not m and not is_custom_id:
        return None, 0
    if not m:
        return False, 0
    sort_key = m.group(1).strip().casefold()
    cnt = int(m.group(2))
    if sort_key not in CUSTOM_ROSE_PRICES or not (1 <= cnt <= MAX_TOTAL_ROSES):
        return False, 0
    canonical_sort, unit_price = CUSTOM_ROSE_PRICES[sort_key]
    it["name"] = f"{canonical_sort} ({cnt} шт)"
    it["price"] = cnt * unit_price
    return True, cnt


def apply_catalog(items: list[dict[str, Any]], catalog: dict[str, Any]) -> tuple[Optional[str], int]:
    total_roses = 0
    for it in items:
        custom_res, rose_cnt = _verify_custom_rose_item(it)
        if custom_res is True:
            total_roses += rose_cnt * it["qty"]
            continue
        if custom_res is False:
            return f"Некорректные параметры букета «{esc(it['name'])}».", 0

        entry = catalog["by_id"].get(it["id"].casefold()) if it.get("id") else None
        if entry is None:
            entry = catalog["by_name"].get(it["name"].casefold())
        if entry is None:
            return f"Позиция «{esc(it['name'])}» не найдена в актуальном каталоге.", 0
        if not entry["in_stock"]:
            return f"К сожалению, «{esc(entry['name'])}» сейчас нет в наличии.", 0
        it["price"] = entry["price"]
        it["name"] = entry["name"]

    if total_roses > MAX_TOTAL_ROSES:
        return f"Суммарное количество роз ({total_roses} шт) превышает лимит ({MAX_TOTAL_ROSES} шт).", total_roses
    return None, total_roses


# --------------------------------------------------------------------------- #
# Валидация заказа (зоны доставки + промокод + fail-closed цены)
# --------------------------------------------------------------------------- #

def parse_order_payload(
    raw_json: str,
    catalog: Optional[dict[str, Any]],
    promo_row: Optional[dict[str, Any]] = None,
    current_dt: Optional[datetime] = None,
):
    generic_error = "Не удалось распознать данные заказа. Попробуйте оформить заново."
    if catalog is None:
        return None, "Каталог временно недоступен. Повторите попытку через пару минут."

    try:
        raw = json.loads(raw_json, parse_constant=_reject_constant) if isinstance(raw_json, str) else raw_json
    except Exception:
        return None, generic_error
    if not isinstance(raw, dict):
        return None, generic_error

    if raw.get("consent") is not True:
        return None, "Необходимо согласие на обработку персональных данных."

    raw_items = raw.get("items")
    if not isinstance(raw_items, list) or not (1 <= len(raw_items) <= MAX_CART_POSITIONS):
        return None, f"Корзина пуста или превышает лимит ({MAX_CART_POSITIONS} позиций)."

    items = []
    for it in raw_items:
        if not isinstance(it, dict):
            return None, generic_error
        name = one_line(it.get("name"), 100)
        item_id = one_line(it.get("id"), 50)
        qty_raw = it.get("qty")
        qty = 1 if qty_raw is None else to_int(qty_raw, 1, MAX_ITEM_QTY)
        if not name or qty is None:
            return None, f"Проверьте количество позиций (максимум {MAX_ITEM_QTY} шт на позицию)."
        items.append({"id": item_id, "name": name, "qty": qty, "price": 0})

    error, _ = apply_catalog(items, catalog)
    if error:
        return None, error

    mode = "delivery" if raw.get("mode") == "delivery" else "pickup"
    name_client = one_line(raw.get("name"), 80)
    if not name_client:
        return None, "Укажите ваше имя при оформлении заказа."

    phone = normalize_phone(raw.get("phone"))
    if phone is None:
        return None, "Укажите корректный номер телефона (например, +7 999 000-00-00, без букв)."

    when_text = one_line(raw.get("when"), 80)
    when_err = validate_when_server(when_text, current_dt=current_dt)
    if when_err:
        return None, when_err

    zone_id = one_line(raw.get("deliveryZone"), 40)
    zone_label = ""
    if mode == "delivery":
        address = one_line(raw.get("address"), 220)
        if len(address) < 5:
            return None, "Укажите адрес доставки."
        if DELIVERY_ZONES:
            zone = DELIVERY_ZONES.get(zone_id) or next(iter(DELIVERY_ZONES.values()))
            zone_label = zone["label"]
            base_fee, free_from = zone["fee"], zone["free_from"]
        else:
            base_fee, free_from = DELIVERY_FEE, FREE_DELIVERY_FROM
    else:
        address = f"{PICKUP_ADDRESS} (ежедневно {WORK_HOURS_START}–{WORK_HOURS_END})"
        base_fee, free_from = 0, 0

    recipient_name = one_line(raw.get("recipientName"), 80)
    recipient_phone = ""
    if recipient_name:
        recipient_phone_norm = normalize_phone(raw.get("recipientPhone"))
        if recipient_phone_norm is None:
            return None, "Укажите корректный номер телефона получателя."
        recipient_phone = recipient_phone_norm

    subtotal = sum(i["price"] * i["qty"] for i in items)
    promo_code = ""
    discount = 0
    if promo_row is not None:
        promo_code = str(promo_row["code"])
        # Целочисленное округление «half up» — идентично Math.round на витрине (у Python round() банковское!)
        discount = (subtotal * int(promo_row["discount_percent"]) + 50) // 100

    discounted_subtotal = max(1, subtotal - discount)
    delivery_fee = base_fee if (mode == "delivery" and discounted_subtotal < free_from) else 0
    total = discounted_subtotal + delivery_fee

    if total > MAX_ORDER_TOTAL:
        return None, f"Сумма заказа ({total} ₽) превышает лимит ({MAX_ORDER_TOTAL} ₽). Напишите флористу в чат."

    client_total = to_int(raw.get("clientTotal"), 1, 10_000_000)
    if client_total is not None and client_total != total:
        return None, f"Цены обновились: актуальная сумма {total} ₽ (вместо {client_total} ₽). Обновите витрину."

    return {
        "name": name_client,
        "phone": phone,
        "recipientName": recipient_name,
        "recipientPhone": recipient_phone,
        "anonymous": bool(raw.get("anonymous")),
        "mode": mode,
        "address": address,
        "deliveryZone": zone_label,
        "when": when_text,
        "slotKey": compute_slot_key(when_text, current_dt),
        "cardText": multi_line(raw.get("cardText"), 250),
        "items": items,
        "subtotal": subtotal,
        "promoCode": promo_code,
        "discount": discount,
        "deliveryFee": delivery_fee,
        "total": total,
        "consent": True,
    }, None


# --------------------------------------------------------------------------- #
# Форматирование карточек (<= 4000 символов после экранирования)
# --------------------------------------------------------------------------- #

def build_order_messages(order_id: str, username: str, buyer_id: int, order: dict[str, Any]) -> tuple[str, str]:
    is_delivery = order["mode"] == "delivery"
    mode_label = "Доставка" if is_delivery else "Самовывоз"
    fee_text = "Бесплатно" if order["deliveryFee"] == 0 else f"{order['deliveryFee']} ₽"
    delivery_line = f"\n<b>Доставка:</b> {fee_text}" + (f" ({esc(order['deliveryZone'])})" if order.get("deliveryZone") else "") if is_delivery else ""
    promo_line = f"\n<b>Промокод {esc(order['promoCode'])}:</b> −{order['discount']} ₽" if order.get("discount") else ""
    address_line = f"\n<b>Адрес:</b> {esc(order['address'])}" if is_delivery else f"\n<b>Самовывоз:</b> {esc(order['address'])}"
    when_line = f"\n<b>Когда:</b> {esc(order['when'])}"
    recipient_line = f"\n<b>Получатель:</b> {esc(order['recipientName'])} (<code>{esc(order['recipientPhone'])}</code>)" if order.get("recipientName") else ""
    anon_line = "\n<b>Анонимная доставка:</b> Да" if order.get("anonymous") else ""

    card_escaped = esc(order.get("cardText", ""))
    if len(card_escaped) > 600:
        card_escaped = card_escaped[:597] + "…"
    card_line = f"\n<b>Открытка:</b> {card_escaped}" if card_escaped else ""

    header = (
        f"<b>НОВЫЙ ЗАКАЗ #{order_id}</b>\n\n"
        f"<b>Клиент:</b> {esc(order['name'])} ({contact_html(username, buyer_id)})\n"
        f"<b>Телефон:</b> <code>{esc(order['phone'])}</code>\n"
        f"<b>Способ:</b> {mode_label}{address_line}{when_line}{recipient_line}{anon_line}{card_line}\n\n"
        f"<b>Состав заказа:</b>\n"
    )
    footer = f"{promo_line}{delivery_line}\n\n<b>Итого:</b> {order['total']} ₽\n{STATUS_PREFIX} Новый"

    budget = max(200, TELEGRAM_MAX_LEN - len(header) - len(footer) - 60)
    items_lines = ""
    for i in order["items"]:
        row = f"• {esc(i['name'])} × {i['qty']} — {i['price'] * i['qty']} ₽"
        if len(items_lines) + len(row) + 1 > budget:
            items_lines += "\n• … (полный состав в БД)"
            break
        items_lines = f"{items_lines}\n{row}" if items_lines else row

    admin_text = safe_truncate_html(f"{header}{items_lines}{footer}", TELEGRAM_MAX_LEN)
    buyer_text = (
        f"Спасибо! Ваш заказ <b>#{order_id}</b> принят.\n\n"
        f"{items_lines}{promo_line}{delivery_line}{address_line}{when_line}\n"
        f"<b>Итого:</b> {order['total']} ₽\n<i>{esc(PAYMENT_INFO)}</i>\n\n"
        "Флорист уже получил заявку и скоро свяжется с вами."
    )
    buyer_text = safe_truncate_html(buyer_text, TELEGRAM_MAX_LEN)
    return admin_text, buyer_text


def build_payment_keyboard() -> Optional[InlineKeyboardMarkup]:
    if PAYMENT_LINK and HTTPS_ASCII_RE.match(PAYMENT_LINK):
        return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Оплатить заказ", url=PAYMENT_LINK)]])
    return None


# --------------------------------------------------------------------------- #
# Единый конвейер создания заказа (используется и HTTP API /api/orders, и sendData)
# --------------------------------------------------------------------------- #

async def process_incoming_order(
    raw_payload: Any, buyer_id: int, username: str, bot: Bot
) -> tuple[bool, dict[str, Any]]:
    if ADMIN_CHAT_ID is None or db is None:
        return False, {"error": "Магазин временно не принимает заказы."}
    if await db_call(db.is_banned, buyer_id):
        return False, {"error": "Оформление заказов для вашего аккаунта ограничено."}

    allowed, rl_reason = await db_call(
        db.check_rate_limit, buyer_id, "order", ORDER_COOLDOWN_SEC, ORDERS_PER_HOUR
    )
    if not allowed:
        msg = (
            "Вы только что оформили заказ. Подождите минуту перед следующей заявкой."
            if rl_reason == "cooldown"
            else f"Достигнут лимит заказов ({ORDERS_PER_HOUR} в час). Напишите флористу в чат."
        )
        return False, {"error": msg}

    # Извлекаем промокод до валидации
    if isinstance(raw_payload, str):
        try:
            raw_dict = json.loads(raw_payload)
        except (ValueError, TypeError):
            return False, {"error": "Некорректный формат данных заказа (битый JSON)."}
    else:
        raw_dict = raw_payload
    promo_code_in = one_line(raw_dict.get("promoCode"), 30) if isinstance(raw_dict, dict) else ""
    promo_row = await db_call(db.validate_promo, promo_code_in, buyer_id) if promo_code_in else None
    if promo_code_in and promo_row is None:
        return False, {"error": f"Промокод «{promo_code_in}» недействителен, исчерпан или уже использован вами."}

    catalog = await load_catalog()
    order, error = parse_order_payload(raw_payload, catalog, promo_row=promo_row)
    if order is None:
        return False, {"error": error}

    order_id = f"M-{now_local().strftime('%y%m%d')}-{secrets.token_hex(4).upper()}"
    created_at = now_local().strftime("%d.%m.%Y %H:%M")

    try:
        created_ok = await db_call(
            db.create_order_with_promo, order_id, created_at, buyer_id, username, order, MAX_ORDERS_PER_SLOT
        )
    except SlotFullError:
        return False, {"error": f"Слот «{order.get('when')}» уже полностью занят. Выберите другое время доставки."}
    if not created_ok:
        return False, {"error": f"Промокод «{order.get('promoCode', '')}» уже использован или исчерпан."}
    await db_call(db.record_rate_limit, buyer_id, "order")

    admin_text, buyer_text = build_order_messages(order_id, username, buyer_id, order)

    # 1. Отправка флористам (если сбой — подхватит pending_admin_delivery_worker)
    try:
        sent_msg = await bot.send_message(
            chat_id=ADMIN_CHAT_ID,
            text=admin_text,
            reply_markup=build_status_keyboard(order_id, buyer_id, order["mode"]),
        )
        await db_call(db.set_order_admin_message_id, order_id, sent_msg.message_id)
        await db_call(db.link_admin_message, sent_msg.message_id, buyer_id, order_id, "order")
    except Exception as e:
        logger.warning("Временный сбой отправки #%s флористам (подхватит воркер): %s", order_id, e)

    # 2. Очередь Google Таблицы (если включена)
    await enqueue_order_for_sheets(order_id, created_at, buyer_id, username, order)

    # 3. Уведомление покупателю (если сбой — подхватит pending_buyer_delivery_worker!)
    try:
        await bot.send_message(chat_id=buyer_id, text=buyer_text, reply_markup=build_payment_keyboard())
        await db_call(db.mark_buyer_notified, order_id)
    except Exception as e:
        logger.warning("Временный сбой уведомления покупателю #%s (подхватит воркер): %s", order_id, e)

    return True, {"ok": True, "order_id": order_id, "total": order["total"], "status": "Новый"}


# --------------------------------------------------------------------------- #
# Встроенный HTTP API + раздача статики docs/ (0.0.0.0:API_PORT)
# --------------------------------------------------------------------------- #

def build_public_config() -> dict[str, Any]:
    keys = (
        "shop_name", "shop_tagline", "legal_entity", "city", "timezone",
        "work_hours_start", "work_hours_end", "delivery_time_text",
        "delivery_fee", "free_delivery_from", "delivery_zones",
        "pickup_address", "payment_info", "payment_link", "manager_tg",
        "privacy_email", "pdn_retention_days", "max_order_total",
        "max_total_roses", "max_item_qty", "max_cart_positions",
        "theme", "custom_roses", "time_slots",
    )
    return {k: APP_CONFIG[k] for k in keys if k in APP_CONFIG}


def create_web_app(bot: Bot, dp: Optional[Dispatcher] = None) -> web.Application:
    @web.middleware
    async def cors_middleware(request: web.Request, handler):
        if request.method == "OPTIONS":
            resp = web.Response(status=204)
        else:
            resp = await handler(request)
        resp.headers["Access-Control-Allow-Origin"] = CORS_ALLOW_ORIGIN
        resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Telegram-Init-Data"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        return resp

    app = web.Application(middlewares=[cors_middleware])

    async def handle_health(_request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def handle_bootstrap(_request: web.Request) -> web.Response:
        cat = await load_catalog()
        pub_cfg = build_public_config()
        pub_cfg["holiday_mode"] = await db_call(get_holiday_mode) if db else DEFAULT_HOLIDAY_MODE
        pub_cfg["full_slots"] = await db_call(db.get_full_slots, MAX_ORDERS_PER_SLOT) if (db and MAX_ORDERS_PER_SLOT > 0) else []
        return web.json_response({
            "ok": True,
            "config": pub_cfg,
            "catalog": cat["items"] if cat else [],
        })

    async def handle_validate_promo(request: web.Request) -> web.Response:
        init_data = request.headers.get("X-Telegram-Init-Data", "")
        verified = verify_telegram_init_data(init_data, BOT_TOKEN)
        if not verified:
            return web.json_response({"ok": False, "error": "Откройте витрину внутри Telegram"}, status=401)
        buyer_id = int(verified["user"]["id"])
        if db is not None:
            allowed = await db_call(db.check_promo_rate_limit, buyer_id, 10)
            if not allowed:
                return web.json_response({"ok": False, "error": "Слишком много попыток. Попробуйте через минуту."}, status=429)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"ok": False, "error": "bad_json"}, status=400)
        code = one_line(body.get("code"), 30)
        promo = await db_call(db.validate_promo, code, buyer_id) if db else None
        if not promo:
            return web.json_response({"ok": False, "error": "Промокод не найден, истёк или уже использован вами"})
        return web.json_response({"ok": True, "code": promo["code"], "discount_percent": promo["discount_percent"]})

    async def handle_api_orders(request: web.Request) -> web.Response:
        init_data = request.headers.get("X-Telegram-Init-Data", "")
        verified = verify_telegram_init_data(init_data, BOT_TOKEN)
        if not verified:
            return web.json_response({"ok": False, "error": "Не пройдена проверка Telegram initData."}, status=401)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"ok": False, "error": "Некорректный JSON."}, status=400)

        user = verified["user"]
        ok, res = await process_incoming_order(body, int(user["id"]), str(user.get("username") or ""), bot)
        return web.json_response(res, status=200 if ok else 400)

    async def handle_my_orders(request: web.Request) -> web.Response:
        init_data = request.headers.get("X-Telegram-Init-Data", "")
        verified = verify_telegram_init_data(init_data, BOT_TOKEN)
        if not verified:
            return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
        buyer_id = int(verified["user"]["id"])
        if db is not None and not await db_call(db.check_promo_rate_limit, buyer_id, 30, "orders_view"):
            return web.json_response({"ok": False, "error": "Слишком много запросов"}, status=429)
        rows = await db_call(db.get_buyer_orders, buyer_id, 15) if db else []
        for r in rows:
            r["items"] = json.loads(r.pop("items_json"))
        return web.json_response({"ok": True, "orders": rows})

    app.router.add_get("/health", handle_health)
    app.router.add_get("/api/bootstrap", handle_bootstrap)
    app.router.add_post("/api/validate-promo", handle_validate_promo)
    app.router.add_post("/api/orders", handle_api_orders)
    app.router.add_get("/api/my-orders", handle_my_orders)

    async def handle_tg_webhook(request: web.Request) -> web.Response:
        if dp is None:
            return web.json_response({"ok": False}, status=503)
        token = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if not hmac.compare_digest(token, WEBHOOK_SECRET_TOKEN):
            return web.json_response({"ok": False}, status=403)
        try:
            data = await request.json()
            update = Update.model_validate(data, context={"bot": bot})
            await dp.feed_update(bot, update)
            return web.json_response({"ok": True})
        except Exception as e:
            logger.exception("Webhook update error: %s", e)
            return web.json_response({"ok": True})

    app.router.add_post("/tg/webhook", handle_tg_webhook)

    if DOCS_DIR.exists():
        async def handle_index(_request: web.Request) -> web.FileResponse:
            return web.FileResponse(DOCS_DIR / "index.html")
        app.router.add_get("/", handle_index)
        app.router.add_static("/", DOCS_DIR, show_index=False)

    return app


# --------------------------------------------------------------------------- #
# Google Таблица (HMAC-SHA256) + фоновые воркеры доставки (админ + покупатель)
# --------------------------------------------------------------------------- #

def sheets_enabled() -> bool:
    return bool(ORDERS_WEBHOOK_URL) and ORDERS_WEBHOOK_URL.startswith("https://")


async def _post_to_sheets(payload: dict[str, Any]) -> tuple[bool, str]:
    envelope = sign_sheets_envelope(payload, ORDERS_WEBHOOK_SECRET)
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(ORDERS_WEBHOOK_URL, json=envelope, allow_redirects=True) as resp:
                resp.raise_for_status()
                data = json.loads(await resp.text())
                return (True, "") if data.get("ok") else (False, f"Apps Script: {data.get('error')}")
    except Exception as e:
        return False, str(e)


async def enqueue_order_for_sheets(order_id: str, created_at: str, user_id: int, username: str, order: dict[str, Any]) -> None:
    if not sheets_enabled() or db is None:
        return
    items_text = ", ".join(f"{i['name']} x{i['qty']}" for i in order["items"])
    extra_info = " | ".join(filter(None, [
        order["cardText"].replace("\n", " / "),
        f"Получатель: {order['recipientName']} {order['recipientPhone']}".strip() if order.get("recipientName") else "",
        f"Промокод: {order['promoCode']} (-{order['discount']}₽)" if order.get("promoCode") else "",
        "АНОНИМНО" if order.get("anonymous") else "",
    ])) or "-"
    row = [
        order_id, created_at, order["name"], order["phone"],
        f"@{username}" if username else f"id:{user_id}",
        "Доставка" if order["mode"] == "delivery" else "Самовывоз",
        order["address"], order["when"], extra_info, items_text,
        order["deliveryFee"], order["total"], "Новый",
    ]
    await db_call(db.enqueue_sheets_task, "append", order_id, {"action": "append", "row": row})


async def enqueue_status_for_sheets(order_id: str, new_status_plain: str) -> None:
    if not sheets_enabled() or db is None:
        return
    await db_call(
        db.enqueue_sheets_task,
        "update_status",
        order_id,
        {"action": "update_status", "order_id": order_id, "status": new_status_plain},
    )


def _row_to_order_dict(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": row["name"], "phone": row["phone"],
        "recipientName": row["recipient_name"], "recipientPhone": row["recipient_phone"],
        "anonymous": bool(row["anonymous"]), "mode": row["mode"],
        "address": row["address"], "deliveryZone": row.get("delivery_zone", ""),
        "when": row["when_text"], "cardText": row["card_text"],
        "items": json.loads(row["items_json"]), "subtotal": row["subtotal"],
        "promoCode": row.get("promo_code", ""), "discount": int(row.get("discount", 0)),
        "deliveryFee": row["delivery_fee"], "total": row["total"],
    }


async def pending_admin_delivery_worker(bot: Bot) -> None:
    while True:
        try:
            if db is not None and ADMIN_CHAT_ID is not None:
                for row in await db_call(db.fetch_undelivered_admin_orders, 5):
                    order = _row_to_order_dict(row)
                    admin_text, _ = build_order_messages(row["order_id"], row["buyer_username"], row["buyer_id"], order)
                    try:
                        sent = await bot.send_message(
                            chat_id=ADMIN_CHAT_ID, text=admin_text,
                            reply_markup=build_status_keyboard(row["order_id"], row["buyer_id"], order["mode"]),
                        )
                        await db_call(db.set_order_admin_message_id, row["order_id"], sent.message_id)
                        await db_call(db.link_admin_message, sent.message_id, row["buyer_id"], row["order_id"], "order")
                    except Exception as e:
                        logger.warning("Повтор доставки флористу #%s не удался: %s", row["order_id"], e)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("Ошибка pending_admin_delivery_worker: %s", e)
        await asyncio.sleep(15)


async def pending_buyer_delivery_worker(bot: Bot) -> None:
    """Повторно доставляет подтверждение заказа покупателю, если при оформлении был сбой Telegram."""
    while True:
        try:
            if db is not None:
                for row in await db_call(db.fetch_undelivered_buyer_orders, 5):
                    order = _row_to_order_dict(row)
                    _, buyer_text = build_order_messages(row["order_id"], row["buyer_username"], row["buyer_id"], order)
                    try:
                        await bot.send_message(chat_id=row["buyer_id"], text=buyer_text, reply_markup=build_payment_keyboard())
                        await db_call(db.mark_buyer_notified, row["order_id"])
                    except Exception as e:
                        logger.warning("Повтор доставки покупателю #%s не удался: %s", row["order_id"], e)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("Ошибка pending_buyer_delivery_worker: %s", e)
        await asyncio.sleep(20)


async def sheets_sync_worker(bot: Bot) -> None:
    while True:
        try:
            if sheets_enabled() and db is not None:
                for task in await db_call(db.fetch_due_sheets_tasks, 10):
                    payload = json.loads(task["payload_json"])
                    ok, err = await _post_to_sheets(payload)
                    if ok:
                        await db_call(db.mark_sheets_task_done, task["id"])
                    else:
                        failed, attempts = await db_call(db.mark_sheets_task_retry_or_fail, task["id"], err)
                        if failed and not task["notified_admin"] and ADMIN_CHAT_ID is not None:
                            await db_call(db.mark_sheets_task_notified, task["id"])
                            try:
                                await bot.send_message(
                                    chat_id=ADMIN_CHAT_ID,
                                    text=f"⚠️ <b>Не удалось записать в таблицу:</b> <code>#{esc(task['order_id'])}</code> ({esc(task['action'])}). Данные в SQLite.",
                                )
                            except Exception:
                                pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("Ошибка sheets_sync_worker: %s", e)
        await asyncio.sleep(10)


async def pdn_cleanup_worker() -> None:
    while True:
        try:
            if db is not None and PDN_RETENTION_DAYS > 0:
                cnt = await db_call(db.anonymize_old_orders, PDN_RETENTION_DAYS)
                if cnt:
                    logger.info("Обезличено старых заказов: %d", cnt)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("Ошибка pdn_cleanup_worker: %s", e)
        await asyncio.sleep(3600 * 6)


# --------------------------------------------------------------------------- #
# Клавиатуры, команды и обработчики Telegram
# --------------------------------------------------------------------------- #

def build_shop_keyboard() -> Optional[InlineKeyboardMarkup]:
    """Inline-кнопка Mini App. Именно inline (а не reply-клавиатура): только так Telegram передаёт
    подписанный initData, без которого /api/orders отклоняет заказ (401)."""
    if not WEBAPP_URL or not HTTPS_ASCII_RE.match(WEBAPP_URL):
        return None
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text=f"🌸 Открыть магазин {SHOP_NAME}", web_app=WebAppInfo(url=WEBAPP_URL))]]
    )


def build_status_keyboard(order_id: str, buyer_id: int, mode: str, paid: bool = False) -> InlineKeyboardMarkup:
    m = "d" if mode == "delivery" else "p"
    btn = lambda t, a: InlineKeyboardButton(text=t, callback_data=f"st:{a}:{m}:{order_id}:{buyer_id}")
    rows = [[btn("Взять в работу", "work"), btn("Собран", "ready")]]
    rows.append([btn("Курьер выехал", "courier"), btn("Выполнен", "done")] if m == "d" else [btn("Выдан клиенту", "done")])
    last_row = [btn("Отменить", "cancel")] if paid else [btn("💳 Оплачен", "paid"), btn("Отменить", "cancel")]
    rows.append(last_row)
    return InlineKeyboardMarkup(inline_keyboard=rows)


def is_admin_in_group(message: Message) -> bool:
    uid = message.from_user.id if message.from_user else 0
    return message.chat.id == ADMIN_CHAT_ID and uid in ADMIN_USER_IDS and db is not None


@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    if message.chat.type != "private":
        if ADMIN_CHAT_ID is not None and message.chat.id == ADMIN_CHAT_ID:
            await message.answer(
                f"Бот <b>{esc(SHOP_NAME)}</b> v4 активен.\n"
                "Команды: /catalog, /stop, /start_item, /price, /promos, /promo_add, /promo_del, /today, /week, /export, /ban, /unban"
            )
        return
    kb = build_shop_keyboard()
    if not kb:
        await message.answer("Витрина временно настраивается.")
        return
    await message.answer(
        f"Добро пожаловать в цветочный магазин <b>{esc(SHOP_NAME)}</b>.\n\n"
        "Нажмите кнопку ниже, чтобы открыть витрину, выбрать букет и оформить заказ:",
        reply_markup=kb,
    )


@router.message(Command("myid"))
async def cmd_myid(message: Message) -> None:
    uid = message.from_user.id if message.from_user else 0
    if uid in ADMIN_USER_IDS:
        await message.answer(f"ID чата: <code>{message.chat.id}</code>\nВаш user_id: <code>{uid}</code>")


@router.message(Command("catalog"))
async def cmd_catalog(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    cat = await load_catalog()
    if not cat:
        await message.answer("Каталог не загружен.")
        return
    chunks: list[str] = []
    current = "<b>Живой каталог (витрина обновляется мгновенно):</b>"
    for entry in cat["items"]:
        mark = "✅" if entry["in_stock"] else "⛔"
        line = f"{mark} <code>{esc(entry['id'])}</code> — {esc(entry['name'])} · <b>{entry['price']} ₽</b>"
        if len(current) + len(line) + 1 > TELEGRAM_MAX_LEN - 200:
            chunks.append(current)
            current = line
        else:
            current = f"{current}\n{line}"
    chunks.append(current)
    for chunk in chunks:
        await message.answer(chunk)


@router.message(Command("stop"))
async def cmd_stop_item(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Использование: <code>/stop ID</code>")
        return
    item_id = parts[1].strip().casefold()
    await db_call(db.set_catalog_override, item_id, message.from_user.id, None, False)
    await message.answer(f"⛔ Позиция <code>{esc(item_id)}</code> снята с витрины.")


@router.message(Command("start_item"))
async def cmd_start_item(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Использование: <code>/start_item ID</code>")
        return
    item_id = parts[1].strip().casefold()
    await db_call(db.set_catalog_override, item_id, message.from_user.id, None, True)
    await message.answer(f"✅ Позиция <code>{esc(item_id)}</code> возвращена на витрину.")


@router.message(Command("price"))
async def cmd_price(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[2].isdigit():
        await message.answer("Использование: <code>/price ID ЦЕНА</code>")
        return
    item_id, new_price = parts[1].strip().casefold(), int(parts[2])
    if not (50 <= new_price <= MAX_ORDER_TOTAL):
        await message.answer(f"Цена от 50 до {MAX_ORDER_TOTAL} ₽.")
        return
    await db_call(db.set_catalog_override, item_id, message.from_user.id, new_price, None)
    await message.answer(f"💰 Новая цена <code>{esc(item_id)}</code>: <b>{new_price} ₽</b> (витрина обновлена).")


@router.message(Command("promos"))
async def cmd_promos(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    promos = await db_call(db.list_promos)
    if not promos:
        await message.answer("Промокодов пока нет. Добавить: <code>/promo_add SPRING10 10 100</code>")
        return
    lines = ["<b>Промокоды:</b>"]
    for p in promos:
        lines.append(f"• <code>{esc(p['code'])}</code> — -{p['discount_percent']}% (использован {p['used_count']}/{p['max_uses']})")
    await message.answer("\n".join(lines))


@router.message(Command("promo_add"))
async def cmd_promo_add(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split()
    if len(parts) < 3 or not parts[2].isdigit():
        await message.answer("Использование: <code>/promo_add КОД ПРОЦЕНТ [ЛИМИТ]</code>")
        return
    code, pct = parts[1].upper()[:24], int(parts[2])
    max_u = int(parts[3]) if len(parts) >= 4 and parts[3].isdigit() else 100
    if not (1 <= pct <= 50):
        await message.answer("Скидка от 1% до 50%.")
        return
    await db_call(db.upsert_promo, code, pct, max_u)
    await message.answer(f"🏷 Промокод <code>{esc(code)}</code> (-{pct}%, лимит {max_u}) активен.")


@router.message(Command("promo_del"))
async def cmd_promo_del(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Использование: <code>/promo_del КОД</code>")
        return
    ok = await db_call(db.delete_promo, parts[1])
    await message.answer("Промокод удалён." if ok else "Промокод не найден.")


@router.message(Command("today"))
async def cmd_today(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    st = await db_call(db.get_stats_since, now_local().replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    await message.answer(
        f"<b>Сводка за сегодня:</b>\n• Заказов: <b>{st['total_orders']}</b> (в работе: {st['active']}, выполнено: {st['done']}, отменено: {st['cancelled']})\n"
        f"• Выручка: <b>{st['revenue']:,} ₽</b> | Средний чек: <b>{st['avg_check']:,} ₽</b>".replace(",", " ")
    )


@router.message(Command("week"))
async def cmd_week(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    st = await db_call(db.get_stats_since, (now_local() - timedelta(days=7)).timestamp())
    await message.answer(
        f"<b>Сводка за 7 дней:</b>\n• Заказов: <b>{st['total_orders']}</b> (в работе: {st['active']}, выполнено: {st['done']}, отменено: {st['cancelled']})\n"
        f"• Выручка: <b>{st['revenue']:,} ₽</b> | Средний чек: <b>{st['avg_check']:,} ₽</b>".replace(",", " ")
    )


@router.message(Command("export"))
async def cmd_export(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    rows = await db_call(db.export_orders_since, (now_local() - timedelta(days=30)).timestamp())
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")
    w.writerow(["ID заказа", "Дата", "Имя", "Телефон", "Способ", "Зона", "Адрес", "Когда", "Промокод", "Скидка", "Доставка", "Итого", "Оплата", "Статус"])
    for r in rows:
        w.writerow([_csv_safe(v) for v in [
            r["order_id"], r["created_at"], r["name"], r["phone"],
            "Доставка" if r["mode"] == "delivery" else "Самовывоз", r.get("delivery_zone", ""),
            r["address"], r["when_text"], r.get("promo_code", ""), r.get("discount", 0),
            r["delivery_fee"], r["total"], r.get("payment_status", "unpaid"), r["status"],
        ]])
    data = ("\ufeff" + buf.getvalue()).encode("utf-8")
    await message.answer_document(BufferedInputFile(data, filename=f"orders_{now_local().strftime('%Y%m%d')}.csv"), caption=f"Выгрузка за 30 дней ({len(rows)} шт).")


@router.message(Command("ban"))
async def cmd_ban(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split(maxsplit=2)
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Использование: <code>/ban USER_ID [причина]</code>")
        return
    tid = int(parts[1])
    if tid in ADMIN_USER_IDS:
        await message.answer("Нельзя заблокировать администратора.")
        return
    await db_call(db.ban_user, tid, message.from_user.id, parts[2] if len(parts) > 2 else "")
    await message.answer(f"Пользователь <code>{tid}</code> заблокирован.")


@router.message(Command("unban"))
async def cmd_unban(message: Message) -> None:
    if not is_admin_in_group(message):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().isdigit():
        await message.answer("Использование: <code>/unban USER_ID</code>")
        return
    ok = await db_call(db.unban_user, int(parts[1].strip()))
    await message.answer("Разблокирован." if ok else "Не найден в бан-листе.")


@router.message(F.chat.type == "private", F.web_app_data)
async def handle_webapp_order_fallback(message: Message, bot: Bot) -> None:
    """Резервный канал приёма заказов через sendData (если витрина открыта как статика без API)."""
    buyer = message.from_user
    buyer_id = buyer.id if buyer else 0
    username = buyer.username if buyer and buyer.username else ""
    ok, res = await process_incoming_order(message.web_app_data.data, buyer_id, username, bot)
    if not ok:
        await message.answer(res.get("error", "Ошибка оформления заказа."))


STATUS_RANK = {"work": 1, "ready": 2, "courier": 3, "done": 4, "cancel": 5}


def find_status_line(lines: list[str]) -> Optional[int]:
    for idx in range(len(lines) - 1, -1, -1):
        if lines[idx].startswith(STATUS_PREFIX):
            return idx
    return None


@router.callback_query(F.data.startswith("st:"))
async def handle_status_change(callback: CallbackQuery, bot: Bot) -> None:
    if not isinstance(callback.message, Message) or db is None:
        await callback.answer("Сообщение устарело.", show_alert=True)
        return
    actor_id = callback.from_user.id if callback.from_user else 0
    if callback.message.chat.id != ADMIN_CHAT_ID or actor_id not in ADMIN_USER_IDS:
        await callback.answer("Нет прав для изменения статуса.", show_alert=True)
        return

    parts = (callback.data or "").split(":")
    if len(parts) != 5 or (parts[1] not in STATUS_RANK and parts[1] != "paid") or not parts[4].isdigit():
        await callback.answer("Некорректные данные.", show_alert=True)
        return
    _, action, mode_code, order_id, buyer_id_str = parts
    buyer_id = int(buyer_id_str)
    mode = "delivery" if mode_code == "d" else "pickup"

    if action == "paid":
        ord_row = await db_call(db.get_order, order_id)
        if not ord_row:
            await callback.answer("Заказ не найден.", show_alert=True)
            return
        if ord_row.get("payment_status") == "paid":
            await callback.answer("Заказ уже отмечен как оплаченный.")
            return
        await db_call(db.mark_order_paid, order_id)
        lines = (callback.message.html_text or "").splitlines()
        if not any("Оплата:" in l for l in lines):
            lines.append("💳 <b>Оплата:</b> Оплачен")
        kb = None if int(ord_row.get("status_rank", 0)) >= 4 else build_status_keyboard(order_id, buyer_id, mode, paid=True)
        try:
            await callback.message.edit_text("\n".join(lines), reply_markup=kb)
        except TelegramBadRequest:
            pass
        if buyer_id:
            try:
                await bot.send_message(chat_id=buyer_id, text=f"💳 Оплата по заказу <b>#{order_id}</b> подтверждена! Спасибо.")
            except Exception:
                pass
        await callback.answer("Отмечено: Оплачен")
        return
    florist_plain = one_line(callback.from_user.first_name, 40) or "Флорист"
    florist_html = esc(florist_plain)

    labels = {
        "work": (f"В работе ({florist_plain})", f"В работе ({florist_html})", f"Флорист уже собирает ваш заказ #{order_id}."),
        "ready": (f"Собран ({florist_plain})", f"Собран ({florist_html})", f"Ваш букет по заказу #{order_id} собран и готов" + (" к выдаче!" if mode == "pickup" else "!")),
        "courier": ("Передан курьеру", "Передан курьеру", f"Курьер выехал с вашим заказом #{order_id}."),
        "done": ("Выполнен", "Выполнен", f"Заказ #{order_id} выполнен. Спасибо, что выбрали {SHOP_NAME}!"),
        "cancel": (f"Отменён ({florist_plain})", f"Отменён ({florist_html})", f"Заказ #{order_id} отменён."),
    }
    label_plain, label_html, buyer_msg = labels[action]

    ok, reason = await db_call(
        db.update_order_status, order_id, label_plain, STATUS_RANK[action],
        actor_id, florist_plain, now_local().strftime("%d.%m.%Y %H:%M:%S"),
    )
    if not ok:
        await callback.answer("Заказ уже завершён." if reason == "already_final" else "Статус уже пройден.", show_alert=(reason == "already_final"))
        return

    lines = (callback.message.html_text or "").splitlines()
    idx = find_status_line(lines)
    if idx is not None:
        lines[idx] = f"{STATUS_PREFIX} {label_html}"
        is_paid = any("Оплата:" in l for l in lines)
        kb = None if action in ("done", "cancel") else build_status_keyboard(order_id, buyer_id, mode, paid=is_paid)
        try:
            await callback.message.edit_text("\n".join(lines), reply_markup=kb)
        except TelegramBadRequest:
            pass

    await enqueue_status_for_sheets(order_id, label_plain)

    if buyer_id and buyer_msg:
        try:
            await bot.send_message(chat_id=buyer_id, text=buyer_msg)
        except Exception:
            pass

    if action == "ready" and buyer_id:
        try:
            prompt = await bot.send_message(
                chat_id=ADMIN_CHAT_ID,
                text=f"📸 Заказ <b>#{order_id}</b> собран! Ответьте (Reply) фото букета — отправлю клиенту.",
                reply_to_message_id=callback.message.message_id,
            )
            await db_call(db.link_admin_message, prompt.message_id, buyer_id, order_id, "ready_photo")
        except Exception:
            pass

    await callback.answer(f"Статус: {label_plain}")


@router.message(Command("holiday"))
async def cmd_holiday(message: Message) -> None:
    if not is_admin_in_group(message) or db is None:
        return
    parts = (message.text or "").split()
    if len(parts) < 2:
        cur = await db_call(get_holiday_mode)
        st = "ВКЛ (только интервалы, без «Как можно быстрее»)" if cur else "ВЫКЛ (обычный режим)"
        await message.answer(f"🎉 Режим «Праздник»: <b>{st}</b>\nПереключить: <code>/holiday on</code> или <code>/holiday off</code>")
        return
    arg = parts[1].strip().lower()
    if arg in ("on", "1", "вкл", "да"):
        await db_call(db.set_setting, "holiday_mode", "1")
        await message.answer("🎉 Режим «Праздник» <b>ВКЛЮЧЁН</b>: «Как можно быстрее» и точное время отключены, работают только интервалы с лимитом.")
    elif arg in ("off", "0", "выкл", "нет"):
        await db_call(db.set_setting, "holiday_mode", "0")
        await message.answer("✅ Режим «Праздник» <b>ВЫКЛЮЧЕН</b>: магазин работает в обычном режиме.")
    else:
        await message.answer("Используйте: <code>/holiday on</code> или <code>/holiday off</code>")


@router.message(Command("queue"))
async def cmd_queue(message: Message) -> None:
    if not is_admin_in_group(message) or db is None:
        return
    rows = await db_call(db.get_active_orders, 30)
    if not rows:
        await message.answer("✅ Активных заказов в очереди сейчас нет.")
        return
    lines = [f"<b>📋 Активные заказы ({len(rows)}):</b>"]
    for r in rows:
        pay = "💳" if r.get("payment_status") == "paid" else "⏳"
        mode_tag = "🚚" if r["mode"] == "delivery" else "🏪"
        lines.append(
            f"{mode_tag}{pay} <b>#{esc(r['order_id'])}</b> · {esc(r['when_text'])} · {r['total']} ₽ — {esc(r['status'])}"
        )
    text = "\n".join(lines)
    await message.answer(safe_truncate_html(text, TELEGRAM_MAX_LEN))


@router.message(Command("sync_sheet"))
async def cmd_sync_sheet(message: Message) -> None:
    if not is_admin_in_group(message) or db is None:
        return
    cleared = await db_call(db.clear_catalog_overrides)
    _catalog_cache["ts"] = 0.0
    cat = await load_catalog()
    cnt = len(cat["items"]) if cat else 0
    await message.answer(f"🔄 Синхронизировано с Google Таблицей: сброшено {cleared} локальных правок, загружено {cnt} позиций.")


async def _run_broadcast_bg(bot: Bot, chat_id: int, buyer_ids: list[int], text: str) -> None:
    global _broadcast_running
    sent, failed = 0, 0
    try:
        for uid in buyer_ids:
            try:
                await bot.send_message(chat_id=uid, text=f"🌸 <b>{esc(SHOP_NAME)}</b>\n\n{esc(text)}")
                sent += 1
            except Exception:
                failed += 1
            await asyncio.sleep(0.06)
        await bot.send_message(chat_id=chat_id, text=f"📣 Рассылка завершена: доставлено <b>{sent}</b>, ошибок <b>{failed}</b>.")
    finally:
        _broadcast_running = False


@router.message(Command("broadcast"))
async def cmd_broadcast(message: Message, bot: Bot) -> None:
    global _broadcast_running
    if not is_admin_in_group(message) or db is None:
        return
    if _broadcast_running:
        await message.answer("⏳ Предыдущая рассылка ещё выполняется. Дождитесь завершения.")
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or len(parts[1].strip()) < 3:
        await message.answer("Использование: <code>/broadcast Текст акции или новости для клиентов</code>")
        return
    text = parts[1].strip()
    buyer_ids = await db_call(db.get_all_buyer_ids)
    if not buyer_ids:
        await message.answer("Пока нет клиентов в базе для рассылки.")
        return
    _broadcast_running = True
    await message.answer(f"📣 Рассылка запущена в фоне для <b>{len(buyer_ids)}</b> клиентов...")
    asyncio.create_task(_run_broadcast_bg(bot, message.chat.id, buyer_ids, text))


@router.message(F.chat.type == "private", F.text)
async def handle_private_text(message: Message, bot: Bot) -> None:
    text = (message.text or "").strip()
    lowered = text.lower()
    norm = re.sub(r"[.!?,)\s]+$", "", lowered)
    if not norm or norm in ACK_WORDS:
        return
    kb = build_shop_keyboard()
    if text.startswith("/"):
        await message.answer(f"Нажмите «Открыть магазин {esc(SHOP_NAME)}» ниже.", reply_markup=kb)
        return
    if db is None or not message.from_user or await db_call(db.is_banned, message.from_user.id):
        return
    allowed, _ = await db_call(db.check_and_record_rate_limit, message.from_user.id, "question", 0.0, QUESTIONS_PER_HOUR)
    if not allowed:
        await message.answer("Достигнут лимит сообщений в час. Флорист уже видит ваши предыдущие сообщения.", reply_markup=kb)
        return

    is_complaint = bool(COMPLAINT_RE.search(lowered))
    header = "⚠️ <b>Срочное обращение / жалоба</b>" if is_complaint else "<b>Сообщение от клиента</b>"
    user = message.from_user
    admin_msg = f"{header}\n{esc(user.full_name)} ({contact_html(user.username or '', user.id)}, ID: <code>{user.id}</code>)\n\n{esc(multi_line(text, 1000, 20))}\n\n<i>Ответьте (Reply), чтобы написать клиенту.</i>"
    try:
        sent = await bot.send_message(chat_id=ADMIN_CHAT_ID, text=admin_msg[:TELEGRAM_MAX_LEN])
        await db_call(db.link_admin_message, sent.message_id, user.id, "", "chat")
    except Exception:
        pass
    await message.answer("Передали ваше сообщение флористу — скоро ответим.", reply_markup=kb)


@router.message(F.chat.type == "private", ~F.web_app_data, ~F.text)
async def handle_private_media(message: Message, bot: Bot) -> None:
    if ADMIN_CHAT_ID is None or not message.from_user or db is None:
        return
    user = message.from_user
    if await db_call(db.is_banned, user.id):
        return
    allowed, _ = await db_call(db.check_and_record_rate_limit, user.id, "question", 0.0, QUESTIONS_PER_HOUR)
    if not allowed:
        return
    try:
        hdr = await bot.send_message(
            chat_id=ADMIN_CHAT_ID,
            text=f"<b>Вложение от клиента</b>\n{esc(user.full_name)} ({contact_html(user.username or '', user.id)}, ID: <code>{user.id}</code>)\n<i>Ответьте (Reply), чтобы написать клиенту.</i>",
        )
        await db_call(db.link_admin_message, hdr.message_id, user.id, "", "chat")
        copied = await bot.copy_message(chat_id=ADMIN_CHAT_ID, from_chat_id=message.chat.id, message_id=message.message_id)
        await db_call(db.link_admin_message, copied.message_id, user.id, "", "chat")
        await message.answer("Передали ваше вложение флористу — скоро ответим.", reply_markup=build_shop_keyboard())
    except Exception:
        pass


# Регистрируется ПОСЛЕДНИМ среди обработчиков сообщений и только для групп: иначе он перехватывал
# бы свайп-ответы клиентов в личке и команды (/bonus, /broadcast), отправленные ответом.
@router.message(F.reply_to_message, F.chat.type != "private")
async def handle_admin_reply_to_client(message: Message, bot: Bot) -> None:
    if not is_admin_in_group(message) or not message.reply_to_message:
        return
    if message.text and message.text.startswith("/"):
        return
    link = await db_call(db.get_admin_message_link, message.reply_to_message.message_id)
    if not link:
        return
    buyer_id, order_id, kind = int(link["buyer_id"]), link["order_id"], link["kind"]
    try:
        if message.photo:
            cap = f"📸 Ваш букет по заказу <b>#{esc(order_id)}</b> готов!" if (kind == "ready_photo" and order_id) else f"Фото от флориста <b>{esc(SHOP_NAME)}</b>:"
            if message.caption:
                cap = f"{cap}\n{esc(message.caption)}"
            await bot.send_photo(chat_id=buyer_id, photo=message.photo[-1].file_id, caption=cap[:1024])
            await message.reply("✅ Фото отправлено клиенту.")
        elif message.text:
            prefix = f"<b>Флорист {esc(SHOP_NAME)}</b>" + (f" (заказ #{esc(order_id)})" if order_id else "")
            await bot.send_message(chat_id=buyer_id, text=f"{prefix}:\n{esc(message.text)}"[:TELEGRAM_MAX_LEN])
            await message.reply("✅ Ответ отправлен клиенту.")
    except Exception:
        await message.reply("⚠️ Не удалось доставить клиенту.")


def validate_config() -> None:
    global ADMIN_CHAT_ID, ADMIN_USER_IDS, _local_catalog
    if not BOT_TOKEN or not TOKEN_RE.match(BOT_TOKEN):
        raise RuntimeError("Укажите корректный BOT_TOKEN в .env.")
    if not ADMIN_CHAT_ID_RAW:
        raise RuntimeError("ADMIN_CHAT_ID обязателен (получите через python bot.py --setup).")
    ADMIN_CHAT_ID = int(ADMIN_CHAT_ID_RAW)
    parsed = {int(p.strip()) for p in ADMIN_USER_IDS_RAW.split(",") if p.strip().isdigit()}
    if not parsed:
        raise RuntimeError("ADMIN_USER_IDS обязателен в .env.")
    ADMIN_USER_IDS = parsed
    if ORDERS_WEBHOOK_URL:
        if not ORDERS_WEBHOOK_URL.startswith("https://") or len(ORDERS_WEBHOOK_SECRET) < 32 or "momento_secret" in ORDERS_WEBHOOK_SECRET.lower():
            raise RuntimeError("Для ORDERS_WEBHOOK_URL требуется новый ORDERS_WEBHOOK_SECRET >= 32 символов.")
    _local_catalog = load_local_catalog()
    if not ASSORTMENT_CSV_URL and _local_catalog is None:
        raise RuntimeError("Обязателен серверный каталог catalog.json или ASSORTMENT_CSV_URL.")






async def on_global_error(event: ErrorEvent) -> bool:
    logger.exception("Необработанная ошибка: %s", event.exception)
    return True


async def run_setup_mode() -> None:
    if not BOT_TOKEN or not TOKEN_RE.match(BOT_TOKEN):
        raise RuntimeError("Укажите BOT_TOKEN в .env.")
    setup_router = Router()

    @setup_router.message(Command("myid"))
    async def _setup_myid(message: Message) -> None:
        uid = message.from_user.id if message.from_user else 0
        await message.answer(f"<b>Настройка:</b>\nADMIN_CHAT_ID=<code>{message.chat.id}</code>\nADMIN_USER_IDS=<code>{uid}</code>")

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    dp.include_router(setup_router)
    try:
        await dp.start_polling(bot)
    finally:
        await close_http_session()
        await bot.session.close()


async def main() -> None:
    global db
    validate_config()
    db = Database(DB_PATH)
    await db_call(db.seed_promos, APP_CONFIG.get("default_promos") or [])

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    dp.errors.register(on_global_error)
    dp.include_router(router)

    workers: list[asyncio.Task] = []
    web_runner: Optional[web.AppRunner] = None
    try:
        await bot.get_chat(ADMIN_CHAT_ID)
        try:
            await bot.send_message(chat_id=ADMIN_CHAT_ID, text=f"✅ Бот <b>{esc(SHOP_NAME)}</b> запущен (API + витрина на :{API_PORT}).")
        except Exception:
            pass

        if WEBAPP_URL and HTTPS_ASCII_RE.match(WEBAPP_URL):
            try:
                await bot.set_chat_menu_button(
                    menu_button=MenuButtonWebApp(text="Магазин", web_app=WebAppInfo(url=WEBAPP_URL))
                )
            except Exception as e:
                logger.warning("Не удалось установить кнопку меню Mini App: %s", e)
        else:
            logger.warning("WEBAPP_URL не задан или не HTTPS — витрина в Telegram открываться не будет.")

        if API_PORT > 0:
            web_runner = web.AppRunner(create_web_app(bot, dp))
            await web_runner.setup()
            await web.TCPSite(web_runner, API_HOST, API_PORT).start()
            logger.info("HTTP API и витрина запущены на http://%s:%d", API_HOST, API_PORT)

        workers = [
            asyncio.create_task(pending_admin_delivery_worker(bot)),
            asyncio.create_task(pending_buyer_delivery_worker(bot)),
            asyncio.create_task(sheets_sync_worker(bot)),
            asyncio.create_task(pdn_cleanup_worker()),
        ]
        if WEBHOOK_BASE_URL and API_PORT > 0:
            wh_url = f"{WEBHOOK_BASE_URL}/tg/webhook"
            await bot.set_webhook(url=wh_url, secret_token=WEBHOOK_SECRET_TOKEN, drop_pending_updates=False)
            logger.info("Telegram Webhook активирован: %s", wh_url)
            await asyncio.Event().wait()
        else:
            await bot.delete_webhook(drop_pending_updates=False)
            await dp.start_polling(bot)
    finally:
        for w in workers:
            w.cancel()
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
        if web_runner is not None:
            await web_runner.cleanup()
        await close_http_session()
        if db is not None:
            db.close()
        await bot.session.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--setup", action="store_true")
    args = parser.parse_args()
    asyncio.run(run_setup_mode() if args.setup else main())
