"""Полные автотесты v4: initData HMAC, HMAC Apps Script, зоны доставки, промокоды,
атомарные статусы SQL, повторная доставка покупателю, async db_call, бэкапы.
"""

import ast
import asyncio
import builtins
import hashlib
import hmac
import inspect
import json
import os
import sys
import tempfile
import time
import types
import unittest
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

if "aiogram" not in sys.modules:
    def _stub(name, **attrs):
        m = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(m, k, v)
        sys.modules[name] = m
        return m

    class _Dummy:
        def __init__(self, *a, **kw): pass
        def __call__(self, *a, **kw): return lambda fn: fn
        def __getattr__(self, name): return _Dummy()
        def __eq__(self, other): return _Dummy()
        def __invert__(self): return _Dummy()

    web_ns = types.SimpleNamespace(
        AppRunner=object, Application=_Dummy, TCPSite=_Dummy,
        Request=object, Response=object, FileResponse=_Dummy,
        json_response=_Dummy, middleware=lambda fn: fn,
    )
    _stub("aiohttp", ClientTimeout=_Dummy, ClientSession=_Dummy, web=web_ns)
    _stub("dotenv", load_dotenv=lambda *a, **kw: None)
    _stub("aiogram", Bot=_Dummy, Dispatcher=_Dummy, F=_Dummy(), Router=_Dummy)
    _stub("aiogram.client")
    _stub("aiogram.client.default", DefaultBotProperties=_Dummy)
    _stub("aiogram.enums", ParseMode=types.SimpleNamespace(HTML="HTML"))
    _stub("aiogram.exceptions", TelegramBadRequest=Exception)
    _stub("aiogram.filters", Command=_Dummy, CommandStart=_Dummy)
    _stub(
        "aiogram.types",
        BufferedInputFile=_Dummy, CallbackQuery=_Dummy, ErrorEvent=_Dummy,
        InlineKeyboardButton=_Dummy, InlineKeyboardMarkup=_Dummy,
        KeyboardButton=_Dummy, LabeledPrice=_Dummy, MenuButtonWebApp=_Dummy, Message=_Dummy, Update=_Dummy,
        PreCheckoutQuery=_Dummy, ReplyKeyboardMarkup=_Dummy, WebAppInfo=_Dummy,
    )

TEST_TOKEN = "123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZ123456"
os.environ["BOT_TOKEN"] = TEST_TOKEN
os.environ["ADMIN_CHAT_ID"] = "-1001234567890"
os.environ["ADMIN_USER_IDS"] = "111111,222222"

from db import Database, SCHEMA_VERSION, SlotFullError  # noqa: E402
import bot  # noqa: E402


def make_valid_init_data(user_obj: dict, token: str, auth_date: int | None = None) -> str:
    params = {
        "auth_date": str(int(time.time()) if auth_date is None else auth_date),
        "query_id": "AAHdF6IQAAAAAN0XohDhrOrc",
        "user": json.dumps(user_obj, separators=(",", ":")),
    }
    dcs = "\n".join(f"{k}={v}" for k, v in sorted(params.items()))
    secret_key = hmac.new(b"WebAppData", token.encode("utf-8"), hashlib.sha256).digest()
    params["hash"] = hmac.new(secret_key, dcs.encode("utf-8"), hashlib.sha256).hexdigest()
    return urlencode(params)


class TestMomentFloV4(unittest.TestCase):
    def setUp(self):
        self.fixed_now = datetime(2026, 12, 5, 11, 0, tzinfo=ZoneInfo("Europe/Moscow"))
        self.catalog = bot.load_local_catalog()

    def test_01_verify_telegram_init_data_hmac(self):
        valid = make_valid_init_data({"id": 424242, "username": "client_test"}, TEST_TOKEN)
        res = bot.verify_telegram_init_data(valid, TEST_TOKEN)
        self.assertIsNotNone(res)
        self.assertEqual(res["user"]["id"], 424242)

        # Подмена хэша отклоняется
        self.assertIsNone(bot.verify_telegram_init_data(valid + "0", TEST_TOKEN))
        # Просроченный auth_date (> 24 ч) отклоняется
        old = make_valid_init_data({"id": 424242}, TEST_TOKEN, auth_date=int(time.time()) - 100000)
        self.assertIsNone(bot.verify_telegram_init_data(old, TEST_TOKEN))

    def test_02_sheets_hmac_envelope_no_plaintext_secret(self):
        secret = "super_strong_32_char_secret_key_for_hmac_2026"
        env = bot.sign_sheets_envelope({"action": "append", "row": ["M-1"]}, secret)
        self.assertNotIn(secret, json.dumps(env))
        self.assertIn("ts", env)
        self.assertIn("nonce", env)
        expected = hmac.new(secret.encode(), f"{env['ts']}.{env['nonce']}.{env['body']}".encode(), hashlib.sha256).hexdigest()
        self.assertEqual(env["sig"], expected)

    def test_03_delivery_zones_and_promo_discount(self):
        promo = {"code": "FIRST10", "discount_percent": 10}
        # red-25 = 4500, -10% = 4050; зона suburb (fee=750, free_from=8000) -> итог 4800
        payload = json.dumps({
            "name": "Анна", "phone": "+79991234567", "mode": "delivery",
            "deliveryZone": "suburb", "address": "Московская обл., д. 5",
            "when": "Завтра, 15:00–18:00", "consent": True, "promoCode": "FIRST10",
            "items": [{"id": "rose-25-red", "name": "25 красных роз Эквадор", "qty": 1, "price": 1}],
        })
        order, err = bot.parse_order_payload(payload, self.catalog, promo_row=promo, current_dt=self.fixed_now)
        self.assertIsNone(err)
        self.assertEqual(order["discount"], 450)
        self.assertEqual(order["deliveryFee"], 750)
        self.assertEqual(order["total"], 4800)

    def test_04_async_db_buyer_retry_atomic_status_and_promos(self):
        async def run():
            with tempfile.TemporaryDirectory() as td:
                db = Database(os.path.join(td, "v4.db"))
                try:
                    self.assertEqual(db._get_version(), SCHEMA_VERSION)
                    await bot.db_call(db.upsert_promo, "VIP15", 15, 5)
                    p = await bot.db_call(db.validate_promo, "vip15")
                    self.assertEqual(p["discount_percent"], 15)

                    order = {
                        "name": "Иван", "phone": "+79991112233", "mode": "pickup",
                        "address": "ул. Примерная, 10", "when": "Завтра, 15:00–18:00",
                        "cardText": "", "items": [{"id": "rose-25-red", "name": "25 красных роз Эквадор", "qty": 1, "price": 4500}],
                        "subtotal": 4500, "deliveryFee": 0, "total": 4500, "consent": True,
                    }
                    await bot.db_call(db.create_order, "M-261205-9999AAAA", "05.12.2026 12:00", 777, "ivan", order)
                    self.assertEqual(len(await bot.db_call(db.fetch_undelivered_buyer_orders)), 1)
                    await bot.db_call(db.mark_buyer_notified, "M-261205-9999AAAA")
                    self.assertEqual(len(await bot.db_call(db.fetch_undelivered_buyer_orders)), 0)

                    # История заказов для /api/my-orders
                    hist = await bot.db_call(db.get_buyer_orders, 777)
                    self.assertEqual(len(hist), 1)
                    self.assertEqual(hist[0]["order_id"], "M-261205-9999AAAA")

                    # Атомарный переход статуса в SQL
                    ok1, _ = await bot.db_call(db.update_order_status, "M-261205-9999AAAA", "В работе", 1, 111111, "Оля", "12:05")
                    ok2, _ = await bot.db_call(db.update_order_status, "M-261205-9999AAAA", "В работе", 1, 222222, "Катя", "12:05")
                    self.assertTrue(ok1)
                    self.assertFalse(ok2)
                finally:
                    db.close()

        asyncio.run(run())



    def test_05_russian_google_sheets_csv_and_checkboxes(self):
        sample_csv = (
            "ID,Категория,Повод,Название букета,Описание,Цена (₽),Ссылка на фото,В наличии\n"
            "rose-101-red,Розы,Романтика,101 премиальная красная роза,Эквадор,16900,https://example.com/1.jpg,TRUE\n"
            "box-charm,Коробки и корзины,День рождения,Шляпная коробка Шарм,Пионы,8400,https://example.com/2.jpg,FALSE\n"
        )
        cat = bot.parse_assortment_csv(sample_csv)
        self.assertEqual(len(cat["items"]), 2)
        self.assertEqual(cat["by_id"]["rose-101-red"]["category"], "roses")
        self.assertTrue(cat["by_id"]["rose-101-red"]["in_stock"])
        self.assertEqual(cat["by_id"]["box-charm"]["category"], "boxes")
        self.assertFalse(cat["by_id"]["box-charm"]["in_stock"])



    def test_06_onetime_promo_per_buyer_and_atomic_redeem(self):
        with tempfile.TemporaryDirectory() as td:
            d = Database(Path(td) / "promo.db")
            d.upsert_promo("FIRST10", 10, max_uses=2)
            # Первый покупатель успешно применяет промокод 1 раз
            self.assertIsNotNone(d.validate_promo("FIRST10", buyer_id=101))
            self.assertTrue(d.redeem_promo("FIRST10", buyer_id=101))
            # Повторно тот же покупатель не может применить FIRST10
            self.assertIsNone(d.validate_promo("FIRST10", buyer_id=101))
            self.assertFalse(d.redeem_promo("FIRST10", buyer_id=101))
            # Второй покупатель может (max_uses=2)
            self.assertTrue(d.redeem_promo("FIRST10", buyer_id=202))
            # Третий покупатель — лимит max_uses=2 исчерпан
            self.assertIsNone(d.validate_promo("FIRST10", buyer_id=303))
            self.assertFalse(d.redeem_promo("FIRST10", buyer_id=303))
            d.close()



    def test_07_atomic_order_with_promo_and_bonus_cashback(self):
        with tempfile.TemporaryDirectory() as td:
            d = Database(Path(td) / "atomic.db")
            d.upsert_promo("WELCOME15", 15, max_uses=1)
            order = {
                "name": "Иван", "phone": "+79991112233", "mode": "delivery",
                "address": "ул. Ленина 1", "when": "Сегодня", "card": "", "recipient": "",
                "items": [{"id": "rose-25-red", "name": "25 красных роз Эквадор", "qty": 1, "price": 4500}],
                "subtotal": 4500, "deliveryFee": 0, "total": 3825, "consent": True,
                "promoCode": "WELCOME15", "discount": 675, "deliveryZone": "center",
            }
            self.assertTrue(d.create_order_with_promo("ORD-1", "05.12.2026 12:00", 555, "ivan", order))
            self.assertFalse(d.create_order_with_promo("ORD-2", "05.12.2026 12:05", 555, "ivan", order))
            bal = d.add_bonus_points(555, round(3825 * 0.05))
            self.assertEqual(bal, 191)
            self.assertEqual(d.get_bonus_balance(555), 191)
            for _ in range(10):
                self.assertTrue(d.check_promo_rate_limit(555, max_per_min=10))
            self.assertFalse(d.check_promo_rate_limit(555, max_per_min=10))
            d.close()

    def test_08_google_sheets_stoplist_precedence(self):
        base = {"items": [{"id": "b1", "name": "Букет 1", "price": 3000, "in_stock": False}], "by_id": {}, "by_name": {}}
        res = bot.apply_db_overrides(base, {"b1": {"price": 3500, "in_stock": True}})
        self.assertFalse(res["by_id"]["b1"]["in_stock"])
        self.assertEqual(res["by_id"]["b1"]["price"], 3500)



    def test_09_handler_order_and_real_symbols(self):
        bot_src = (Path(__file__).resolve().parent.parent / "bot.py").read_text(encoding="utf-8")
        # 1. Нет несуществующей is_admin_message
        self.assertNotIn("is_admin_message(", bot_src)
        # 2. /holiday, /queue, /sync_sheet и /broadcast зарегистрированы ДО перехватчика handle_private_text
        pos_hol = bot_src.index('Command("holiday")')
        pos_q = bot_src.index('Command("queue")')
        pos_sync = bot_src.index('Command("sync_sheet")')
        pos_bcast = bot_src.index('Command("broadcast")')
        pos_priv = bot_src.index("async def handle_private_text")
        self.assertLess(pos_hol, pos_priv)
        self.assertLess(pos_q, pos_priv)
        self.assertLess(pos_sync, pos_priv)
        self.assertLess(pos_bcast, pos_priv)
        # 3. Кэшбэк-пустышка вычищен, кнопка Оплачен реально вызывает mark_order_paid
        self.assertNotIn('Command("bonus")', bot_src)
        self.assertIn("db.mark_order_paid", bot_src)
        # 4. Фронтенд сохраняет корзину, поддерживает holiday_mode, full_slots и повод justbecause
        idx_src = (Path(__file__).resolve().parent.parent / "docs" / "index.html").read_text(encoding="utf-8")
        self.assertIn("bloomy_cart_v1", idx_src)
        self.assertIn("full_slots", idx_src)
        self.assertIn('data-occasion="justbecause"', idx_src)

    def test_10_csv_injection_html_truncation_bad_json_slot_limit(self):
        # CSV-инъекция экранируется
        self.assertEqual(bot._csv_safe("=HYPERLINK(\"http://evil\")"), "'=HYPERLINK(\"http://evil\")")
        self.assertEqual(bot._csv_safe("+cmd"), "'+cmd")
        self.assertEqual(bot._csv_safe(4500), 4500)
        # Безопасная обрезка HTML не рвёт теги
        long_html = "<b>Заказ</b> " + ("<i>Букет</i> " * 400)
        cut = bot.safe_truncate_html(long_html, 120)
        self.assertLessEqual(len(cut), 130)
        self.assertEqual(cut.count("<b>"), cut.count("</b>"))
        self.assertEqual(cut.count("<i>"), cut.count("</i>"))
        # Лимит слота доставки считается корректно
        with tempfile.TemporaryDirectory() as td:
            d = Database(Path(td) / "slot.db")
            order = {
                "name": "Тест", "phone": "+79990001122", "mode": "delivery",
                "address": "ул. Мира 1", "when": "Завтра, 09:00–12:00",
                "items": [{"id": "rose-25-red", "name": "25 красных роз Эквадор", "qty": 1, "price": 4500}],
                "subtotal": 4500, "deliveryFee": 0, "total": 4500, "consent": True,
            }
            d.create_order("S1", "05.12.2026 10:00", 1, "u1", order)
            d.create_order("S2", "05.12.2026 10:05", 2, "u2", order)
            self.assertEqual(d.count_active_orders_for_slot("Завтра, 09:00–12:00"), 2)
            self.assertEqual(d.count_active_orders_for_slot("Как можно быстрее"), 0)
            d.close()


def _find_undefined_names(path: Path) -> dict:
    """Имена, которые читаются, но нигде не определены (ловит баги вида NameError в рантайме)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    defined = set(dir(builtins)) | {"__file__", "__name__"}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            defined.add(node.name)
        elif isinstance(node, ast.Import):
            defined.update((a.asname or a.name).split(".")[0] for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            defined.update(a.asname or a.name for a in node.names)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            defined.add(node.id)
        elif isinstance(node, ast.arg):
            defined.add(node.arg)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            defined.add(node.name)
    return {
        n.id: n.lineno
        for n in ast.walk(tree)
        if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load) and n.id not in defined
    }


class _FakeSent:
    message_id = 1001


class _FakeBot:
    def __init__(self):
        self.sent = []

    async def send_message(self, **kwargs):
        self.sent.append(kwargs)
        return _FakeSent()


def _delivery_payload(**over):
    payload = {
        "name": "Анна", "phone": "+79991234567", "mode": "delivery", "deliveryZone": "center",
        "address": "ул. Тверская, д. 1, кв. 5", "when": "Завтра, 15:00–18:00", "consent": True,
        "items": [{"id": "rose-25-red", "name": "25 красных роз Эквадор", "qty": 1}],
    }
    payload.update(over)
    return payload


class TestAuditFixes(unittest.TestCase):
    """Регрессионные тесты на баги, найденные при аудите."""

    def setUp(self):
        self.fixed_now = datetime(2026, 12, 5, 11, 0, tzinfo=ZoneInfo("Europe/Moscow"))

    def test_20_no_undefined_names(self):
        for name in ("bot.py", "db.py"):
            self.assertEqual(_find_undefined_names(ROOT / name), {}, f"неопределённые имена в {name}")

    def test_21_full_order_pipeline_and_atomic_slot_limit(self):
        async def run():
            with tempfile.TemporaryDirectory() as td:
                d = Database(os.path.join(td, "e2e.db"))
                old = (bot.db, bot.ADMIN_CHAT_ID, bot._local_catalog, bot.MAX_ORDERS_PER_SLOT)
                bot.db, bot.ADMIN_CHAT_ID = d, -1001234567890
                bot._local_catalog = bot.load_local_catalog()
                bot.MAX_ORDERS_PER_SLOT = 1
                try:
                    d.upsert_promo("SLOTTEST", 10, 5)
                    fake = _FakeBot()
                    ok, res = await bot.process_incoming_order(_delivery_payload(), 501, "anna", fake)
                    self.assertTrue(ok, res)
                    self.assertEqual(res["status"], "Новый")
                    row = d.get_order(res["order_id"])
                    self.assertTrue(row["slot_key"].endswith("|15:00–18:00"))
                    self.assertEqual(len(fake.sent), 2)  # флористу и покупателю

                    # Слот заполнен (лимит 1) -> другой покупатель получает отказ, промокод НЕ сгорает
                    ok2, res2 = await bot.process_incoming_order(
                        _delivery_payload(promoCode="SLOTTEST"), 502, "ivan", fake
                    )
                    self.assertFalse(ok2)
                    self.assertIn("занят", res2["error"])
                    self.assertEqual([p for p in d.list_promos() if p["code"] == "SLOTTEST"][0]["used_count"], 0)

                    # Самовывоз лимитом слотов не ограничивается
                    ok3, res3 = await bot.process_incoming_order(
                        _delivery_payload(mode="pickup", address="", phone="+79990001111"), 503, "olga", fake
                    )
                    self.assertTrue(ok3, res3)
                finally:
                    bot.db, bot.ADMIN_CHAT_ID, bot._local_catalog, bot.MAX_ORDERS_PER_SLOT = old
                    d.close()

        asyncio.run(run())

    def test_22_promo_rounding_matches_frontend_math_round(self):
        # JS: Math.round(5005 * 10 / 100) = 501; Python round(500.5) = 500 (банковское) -> расхождение сумм
        item = {"id": "x1", "name": "Тест", "category": "roses", "occasion": "all", "desc": "", "price": 5005, "img": "", "in_stock": True}
        catalog = {"by_id": {"x1": item}, "by_name": {"тест": item}, "items": [item]}
        payload = json.dumps({
            "name": "Анна", "phone": "+79991234567", "mode": "pickup", "when": "Завтра, 15:00–18:00",
            "consent": True, "items": [{"id": "x1", "name": "Тест", "qty": 1}], "promoCode": "FIRST10",
        })
        order, err = bot.parse_order_payload(payload, catalog, promo_row={"code": "FIRST10", "discount_percent": 10}, current_dt=self.fixed_now)
        self.assertIsNone(err)
        self.assertEqual(order["discount"], 501)
        self.assertEqual(order["total"], 4504)

    def test_23_past_slots_and_closed_shop_rejected_for_today(self):
        evening = datetime(2026, 12, 5, 20, 0, tzinfo=ZoneInfo("Europe/Moscow"))
        self.assertIsNotNone(bot.validate_when_server("Сегодня, 09:00–12:00", evening))
        self.assertIsNone(bot.validate_when_server("Сегодня, 18:00–22:00", evening))
        self.assertIsNone(bot.validate_when_server("Завтра, 09:00–12:00", evening))
        late = datetime(2026, 12, 5, 22, 30, tzinfo=ZoneInfo("Europe/Moscow"))
        self.assertIsNotNone(bot.validate_when_server("Сегодня, Как можно быстрее", late))
        self.assertIsNone(bot.validate_when_server("Завтра, Как можно быстрее", late))

    def test_24_slot_key_uses_real_calendar_date(self):
        d1 = datetime(2026, 12, 5, 10, 0, tzinfo=ZoneInfo("Europe/Moscow"))
        d0 = datetime(2026, 12, 4, 10, 0, tzinfo=ZoneInfo("Europe/Moscow"))
        # «Сегодня» 5 декабря и «Завтра» 4 декабря — один и тот же день доставки
        self.assertEqual(bot.compute_slot_key("Сегодня, 12:00–15:00", d1), "2026-12-05|12:00–15:00")
        self.assertEqual(bot.compute_slot_key("Завтра, 12:00–15:00", d0), "2026-12-05|12:00–15:00")
        self.assertEqual(bot.compute_slot_key("05.12.2026, 12:00–15:00", d1), "2026-12-05|12:00–15:00")
        # «Сегодня» разных дней не склеивается
        self.assertNotEqual(bot.compute_slot_key("Сегодня, 12:00–15:00", d0), bot.compute_slot_key("Сегодня, 12:00–15:00", d1))
        # Точное время относится к своему слоту, «как можно быстрее» не лимитируется
        self.assertEqual(bot.compute_slot_key("Сегодня, к 13:30", d1), "2026-12-05|12:00–15:00")
        self.assertEqual(bot.compute_slot_key("Сегодня, Как можно быстрее", d1), "")

    def test_25_db_cancel_returns_promo_and_slot_limit_is_atomic(self):
        with tempfile.TemporaryDirectory() as td:
            d = Database(Path(td) / "cancel.db")
            self.assertEqual(d._get_version(), SCHEMA_VERSION)
            d.upsert_promo("ONCE", 10, 1)
            order = {
                "name": "Иван", "phone": "+79991112233", "mode": "delivery", "address": "ул. Ленина 1",
                "when": "Завтра, 15:00–18:00", "slotKey": "2026-12-06|15:00–18:00",
                "items": [{"id": "a", "name": "A", "qty": 1, "price": 1000}],
                "subtotal": 1000, "deliveryFee": 0, "total": 900, "consent": True,
                "promoCode": "ONCE", "discount": 100, "deliveryZone": "center",
            }
            self.assertTrue(d.create_order_with_promo("C1", "05.12.2026 12:00", 7, "u", order, max_per_slot=1))
            plain = dict(order, promoCode="", discount=0)
            with self.assertRaises(SlotFullError):
                d.create_order_with_promo("C2", "05.12.2026 12:01", 8, "u2", plain, max_per_slot=1)
            self.assertIsNone(d.get_order("C2"))
            # Промокод исчерпан, пока заказ жив...
            self.assertIsNone(d.validate_promo("ONCE", 7))
            # ...но после отмены возвращается клиенту, и слот освобождается
            ok, _ = d.update_order_status("C1", "Отменён", 5, 1, "Флорист", "12:10")
            self.assertTrue(ok)
            self.assertIsNotNone(d.validate_promo("ONCE", 7))
            self.assertTrue(d.create_order_with_promo("C3", "05.12.2026 12:20", 8, "u2", plain, max_per_slot=1))
            d.close()

    def test_26_rate_limit_buckets_are_independent(self):
        with tempfile.TemporaryDirectory() as td:
            d = Database(Path(td) / "rl.db")
            for _ in range(10):
                self.assertTrue(d.check_promo_rate_limit(9, 10))
            self.assertFalse(d.check_promo_rate_limit(9, 10))
            # Просмотр заказов не должен блокироваться исчерпанным лимитом промокодов
            self.assertTrue(d.check_promo_rate_limit(9, 30, "orders_view"))
            d.close()

    def test_27_csv_without_stock_column_means_in_stock(self):
        cat = bot.parse_assortment_csv("ID,Название,Цена\nb1,Букет,3000\n")
        self.assertTrue(cat["by_id"]["b1"]["in_stock"])

    def test_28_handlers_mini_app_entry_and_catalog_chunks(self):
        src = (ROOT / "bot.py").read_text(encoding="utf-8")
        # Обработчик ответов флориста стоит после всех остальных и не работает в личке
        pos_reply = src.index("async def handle_admin_reply_to_client")
        self.assertGreater(pos_reply, src.index("async def handle_private_text"))
        self.assertGreater(pos_reply, src.index("async def handle_private_media"))
        self.assertIn('F.reply_to_message, F.chat.type != "private"', src)
        # Mini App открывается inline-кнопкой (только так приходит initData)
        kb_src = inspect.getsource(bot.build_shop_keyboard)
        self.assertIn("InlineKeyboardMarkup", kb_src)
        self.assertNotIn("ReplyKeyboardMarkup", kb_src)
        self.assertIn("MenuButtonWebApp", src)

        async def run():
            with tempfile.TemporaryDirectory() as td:
                d = Database(os.path.join(td, "cat.db"))
                old = (bot.db, bot._local_catalog, bot.ADMIN_CHAT_ID, bot.ADMIN_USER_IDS)
                bot.db, bot._local_catalog = d, bot.load_local_catalog()
                bot.ADMIN_CHAT_ID, bot.ADMIN_USER_IDS = -1001234567890, {111111}
                answers = []

                class Msg:
                    chat = types.SimpleNamespace(id=-1001234567890)
                    from_user = types.SimpleNamespace(id=111111)

                    async def answer(self, text, **kw):
                        answers.append(text)

                try:
                    await bot.cmd_catalog(Msg())
                finally:
                    bot.db, bot._local_catalog, bot.ADMIN_CHAT_ID, bot.ADMIN_USER_IDS = old
                    d.close()
                return answers

        answers = asyncio.run(run())
        self.assertTrue(all(len(a) <= 4000 for a in answers))
        joined = "\n".join(answers)
        for item in bot.load_local_catalog()["items"]:
            self.assertIn(item["id"], joined)

    def test_29_frontend_regressions(self):
        idx = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
        self.assertNotIn('id="orders-bonus-banner"', idx)
        self.assertIn('data-occasion="justbecause"', idx)
        self.assertIn("reconcileCartWithCatalog", idx)
        # config/catalog для статической витрины синхронизированы с корневыми
        for name in ("config.json", "catalog.json"):
            self.assertEqual((ROOT / name).read_text(encoding="utf-8"), (ROOT / "docs" / name).read_text(encoding="utf-8"))



    def test_30_holiday_mode_and_full_slots_and_queue(self):
        # В режиме праздника «Как можно быстрее» и точное время отклоняются
        self.assertIsNotNone(bot.validate_when_server("Сегодня, Как можно быстрее", self.fixed_now, holiday_mode=True))
        self.assertIsNotNone(bot.validate_when_server("Завтра, в 14:30", self.fixed_now, holiday_mode=True))
        self.assertIsNone(bot.validate_when_server("Завтра, 12:00–15:00", self.fixed_now, holiday_mode=True))
        # Проверка full_slots, bot_settings и get_active_orders в БД
        with tempfile.TemporaryDirectory() as td:
            d = Database(os.path.join(td, "hol.db"))
            d.set_setting("holiday_mode", "1")
            self.assertEqual(d.get_setting("holiday_mode"), "1")
            order = {
                "name": "Анна", "phone": "+79991234567", "mode": "delivery",
                "address": "ул. Мира 1", "when": "Завтра, 12:00–15:00", "slotKey": "2026-12-06|12:00–15:00",
                "items": [{"id": "rose-25-red", "name": "25 красных роз Эквадор", "qty": 1, "price": 4500}],
                "subtotal": 4500, "deliveryFee": 0, "total": 4500, "consent": True,
            }
            self.assertTrue(d.create_order_with_promo("H-1", "05.12.2026 11:00", 1, "u1", order, max_per_slot=1))
            self.assertEqual(d.get_full_slots(1), ["2026-12-06|12:00–15:00"])
            d.mark_order_paid("H-1")
            q = d.get_active_orders(10)
            self.assertEqual(len(q), 1)
            self.assertEqual(q[0]["payment_status"], "paid")
            d.close()

    def test_31_broadcast_is_background_and_paid_button_exists(self):
        bot_src = (ROOT / "bot.py").read_text(encoding="utf-8")
        self.assertIn("asyncio.create_task(_run_broadcast_bg(", bot_src)
        self.assertIn('btn("💳 Оплачен", "paid")', bot_src)


if __name__ == "__main__":
    unittest.main()
