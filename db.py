"""Слой хранения SQLite v4: потокобезопасный (для asyncio.to_thread), миграции v1–v3,
атомарные переходы статусов в SQL, промокоды, повторная доставка клиенту и флористу, история заказов.
"""

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any, Optional

SCHEMA_VERSION = 7


class SlotFullError(Exception):
    """Слот доставки уже занят (лимит заказов на интервал исчерпан)."""


class Database:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        parent = os.path.dirname(db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False, timeout=5.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self._migrate()
        try:
            if os.path.exists(db_path):
                os.chmod(db_path, 0o600)
        except OSError:
            pass

    def _get_version(self) -> int:
        row = self.conn.execute("PRAGMA user_version;").fetchone()
        return int(row[0]) if row else 0

    def _set_version(self, version: int) -> None:
        self.conn.execute(f"PRAGMA user_version = {int(version)};")

    def _migrate(self) -> None:
        with self._lock:
            ver = self._get_version()
            if ver < 1:
                self.conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS orders (
                        order_id TEXT PRIMARY KEY,
                        created_at TEXT NOT NULL,
                        created_ts REAL NOT NULL,
                        buyer_id INTEGER NOT NULL,
                        buyer_username TEXT NOT NULL DEFAULT '',
                        name TEXT NOT NULL,
                        phone TEXT NOT NULL,
                        recipient_name TEXT NOT NULL DEFAULT '',
                        recipient_phone TEXT NOT NULL DEFAULT '',
                        anonymous INTEGER NOT NULL DEFAULT 0,
                        mode TEXT NOT NULL,
                        address TEXT NOT NULL,
                        when_text TEXT NOT NULL,
                        card_text TEXT NOT NULL DEFAULT '',
                        items_json TEXT NOT NULL,
                        subtotal INTEGER NOT NULL,
                        delivery_fee INTEGER NOT NULL,
                        total INTEGER NOT NULL,
                        status TEXT NOT NULL DEFAULT 'Новый',
                        status_rank INTEGER NOT NULL DEFAULT 0,
                        admin_message_id INTEGER,
                        consent_given INTEGER NOT NULL DEFAULT 1,
                        pdn_anonymized INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE TABLE IF NOT EXISTS status_log (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        order_id TEXT NOT NULL,
                        old_status TEXT NOT NULL,
                        new_status TEXT NOT NULL,
                        actor_id INTEGER NOT NULL,
                        actor_name TEXT NOT NULL,
                        changed_at TEXT NOT NULL,
                        FOREIGN KEY (order_id) REFERENCES orders(order_id) ON DELETE CASCADE
                    );
                    CREATE TABLE IF NOT EXISTS rate_limits (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        user_id INTEGER NOT NULL,
                        action TEXT NOT NULL,
                        ts REAL NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_rate_limits_user_action_ts
                        ON rate_limits(user_id, action, ts);
                    CREATE TABLE IF NOT EXISTS banned_users (
                        user_id INTEGER PRIMARY KEY,
                        reason TEXT NOT NULL DEFAULT '',
                        banned_by INTEGER NOT NULL,
                        banned_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS sheets_queue (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        action TEXT NOT NULL,
                        order_id TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        max_attempts INTEGER NOT NULL DEFAULT 5,
                        next_retry_ts REAL NOT NULL,
                        status TEXT NOT NULL DEFAULT 'pending',
                        last_error TEXT NOT NULL DEFAULT '',
                        notified_admin INTEGER NOT NULL DEFAULT 0,
                        created_at TEXT NOT NULL,
                        created_ts REAL NOT NULL DEFAULT 0
                    );
                    CREATE INDEX IF NOT EXISTS idx_sheets_queue_status_retry
                        ON sheets_queue(status, next_retry_ts);
                    """
                )
                self._set_version(1)
                self.conn.commit()
                ver = 1

            if ver < 2:
                cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(sheets_queue);").fetchall()}
                if "created_ts" not in cols:
                    self.conn.execute("ALTER TABLE sheets_queue ADD COLUMN created_ts REAL NOT NULL DEFAULT 0;")
                self.conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS admin_message_links (
                        admin_msg_id INTEGER PRIMARY KEY,
                        buyer_id INTEGER NOT NULL,
                        order_id TEXT NOT NULL DEFAULT '',
                        kind TEXT NOT NULL DEFAULT 'chat',
                        created_ts REAL NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_admin_links_ts ON admin_message_links(created_ts);
                    CREATE TABLE IF NOT EXISTS catalog_overrides (
                        item_id TEXT PRIMARY KEY,
                        price INTEGER,
                        in_stock INTEGER,
                        updated_by INTEGER NOT NULL,
                        updated_at TEXT NOT NULL
                    );
                    """
                )
                self._set_version(2)
                self.conn.commit()
                ver = 2

            if ver < 3:
                order_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(orders);").fetchall()}
                if "buyer_notified" not in order_cols:
                    self.conn.execute("ALTER TABLE orders ADD COLUMN buyer_notified INTEGER NOT NULL DEFAULT 0;")
                if "payment_status" not in order_cols:
                    self.conn.execute("ALTER TABLE orders ADD COLUMN payment_status TEXT NOT NULL DEFAULT 'unpaid';")
                if "promo_code" not in order_cols:
                    self.conn.execute("ALTER TABLE orders ADD COLUMN promo_code TEXT NOT NULL DEFAULT '';")
                if "discount" not in order_cols:
                    self.conn.execute("ALTER TABLE orders ADD COLUMN discount INTEGER NOT NULL DEFAULT 0;")
                if "delivery_zone" not in order_cols:
                    self.conn.execute("ALTER TABLE orders ADD COLUMN delivery_zone TEXT NOT NULL DEFAULT '';")

                self.conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS promo_codes (
                        code TEXT PRIMARY KEY,
                        discount_percent INTEGER NOT NULL,
                        max_uses INTEGER NOT NULL DEFAULT 100,
                        used_count INTEGER NOT NULL DEFAULT 0,
                        active INTEGER NOT NULL DEFAULT 1,
                        created_at TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_orders_buyer_ts ON orders(buyer_id, created_ts);
                    """
                )
                self._set_version(3)
                self.conn.commit()
                ver = 3
            if ver < 4:
                self.conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS promo_redemptions (
                        code TEXT NOT NULL,
                        buyer_id INTEGER NOT NULL,
                        used_at TEXT NOT NULL,
                        PRIMARY KEY (code, buyer_id)
                    );
                    """
                )
                self._set_version(4)
                self.conn.commit()
                ver = 4
            if ver < 5:
                self.conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS bonus_points (
                        buyer_id INTEGER PRIMARY KEY,
                        balance INTEGER NOT NULL DEFAULT 0,
                        total_earned INTEGER NOT NULL DEFAULT 0,
                        updated_at TEXT NOT NULL DEFAULT ''
                    );
                    """
                )
                self._set_version(5)
                self.conn.commit()
                ver = 5
            if ver < 6:
                order_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(orders);").fetchall()}
                if "slot_key" not in order_cols:
                    self.conn.execute("ALTER TABLE orders ADD COLUMN slot_key TEXT NOT NULL DEFAULT '';")
                self.conn.execute("CREATE INDEX IF NOT EXISTS idx_orders_slot_key ON orders(slot_key, mode);")
                self._set_version(6)
                self.conn.commit()
                ver = 6
            if ver < 7:
                self.conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS bot_settings (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    """
                )
                self._set_version(7)
                self.conn.commit()

    def close(self) -> None:
        with self._lock:
            try:
                self.conn.close()
            except Exception:
                pass

    # --- Бан-лист ---

    def is_banned(self, user_id: int) -> bool:
        with self._lock:
            row = self.conn.execute("SELECT 1 FROM banned_users WHERE user_id = ?", (user_id,)).fetchone()
            return row is not None

    def ban_user(self, user_id: int, banned_by: int, reason: str = "") -> None:
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO banned_users (user_id, reason, banned_by, banned_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    reason = excluded.reason, banned_by = excluded.banned_by, banned_at = excluded.banned_at
                """,
                (user_id, reason[:200], banned_by, datetime.now(timezone.utc).isoformat()),
            )
            self.conn.commit()

    def unban_user(self, user_id: int) -> bool:
        with self._lock:
            cur = self.conn.execute("DELETE FROM banned_users WHERE user_id = ?", (user_id,))
            self.conn.commit()
            return cur.rowcount > 0

    # --- Лимиты (раздельные check / record) ---

    def check_rate_limit(
        self, user_id: int, action: str, cooldown_sec: float, max_per_hour: int, now_ts: Optional[float] = None
    ) -> tuple[bool, str]:
        with self._lock:
            now = time.time() if now_ts is None else now_ts
            hour_ago = now - 3600.0
            if cooldown_sec > 0:
                last_row = self.conn.execute(
                    "SELECT ts FROM rate_limits WHERE user_id = ? AND action = ? ORDER BY ts DESC LIMIT 1",
                    (user_id, action),
                ).fetchone()
                if last_row is not None and (now - float(last_row["ts"])) < cooldown_sec:
                    return False, "cooldown"
            cnt_row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM rate_limits WHERE user_id = ? AND action = ? AND ts >= ?",
                (user_id, action, hour_ago),
            ).fetchone()
            if int(cnt_row["c"]) >= max_per_hour:
                return False, "hourly"
            return True, ""

    def record_rate_limit(self, user_id: int, action: str, now_ts: Optional[float] = None) -> None:
        with self._lock:
            now = time.time() if now_ts is None else now_ts
            self.conn.execute("DELETE FROM rate_limits WHERE ts < ?", (now - 86400.0,))
            self.conn.execute("INSERT INTO rate_limits (user_id, action, ts) VALUES (?, ?, ?)", (user_id, action, now))
            self.conn.commit()

    def check_and_record_rate_limit(
        self, user_id: int, action: str, cooldown_sec: float, max_per_hour: int, now_ts: Optional[float] = None
    ) -> tuple[bool, str]:
        with self._lock:
            now = time.time() if now_ts is None else now_ts
            hour_ago = now - 3600.0
            if cooldown_sec > 0:
                last_row = self.conn.execute(
                    "SELECT ts FROM rate_limits WHERE user_id = ? AND action = ? ORDER BY ts DESC LIMIT 1",
                    (user_id, action),
                ).fetchone()
                if last_row is not None and (now - float(last_row["ts"])) < cooldown_sec:
                    return False, "cooldown"
            cnt_row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM rate_limits WHERE user_id = ? AND action = ? AND ts >= ?",
                (user_id, action, hour_ago),
            ).fetchone()
            if int(cnt_row["c"]) >= max_per_hour:
                return False, "hourly"
            self.conn.execute("DELETE FROM rate_limits WHERE ts < ?", (now - 86400.0,))
            self.conn.execute("INSERT INTO rate_limits (user_id, action, ts) VALUES (?, ?, ?)", (user_id, action, now))
            self.conn.commit()
            return True, ""

    # --- Промокоды ---

    def seed_promos(self, promos: list[dict[str, Any]]) -> None:
        with self._lock:
            now_iso = datetime.now(timezone.utc).isoformat()
            for p in promos:
                code = str(p.get("code") or "").strip().upper()
                pct = int(p.get("discount_percent") or 0)
                max_u = int(p.get("max_uses") or 100)
                if code and 1 <= pct <= 50:
                    self.conn.execute(
                        """
                        INSERT OR IGNORE INTO promo_codes (code, discount_percent, max_uses, used_count, active, created_at)
                        VALUES (?, ?, ?, 0, 1, ?)
                        """,
                        (code, pct, max_u, now_iso),
                    )
            self.conn.commit()

    def upsert_promo(self, code: str, discount_percent: int, max_uses: int = 100) -> None:
        with self._lock:
            c = code.strip().upper()
            self.conn.execute(
                """
                INSERT INTO promo_codes (code, discount_percent, max_uses, used_count, active, created_at)
                VALUES (?, ?, ?, 0, 1, ?)
                ON CONFLICT(code) DO UPDATE SET
                    discount_percent = excluded.discount_percent,
                    max_uses = excluded.max_uses,
                    active = 1
                """,
                (c, discount_percent, max_uses, datetime.now(timezone.utc).isoformat()),
            )
            self.conn.commit()

    def delete_promo(self, code: str) -> bool:
        with self._lock:
            cur = self.conn.execute("DELETE FROM promo_codes WHERE code = ?", (code.strip().upper(),))
            self.conn.commit()
            return cur.rowcount > 0

    def list_promos(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM promo_codes ORDER BY code ASC").fetchall()
            return [dict(r) for r in rows]

    def validate_promo(self, code: str, buyer_id: Optional[int] = None) -> Optional[dict[str, Any]]:
        c = code.strip().upper()
        if not c:
            return None
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM promo_codes WHERE code = ? AND active = 1 AND used_count < max_uses",
                (c,),
            ).fetchone()
            if not row:
                return None
            if buyer_id is not None:
                used = self.conn.execute(
                    "SELECT 1 FROM promo_redemptions WHERE code = ? AND buyer_id = ?",
                    (c, int(buyer_id)),
                ).fetchone()
                if used:
                    return None
            return dict(row)

    def redeem_promo(self, code: str, buyer_id: int) -> bool:
        c = code.strip().upper()
        if not c:
            return False
        now_iso = time.strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            try:
                already = self.conn.execute(
                    "SELECT 1 FROM promo_redemptions WHERE code = ? AND buyer_id = ?",
                    (c, int(buyer_id)),
                ).fetchone()
                if already:
                    return False
                cur = self.conn.execute(
                    "UPDATE promo_codes SET used_count = used_count + 1 WHERE code = ? AND active = 1 AND used_count < max_uses",
                    (c,),
                )
                if cur.rowcount != 1:
                    self.conn.rollback()
                    return False
                self.conn.execute(
                    "INSERT INTO promo_redemptions (code, buyer_id, used_at) VALUES (?, ?, ?)",
                    (c, int(buyer_id), now_iso),
                )
                self.conn.commit()
                return True
            except Exception:
                self.conn.rollback()
                return False

    def increment_promo_use(self, code: str) -> None:
        if not code:
            return
        with self._lock:
            self.conn.execute(
                "UPDATE promo_codes SET used_count = used_count + 1 WHERE code = ? AND used_count < max_uses",
                (code.strip().upper(),),
            )
            self.conn.commit()

    # --- Заказы и атомарные статусы ---

    def create_order(
        self, order_id: str, created_at: str, buyer_id: int, buyer_username: str, order: dict[str, Any]
    ) -> None:
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO orders (
                    order_id, created_at, created_ts, buyer_id, buyer_username,
                    name, phone, recipient_name, recipient_phone, anonymous,
                    mode, address, when_text, card_text, items_json,
                    subtotal, delivery_fee, total, status, status_rank,
                    consent_given, buyer_notified, payment_status, promo_code, discount, delivery_zone
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Новый', 0, ?, 0, 'unpaid', ?, ?, ?)
                """,
                (
                    order_id, created_at, time.time(), buyer_id, buyer_username,
                    order["name"], order["phone"], order.get("recipientName", ""), order.get("recipientPhone", ""),
                    1 if order.get("anonymous") else 0, order["mode"], order["address"], order["when"],
                    order.get("cardText", ""), json.dumps(order["items"], ensure_ascii=False),
                    order["subtotal"], order["deliveryFee"], order["total"],
                    1 if order.get("consent", True) else 0,
                    order.get("promoCode", ""), int(order.get("discount", 0)), order.get("deliveryZone", ""),
                ),
            )
            self.conn.commit()

    def set_order_admin_message_id(self, order_id: str, message_id: int) -> None:
        with self._lock:
            self.conn.execute("UPDATE orders SET admin_message_id = ? WHERE order_id = ?", (message_id, order_id))
            self.conn.commit()

    def mark_buyer_notified(self, order_id: str) -> None:
        with self._lock:
            self.conn.execute("UPDATE orders SET buyer_notified = 1 WHERE order_id = ?", (order_id,))
            self.conn.commit()

    def mark_order_paid(self, order_id: str) -> None:
        with self._lock:
            self.conn.execute("UPDATE orders SET payment_status = 'paid' WHERE order_id = ?", (order_id,))
            self.conn.commit()

    def fetch_undelivered_admin_orders(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM orders WHERE admin_message_id IS NULL AND status_rank = 0 AND pdn_anonymized = 0 ORDER BY created_ts ASC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def fetch_undelivered_buyer_orders(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM orders WHERE buyer_notified = 0 AND buyer_id > 0 AND status_rank < 5 AND pdn_anonymized = 0 ORDER BY created_ts ASC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_order(self, order_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self.conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
            return dict(row) if row else None

    def get_buyer_orders(self, buyer_id: int, limit: int = 15) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT order_id, created_at, mode, when_text, items_json, total, status, payment_status
                FROM orders
                WHERE buyer_id = ? AND pdn_anonymized = 0
                ORDER BY created_ts DESC
                LIMIT ?
                """,
                (buyer_id, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def update_order_status(
        self, order_id: str, new_status: str, new_rank: int, actor_id: int, actor_name: str, changed_at: str
    ) -> tuple[bool, str]:
        """Атомарное обновление статуса в SQL (без гонок и зависимости от in-memory lock)."""
        with self._lock:
            row = self.conn.execute(
                "SELECT status, status_rank FROM orders WHERE order_id = ?", (order_id,)
            ).fetchone()
            if row is None:
                return False, "not_found"
            old_status = str(row["status"])
            old_rank = int(row["status_rank"])
            if old_rank >= 4:
                return False, "already_final"
            if new_rank != 5 and new_rank <= old_rank:
                return False, "already_passed"

            cur = self.conn.execute(
                """
                UPDATE orders
                SET status = ?, status_rank = ?
                WHERE order_id = ? AND status_rank < 4 AND (? = 5 OR status_rank < ?)
                """,
                (new_status, new_rank, order_id, new_rank, new_rank),
            )
            if cur.rowcount != 1:
                self.conn.rollback()
                return False, "already_passed"

            self.conn.execute(
                """
                INSERT INTO status_log (order_id, old_status, new_status, actor_id, actor_name, changed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (order_id, old_status, new_status, actor_id, actor_name, changed_at),
            )
            if new_rank == 5:
                # Отмена заказа возвращает клиенту одноразовый промокод
                po = self.conn.execute(
                    "SELECT promo_code, buyer_id FROM orders WHERE order_id = ?", (order_id,)
                ).fetchone()
                if po is not None and str(po["promo_code"] or ""):
                    red = self.conn.execute(
                        "DELETE FROM promo_redemptions WHERE code = ? AND buyer_id = ?",
                        (str(po["promo_code"]), int(po["buyer_id"])),
                    )
                    if red.rowcount:
                        self.conn.execute(
                            "UPDATE promo_codes SET used_count = MAX(0, used_count - 1) WHERE code = ?",
                            (str(po["promo_code"]),),
                        )
            self.conn.commit()
            return True, ""

    # --- Связи сообщений, оверрайды каталога, статистика, очередь таблиц ---

    def link_admin_message(self, admin_msg_id: int, buyer_id: int, order_id: str = "", kind: str = "chat") -> None:
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO admin_message_links (admin_msg_id, buyer_id, order_id, kind, created_ts)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(admin_msg_id) DO UPDATE SET
                    buyer_id = excluded.buyer_id, order_id = excluded.order_id, kind = excluded.kind, created_ts = excluded.created_ts
                """,
                (admin_msg_id, buyer_id, order_id, kind, time.time()),
            )
            self.conn.commit()

    def get_admin_message_link(self, admin_msg_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self.conn.execute("SELECT * FROM admin_message_links WHERE admin_msg_id = ?", (admin_msg_id,)).fetchone()
            return dict(row) if row else None

    def set_catalog_override(
        self, item_id: str, updated_by: int, price: Optional[int] = None, in_stock: Optional[bool] = None
    ) -> None:
        with self._lock:
            key = item_id.strip().casefold()
            existing = self.conn.execute("SELECT price, in_stock FROM catalog_overrides WHERE item_id = ?", (key,)).fetchone()
            new_price = price if price is not None else (existing["price"] if existing else None)
            new_stock = (1 if in_stock else 0) if in_stock is not None else (existing["in_stock"] if existing else None)
            self.conn.execute(
                """
                INSERT INTO catalog_overrides (item_id, price, in_stock, updated_by, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(item_id) DO UPDATE SET
                    price = excluded.price, in_stock = excluded.in_stock,
                    updated_by = excluded.updated_by, updated_at = excluded.updated_at
                """,
                (key, new_price, new_stock, updated_by, datetime.now(timezone.utc).isoformat()),
            )
            self.conn.commit()

    def get_catalog_overrides(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT item_id, price, in_stock FROM catalog_overrides").fetchall()
            return {
                r["item_id"]: {"price": r["price"], "in_stock": None if r["in_stock"] is None else bool(r["in_stock"])}
                for r in rows
            }

    def get_stats_since(self, since_ts: float) -> dict[str, Any]:
        with self._lock:
            rows = self.conn.execute("SELECT status_rank, total FROM orders WHERE created_ts >= ?", (since_ts,)).fetchall()
            total_orders = len(rows)
            cancelled = sum(1 for r in rows if int(r["status_rank"]) == 5)
            done = sum(1 for r in rows if int(r["status_rank"]) == 4)
            active = total_orders - cancelled - done
            revenue = sum(int(r["total"]) for r in rows if int(r["status_rank"]) != 5)
            paid_cnt = total_orders - cancelled
            avg_check = round(revenue / paid_cnt) if paid_cnt > 0 else 0
            return {
                "total_orders": total_orders, "active": active, "done": done,
                "cancelled": cancelled, "revenue": revenue, "avg_check": avg_check,
            }

    def export_orders_since(self, since_ts: float) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM orders WHERE created_ts >= ? ORDER BY created_ts DESC", (since_ts,)).fetchall()
            return [dict(r) for r in rows]

    def enqueue_sheets_task(self, action: str, order_id: str, payload: dict[str, Any]) -> int:
        with self._lock:
            now = time.time()
            cur = self.conn.execute(
                """
                INSERT INTO sheets_queue (action, order_id, payload_json, next_retry_ts, created_at, created_ts)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (action, order_id, json.dumps(payload, ensure_ascii=False), now, datetime.now(timezone.utc).isoformat(), now),
            )
            self.conn.commit()
            return int(cur.lastrowid)

    def fetch_due_sheets_tasks(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM sheets_queue WHERE status = 'pending' AND next_retry_ts <= ? ORDER BY id ASC LIMIT ?",
                (time.time(), limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_sheets_task_done(self, task_id: int) -> None:
        with self._lock:
            self.conn.execute("UPDATE sheets_queue SET status = 'done', payload_json = '{}', last_error = '' WHERE id = ?", (task_id,))
            self.conn.commit()

    def mark_sheets_task_retry_or_fail(self, task_id: int, error: str) -> tuple[bool, int]:
        with self._lock:
            row = self.conn.execute("SELECT attempts, max_attempts FROM sheets_queue WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                return False, 0
            attempts = int(row["attempts"]) + 1
            if attempts >= int(row["max_attempts"]):
                self.conn.execute("UPDATE sheets_queue SET attempts = ?, status = 'failed', last_error = ? WHERE id = ?", (attempts, error[:500], task_id))
                self.conn.commit()
                return True, attempts
            delay = 10 * (3 ** (attempts - 1))
            self.conn.execute("UPDATE sheets_queue SET attempts = ?, next_retry_ts = ?, last_error = ? WHERE id = ?", (attempts, time.time() + delay, error[:500], task_id))
            self.conn.commit()
            return False, attempts

    def mark_sheets_task_notified(self, task_id: int) -> None:
        with self._lock:
            self.conn.execute("UPDATE sheets_queue SET notified_admin = 1 WHERE id = ?", (task_id,))
            self.conn.commit()

    def anonymize_old_orders(self, retention_days: int) -> int:
        if retention_days <= 0:
            return 0
        with self._lock:
            cutoff = time.time() - (retention_days * 86400.0)
            cur = self.conn.execute(
                """
                UPDATE orders
                SET name = '[удалено]', phone = '[удалено]', buyer_username = '',
                    recipient_name = '', recipient_phone = '', address = '[удалено]',
                    card_text = '', pdn_anonymized = 1
                WHERE pdn_anonymized = 0 AND created_ts < ?
                """,
                (cutoff,),
            )
            self.conn.execute(
                "DELETE FROM sheets_queue WHERE created_ts < ? OR (status = 'done' AND created_ts < ?)",
                (cutoff, time.time() - 86400.0),
            )
            self.conn.execute("DELETE FROM admin_message_links WHERE created_ts < ?", (cutoff,))
            self.conn.commit()
            return cur.rowcount

    def clear_catalog_overrides(self) -> int:
        with self._lock:
            cur = self.conn.execute("DELETE FROM catalog_overrides")
            self.conn.commit()
            return cur.rowcount

    def check_promo_rate_limit(self, buyer_id: int, max_per_min: int = 10, action: str = "promo_check") -> bool:
        now = time.time()
        cutoff = now - 60.0
        with self._lock:
            self.conn.execute("DELETE FROM rate_limits WHERE action = ? AND ts < ?", (action, cutoff))
            cnt = self.conn.execute(
                "SELECT COUNT(*) FROM rate_limits WHERE user_id = ? AND action = ? AND ts >= ?",
                (int(buyer_id), action, cutoff),
            ).fetchone()[0]
            if cnt >= max_per_min:
                self.conn.commit()
                return False
            self.conn.execute(
                "INSERT INTO rate_limits (user_id, action, ts) VALUES (?, ?, ?)",
                (int(buyer_id), action, now),
            )
            self.conn.commit()
            return True

    def create_order_with_promo(
        self,
        order_id: str,
        created_at: str,
        buyer_id: int,
        buyer_username: str,
        order: dict[str, Any],
        max_per_slot: int = 0,
    ) -> bool:
        """Атомарно проверяет лимит слота, списывает промокод (если указан) и создаёт заказ
        в одной транзакции SQLite. Возвращает False, если промокод уже использован/исчерпан;
        бросает SlotFullError, если слот доставки заполнен."""
        promo_code = str(order.get("promoCode") or "").strip().upper()
        slot_key = str(order.get("slotKey") or "")
        now_iso = time.strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            try:
                if max_per_slot > 0 and slot_key and order.get("mode") == "delivery":
                    cnt = self.conn.execute(
                        "SELECT COUNT(*) FROM orders WHERE slot_key = ? AND mode = 'delivery' AND status_rank < 5",
                        (slot_key,),
                    ).fetchone()[0]
                    if int(cnt) >= max_per_slot:
                        raise SlotFullError(slot_key)
                if promo_code:
                    already = self.conn.execute(
                        "SELECT 1 FROM promo_redemptions WHERE code = ? AND buyer_id = ?",
                        (promo_code, int(buyer_id)),
                    ).fetchone()
                    if already:
                        return False
                    cur = self.conn.execute(
                        "UPDATE promo_codes SET used_count = used_count + 1 WHERE code = ? AND active = 1 AND used_count < max_uses",
                        (promo_code,),
                    )
                    if cur.rowcount != 1:
                        self.conn.rollback()
                        return False
                    self.conn.execute(
                        "INSERT INTO promo_redemptions (code, buyer_id, used_at) VALUES (?, ?, ?)",
                        (promo_code, int(buyer_id), now_iso),
                    )
                self.conn.execute(
                    """
                    INSERT INTO orders (
                        order_id, created_at, created_ts, buyer_id, buyer_username,
                        name, phone, recipient_name, recipient_phone, anonymous,
                        mode, address, when_text, card_text, items_json,
                        subtotal, delivery_fee, total, status, status_rank,
                        consent_given, buyer_notified, payment_status, promo_code, discount, delivery_zone, slot_key
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Новый', 0, ?, 0, 'unpaid', ?, ?, ?, ?)
                    """,
                    (
                        order_id, created_at, time.time(), int(buyer_id), buyer_username,
                        order["name"], order["phone"], order.get("recipientName", ""), order.get("recipientPhone", ""),
                        1 if order.get("anonymous") else 0, order["mode"], order["address"], order["when"],
                        order.get("cardText", ""), json.dumps(order["items"], ensure_ascii=False),
                        int(order["subtotal"]), int(order["deliveryFee"]), int(order["total"]),
                        1 if order.get("consent", True) else 0,
                        promo_code, int(order.get("discount", 0)), str(order.get("deliveryZone", "")), slot_key,
                    ),
                )
                self.conn.commit()
                return True
            except Exception:
                self.conn.rollback()
                raise

    def add_bonus_points(self, buyer_id: int, amount: int) -> int:
        pts = max(0, int(amount))
        if pts <= 0:
            return self.get_bonus_balance(buyer_id)
        now_iso = time.strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO bonus_points (buyer_id, balance, total_earned, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(buyer_id) DO UPDATE SET
                    balance = balance + excluded.balance,
                    total_earned = total_earned + excluded.total_earned,
                    updated_at = excluded.updated_at
                """,
                (int(buyer_id), pts, pts, now_iso),
            )
            self.conn.commit()
            row = self.conn.execute("SELECT balance FROM bonus_points WHERE buyer_id = ?", (int(buyer_id),)).fetchone()
            return int(row["balance"]) if row else pts

    def get_bonus_balance(self, buyer_id: int) -> int:
        with self._lock:
            row = self.conn.execute("SELECT balance FROM bonus_points WHERE buyer_id = ?", (int(buyer_id),)).fetchone()
            return int(row["balance"]) if row else 0

    def get_all_buyer_ids(self) -> list[int]:
        with self._lock:
            rows = self.conn.execute("SELECT DISTINCT buyer_id FROM orders WHERE buyer_id > 0").fetchall()
            return [int(r["buyer_id"]) for r in rows]

    def count_active_orders_for_slot(self, when_text: str) -> int:
        w = str(when_text or "").strip()
        if not w or "как можно быстрее" in w.lower():
            return 0
        cutoff = time.time() - 7 * 86400
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM orders WHERE when_text = ? AND status NOT LIKE 'Отмен%' AND created_ts >= ?",
                (w, cutoff),
            ).fetchone()
            return int(row[0]) if row else 0

    def get_setting(self, key: str, default: str = "") -> str:
        with self._lock:
            row = self.conn.execute("SELECT value FROM bot_settings WHERE key = ?", (key,)).fetchone()
            return str(row["value"]) if row else default

    def set_setting(self, key: str, value: str) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO bot_settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, str(value)),
            )
            self.conn.commit()

    def get_full_slots(self, max_per_slot: int) -> list[str]:
        if max_per_slot <= 0:
            return []
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT slot_key FROM orders
                WHERE slot_key != '' AND mode = 'delivery' AND status_rank < 5
                GROUP BY slot_key
                HAVING COUNT(*) >= ?
                """,
                (int(max_per_slot),),
            ).fetchall()
            return [str(r["slot_key"]) for r in rows]

    def get_active_orders(self, limit: int = 30) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT order_id, created_at, name, phone, mode, when_text, slot_key, total, status, payment_status
                FROM orders
                WHERE status_rank < 4
                ORDER BY CASE WHEN slot_key = '' THEN '0' ELSE slot_key END ASC, created_ts ASC
                LIMIT ?
                """,
                (int(limit),),
            ).fetchall()
            return [dict(r) for r in rows]
