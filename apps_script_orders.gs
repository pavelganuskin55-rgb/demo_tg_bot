// Google Apps Script v4 — подпись HMAC-SHA256 + timestamp + защита от replay-атак (nonce)
// Секрет НЕ передаётся открытым текстом в JSON и НЕ хранится в коде!
//
// Настройка:
// 1. Настройки проекта -> Свойства скрипта -> Добавить свойство:
//      Свойство: WEBHOOK_SECRET
//      Значение: <ваш 32+ символьный ключ, совпадающий с ORDERS_WEBHOOK_SECRET в .env>
// 2. Начать развертывание -> Веб-приложение (Запуск от имени: «Я» | Доступ: «Все»).

const HEADER = [
  "ID заказа", "Дата и время", "Имя", "Телефон", "Username", "Способ",
  "Адрес", "Когда", "Открытка и получатель", "Состав", "Доставка", "Итого", "Статус"
];
const TEXT_COLUMNS = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 13];
const ALLOWED_STATUS_PREFIXES = ["Новый", "В работе", "Собран", "Передан курьеру", "Выполнен", "Отменён"];
const MAX_CELL_LEN = 1000;
const MAX_CLOCK_SKEW_SEC = 300; // +-5 минут

function jsonResponse(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj))
    .setMimeType(ContentService.MimeType.JSON);
}

function getSecret() {
  const secret = String(PropertiesService.getScriptProperties().getProperty("WEBHOOK_SECRET") || "").trim();
  if (secret.length < 32) throw new Error("WEBHOOK_SECRET missing or too short");
  return secret;
}

function hmacSha256Hex(message, secret) {
  const raw = Utilities.computeHmacSha256Signature(message, secret, Utilities.Charset.UTF_8);
  return raw.map((b) => ("0" + ((b + 256) % 256).toString(16)).slice(-2)).join("");
}

function constantTimeEquals(a, b) {
  const sa = String(a || ""), sb = String(b || "");
  if (sa.length !== sb.length || sa.length === 0) return false;
  let diff = 0;
  for (let i = 0; i < sa.length; i++) diff |= sa.charCodeAt(i) ^ sb.charCodeAt(i);
  return diff === 0;
}

function verifyRequestAuth(envelope) {
  if (!envelope || typeof envelope !== "object") return false;
  const ts = Number(envelope.ts);
  const nonce = String(envelope.nonce || "").trim();
  const sig = String(envelope.sig || "").trim().toLowerCase();
  const bodyStr = String(envelope.body || "");

  if (!isFinite(ts) || !nonce || nonce.length > 64 || !sig || !bodyStr) return false;
  const nowSec = Math.floor(Date.now() / 1000);
  if (Math.abs(nowSec - ts) > MAX_CLOCK_SKEW_SEC) return false;

  // Защита от replay-атак через CacheService
  const cache = CacheService.getScriptCache();
  const nonceKey = "nonce_" + nonce;
  if (cache.get(nonceKey)) return false;

  const expected = hmacSha256Hex(`${ts}.${nonce}.${bodyStr}`, getSecret());
  if (!constantTimeEquals(sig, expected)) return false;

  cache.put(nonceKey, "1", MAX_CLOCK_SKEW_SEC * 2);
  return true;
}

function safeTextCell(val) {
  const s = String(val == null ? "" : val).slice(0, MAX_CELL_LEN);
  return /^[=\t\r]/.test(s) ? " " + s : s;
}

function safeNumericCell(val) {
  if (typeof val === "number" && isFinite(val)) return val;
  const n = Number(val);
  return isFinite(n) ? n : 0;
}

function isAllowedStatus(status) {
  const s = String(status || "").trim();
  if (!s || s.length > 80) return false;
  return ALLOWED_STATUS_PREFIXES.some((p) => s === p || s.startsWith(p + " ("));
}

function getOrdersSheet() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let ws = ss.getSheetByName("Заказы");
  if (!ws) {
    ws = ss.insertSheet("Заказы");
    ws.appendRow(HEADER);
    ws.getRange(1, 1, 1, HEADER.length).setFontWeight("bold");
    ws.setFrozenRows(1);
  }
  return ws;
}

function findOrderRowIndex(ws, orderId) {
  const lastRow = ws.getLastRow();
  if (lastRow < 2) return -1;
  const target = String(orderId || "").trim();
  if (!target) return -1;
  const ids = ws.getRange(2, 1, lastRow - 1, 1).getValues();
  for (let i = ids.length - 1; i >= 0; i--) {
    if (String(ids[i][0]).trim() === target) return i + 2;
  }
  return -1;
}

function doPost(e) {
  const lock = LockService.getScriptLock();
  try {
    lock.waitLock(10000);
    if (!e || !e.postData || !e.postData.contents) return jsonResponse({ ok: false, error: "bad_request" });

    const envelope = JSON.parse(e.postData.contents);
    if (!verifyRequestAuth(envelope)) return jsonResponse({ ok: false, error: "unauthorized" });

    const data = JSON.parse(envelope.body);
    const ws = getOrdersSheet();

    if (data.action === "append") {
      if (!Array.isArray(data.row) || data.row.length !== HEADER.length) return jsonResponse({ ok: false, error: "invalid_row_length" });
      const orderId = String(data.row[0] || "").trim();
      if (!orderId || orderId.length > 40 || !isAllowedStatus(data.row[HEADER.length - 1])) {
        return jsonResponse({ ok: false, error: "invalid_payload" });
      }
      if (findOrderRowIndex(ws, orderId) !== -1) return jsonResponse({ ok: true, duplicate: true });

      const nextRow = ws.getLastRow() + 1;
      const textSet = new Set(TEXT_COLUMNS);
      const cleanRow = data.row.map((val, idx) => textSet.has(idx + 1) ? safeTextCell(val) : safeNumericCell(val));
      TEXT_COLUMNS.forEach((colIdx) => ws.getRange(nextRow, colIdx).setNumberFormat("@"));
      ws.getRange(nextRow, 1, 1, HEADER.length).setValues([cleanRow]);
      return jsonResponse({ ok: true });
    }

    if (data.action === "update_status") {
      const orderId = String(data.order_id || "").trim();
      const status = String(data.status || "").trim();
      if (!orderId || orderId.length > 40 || !isAllowedStatus(status)) return jsonResponse({ ok: false, error: "invalid_status_payload" });
      const rowIdx = findOrderRowIndex(ws, orderId);
      if (rowIdx !== -1) {
        const cell = ws.getRange(rowIdx, HEADER.length);
        cell.setNumberFormat("@");
        cell.setValue(safeTextCell(status));
        return jsonResponse({ ok: true, updated: true });
      }
      return jsonResponse({ ok: true, updated: false });
    }

    return jsonResponse({ ok: false, error: "unknown_action" });
  } catch (err) {
    console.error("doPost error:", err);
    return jsonResponse({ ok: false, error: "internal_error" });
  } finally {
    try { lock.releaseLock(); } catch (_) {}
  }
}
