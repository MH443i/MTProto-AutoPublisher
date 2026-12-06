

'use strict';

import { connect as _cfSocketConnect } from 'cloudflare:sockets';

const APP_VERSION = '2.4.0';
const TZ = 'Asia/Tehran';
const TG_API = 'https://api.telegram.org';
const WEBHOOK_PATH = '/webhook';

const FETCH_TIMEOUT_MS = 15000;          
const DOH_TIMEOUT_MS = 6000;             
const TG_TIMEOUT_MS = 20000;             
const MAX_BODY_BYTES = 2 * 1024 * 1024;  
const MAX_REDIRECTS = 3;                 
const MAX_SOURCE_PROXIES = 1000;         
const PAGE_SIZE = 8;                     
const MAX_SOURCE_LIST_BUTTONS = 20;      
const MAX_TEMPLATE_LEN = 3500;           
const MAX_AD_LEN = 3000;                 
const INPUT_STATE_TTL_MS = 10 * 60 * 1000;   
const PUBLISH_LOCK_TTL_MS = 120 * 1000;      
const COLLECT_LOCK_TTL_MS = 300 * 1000;      
const MAX_SEND_ATTEMPTS = 3;             
const FAILED_RETRY_DELAY_MIN = 5;        
const DEFAULT_PUBLISH_INTERVAL = 20;     
const DEFAULT_COLLECT_INTERVAL = 60;     
const SCHEMA_VERSION = 5;
const CRON_LOCK_TTL_MS = 300 * 1000;     
const PROCESSED_UPDATES_TTL_MS = 48 * 3600 * 1000;  
const NTF_DEDUP_MS = 15 * 60 * 1000;     
const NTF_MAX_PER_HOUR = 3;              
const MAX_BACKUP_PROXIES = 20000;        
const MAX_BACKUP_DELIVERIES = 1000;      
const MAX_RESTORE_BYTES = 2 * 1024 * 1024; 
const WEBHOOK_CHECK_INTERVAL_MS = 6 * 3600 * 1000; 
const STUCK_SENDING_MS = 10 * 60 * 1000; 
const FILE_DOWNLOAD_TIMEOUT_MS = 20000;  

const TCP_CONNECT_TIMEOUT_MS = 6000;      
const TCP_PROHIBITED_PORT = 25;            
const AUTO_CHECK_PER_RUN = 5;              
const MANUAL_CHECK_BATCH = 10;             
const RECHECK_INTERVAL_MS = 24 * 3600 * 1000;   
const QUALITY_RECENT_MS = 7 * 24 * 3600 * 1000; 
const COLLECT_CHUNK = 3;                  
const COLLECT_ROUND_TTL_MS = 30 * 60 * 1000;   
const SRC_PAGE_SIZE = 8;                  
const QUEUE_PAGE_SIZE = 8;                
const MAX_CHANNELS = 10;                  
const CLICK_DEBOUNCE_MS = 1200;           
const CLEANUP_INTERVAL_MS = 24 * 3600 * 1000;   
const MAX_PROXY_CHECK_ROWS = 500;         

const DEFAULT_TEMPLATE_TEXT =
  '<b>{title}</b>\n\n' +
  '🖥 سرور: <code>{server}</code>\n' +
  '🔌 پورت: <code>{port}</code>\n' +
  '🔑 سکرت: <code>{secret}</code>\n\n' +
  '⚡️ برای اتصال، روی دکمه زیر بپرید 👇';

const DEFAULT_SETTINGS = {
  auto_publish_enabled: 'false',
  publish_interval_minutes: String(DEFAULT_PUBLISH_INTERVAL),
  next_publish_at: '0',
  last_publish_at: '0',
  collect_interval_minutes: String(DEFAULT_COLLECT_INTERVAL),
  last_collect_at: '0',
  queue_paused: 'false',                 
  publish_hours_start: '0',              
  publish_hours_end: '0',
  ad_enabled: 'false',
  ad_text: '📢 جای تبلیغات شما\nبرای سفارش، به آیدی مدیر پیام دهید.',
  ad_link: '',
  ad_button_enabled: 'true',
  ad_button_text: '🔗 مشاهده',
  ad_mode: 'inline',            
  ad_when_empty: 'false',       
  show_title: 'true',
  show_server: 'true',
  show_port: 'true',
  show_secret: 'true',
  title_text: '🛡 پروکسی جدید MTProto',
  connect_button_enabled: 'true',
  connect_button_text: '⚡️ اتصال به پروکسی',

  selection_mode: 'fifo',            
  queue_max_capacity: '0',           
  max_proxy_age_days: '0',           
  publish_require_test: 'false',     
  auto_check_enabled: 'true',        
  multichannel_enabled: 'false',     
  log_retention_days: '7',           
  attempts_retention_days: '30',     
  proxy_retention_days: '0',         
  backups_retention_days: '30',      
  source_max_consecutive_errors: '10', 
  ui_src_filter: 'all',              
  ui_src_search: '',                 
  schema_version: '0',
};

const SCHEMA_STATEMENTS = [
  `CREATE TABLE IF NOT EXISTS sources (
     id               INTEGER PRIMARY KEY AUTOINCREMENT,
     name             TEXT    NOT NULL,
     url              TEXT    NOT NULL,
     is_active        INTEGER NOT NULL DEFAULT 1,
     last_checked_at  TEXT,
     last_error       TEXT,
     last_proxy_count INTEGER NOT NULL DEFAULT 0,
     created_at       TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_sources_url ON sources(url)`,

  `CREATE TABLE IF NOT EXISTS proxies (
     id            INTEGER PRIMARY KEY AUTOINCREMENT,
     server        TEXT    NOT NULL,
     port          INTEGER NOT NULL,
     secret        TEXT    NOT NULL,
     fingerprint   TEXT    NOT NULL,
     status        TEXT    NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending','sending','sent','failed','unknown')),
     first_seen_at TEXT    NOT NULL DEFAULT (datetime('now')),
     last_seen_at  TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_proxies_unique ON proxies(server, port, secret)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_proxies_fingerprint ON proxies(fingerprint)`,
  `CREATE INDEX IF NOT EXISTS idx_proxies_status_id ON proxies(status, id)`,

  `CREATE TABLE IF NOT EXISTS deliveries (
     id                  INTEGER PRIMARY KEY AUTOINCREMENT,
     proxy_id            INTEGER,
     status              TEXT    NOT NULL DEFAULT 'pending'
                                 CHECK (status IN ('pending','sending','sent','failed','unknown')),
     attempts            INTEGER NOT NULL DEFAULT 0,
     telegram_message_id INTEGER,
     channel_id          TEXT,
     created_at          TEXT    NOT NULL DEFAULT (datetime('now')),
     sent_at             TEXT,
     error               TEXT
   )`,
  `CREATE INDEX IF NOT EXISTS idx_deliveries_proxy ON deliveries(proxy_id)`,
  `CREATE INDEX IF NOT EXISTS idx_deliveries_status ON deliveries(status)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_deliveries_sent_once ON deliveries(proxy_id) WHERE status = 'sent'`,

  `CREATE TABLE IF NOT EXISTS settings (
     key        TEXT PRIMARY KEY,
     value      TEXT,
     updated_at TEXT NOT NULL DEFAULT (datetime('now'))
   )`,

  `CREATE TABLE IF NOT EXISTS message_templates (
     id         INTEGER PRIMARY KEY AUTOINCREMENT,
     name       TEXT    NOT NULL,
     template   TEXT    NOT NULL,
     is_active  INTEGER NOT NULL DEFAULT 0,
     created_at TEXT    NOT NULL DEFAULT (datetime('now')),
     updated_at TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE INDEX IF NOT EXISTS idx_templates_active ON message_templates(is_active)`,

  `CREATE TABLE IF NOT EXISTS system_logs (
     id         INTEGER PRIMARY KEY AUTOINCREMENT,
     level      TEXT    NOT NULL,
     event      TEXT    NOT NULL,
     details    TEXT,
     created_at TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE INDEX IF NOT EXISTS idx_logs_created ON system_logs(created_at)`,

  `CREATE TABLE IF NOT EXISTS locks (
     name        TEXT    PRIMARY KEY,
     owner_token TEXT    NOT NULL,
     expires_at  INTEGER NOT NULL,
     created_at  INTEGER NOT NULL
   )`,
  `CREATE INDEX IF NOT EXISTS idx_locks_expires ON locks(expires_at)`,

  `CREATE TABLE IF NOT EXISTS processed_updates (
     update_id    INTEGER PRIMARY KEY,
     status       TEXT    NOT NULL DEFAULT 'processing'
                         CHECK (status IN ('processing','done','failed')),
     error        TEXT,
     created_at   INTEGER NOT NULL,
     processed_at INTEGER
   )`,
  `CREATE INDEX IF NOT EXISTS idx_processed_updates_created ON processed_updates(created_at)`,

  `CREATE TABLE IF NOT EXISTS notification_settings (
     key        TEXT PRIMARY KEY,
     enabled    INTEGER NOT NULL DEFAULT 1,
     updated_at TEXT NOT NULL DEFAULT (datetime('now'))
   )`,

  `CREATE TABLE IF NOT EXISTS backups (
     id         INTEGER PRIMARY KEY AUTOINCREMENT,
     kind       TEXT    NOT NULL DEFAULT 'manual'
                         CHECK (kind IN ('manual','auto','restore')),
     size_bytes INTEGER NOT NULL DEFAULT 0,
     summary    TEXT,
     created_at TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,

  `CREATE TABLE IF NOT EXISTS queue_attempts (
     id             INTEGER PRIMARY KEY AUTOINCREMENT,
     proxy_id       INTEGER NOT NULL REFERENCES proxies(id) ON DELETE CASCADE,
     attempt_no     INTEGER NOT NULL,
     trigger_source TEXT,
     status         TEXT    NOT NULL DEFAULT 'attempting'
                             CHECK (status IN ('attempting','sent','failed','unknown')),
     error          TEXT,
     created_at     TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE INDEX IF NOT EXISTS idx_queue_attempts_proxy ON queue_attempts(proxy_id, attempt_no)`,

  `CREATE TABLE IF NOT EXISTS channels (
     id          INTEGER PRIMARY KEY AUTOINCREMENT,
     channel_id  TEXT    NOT NULL UNIQUE,
     title       TEXT    NOT NULL DEFAULT '',
     is_active   INTEGER NOT NULL DEFAULT 1,
     template_id INTEGER,
     created_at  TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE INDEX IF NOT EXISTS idx_channels_active ON channels(is_active)`,

  `CREATE TABLE IF NOT EXISTS proxy_checks (
     id          INTEGER PRIMARY KEY AUTOINCREMENT,
     proxy_id    INTEGER NOT NULL REFERENCES proxies(id) ON DELETE CASCADE,
     result      TEXT    NOT NULL CHECK (result IN ('tcp_ok','tcp_fail','unsupported')),
     method      TEXT    NOT NULL DEFAULT 'tcp_connect',
     error       TEXT,
     duration_ms INTEGER,
     created_at  TEXT    NOT NULL DEFAULT (datetime('now'))
   )`,
  `CREATE INDEX IF NOT EXISTS idx_proxy_checks_proxy ON proxy_checks(proxy_id, id)`,

  `DROP INDEX IF EXISTS idx_deliveries_sent_once`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_deliveries_sent_once_ch
     ON deliveries(proxy_id, channel_id) WHERE status = 'sent'`,

  `CREATE TABLE IF NOT EXISTS panel_login_attempts (
     ip              TEXT    PRIMARY KEY,
     fail_count      INTEGER NOT NULL DEFAULT 0,
     locked_until    INTEGER NOT NULL DEFAULT 0,
     last_attempt_at INTEGER NOT NULL DEFAULT 0
   )`,

  `CREATE TABLE IF NOT EXISTS panel_sessions (
     sid        TEXT    PRIMARY KEY,
     created_at INTEGER NOT NULL,
     expires_at INTEGER NOT NULL,
     revoked_at INTEGER,
     cs_hash    TEXT    NOT NULL
   )`,
  `CREATE INDEX IF NOT EXISTS idx_panel_sessions_expires ON panel_sessions(expires_at)`,

  `CREATE TABLE IF NOT EXISTS panel_login_user_attempts (
     username        TEXT    PRIMARY KEY,
     fail_count      INTEGER NOT NULL DEFAULT 0,
     locked_until    INTEGER NOT NULL DEFAULT 0,
     last_attempt_at INTEGER NOT NULL DEFAULT 0
   )`,
];

const POST_ALTER_INDEXES = [
  `CREATE INDEX IF NOT EXISTS idx_proxies_validity ON proxies(validity)`,
  `CREATE INDEX IF NOT EXISTS idx_proxies_last_check ON proxies(last_check_at)`,
  `CREATE INDEX IF NOT EXISTS idx_sources_priority ON sources(priority, id)`,
];

const MIGRATION_ALTERS = [
  `ALTER TABLE proxies ADD COLUMN validity TEXT NOT NULL DEFAULT 'untested'
     CHECK (validity IN ('untested','structurally_valid','reachable','unreachable',
                         'invalid','tcp_ok','tcp_fail','unsupported'))`,
  `ALTER TABLE proxies ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE proxies ADD COLUMN source_id INTEGER`,
  `ALTER TABLE proxies ADD COLUMN sending_since INTEGER`,
  `ALTER TABLE proxies ADD COLUMN last_check_at INTEGER`,
  `ALTER TABLE proxies ADD COLUMN check_result TEXT`,
  `ALTER TABLE proxies ADD COLUMN ok_checks INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE proxies ADD COLUMN fail_checks INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE proxies ADD COLUMN quality_score INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE system_logs ADD COLUMN operation TEXT`,
  `ALTER TABLE system_logs ADD COLUMN error_code TEXT`,
  `ALTER TABLE sources ADD COLUMN priority INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN success_count INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN error_count INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN consecutive_errors INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN last_success_at TEXT`,
  `ALTER TABLE sources ADD COLUMN last_new_count INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN last_dup_count INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN total_parsed INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN total_new INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE sources ADD COLUMN content_hash TEXT`,
  `ALTER TABLE sources ADD COLUMN auto_disabled INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE message_templates ADD COLUMN kind TEXT NOT NULL DEFAULT 'proxy'`,
];

const NOTIFY_EVENTS = [
  ['source_error', 'خطای منبع'],
  ['publish_fail', 'شکست انتشار'],
  ['db_error', 'خطای دیتابیس'],
  ['cron_error', 'خطای Cron'],
  ['new_proxies', 'پروکسی جدید'],
  ['unknown_status', 'ارسال نامشخص'],
  ['security', 'امنیت'],
];

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function escapeHtml(value) {
  return String(value == null ? '' : value)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function truncate(value, maxLen) {
  const s = String(value == null ? '' : value);
  return s.length > maxLen ? s.slice(0, Math.max(1, maxLen - 1)) + '…' : s;
}

function toFa(value) {
  const fa = '۰۱۲۳۴۵۶۷۸۹';
  return String(value == null ? '' : value).replace(/\d/g, (d) => fa[Number(d)]);
}

function faDigitsToEn(value) {
  const fa = '۰۱۲۳۴۵۶۷۸۹';
  const ar = '٠١٢٣٤٥٦٧٨٩';
  return String(value == null ? '' : value)
    .replace(/[۰-۹]/g, (d) => String(fa.indexOf(d)))
    .replace(/[٠-٩]/g, (d) => String(ar.indexOf(d)));
}

function clampInt(value, min, max, fallback) {
  const n = typeof value === 'number' ? value : parseInt(value, 10);
  if (!Number.isInteger(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function cleanText(value, maxLen) {
  return String(value == null ? '' : value)
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, '')
    .trim()
    .slice(0, maxLen);
}

function cleanMultiline(value, maxLen) {
  return String(value == null ? '' : value)
    .replace(/\r\n?/g, '\n')
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, '')
    .trim()
    .slice(0, maxLen);
}

function fmtDate(d) {
  try {
    return new Intl.DateTimeFormat('fa-IR', {
      timeZone: TZ,
      dateStyle: 'short',
      timeStyle: 'short',
    }).format(d);
  } catch (e) {
    return d.toISOString();
  }
}

function fmtTime(value) {
  if (value == null) return '—';
  if (typeof value === 'number') {
    if (!isFinite(value) || value <= 0) return '—';
    return fmtDate(new Date(value));
  }
  const s = String(value);
  if (!s || s === '0') return '—';
  if (/^\d{10,}$/.test(s)) {
    const n = Number(s);
    if (n <= 0) return '—';
    return fmtDate(new Date(n));
  }
  const iso = s.includes('T') ? s : s.replace(' ', 'T') + 'Z';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return '—';
  return fmtDate(d);
}

function safeEqual(a, b) {
  const enc = new TextEncoder();
  const ea = enc.encode(String(a));
  const eb = enc.encode(String(b));
  if (ea.length !== eb.length || ea.length === 0) return false;
  let diff = 0;
  for (let i = 0; i < ea.length; i++) diff |= ea[i] ^ eb[i];
  return diff === 0;
}

const _clickTimes = new Map();
function isDuplicateClick(key) {
  const now = Date.now();
  const last = _clickTimes.get(key) || 0;
  if (now - last < CLICK_DEBOUNCE_MS) return true;
  _clickTimes.set(key, now);
  if (_clickTimes.size > 300) {
    for (const entry of _clickTimes) {
      if (now - entry[1] > CLICK_DEBOUNCE_MS * 4) _clickTimes.delete(entry[0]);
    }
  }
  return false;
}

let _schemaReady = false; 

async function getSetting(env, key, fallback) {
  const row = await env.DB.prepare('SELECT value FROM settings WHERE key = ?').bind(key).first();
  return row && row.value != null ? row.value : (fallback != null ? fallback : null);
}

async function setSetting(env, key, value) {
  await env.DB.prepare(
    `INSERT INTO settings (key, value, updated_at) VALUES (?, ?, datetime('now'))
     ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = datetime('now')`
  )
    .bind(key, String(value))
    .run();
}

async function loadSettings(env) {
  const res = await env.DB.prepare('SELECT key, value FROM settings').all();
  const map = {};
  for (const row of res.results || []) map[row.key] = row.value;
  for (const key of Object.keys(DEFAULT_SETTINGS)) {
    if (map[key] == null) map[key] = DEFAULT_SETTINGS[key];
  }
  return map;
}

async function logEvent(env, level, event, details) {
  try {
    let d = '';
    if (typeof details === 'string') d = details;
    else if (details != null) d = JSON.stringify(details);
    await env.DB.prepare('INSERT INTO system_logs (level, event, details) VALUES (?, ?, ?)')
      .bind(level, event, String(d).slice(0, 900))
      .run();
  } catch (e) {
    console.error('logEvent failed:', e && e.message);
  }
}

async function logOp(env, level, operation, message, context, errorCode) {
  try {
    const details = JSON.stringify({
      message: String(message || '').slice(0, 400),
      context: context == null ? null : context,
    }).slice(0, 900);
    await env.DB.prepare(
      'INSERT INTO system_logs (level, event, details, operation, error_code) VALUES (?, ?, ?, ?, ?)'
    )
      .bind(level, operation, details, String(operation || '').slice(0, 60), errorCode ? String(errorCode).slice(0, 24) : null)
      .run();
  } catch (e) {
    console.error('logOp failed:', e && e.message);
  }
}

async function runMigrations(env) {
  for (const sql of SCHEMA_STATEMENTS) {
    await env.DB.prepare(sql).run();
  }
  const seedEntries = Object.entries(DEFAULT_SETTINGS);
  for (let i = 0; i < seedEntries.length; i += 50) {
    const stmts = seedEntries.slice(i, i + 50).map(([k, v]) =>
      env.DB.prepare('INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING').bind(k, v)
    );
    if (stmts.length) await env.DB.batch(stmts);
  }
  const tpl = await env.DB.prepare('SELECT id FROM message_templates WHERE is_active = 1 LIMIT 1').first();
  if (!tpl) {
    await env.DB.prepare('INSERT INTO message_templates (name, template, is_active) VALUES (?, ?, 1)')
      .bind('default', DEFAULT_TEMPLATE_TEXT)
      .run();
  }
  for (const sql of MIGRATION_ALTERS) {
    try {
      await env.DB.prepare(sql).run();
    } catch (e) {
      const msg = String((e && e.message) || e);
      if (!/duplicate column/i.test(msg)) throw e;
    }
  }
  for (const sql of POST_ALTER_INDEXES) {
    try {
      await env.DB.prepare(sql).run();
    } catch (e) { /* نادیده — ایندکس از قبل موجود است */ }
  }
  const backfillStmts = [

    env.DB.prepare(
      "UPDATE proxies SET validity = 'structurally_valid' WHERE validity = 'untested'" +
      " AND (check_result IS NULL OR check_result NOT LIKE 'unsupported:%')"
    ),
    env.DB.prepare("UPDATE proxies SET quality_score = 40 WHERE quality_score = 0 AND validity = 'structurally_valid'"),
    env.DB.prepare("DELETE FROM settings WHERE key IN ('publish_lock', 'collect_lock')"),
  ];
  if (String(env.CHANNEL_ID || '').trim()) {
    backfillStmts.push(
      env.DB.prepare(
        `INSERT INTO channels (channel_id, title, is_active) VALUES (?, 'کانال اصلی', 1)
         ON CONFLICT(channel_id) DO NOTHING`
      ).bind(String(env.CHANNEL_ID).trim())
    );
  }
  await env.DB.batch(backfillStmts);
  await env.DB.batch(
    NOTIFY_EVENTS.map(([k]) =>
      env.DB.prepare('INSERT INTO notification_settings (key, enabled) VALUES (?, 1) ON CONFLICT(key) DO NOTHING').bind(k)
    )
  );
  await setSetting(env, 'schema_version', String(SCHEMA_VERSION));
  _schemaReady = true;
}

async function ensureSchema(env) {
  if (_schemaReady) return;
  let version = '0';
  try {
    version = await getSetting(env, 'schema_version', '0');
  } catch (e) {
    version = '0';
  }
  if (version !== String(SCHEMA_VERSION)) {
    await runMigrations(env);
  } else {
    _schemaReady = true;
  }
}

async function acquireLock(env, name, ttlMs) {
  const token = crypto.randomUUID();
  const now = Date.now();
  try {
    const r = await env.DB.prepare(
      `INSERT INTO locks (name, owner_token, expires_at, created_at)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(name) DO UPDATE SET
         owner_token = excluded.owner_token,
         expires_at  = excluded.expires_at,
         created_at  = excluded.created_at
       WHERE locks.expires_at <= ?`
    )
      .bind(name, token, now + ttlMs, now, now)
      .run();
    const changed = r && r.meta && r.meta.changes ? r.meta.changes : 0;
    if (changed !== 1) return null; 

    const row = await env.DB.prepare('SELECT owner_token FROM locks WHERE name = ?').bind(name).first();
    return row && row.owner_token === token ? token : null;
  } catch (e) {
    await logEvent(env, 'error', 'lock_error', { name: name, error: String((e && e.message) || e) });
    return null;
  }
}

async function extendLock(env, name, token, ttlMs) {
  try {
    const r = await env.DB.prepare('UPDATE locks SET expires_at = ? WHERE name = ? AND owner_token = ?')
      .bind(Date.now() + ttlMs, name, token)
      .run();
    return !!(r && r.meta && r.meta.changes);
  } catch (e) {
    return false;
  }
}

async function releaseLock(env, name, token) {
  try {
    await env.DB.prepare('DELETE FROM locks WHERE name = ? AND owner_token = ?').bind(name, token).run();
  } catch (e) {
    console.error('releaseLock failed:', e && e.message);
  }
}

class TgError extends Error {
  constructor(message, code) {
    super(message);
    this.name = 'TgError';
    this.code = code || 0;
  }
}

class UnknownOutcomeError extends Error {
  constructor(message) {
    super(message);
    this.name = 'UnknownOutcomeError';
  }
}

async function tgCallOnce(env, method, params) {
  if (!env.BOT_TOKEN) throw new TgError('BOT_TOKEN تنظیم نشده است', 500);
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), TG_TIMEOUT_MS);
  let res;
  try {
    res = await fetch(TG_API + '/bot' + env.BOT_TOKEN + '/' + method, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(params || {}),
      signal: ctrl.signal,
    });
  } catch (e) {
    throw new UnknownOutcomeError('network: ' + ((e && e.message) || 'unknown'));
  } finally {
    clearTimeout(timer);
  }

  let data = null;
  try {
    data = await res.json();
  } catch (e) {
    if (res.status >= 500) {

      if (method === 'sendMessage') {
        throw new UnknownOutcomeError('HTTP ' + res.status + ' (تحویل مبهم — بدون Retry)');
      }
      throw new TgError('HTTP ' + res.status, res.status);
    }
    throw new UnknownOutcomeError('bad response (HTTP ' + res.status + ')');
  }

  if (method === 'sendMessage' && res.status >= 500 && res.status < 600) {
    throw new UnknownOutcomeError('HTTP ' + res.status + ' (تحویل مبهم — بدون Retry)');
  }

  if (method === 'sendMessage' && res.status === 429 && data && data.ok) {
    throw new UnknownOutcomeError('HTTP 429 با بدنهٔ ok:true (تناقض — تحویل مبهم، بدون Retry)');
  }

  if (data && data.ok) return data.result;

  const desc = (data && data.description) || 'خطای ناشناخته Telegram Bot API';
  const code = (data && data.error_code) || res.status || 0;

  if (method === 'sendMessage' && code >= 500 && code < 600) {
    throw new UnknownOutcomeError('HTTP ' + code + ' (تحویل مبهم — بدون Retry): ' + desc);
  }
  const err = new TgError(desc, code);
  if (code === 429 && data.parameters && data.parameters.retry_after) {
    err.retryAfter = data.parameters.retry_after;
  }
  throw err;
}

async function tgCall(env, method, params, opts) {
  const retries = opts && opts.retries != null ? opts.retries : 1;
  let lastError = null;
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      return await tgCallOnce(env, method, params);
    } catch (e) {
      lastError = e;
      const isUnknown = e instanceof UnknownOutcomeError;
      const retriable = !isUnknown && (e instanceof TgError) &&
        (e.code === 429 || (e.code >= 500 && e.code < 600));
      if (!retriable || attempt === retries) throw e;
      let delay = attempt === 0 ? 700 : 2000;
      if (e.code === 429 && e.retryAfter) delay = Math.min(e.retryAfter * 1000, 6000);
      await sleep(delay);
    }
  }
  throw lastError;
}

function kb(keyboard) {
  return keyboard && keyboard.length ? { inline_keyboard: keyboard } : undefined;
}

async function sendMsg(env, chatId, text, keyboard, extra) {
  const payload = Object.assign(
    {
      chat_id: chatId,
      text: text,
      parse_mode: 'HTML',
      link_preview_options: { is_disabled: true },
      reply_markup: kb(keyboard),
    },
    extra || {}
  );
  return tgCall(env, 'sendMessage', payload);
}

async function safeEdit(env, chatId, messageId, text, keyboard) {
  const payload = {
    chat_id: chatId,
    message_id: messageId,
    text: text,
    parse_mode: 'HTML',
    link_preview_options: { is_disabled: true },
    reply_markup: kb(keyboard),
  };
  try {
    await tgCall(env, 'editMessageText', payload);
  } catch (e) {
    const desc = String((e && e.message) || e);
    if (desc.includes('message is not modified')) return;
    if (desc.includes("can't parse entities")) {
      try {
        await tgCall(env, 'editMessageText', Object.assign({}, payload, {
          parse_mode: undefined,
          text: String(text).replace(/<[^>]*>/g, ''),
        }));
        return;
      } catch (e2) { /* ادامه به ارسال پیام جدید */ }
    }
    try {
      await sendMsg(env, chatId, text, keyboard);
    } catch (e2) {
      console.error('safeEdit fallback failed:', e2 && e2.message);
    }
  }
}

async function answerCb(env, callbackQueryId, text, showAlert) {
  try {
    await tgCall(env, 'answerCallbackQuery', {
      callback_query_id: callbackQueryId,
      text: text || undefined,
      show_alert: !!showAlert,
    });
  } catch (e) { /* بی‌خطر — نادیده گرفته می‌شود */ }
}

async function sendScreen(env, chatId, screen) {
  await sendMsg(env, chatId, screen.text, screen.keyboard);
}

async function editScreen(env, chatId, messageId, screen) {
  await safeEdit(env, chatId, messageId, screen.text, screen.keyboard);
}

async function ntfIsEnabled(env, key) {
  try {
    const row = await env.DB.prepare('SELECT enabled FROM notification_settings WHERE key = ?')
      .bind(key)
      .first();
    return !row || row.enabled === 1; 
  } catch (e) {
    return true;
  }
}

async function ntfAllowSend(env, key) {
  const now = Date.now();
  try {
    const last = parseInt((await getSetting(env, 'ntf_last_' + key, '0')) || '0', 10) || 0;
    if (now - last < NTF_DEDUP_MS) return false;
    let cap = null;
    try {
      const raw = await getSetting(env, 'ntf_cap_' + key, null);
      cap = raw ? JSON.parse(raw) : null;
    } catch (e) {
      cap = null;
    }
    if (!cap || typeof cap.hourStart !== 'number' || now - cap.hourStart >= 3600 * 1000) {
      cap = { hourStart: now, count: 0 };
    }
    if (cap.count >= NTF_MAX_PER_HOUR) return false;
    cap.count += 1;
    await setSetting(env, 'ntf_cap_' + key, JSON.stringify(cap));
    await setSetting(env, 'ntf_last_' + key, String(now));
    return true;
  } catch (e) {
    return true; 
  }
}

async function notifyOwner(env, eventKey, text) {
  try {
    if (!env.OWNER_ID || !env.BOT_TOKEN) return;
    if (!(await ntfIsEnabled(env, eventKey))) return;
    if (!(await ntfAllowSend(env, eventKey))) return;
    await sendMsg(env, env.OWNER_ID, text);
  } catch (e) {
    console.error('notifyOwner failed:', e && e.message);
  }
}

async function sendDocumentFile(env, chatId, filename, content, caption) {
  if (!env.BOT_TOKEN) throw new TgError('BOT_TOKEN تنظیم نشده است', 500);
  let lastError = null;
  for (let attempt = 0; attempt < 2; attempt++) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), TG_TIMEOUT_MS);
    try {
      const form = new FormData();
      form.append('chat_id', String(chatId));
      if (caption) form.append('caption', String(caption).slice(0, 1000));
      form.append('document', new Blob([content], { type: 'application/json' }), filename);
      const res = await fetch(TG_API + '/bot' + env.BOT_TOKEN + '/sendDocument', {
        method: 'POST',
        body: form,
        signal: ctrl.signal,
      });
      let data = null;
      try {
        data = await res.json();
      } catch (e) {
        data = null;
      }
      if (data && data.ok) return data.result;
      throw new TgError((data && data.description) || 'HTTP ' + res.status, (data && data.error_code) || res.status);
    } catch (e) {
      lastError = e;
      const retriable = !(e instanceof TgError) || e.code === 429 || (e.code >= 500 && e.code < 600);
      if (!retriable || attempt === 1) throw e;
    } finally {
      clearTimeout(timer);
    }
  }
  throw lastError;
}

class HttpError extends Error {
  constructor(status) {
    super('HTTP ' + status);
    this.name = 'HttpError';
    this.status = status;
  }
}

class TooLargeError extends Error {
  constructor(message) {
    super(message || 'حجم پاسخ بیش از حد مجاز است');
    this.name = 'TooLargeError';
  }
}

class NetworkError extends Error {
  constructor(message) {
    super(message || 'خطای شبکه');
    this.name = 'NetworkError';
    this.network = true;
  }
}

function ipv4ToLong(ip) {
  const parts = String(ip).split('.').map(Number);
  if (parts.length !== 4 || parts.some((x) => isNaN(x) || x < 0 || x > 255)) return null;
  return (((parts[0] << 24) >>> 0) + (parts[1] << 16) + (parts[2] << 8) + parts[3]) >>> 0;
}

const BLOCKED_V4_RANGES = [
  ['0.0.0.0', '0.255.255.255'],       
  ['10.0.0.0', '10.255.255.255'],      
  ['100.64.0.0', '100.127.255.255'],   
  ['127.0.0.0', '127.255.255.255'],    
  ['169.254.0.0', '169.254.255.255'],  
  ['172.16.0.0', '172.31.255.255'],    
  ['192.0.0.0', '192.0.0.255'],        
  ['192.168.0.0', '192.168.255.255'],  
  ['198.18.0.0', '198.19.255.255'],    
  ['224.0.0.0', '255.255.255.255'],    
];

function isBlockedIPv4(ip) {
  const n = ipv4ToLong(ip);
  if (n == null) return true; 
  for (const range of BLOCKED_V4_RANGES) {
    const lo = ipv4ToLong(range[0]);
    const hi = ipv4ToLong(range[1]);
    if (n >= lo && n <= hi) return true;
  }
  return false;
}

function ipv6ToBytes(input) {
  let h = String(input).toLowerCase().replace(/^\[|\]$/g, '');
  if (!h.includes(':')) return null;

  const dotted = h.match(/^(.*):(\d+\.\d+\.\d+\.\d+)$/);
  if (dotted) {
    const n = ipv4ToLong(dotted[2]);
    if (n == null) return null;
    h = dotted[1] + ':' + (((n >>> 16) & 0xffff) >>> 0).toString(16) + ':' + ((n & 0xffff) >>> 0).toString(16);
  }
  const sections = h.split('::');
  if (sections.length > 2) return null;
  const groupsOf = (s) => (s === '' ? [] : s.split(':').map((g) => (/^[0-9a-f]{1,4}$/.test(g) ? parseInt(g, 16) : NaN)));
  const head = groupsOf(sections[0]);
  const tail = sections.length === 2 ? groupsOf(sections[1]) : [];
  if (head.some((g) => isNaN(g)) || tail.some((g) => isNaN(g))) return null;
  if (sections.length === 1 && head.length !== 8) return null;
  const missing = 8 - head.length - tail.length;
  if (missing < 0) return null;
  const groups = head.concat(new Array(missing).fill(0), tail);
  if (groups.length !== 8) return null;
  const bytes = new Uint8Array(16);
  for (let i = 0; i < 8; i++) {
    bytes[i * 2] = (groups[i] >>> 8) & 0xff;
    bytes[i * 2 + 1] = groups[i] & 0xff;
  }
  return bytes;
}

function isBlockedIPv6(host) {
  const h = String(host).toLowerCase().replace(/^\[|\]$/g, '');
  if (!h.includes(':')) return false;
  const b = ipv6ToBytes(h);
  if (!b) return true; 
  const isZero = (from, to) => { for (let i = from; i < to; i++) if (b[i] !== 0) return false; return true; };
  const embeddedV4 = [b[12], b[13], b[14], b[15]].join('.');
  if (isZero(0, 16)) return true;                                   
  if (isZero(0, 15) && b[15] === 1) return true;                    
  if (isZero(0, 10) && b[10] === 0xff && b[11] === 0xff) {          
    return isBlockedIPv4(embeddedV4);
  }
  if (isZero(0, 12)) return isBlockedIPv4(embeddedV4);              
  if (b[0] === 0x00 && b[1] === 0x64 && b[2] === 0xff && b[3] === 0x9b && isZero(4, 12)) {
    return isBlockedIPv4(embeddedV4);                               
  }
  if (b[0] === 0x20 && b[1] === 0x02) {                             
    if (isBlockedIPv4([b[2], b[3], b[4], b[5]].join('.'))) return true;
  }
  if ((b[0] & 0xfe) === 0xfc) return true;                          
  if (b[0] === 0xfe && (b[1] & 0xc0) === 0x80) return true;         
  if (b[0] === 0xfe && (b[1] & 0xc0) === 0xc0) return true;         
  if (b[0] === 0xff) return true;                                   
  if (b[0] === 0x20 && b[1] === 0x01 && b[2] === 0x0d && b[3] === 0xb8) return true; 
  return false;
}

const PRIVATE_HOST_SUFFIXES = [
  '.localhost', '.local', '.internal', '.lan', '.intranet', '.home', '.corp', '.test',
];

function checkHostBlocked(hostname) {
  let h = String(hostname || '').toLowerCase();
  h = h.replace(/^\[|\]$/g, '');
  if (!h || h.length > 253) return true;
  if (h === 'localhost' || h.endsWith('.localhost')) return true;
  for (const suffix of PRIVATE_HOST_SUFFIXES) {
    if (h.endsWith(suffix)) return true;
  }
  if (h.includes(':')) return isBlockedIPv6(h);
  if (/^\d+\.\d+\.\d+\.\d+$/.test(h)) return isBlockedIPv4(h);
  if (/^\d{1,10}$/.test(h)) {
    const n = Number(h);
    if (!isNaN(n) && n > 0 && n <= 4294967295) {
      const ip = [((n >>> 24) & 255), ((n >>> 16) & 255), ((n >>> 8) & 255), (n & 255)].join('.');
      return isBlockedIPv4(ip);
    }
    return true;
  }
  if (/^0x[0-9a-f]+$/.test(h)) return true; 
  return false;
}

const _dnsCache = new Map(); 
const DNS_CACHE_TTL_MS = 5 * 60 * 1000;

const DOH_ENDPOINTS = [
  'https://cloudflare-dns.com/dns-query',
  'https://dns.google/resolve',
];

async function dohQuery(endpoint, hostname, type) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), DOH_TIMEOUT_MS);
  try {
    const r = await fetch(endpoint + '?name=' + encodeURIComponent(hostname) + '&type=' + type, {
      headers: { accept: 'application/dns-json' },
      signal: ctrl.signal,
      cf: { cacheTtl: 300 },
    });
    if (!r.ok) return null;
    const j = await r.json();

    const answers = (j && (j.Answer || j.Answers)) || null;
    return Array.isArray(answers) ? answers : null;
  } catch (e) {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

async function resolvesToPublic(hostname) {
  const h = String(hostname || '').toLowerCase().replace(/^\[|\]$/g, '');
  if (!h) return { ok: false, reason: 'نام میزبان خالی است.' };
  if (/^\d+\.\d+\.\d+\.\d+$/.test(h) || h.includes(':')) return { ok: true }; 

  const cached = _dnsCache.get(h);
  if (cached && cached.expires > Date.now()) return cached;

  const ips = [];
  let serviceOk = false; 
  let current = h;
  for (let hop = 0; hop < 3 && current; hop++) {
    let hopAnswered = false;
    const hopIps = [];
    const hopCnames = [];
    for (const type of ['A', 'AAAA']) {
      let answers = null;
      for (const endpoint of DOH_ENDPOINTS) {
        answers = await dohQuery(endpoint, current, type);
        if (answers) break; 
      }
      if (answers) {
        hopAnswered = true;
        for (const a of answers) {
          const data = String(a.data || '');
          const t = Number(a.type || 0);
          if (t === 5 && data) {
            hopCnames.push(data.replace(/\.$/, '').toLowerCase()); 
          } else if ((t === 1 || t === 28) && data) {
            hopIps.push(data.replace(/^\[|\]$/g, '')); 
          }
        }
      }
    }
    if (hopAnswered) serviceOk = true;
    for (const ip of hopIps) ips.push(ip);
    if (hopIps.length) break;        
    if (!hopCnames.length) break;    
    current = hopCnames[0];          
  }

  let result;
  if (!serviceOk) {

    result = { ok: false, reason: 'بررسی DNS ممکن نشد (سرویس DNS در دسترس نیست) — درخواست رد شد.' };
  } else if (!ips.length) {
    result = { ok: false, reason: 'دامنه فاقد رکورد DNS عمومی (A/AAAA) است.' };
  } else {
    let blocked = false;
    for (const ip of ips) {
      if (/^\d+\.\d+\.\d+\.\d+$/.test(ip)) {
        if (isBlockedIPv4(ip)) { blocked = true; break; }
      } else if (ip.includes(':') && isBlockedIPv6(ip)) {
        blocked = true; break;
      }
    }
    result = blocked
      ? { ok: false, reason: 'دامنه به آدرس شبکه خصوصی یا داخلی اشاره می‌کند.' }
      : { ok: true };
  }
  const cachedResult = Object.assign({}, result, { expires: Date.now() + DNS_CACHE_TTL_MS });
  _dnsCache.set(h, cachedResult);
  if (_dnsCache.size > 300) _dnsCache.delete(_dnsCache.keys().next().value); 
  return result;
}

const INVISIBLE_CHARS_RE = /[\u200B-\u200F\u202A-\u202E\u2066-\u2069\uFEFF\u00AD]/g;

function cleanInvisible(text) {
  return String(text || '').replace(INVISIBLE_CHARS_RE, '');
}

const ANY_SCHEME_TOKEN_RE = /[a-z][a-z0-9+.-]*:\/\/[^\s"'<>`]+/i;
const BARE_DOMAIN_TOKEN_RE = /(?:www\.)?[a-z0-9][a-z0-9.-]*\.[a-z]{2,24}(?::\d{2,5})?(?:\/[^\s"'<>`]*)?/i;
const URL_TRAILING_JUNK_RE = /[.,;:!?)\]}>'"`\u060C\u061B\u06D4]+$/;

function extractUrlFromText(rawText) {
  const t = cleanInvisible(rawText)
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u2028\u2029]/g, ' ') 
    .trim();
  if (!t) return null;

  const sm = t.match(ANY_SCHEME_TOKEN_RE);
  if (sm) {
    const token = sm[0].replace(URL_TRAILING_JUNK_RE, '');
    return token || null;
  }

  const dm = t.match(BARE_DOMAIN_TOKEN_RE);
  if (!dm) return null;
  const token = dm[0].replace(URL_TRAILING_JUNK_RE, '');
  if (!token) return null;
  return 'https://' + token;
}

async function validateSourceUrl(env, rawUrl) {
  const token = extractUrlFromText(rawUrl);
  if (!token) {
    return {
      ok: false,
      reason:
        'در پیام شما آدرسی پیدا نشد.\nفقط آدرس منبع را بفرستید — نمونه:\n' +
        '<code>https://raw.githubusercontent.com/SoliSpirit/mtproto/refs/heads/master/all_proxies.txt</code>',
    };
  }
  let u;
  try {
    u = new URL(token);
  } catch (e) {
    return { ok: false, reason: 'ساختار آدرس نامعتبر است.' };
  }
  if (u.protocol === 'tg:') {
    return {
      ok: false,
      reason:
        'این یک «لینک پروکسی» است، نه آدرس منبع.\nآدرس منبع باید یک فایل/صفحه متنی باشد که لینک‌های پروکسی داخلش قرار دارد.',
    };
  }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') {
    return { ok: false, reason: 'فقط آدرس‌های http و https پذیرفته می‌شوند.' };
  }
  if (u.protocol === 'http:') u.protocol = 'https:'; 
  if (u.username || u.password) {
    return { ok: false, reason: 'آدرس حاوی اطلاعات ورود (user:pass) است و مجاز نیست.' };
  }
  if (checkHostBlocked(u.hostname)) {
    return { ok: false, reason: 'آدرس‌های داخلی، localhost و شبکه‌های خصوصی مجاز نیستند.' };
  }
  const dns = await resolvesToPublic(u.hostname);
  if (!dns.ok) return { ok: false, reason: dns.reason };
  return { ok: true, url: u.toString() };
}

function assertFetchableUrl(rawUrl) {
  let u;
  try {
    u = new URL(String(rawUrl));
  } catch (e) {
    throw new Error('آدرس نامعتبر است.');
  }
  if (u.protocol !== 'https:') throw new Error('فقط مقاصد HTTPS مجاز هستند.');
  if (u.username || u.password) throw new Error('مقصد دارای اطلاعات ورود است.');
  if (checkHostBlocked(u.hostname)) throw new Error('مقصد داخلی یا خصوصی مسدود شده است.');
  return u;
}

async function safeFetchText(rawUrl, opts) {
  const options = opts || {};
  const timeoutMs = options.timeoutMs || FETCH_TIMEOUT_MS;
  const maxBytes = options.maxBytes || MAX_BODY_BYTES;

  let currentUrl = String(rawUrl);
  for (let hop = 0; hop <= MAX_REDIRECTS; hop++) {
    const u = assertFetchableUrl(currentUrl);

    const dns = await resolvesToPublic(u.hostname);
    if (!dns.ok) throw new Error('مقصد رد شد: ' + dns.reason);
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    let res;
    try {
      res = await fetch(u.toString(), {
        method: 'GET',
        redirect: 'manual',
        signal: ctrl.signal,
        headers: {
          'user-agent': 'MTProtoProxyManager/' + APP_VERSION + ' (Cloudflare Workers)',
          'accept': 'text/plain, text/*, application/json, */*;q=0.8',
        },
        cf: { cacheTtl: 120, cacheEverything: true },
      });
    } catch (e) {
      throw new NetworkError('خطای شبکه در دریافت منبع (Timeout یا قطعی)');
    } finally {
      clearTimeout(timer);
    }

    if (res.status >= 300 && res.status < 400) {
      const location = res.headers.get('location');
      if (!location) throw new HttpError(res.status);
      let next;
      try {
        next = new URL(location, u);
      } catch (e) {
        throw new Error('آدرس Redirect نامعتبر است.');
      }
      currentUrl = next.toString();
      continue; 
    }
    if (!res.ok) throw new HttpError(res.status);

    const contentLength = parseInt(res.headers.get('content-length') || '0', 10);
    if (contentLength && contentLength > maxBytes) {
      throw new TooLargeError();
    }
    if (!res.body) return '';

    const reader = res.body.getReader();
    const decoder = new TextDecoder('utf-8');
    let received = 0;
    let text = '';
    try {
      for (;;) {
        const chunk = await reader.read();
        if (chunk.done) break;
        received += chunk.value.byteLength;
        if (received > maxBytes) {
          try { ctrl.abort(); } catch (e) { /* noop */ }
          throw new TooLargeError();
        }
        text += decoder.decode(chunk.value, { stream: true });
      }
      text += decoder.decode();
    } catch (e) {
      if (e instanceof TooLargeError) throw e;
      throw new NetworkError('خطا در خواندن پاسخ منبع');
    }
    return text;
  }
  throw new Error('تعداد Redirect بیش از حد مجاز است.');
}

async function fetchSourceText(url) {
  let lastError = null;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      return await safeFetchText(url);
    } catch (e) {
      lastError = e;
      const retriable =
        e instanceof NetworkError ||
        (e instanceof HttpError && (e.status === 429 || e.status >= 500));
      if (!retriable || attempt === 2) throw e;
      await sleep(attempt === 0 ? 800 : 2000);
    }
  }
  throw lastError;
}

const PROXY_LINK_RE = /(?:\btg:(?:\/\/)?proxy\?|\b(?:https?:\/\/)?(?:t\.me|telegram\.me)\/proxy\?)[^\s"'<>\\`]+/gi;

const PROXY_URL_START_RE = /(?:tg:(?:\/\/)?proxy\?|(?:https?:\/\/)?(?:t\.me|telegram\.me)\/proxy\?)/i;

const PLAIN_TRIPLE_RE =
  /(?<![A-Za-z0-9.:@\/-])(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}|[a-z][a-z0-9-]*(?:\.[a-z][a-z0-9-]*)+):(\d{1,5}):([A-Za-z0-9+\/_=-]{16,512})(?![A-Za-z0-9+\/_=-])/gim;

function isValidServerHost(server) {
  if (!server || typeof server !== 'string' || server.length > 253) return false;
  const s = server.toLowerCase();
  if (/^\[?[0-9a-f:]+\]?$/.test(s) && s.includes(':')) {
    return /^[0-9a-f:]+$/.test(s.replace(/^\[|\]$/g, '')); 
  }
  if (/^\d+\.\d+\.\d+\.\d+$/.test(s)) {
    return ipv4ToLong(s) != null; 
  }
  if (/^\d+$/.test(s) || /^0x[0-9a-f]+$/.test(s)) return false; 
  if (!/^[a-z0-9.-]+$/.test(s)) return false;
  const labels = s.split('.');
  for (const label of labels) {
    if (label.length === 0 || label.length > 63) return false;
    if (label.startsWith('-') || label.endsWith('-')) return false;
  }
  return true;
}

function isValidSecret(secret) {
  return (
    typeof secret === 'string' &&
    /^[A-Za-z0-9+/=_-]+$/.test(secret) &&
    secret.length >= 16 &&
    secret.length <= 512
  );
}

async function sha256Hex(text) {
  const data = new TextEncoder().encode(text);
  const digest = await crypto.subtle.digest('SHA-256', data);
  const bytes = new Uint8Array(digest);
  let hex = '';
  for (const b of bytes) hex += b.toString(16).padStart(2, '0');
  return hex;
}

function normalizeProxyToken(token) {
  let t = cleanInvisible(String(token || ''));
  for (let i = 0; i < 3 && /&(amp|quot|lt|gt|apos|#0?39);/i.test(t); i++) {
    t = t
      .replace(/&amp;/gi, '&')
      .replace(/&quot;/gi, '"')
      .replace(/&lt;/gi, '<')
      .replace(/&gt;/gi, '>')
      .replace(/&apos;|&#0?39;/gi, "'");
  }
  t = t.replace(/^["'(\[{<{*\s]+/, '').replace(/[\s.,;:!?)\]}'"`*]+$/, '');
  if (/^tg:(?!\/\/)/i.test(t)) t = 'tg://' + t.slice(3);
  else if (/^(?:www\.)?(?:t\.me|telegram\.me)\//i.test(t)) t = 'https://' + t;
  return t;
}

function parseProxyLink(link) {
  const cleaned = normalizeProxyToken(link);
  let u;
  try {
    u = new URL(cleaned);
  } catch (e) {
    return null;
  }
  const proto = u.protocol.toLowerCase();
  if (proto === 'tg:') {
    if (u.hostname.toLowerCase() !== 'proxy') return null;
  } else if (proto === 'https:' || proto === 'http:') {
    const host = u.hostname.toLowerCase().replace(/^www\./, '');
    if (host !== 't.me' && host !== 'telegram.me') return null;
    if (!/^\/proxy\/?$/i.test(u.pathname)) return null;
  } else {
    return null;
  }

  const q = {};
  for (const pair of u.searchParams.entries()) q[pair[0].toLowerCase()] = pair[1];
  const server = q['server'];
  const portRaw = q['port'];
  const secret = q['secret'];
  if (!server || !portRaw || !secret) return null;

  const port = parseInt(portRaw, 10);
  if (!Number.isInteger(port) || port < 1 || port > 65535) return null;
  if (!isValidServerHost(server)) return null;
  if (!isValidSecret(secret)) return null;

  return { server: server.toLowerCase(), port: port, secret: secret };
}

function healedProxyCandidates(text) {
  const out = [];
  const lines = String(text || '').split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const sm = lines[i].match(PROXY_URL_START_RE);
    if (!sm || sm.index < 0) continue;
    const token = lines[i].slice(sm.index);
    if (parseProxyLink(token)) {
      out.push(token); 
      continue;
    }

    let joined = token;
    for (let j = i + 1; j < lines.length && j <= i + 5; j++) {
      const nxt = lines[j].trim();
      if (!nxt || /\s/.test(nxt)) break; 
      joined += nxt;
      if (parseProxyLink(joined)) break; 
    }
    out.push(joined);
  }
  return out;
}

function extractProxyCandidates(text) {
  const found = new Map();
  const add = (parsed) => {
    if (!parsed || found.size >= MAX_SOURCE_PROXIES) return;
    const key = parsed.server + '|' + parsed.port + '|' + parsed.secret;
    if (!found.has(key)) found.set(key, parsed);
  };
  const raw = cleanInvisible(String(text || ''));

  const strict = raw.match(PROXY_LINK_RE) || [];
  for (const token of strict) add(parseProxyLink(token));

  PLAIN_TRIPLE_RE.lastIndex = 0;
  let m;
  while ((m = PLAIN_TRIPLE_RE.exec(raw)) !== null) {
    const server = m[1];
    const port = parseInt(m[2], 10);
    const secret = m[3];
    if (Number.isInteger(port) && port >= 1 && port <= 65535 && isValidServerHost(server) && isValidSecret(secret)) {
      add({ server: server.toLowerCase(), port: port, secret: secret });
    }
    if (found.size >= MAX_SOURCE_PROXIES) break;
  }

  if (found.size < MAX_SOURCE_PROXIES) {
    for (const token of healedProxyCandidates(raw)) add(parseProxyLink(token));
  }

  const list = [];
  for (const value of found.values()) list.push(value);
  return list;
}

let _tcpConnect; 
async function getTcpConnect() {
  if (_tcpConnect === undefined) {
    _tcpConnect = typeof _cfSocketConnect === 'function' ? _cfSocketConnect : null;
  }
  return _tcpConnect;
}

async function tcpProbe(server, port) {
  if (port === TCP_PROHIBITED_PORT) return { result: 'unsupported', error: 'port_25_prohibited' };
  if (checkHostBlocked(server)) return { result: 'unsupported', error: 'host_policy_blocked' };
  const connect = await getTcpConnect();
  if (!connect) return { result: 'unsupported', error: 'runtime_tcp_unavailable' };
  const startedAt = Date.now();
  let socket = null;
  let timeoutTimer = null; 
  try {
    socket = connect({ hostname: server, port: port }, { secureTransport: 'off' });
    await Promise.race([
      socket.opened,
      new Promise((resolve, reject) => {
        timeoutTimer = setTimeout(() => reject(new Error('timeout')), TCP_CONNECT_TIMEOUT_MS);
      }),
    ]);
    return { result: 'tcp_ok', durationMs: Date.now() - startedAt, error: null };
  } catch (e) {
    return {
      result: 'tcp_fail',
      error: truncate(String((e && e.message) || e), 140),
      durationMs: Date.now() - startedAt,
    };
  } finally {
    if (timeoutTimer != null) clearTimeout(timeoutTimer); 
    try { if (socket && typeof socket.close === 'function') socket.close(); } catch (e) { /* بی‌خطر */ }
  }
}

function dbTimeToMs(value) {
  if (value == null) return 0;
  if (typeof value === 'number') return value;
  const s = String(value);
  if (/^\d{10,}$/.test(s)) return Number(s);
  const iso = s.includes('T') ? s : s.replace(' ', 'T') + 'Z';
  const t = Date.parse(iso);
  return isNaN(t) ? 0 : t;
}

function validityLabel(validity) {
  switch (validity) {
    case 'reachable': return '✅ تست اتصال موفق (سطح TCP)';
    case 'unreachable': return '❌ تست اتصال ناموفق';
    case 'structurally_valid': return '🧩 معتبر ساختاری (تست نشده)';
    default: return '❔ بررسی نشده';
  }
}

function computeQualityScore(validity, lastCheckAt, lastSeenAtMs) {
  let score = 40; 
  const now = Date.now();
  const recentCheck = lastCheckAt && now - lastCheckAt <= QUALITY_RECENT_MS;
  if (validity === 'reachable') score += recentCheck ? 40 : 25;
  else if (validity === 'unreachable') score += recentCheck ? -25 : -10;
  if (lastSeenAtMs) {
    const age = now - lastSeenAtMs;
    if (age <= 7 * 24 * 3600 * 1000) score += 20;
    else if (age <= 30 * 24 * 3600 * 1000) score += 10;
  }
  return Math.max(0, Math.min(100, score));
}

async function recordProxyCheck(env, proxy, probe) {
  const now = Date.now();
  const lastSeenMs = dbTimeToMs(proxy.last_seen_at);
  const validityValue =
    probe.result === 'tcp_ok' ? 'reachable' : probe.result === 'tcp_fail' ? 'unreachable' : 'untested';
  const checkResultValue =
    probe.result === 'unsupported'
      ? 'unsupported:' + (probe.error || '')
      : probe.error || null;
  const score = computeQualityScore(validityValue, now, lastSeenMs);
  try {
    await env.DB.batch([
      env.DB.prepare(
        `INSERT INTO proxy_checks (proxy_id, result, method, error, duration_ms)
         VALUES (?, ?, 'tcp_connect', ?, ?)`
      ).bind(proxy.id, probe.result, probe.error || null, probe.durationMs != null ? probe.durationMs : null),
      env.DB.prepare(
        `UPDATE proxies SET validity = ?, last_check_at = ?, check_result = ?,
           ok_checks = ok_checks + ?, fail_checks = fail_checks + ?, quality_score = ?
         WHERE id = ?`
      ).bind(
        validityValue, now, checkResultValue,
        probe.result === 'tcp_ok' ? 1 : 0,
        probe.result === 'tcp_fail' ? 1 : 0,
        score, proxy.id
      ),

      env.DB.prepare(
        `DELETE FROM proxy_checks WHERE proxy_id = ? AND id NOT IN
           (SELECT id FROM proxy_checks WHERE proxy_id = ? ORDER BY id DESC LIMIT ?)`
      ).bind(proxy.id, proxy.id, MAX_PROXY_CHECK_ROWS),
    ]);
    return score;
  } catch (e) {
    console.error('recordProxyCheck failed:', e && e.message);
    return null;
  }
}

async function checkSingleProxy(env, proxyId) {
  const proxy = await env.DB.prepare(
    'SELECT id, server, port, secret, validity, last_check_at, last_seen_at FROM proxies WHERE id = ?'
  ).bind(proxyId).first();
  if (!proxy) return { ok: false, error: 'پروکسی یافت نشد.' };
  const probe = await tcpProbe(proxy.server, proxy.port);
  const score = await recordProxyCheck(env, proxy, probe);
  await logEvent(env, 'info', 'proxy_checked', { proxy_id: proxy.id, result: probe.result });
  return { ok: true, probe: probe, score: score };
}

async function runQualityChecks(env, limit) {
  const max = clampInt(limit, 1, MANUAL_CHECK_BATCH, AUTO_CHECK_PER_RUN);
  const cutoff = Date.now() - RECHECK_INTERVAL_MS;
  const res = await env.DB.prepare(
    `SELECT id, server, port, secret, validity, last_check_at, last_seen_at FROM proxies
     WHERE status != 'sent' AND port != ?
       AND (last_check_at IS NULL OR last_check_at < ?)
       AND (check_result IS NULL OR check_result NOT LIKE 'unsupported:%')
     ORDER BY (last_check_at IS NULL) DESC, COALESCE(last_check_at, 0) ASC, id ASC
     LIMIT ?`
  ).bind(TCP_PROHIBITED_PORT, cutoff, max).all();
  const list = res.results || [];
  const summary = { checked: 0, ok: 0, fail: 0, unsupported: 0 };
  for (const proxy of list) {
    const probe = await tcpProbe(proxy.server, proxy.port);
    await recordProxyCheck(env, proxy, probe);
    summary.checked++;
    if (probe.result === 'tcp_ok') summary.ok++;
    else if (probe.result === 'tcp_fail') summary.fail++;
    else summary.unsupported++;
  }
  if (summary.checked > 0) {
    await logEvent(env, 'info', 'quality_checks_run', summary);
  }
  return summary;
}

async function collectFromSource(env, source, settingsParam) {
  const settings = settingsParam || (await loadSettings(env));
  const result = {
    parsed: 0, added: 0, dup: 0, skippedByCapacity: 0,
    unchanged: false, error: null, autoDisabled: false,
  };
  try {
    const text = await fetchSourceText(source.url);
    const hash = await sha256Hex(text);

    if (source.content_hash && source.content_hash === hash) {
      result.unchanged = true;
      await env.DB.prepare(
        `UPDATE sources SET last_checked_at = datetime('now'), last_error = NULL,
           success_count = success_count + 1, consecutive_errors = 0,
           last_success_at = datetime('now')
         WHERE id = ?`
      ).bind(source.id).run();
      return result;
    }

    const proxies = extractProxyCandidates(text);
    result.parsed = proxies.length;

    if (proxies.length > 0) {
      for (const p of proxies) {
        p.fingerprint = await sha256Hex(p.server + ':' + p.port + ':' + p.secret);
      }

      const existing = new Set();
      for (let i = 0; i < proxies.length; i += 90) {
        const chunk = proxies.slice(i, i + 90);
        const placeholders = chunk.map(() => '?').join(',');
        const rows = await env.DB.prepare(
          'SELECT fingerprint FROM proxies WHERE fingerprint IN (' + placeholders + ')'
        )
          .bind(...chunk.map((p) => p.fingerprint))
          .all();
        for (const row of rows.results || []) existing.add(row.fingerprint);
      }
      const fresh = proxies.filter((p) => !existing.has(p.fingerprint));
      result.dup = proxies.length - fresh.length;

      const cap = clampInt(settings.queue_max_capacity, 0, 1000000, 0);
      let insertList = fresh;
      if (cap > 0) {
        const pendingRow = await env.DB.prepare(
          "SELECT COUNT(*) AS c FROM proxies WHERE status = 'pending'"
        ).first();
        const allow = cap - ((pendingRow && pendingRow.c) || 0);
        if (allow < insertList.length) {
          result.skippedByCapacity = insertList.length - Math.max(0, allow);
          insertList = insertList.slice(0, Math.max(0, allow));
        }
      }
      result.added = insertList.length;

      const toWrite = new Map();
      for (const p of proxies) {
        if (existing.has(p.fingerprint)) toWrite.set(p.fingerprint, p);
      }
      for (const p of insertList) toWrite.set(p.fingerprint, p);
      const writeList = [];
      for (const p of toWrite.values()) writeList.push(p);

      for (let i = 0; i < writeList.length || i === 0; i += 50) {
        const chunk = writeList.slice(i, i + 50);
        const stmts = chunk.map((p) =>
          env.DB.prepare(
            `INSERT INTO proxies (server, port, secret, fingerprint, status, validity, quality_score, source_id)
             VALUES (?, ?, ?, ?, 'pending', 'structurally_valid', 40, ?)
             ON CONFLICT(server, port, secret) DO UPDATE SET last_seen_at = datetime('now')`
          ).bind(p.server, p.port, p.secret, p.fingerprint, source.id)
        );
        if (i + 50 >= writeList.length) {
          stmts.push(
            env.DB.prepare(
              `UPDATE sources SET last_checked_at = datetime('now'), last_error = NULL,
                 last_proxy_count = ?, last_new_count = ?, last_dup_count = ?,
                 success_count = success_count + 1, consecutive_errors = 0,
                 last_success_at = datetime('now'),
                 total_parsed = total_parsed + ?, total_new = total_new + ?,
                 content_hash = ?
               WHERE id = ?`
            ).bind(result.parsed, result.added, result.dup, result.parsed, result.added, hash, source.id)
          );
        }
        if (stmts.length) await env.DB.batch(stmts);
        if (i + 50 >= writeList.length) break;
      }
    } else {
      await env.DB.prepare(
        `UPDATE sources SET last_checked_at = datetime('now'), last_error = NULL,
           last_proxy_count = 0, last_new_count = 0, last_dup_count = 0,
           success_count = success_count + 1, consecutive_errors = 0,
           last_success_at = datetime('now'), content_hash = ?
         WHERE id = ?`
      ).bind(hash, source.id).run();
    }
  } catch (e) {
    result.error = String((e && e.message) || e).slice(0, 300);
    const consec = (source.consecutive_errors || 0) + 1;
    const threshold = clampInt(settings.source_max_consecutive_errors, 3, 100, 10);
    const willDisable = consec >= threshold && source.is_active === 1;
    try {
      await env.DB.prepare(
        `UPDATE sources SET last_checked_at = datetime('now'), last_error = ?,
           error_count = error_count + 1, consecutive_errors = ?` +
          (willDisable ? ', is_active = 0, auto_disabled = 1' : '') +
        ` WHERE id = ?`
      )
        .bind(result.error, consec, source.id)
        .run();
    } catch (e2) { /* نادیده */ }
    await logEvent(env, 'error', 'source_fetch_failed', {
      source_id: source.id,
      url: source.url,
      error: result.error,
      consecutive_errors: consec,
      auto_disabled: willDisable,
    });
    if (willDisable) {
      result.autoDisabled = true;
      await notifyOwner(
        env,
        'source_error',
        '⛔️ <b>منبع به‌صورت خودکار غیرفعال شد</b>\n\n' +
          '📡 منبع: ' + escapeHtml(truncate(source.name, 60)) + '\n' +
          '🔢 خطاهای متوالی: ' + toFa(consec) + '\n' +
          '❌ آخرین خطا: <code>' + escapeHtml(truncate(result.error, 180)) + '</code>\n\n' +
          'برای فعال‌سازی مجدد، از بخش «📡 منابع» استفاده کنید.'
      );
    } else {
      await notifyOwner(
        env,
        'source_error',
        '⚠️ <b>خطای دریافت منبع</b>\n\n' +
          '📡 منبع: ' + escapeHtml(truncate(source.name, 60)) + '\n' +
          '❌ خطا: <code>' + escapeHtml(truncate(result.error, 200)) + '</code>'
      );
    }
  }
  return result;
}

async function collectAllSources(env, budgetMs, heartbeat) {
  const lock = await acquireLock(env, 'collect_lock', COLLECT_LOCK_TTL_MS);
  if (!lock) return { skipped: true };

  const startedAt = Date.now();
  try {
    const settings = await loadSettings(env);

    let state = null;
    try {
      state = JSON.parse((await getSetting(env, 'collect_state', '')) || '') || null;
    } catch (e) {
      state = null;
    }
    if (
      !state || typeof state !== 'object' ||
      typeof state.lastPriority !== 'number' || typeof state.lastId !== 'number' ||
      Date.now() - (state.startedAt || 0) > COLLECT_ROUND_TTL_MS
    ) {
      state = { startedAt: Date.now(), lastPriority: null, lastId: 0 };
    }

    const summary = {
      sources: 0, parsed: 0, added: 0, dup: 0, errors: 0,
      processed: 0, remaining: 0, done: false,
      skippedByCapacity: 0, unchanged: 0, autoDisabled: 0,
    };

    const cursorWhere = () =>
      state.lastPriority === null
        ? { sql: '', params: [] }
        : {
            sql: ' AND (priority < ? OR (priority = ? AND id > ?))',
            params: [state.lastPriority, state.lastPriority, state.lastId],
          };

    for (;;) {
      if (budgetMs && Date.now() - startedAt > budgetMs) break; 

      if (!(await extendLock(env, 'collect_lock', lock, COLLECT_LOCK_TTL_MS))) {
        await logEvent(env, 'warn', 'collect_lock_lost', { processed: summary.processed });
        break;
      }

      if (heartbeat && !(await heartbeat())) {
        break;
      }

      const cw = cursorWhere();
      const res = await env.DB.prepare(
        'SELECT * FROM sources WHERE is_active = 1' + cw.sql +
        ' ORDER BY priority DESC, id ASC LIMIT ?'
      )
        .bind(...cw.params, COLLECT_CHUNK)
        .all();
      const chunk = res.results || [];
      if (!chunk.length) break; 

      const results = await Promise.all(chunk.map((s) => collectFromSource(env, s, settings)));
      const last = chunk[chunk.length - 1];
      state.lastPriority = last.priority || 0;
      state.lastId = last.id;
      await setSetting(env, 'collect_state', JSON.stringify(state));

      summary.processed += chunk.length;
      summary.sources += chunk.length;
      for (const r of results) {
        summary.parsed += r.parsed;
        summary.added += r.added;
        summary.dup += r.dup || 0;
        if (r.error) summary.errors++;
        if (r.unchanged) summary.unchanged++;
        if (r.autoDisabled) summary.autoDisabled++;
        summary.skippedByCapacity += r.skippedByCapacity || 0;
      }
    }

    const cw = cursorWhere();
    const remRow = await env.DB.prepare(
      'SELECT COUNT(*) AS c FROM sources WHERE is_active = 1' + cw.sql
    )
      .bind(...cw.params)
      .first();
    summary.remaining = (remRow && remRow.c) || 0;

    if (summary.remaining === 0) {

      if (await extendLock(env, 'collect_lock', lock, COLLECT_LOCK_TTL_MS)) {
        summary.done = true;
        await env.DB.batch([
          env.DB.prepare(
            `INSERT INTO settings (key, value, updated_at) VALUES ('collect_state', '', datetime('now'))
             ON CONFLICT(key) DO UPDATE SET value = '', updated_at = datetime('now')`
          ),
          env.DB.prepare(
            `INSERT INTO settings (key, value, updated_at) VALUES ('last_collect_at', ?, datetime('now'))
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = datetime('now')`
          ).bind(String(Date.now())),
        ]);
      } else {
        await logEvent(env, 'warn', 'collect_lock_lost', { processed: summary.processed, at: 'round_end' });
      }
    }
    await logEvent(env, 'info', 'collect_finished', summary);
    return summary;
  } finally {
    await releaseLock(env, 'collect_lock', lock);
  }
}

const DISABLED_MARK = String.fromCharCode(1); 
const PLACEHOLDER_FIELDS = ['title', 'server', 'port', 'secret'];

function buildProxyMessage(settings, template, proxy, adText) {
  const enabled = {
    title: settings.show_title === 'true',
    server: settings.show_server === 'true' && proxy != null,
    port: settings.show_port === 'true' && proxy != null,
    secret: settings.show_secret === 'true' && proxy != null,
  };
  const values = {
    title: settings.title_text || '',
    server: proxy ? String(proxy.server) : '',
    port: proxy ? String(proxy.port) : '',
    secret: proxy ? String(proxy.secret) : '',
  };

  let text = String(template || '');
  for (const field of PLACEHOLDER_FIELDS) {
    const token = '{' + field + '}';
    if (enabled[field] && values[field] !== '') {
      text = text.split(token).join(escapeHtml(values[field]));
    } else {
      text = text.split(token).join(DISABLED_MARK);
    }
  }

  text = text
    .split('\n')
    .filter((line) => line.indexOf(DISABLED_MARK) === -1)
    .join('\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();

  if (adText) {
    text = (text ? text + '\n\n' : '') + String(adText);
  }
  return text;
}

function buildConnectUrl(proxy) {
  const params = new URLSearchParams();
  params.set('server', String(proxy.server));
  params.set('port', String(proxy.port));
  params.set('secret', String(proxy.secret));
  return 'tg://proxy?' + params.toString();
}

function publishKeyboard(settings, proxy) {
  const rows = [];
  if (proxy != null && settings.connect_button_enabled === 'true') {
    rows.push([{ text: settings.connect_button_text || '⚡️ اتصال', url: buildConnectUrl(proxy) }]);
  }
  if (
    settings.ad_enabled === 'true' &&
    settings.ad_mode === 'inline' &&
    settings.ad_button_enabled === 'true' &&
    settings.ad_link
  ) {
    rows.push([{ text: settings.ad_button_text || '🔗 لینک', url: settings.ad_link }]);
  }
  return rows;
}

function adKeyboard(settings) {
  if (settings.ad_button_enabled === 'true' && settings.ad_link) {
    return [[{ text: settings.ad_button_text || '🔗 لینک', url: settings.ad_link }]];
  }
  return [];
}

async function getActiveTemplateRow(env) {
  return env.DB.prepare(
    'SELECT id, name, template FROM message_templates WHERE is_active = 1 ORDER BY id LIMIT 1'
  ).first();
}

async function saveActiveTemplate(env, templateText) {
  const row = await getActiveTemplateRow(env);
  if (row) {
    await env.DB.prepare(
      'UPDATE message_templates SET template = ?, updated_at = datetime(\'now\') WHERE id = ?'
    )
      .bind(templateText, row.id)
      .run();
  } else {
    await env.DB.prepare(
      'INSERT INTO message_templates (name, template, is_active, kind) VALUES (?, ?, 1, \'proxy\')'
    )
      .bind('default', templateText)
      .run();
  }
}

function validateTemplateText(text) {
  const t = cleanMultiline(text, MAX_TEMPLATE_LEN + 1);
  if (!t) return { ok: false, reason: 'متن قالب خالی است.' };
  if (t.length > MAX_TEMPLATE_LEN) {
    return { ok: false, reason: 'طول قالب بیش از حد مجاز (' + toFa(MAX_TEMPLATE_LEN) + ' کاراکتر) است.' };
  }
  const known = ['title', 'server', 'port', 'secret'];
  const found = t.match(/\{[a-zA-Z_]+\}/g) || [];
  const unknown = [];
  for (const token of found) {
    const name = token.slice(1, -1).toLowerCase();
    if (known.indexOf(name) === -1 && unknown.indexOf(token) === -1) unknown.push(token);
  }
  if (unknown.length) {
    return {
      ok: false,
      reason:
        'Placeholder ناشناخته: ' + unknown.join('، ') +
        '\nفقط این موارد مجازند: <code>{title}</code> <code>{server}</code> <code>{port}</code> <code>{secret}</code>',
    };
  }
  return { ok: true, text: t };
}

function validateAdLink(rawUrl) {
  const t = String(rawUrl || '').trim();
  let u;
  try {
    u = new URL(t);
  } catch (e) {
    return { ok: false, reason: 'ساختار لینک نامعتبر است.' };
  }
  if (u.protocol !== 'https:' && u.protocol !== 'tg:') {
    return { ok: false, reason: 'فقط لینک‌های https:// یا tg:// مجاز هستند.' };
  }
  if (u.protocol === 'https:' && checkHostBlocked(u.hostname)) {
    return { ok: false, reason: 'مقصد داخلی یا خصوصی مجاز نیست.' };
  }
  return { ok: true, url: u.toString() };
}

const BACKUP_FORMAT = 'mtproto-manager-backup';
const BACKUP_FORMAT_VERSION = 1;

const RESTORE_SKIP_SETTINGS = [
  'input_state', 'next_publish_at', 'last_publish_at', 'last_collect_at',
  'last_webhook_check', 'last_webhook_fix_notify', 'worker_origin', 'schema_version',
  'collect_state', 'last_cron_at', 'last_cleanup_at', 'ui_src_filter', 'ui_src_search',
];

function isVolatileSetting(key) {
  const k = String(key || '');
  if (RESTORE_SKIP_SETTINGS.indexOf(k) !== -1) return true;
  if (k.startsWith('ntf_last_') || k.startsWith('ntf_cap_')) return true;
  return false;
}

async function buildBackupJson(env) {
  const settingsAll = await env.DB.prepare('SELECT key, value FROM settings').all();
  const settings = {};
  for (const row of settingsAll.results || []) {
    if (isVolatileSetting(row.key)) continue;
    settings[row.key] = row.value;
  }
  const sources = await env.DB.prepare('SELECT name, url, is_active FROM sources ORDER BY id ASC').all();
  const templates = await env.DB.prepare('SELECT name, template, is_active FROM message_templates ORDER BY id ASC').all();
  const notifications = await env.DB.prepare('SELECT key, enabled FROM notification_settings ORDER BY key ASC').all();
  const channelsRes = await env.DB.prepare('SELECT channel_id, title, is_active FROM channels ORDER BY id ASC').all();
  const channels = channelsRes.results || [];

  const proxiesTotalRow = await env.DB.prepare('SELECT COUNT(*) AS c FROM proxies').first();
  const proxiesTotal = (proxiesTotalRow && proxiesTotalRow.c) || 0;
  const proxiesRes = await env.DB.prepare(
    'SELECT server, port, secret, status FROM proxies ORDER BY id DESC LIMIT ?'
  ).bind(MAX_BACKUP_PROXIES).all();
  const proxies = proxiesRes.results || [];

  const deliveriesRes = await env.DB.prepare(
    'SELECT proxy_id, status, attempts, telegram_message_id, channel_id, sent_at, error FROM deliveries ORDER BY id DESC LIMIT ?'
  ).bind(MAX_BACKUP_DELIVERIES).all();
  const deliveries = deliveriesRes.results || [];

  const payload = {
    format: BACKUP_FORMAT,
    format_version: BACKUP_FORMAT_VERSION,
    app_version: APP_VERSION,
    created_at: new Date().toISOString(),
    counts: {
      sources: (sources.results || []).length,
      templates: (templates.results || []).length,
      channels: channels.length,
      proxies_total: proxiesTotal,
      proxies_included: proxies.length,
      deliveries_included: deliveries.length,
    },
    settings: settings,
    sources: sources.results || [],
    message_templates: templates.results || [],
    notification_settings: notifications.results || [],
    channels: channels,
    proxies: proxies,
    deliveries: deliveries,
  };
  return { json: JSON.stringify(payload, null, 2), summary: payload.counts };
}

async function recordBackup(env, kind, sizeBytes, summary) {
  try {
    await env.DB.prepare('INSERT INTO backups (kind, size_bytes, summary) VALUES (?, ?, ?)')
      .bind(kind, sizeBytes, JSON.stringify(summary || {}).slice(0, 500))
      .run();
  } catch (e) { /* نادیده */ }
}

async function applyRestore(env, payload) {
  const report = { settings: 0, sources: 0, templates: 0, notifications: 0, channels: 0, proxies: 0, errors: [] };

  if (!payload || payload.format !== BACKUP_FORMAT) {
    throw new Error('این فایل بکاپ این سیستم نیست.');
  }

  if (payload.settings && typeof payload.settings === 'object') {
    for (const entry of Object.entries(payload.settings)) {
      const k = String(entry[0]);
      const v = entry[1];
      if (isVolatileSetting(k) || !/^[a-z0-9_]{1,60}$/.test(k)) continue;
      try {
        await setSetting(env, k, String(v == null ? '' : v).slice(0, 4000));
        report.settings++;
      } catch (e) {
        report.errors.push('setting:' + k);
      }
    }
  }

  if (Array.isArray(payload.sources)) {
    for (const s of payload.sources) {
      const name = cleanText(s && s.name, 60);
      const url = String((s && s.url) || '').trim();
      if (!name || !/^https:\/\/[^\s]+$/.test(url) || url.length > 1000) continue;
      try {
        await env.DB.prepare(
          `INSERT INTO sources (name, url, is_active) VALUES (?, ?, ?)
           ON CONFLICT(url) DO UPDATE SET name = excluded.name, is_active = excluded.is_active`
        )
          .bind(name, url, s.is_active ? 1 : 0)
          .run();
        report.sources++;
      } catch (e) {
        report.errors.push('source:' + truncate(String((e && e.message) || e), 60));
      }
    }
  }

  if (Array.isArray(payload.message_templates)) {
    const stamp = new Date().toISOString().slice(0, 10);
    for (const t of payload.message_templates) {
      const name = cleanText(t && t.name, 40) || 'restored';
      const tpl = cleanMultiline(t && t.template, MAX_TEMPLATE_LEN);
      if (!tpl) continue;
      try {
        await env.DB.prepare('INSERT INTO message_templates (name, template, is_active) VALUES (?, ?, 0)')
          .bind(name + ' — ' + stamp, tpl)
          .run();
        report.templates++;
      } catch (e) {
        report.errors.push('template');
      }
    }
  }

  if (Array.isArray(payload.notification_settings)) {
    for (const n of payload.notification_settings) {
      const key = String((n && n.key) || '');
      if (!/^[a-z0-9_]{1,40}$/.test(key)) continue;
      try {
        await env.DB.prepare(
          `INSERT INTO notification_settings (key, enabled) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET enabled = excluded.enabled, updated_at = datetime('now')`
        )
          .bind(key, n.enabled ? 1 : 0)
          .run();
        report.notifications++;
      } catch (e) {
        report.errors.push('notify:' + key);
      }
    }
  }

  if (Array.isArray(payload.channels)) {
    for (const c of payload.channels) {
      const chId = String((c && c.channel_id) || '').trim();
      const title = cleanText(c && c.title, 60) || 'کانال';
      if (!/^(-?\d{4,}|@[A-Za-z0-9_]{4,32})$/.test(chId)) continue;
      try {

        const existingCh = await env.DB.prepare('SELECT id FROM channels WHERE channel_id = ?')
          .bind(chId)
          .first();
        if (!existingCh) {
          const cnt = await env.DB.prepare('SELECT COUNT(*) AS c FROM channels').first();
          if (((cnt && cnt.c) || 0) >= MAX_CHANNELS) {
            report.errors.push('channel_cap:' + truncate(chId, 24));
            continue;
          }
        }
        await env.DB.prepare(
          `INSERT INTO channels (channel_id, title, is_active) VALUES (?, ?, ?)
           ON CONFLICT(channel_id) DO UPDATE SET title = excluded.title`
        ).bind(chId, title, c.is_active ? 1 : 0).run();
        report.channels++;
      } catch (e) {
        report.errors.push('channel:' + truncate(chId, 24));
      }
    }
  }

  if (Array.isArray(payload.proxies)) {
    const valid = payload.proxies.filter((p) =>
      p && isValidServerHost(p.server) && isValidSecret(p.secret) &&
      Number.isInteger(parseInt(p.port, 10)) && parseInt(p.port, 10) >= 1 && parseInt(p.port, 10) <= 65535
    );
    for (let i = 0; i < valid.length; i += 50) {
      const chunk = valid.slice(i, i + 50);
      const fps = await Promise.all(
        chunk.map((p) => sha256Hex(String(p.server).toLowerCase() + ':' + parseInt(p.port, 10) + ':' + p.secret))
      );
      const stmts = chunk.map((p, j) =>
        env.DB.prepare(
          `INSERT INTO proxies (server, port, secret, fingerprint, status) VALUES (?, ?, ?, ?, 'pending')
           ON CONFLICT(server, port, secret) DO NOTHING`
        ).bind(String(p.server).toLowerCase(), parseInt(p.port, 10), String(p.secret), fps[j])
      );
      if (stmts.length) {
        try {
          const results = await env.DB.batch(stmts);
          for (const r of results || []) report.proxies += (r && r.meta && r.meta.changes) || 0;
        } catch (e) {
          report.errors.push('proxies-batch');
        }
      }
    }
  }

  return report;
}

async function downloadBackupPayload(env, fileId) {
  try {
    const file = await tgCall(env, 'getFile', { file_id: fileId });
    if (!file || !file.file_path) return { ok: false, error: 'فایل در تلگرام یافت نشد.' };
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), FILE_DOWNLOAD_TIMEOUT_MS);
    let res;
    try {
      res = await fetch(TG_API + '/file/bot' + env.BOT_TOKEN + '/' + file.file_path, {
        signal: ctrl.signal,
      });
    } catch (e) {
      return { ok: false, error: 'دانلود فایل بیش از حد طول کشید یا شکست خورد (Timeout).' };
    } finally {
      clearTimeout(timer);
    }
    if (!res.ok) return { ok: false, error: 'دانلود فایل ناموفق بود (HTTP ' + res.status + ').' };

    const declaredSize = parseInt(res.headers.get('content-length') || '0', 10);
    if (declaredSize && declaredSize > MAX_RESTORE_BYTES) {
      return { ok: false, error: 'حجم فایل بیش از حد مجاز (۲ مگابایت) است.' };
    }
    const text = await res.text();
    if (text.length > MAX_RESTORE_BYTES) return { ok: false, error: 'حجم فایل بیش از حد مجاز (۲ مگابایت) است.' };
    let payload = null;
    try {
      payload = JSON.parse(text);
    } catch (e) {
      return { ok: false, error: 'ساختار JSON فایل نامعتبر است.' };
    }
    if (!payload || payload.format !== BACKUP_FORMAT || typeof payload.settings !== 'object' || !Array.isArray(payload.sources)) {
      return { ok: false, error: 'این فایل، بکاپ معتبر این سیستم نیست.' };
    }
    return { ok: true, payload: payload };
  } catch (e) {
    return { ok: false, error: truncate(String((e && e.message) || e), 200) };
  }
}

async function downloadAndRestore(env, fileId) {
  const res = await downloadBackupPayload(env, fileId);
  if (!res.ok) return res;
  try {
    const report = await applyRestore(env, res.payload);
    return { ok: true, report: report };
  } catch (e) {
    return { ok: false, error: truncate(String((e && e.message) || e), 250) };
  }
}

function formatRestoreReport(rep) {
  const parts = [];
  parts.push('• تنظیمات اعمال‌شده: ' + toFa(rep.settings || 0));
  parts.push('• منابع: ' + toFa(rep.sources || 0));
  parts.push('• قالب‌های افزوده‌شده: ' + toFa(rep.templates || 0));
  parts.push('• تنظیم اعلان‌ها: ' + toFa(rep.notifications || 0));
  parts.push('• کانال‌ها: ' + toFa(rep.channels || 0));
  parts.push('• پروکسی‌های جدید: ' + toFa(rep.proxies || 0));
  if (rep.errors && rep.errors.length) {
    parts.push('');
    parts.push('⚠️ ' + toFa(rep.errors.length) + ' خطای جزئی: ' + escapeHtml(truncate(rep.errors.join(' | '), 200)));
  }
  return parts.join('\n');
}

async function handleRestoreFile(env, chatId, doc) {
  const size = doc.file_size || 0;
  if (size > MAX_RESTORE_BYTES) {
    await clearInputState(env);
    await sendMsg(env, chatId, '❌ حجم فایل بیش از حد مجاز (۲ مگابایت) است.');
    return;
  }
  const name = String(doc.file_name || '');
  if (name && !/\.json$/i.test(name)) {
    await clearInputState(env);
    await sendMsg(env, chatId, '❌ فقط فایل JSON بکاپ این سیستم پذیرفته می‌شود.');
    return;
  }
  const res = await downloadBackupPayload(env, doc.file_id);
  if (!res.ok) {
    await clearInputState(env);
    await sendMsg(env, chatId, '❌ ' + escapeHtml(res.error));
    return;
  }
  await setInputState(env, 'restore_confirm', { file_id: doc.file_id, file_name: name });
  const c = res.payload.counts || {};
  const text =
    '📋 <b>پیش‌نمایش بازیابی</b>\n\n' +
    '• منابع در فایل: ' + toFa(c.sources || 0) + '\n' +
    '• قالب‌ها: ' + toFa(c.templates || 0) + '\n' +
    '• پروکسی‌ها در فایل: ' + toFa(c.proxies_included || 0) + ' (از ' + toFa(c.proxies_total || 0) + ')\n\n' +
    '⚠️ با ادامه، تنظیمات، منابع و تنظیمات اعلان فعلی با محتوای فایل بازنویسی می‌شوند.\n' +
    '✔️ پروکسی‌های موجود حذف نمی‌شوند و وضعیت «منتشرشده» آن‌ها تغییر نمی‌کند.';
  const keyboard = [
    [btn('✅ شروع بازیابی', 'restorego'), btn('❌ انصراف', 'bkp')],
  ];
  await sendMsg(env, chatId, text, keyboard);
}

async function getAttemptCount(env, proxyId) {
  try {
    const r = await env.DB.prepare('SELECT COUNT(*) AS c FROM queue_attempts WHERE proxy_id = ?')
      .bind(proxyId)
      .first();
    return (r && r.c) || 0;
  } catch (e) {
    try {
      const d = await env.DB.prepare('SELECT COUNT(*) AS c FROM deliveries WHERE proxy_id = ?')
        .bind(proxyId)
        .first();
      return (d && d.c) || 1;
    } catch (e2) {
      return MAX_SEND_ATTEMPTS;
    }
  }
}

async function sendAdMessage(env, settings, channelId) {
  const target = channelId; 
  try {
    const text = String(settings.ad_text || '').trim();
    if (!text) return { ok: false, reason: 'no_text' };
    if (!target) return { ok: false, reason: 'no_channel' };
    const keyboard = adKeyboard(settings);
    const res = await tgCall(env, 'sendMessage', {
      chat_id: target,
      text: text,
      parse_mode: 'HTML',
      link_preview_options: { is_disabled: true },
      reply_markup: kb(keyboard),
    });
    await logEvent(env, 'info', 'ad_sent', { message_id: res.message_id, channel: String(target) });
    return { ok: true, messageId: res.message_id };
  } catch (e) {
    await logEvent(env, 'error', 'ad_send_failed', { error: String((e && e.message) || e) });
    return { ok: false, error: String((e && e.message) || e) };
  }
}

async function getPublishTargets(env, settings) {
  if (settings.multichannel_enabled !== 'true') {
    const ch = String(env.CHANNEL_ID || '').trim();
    return ch ? [{ channelId: ch, templateId: null }] : [];
  }
  let rows = [];
  try {
    const res = await env.DB.prepare(
      'SELECT channel_id, template_id FROM channels WHERE is_active = 1 ORDER BY id ASC LIMIT ?'
    ).bind(MAX_CHANNELS).all();
    rows = res.results || [];
  } catch (e) {
    rows = [];
  }

  return rows.map((r) => ({ channelId: String(r.channel_id), templateId: r.template_id || null }));
}

async function getTemplateTextFor(env, templateId, fallbackText) {
  if (templateId == null) return fallbackText;
  try {
    const row = await env.DB.prepare(
      'SELECT template FROM message_templates WHERE id = ? AND kind = \'proxy\''
    ).bind(templateId).first();
    if (row && row.template) return row.template;
  } catch (e) { /* نادیده — قالب فعال استفاده می‌شود */ }
  return fallbackText;
}

async function publishNextProxy(env, opts) {
  const options = opts || {};
  const trigger = options.source || (options.manual ? 'manual' : 'cron');

  if (!env.BOT_TOKEN) return { ok: false, reason: 'config', message: 'BOT_TOKEN تنظیم نشده است.' };

  const settings = await loadSettings(env);

  if (trigger === 'cron' && settings.queue_paused === 'true') {
    return { ok: false, reason: 'paused', message: 'صف انتشار متوقف است.' };
  }

  if (settings.multichannel_enabled !== 'true') {
    if (!String(env.CHANNEL_ID || '').trim()) {
      return { ok: false, reason: 'config', message: 'CHANNEL_ID تنظیم نشده است (حالت تک‌کاناله).' };
    }
  } else {
    let activeChannels = 0;
    try {
      const row = await env.DB.prepare('SELECT COUNT(*) AS c FROM channels WHERE is_active = 1').first();
      activeChannels = (row && row.c) || 0;
    } catch (e) {
      activeChannels = 0;
    }
    if (activeChannels === 0) {
      return {
        ok: false,
        reason: 'config',
        message: 'هیچ کانال فعالی برای انتشار ثبت نشده است — از بخش «📢 کانال‌ها» کانال اضافه یا فعال کنید.',
      };
    }
  }

  const tplRow = await getActiveTemplateRow(env);
  const activeTemplate = tplRow ? tplRow.template : '';

  const lock = await acquireLock(env, 'publish_lock', PUBLISH_LOCK_TTL_MS);
  if (!lock) return { ok: false, reason: 'busy', message: 'عملیات انتشار دیگری در حال انجام است.' };

  try {

    const dir = settings.selection_mode === 'newest' ? 'DESC' : 'ASC';
    let where = "status = 'pending'";
    const whereParams = [];
    if (settings.publish_require_test === 'true') {
      where += " AND validity = 'reachable'";
    }
    const ageDays = clampInt(settings.max_proxy_age_days, 0, 3650, 0);
    if (ageDays > 0) {
      where += " AND last_seen_at >= datetime('now', ?)";
      whereParams.push('-' + ageDays + ' days');
    }

    const claimedRes = await env.DB.prepare(
      `UPDATE proxies SET status = 'sending', sending_since = ?, attempts = attempts + 1
       WHERE id = (SELECT id FROM proxies WHERE ` + where + ` ORDER BY id ` + dir + ` LIMIT 1)
         AND status = 'pending'
       RETURNING id, server, port, secret, attempts`
    )
      .bind(Date.now(), ...whereParams)
      .all();
    let claimed = claimedRes.results && claimedRes.results[0] ? claimedRes.results[0] : null;

    if (!claimed && settings.publish_require_test === 'true') {
      const anyRow = await env.DB.prepare(
        "SELECT COUNT(*) AS c FROM proxies WHERE status = 'pending' AND validity = 'reachable'"
      ).first();
      const anyCount = (anyRow && anyRow.c) || 0;
      if (anyCount === 0) {
        const plainRow = await env.DB.prepare(
          "SELECT COUNT(*) AS c FROM proxies WHERE status = 'pending'"
        ).first();
        if (((plainRow && plainRow.c) || 0) > 0) {
          return {
            ok: false,
            reason: 'gated_empty',
            message: 'صف خالی نیست، ولی هیچ پروکسی‌ای تست اتصال موفق ندارد (گیت انتشار فعال است).',
          };
        }
      }
    }

    if (!claimed) {
      if (settings.ad_enabled === 'true' && settings.ad_when_empty === 'true') {
        const targets = await getPublishTargets(env, settings);
        let adOk = false;
        for (const t of targets) {

          if (!(await extendLock(env, 'publish_lock', lock, PUBLISH_LOCK_TTL_MS))) break;
          if (options.heartbeat && !(await options.heartbeat())) break;
          const adSent = await sendAdMessage(env, settings, t.channelId);
          if (adSent.ok) adOk = true;
        }
        if (adOk) await setSetting(env, 'last_publish_at', String(Date.now()));
        return { ok: true, empty: true, adSent: adOk ? { ok: true } : null };
      }
      return { ok: true, empty: true, adSent: null };
    }

    const targets = await getPublishTargets(env, settings);
    if (!targets.length) {

      await env.DB.prepare(
        "UPDATE proxies SET status = 'pending', sending_since = NULL, attempts = MAX(attempts - 1, 0) WHERE id = ?"
      ).bind(claimed.id).run();
      return { ok: false, reason: 'config', message: 'هیچ کانال فعالی برای انتشار وجود ندارد.' };
    }
    let adInline = null;
    let adSeparate = false;
    if (settings.ad_enabled === 'true' && String(settings.ad_text || '').trim()) {
      if (settings.ad_mode === 'separate') adSeparate = true;
      else adInline = String(settings.ad_text).trim();
    }

    const perChannel = [];
    let anyUnknown = false;
    let anyFail = false;
    let lockLost = false; 
    let cronLost = false; 
    for (const target of targets) {

      if (!(await extendLock(env, 'publish_lock', lock, PUBLISH_LOCK_TTL_MS))) {
        lockLost = true;
        break;
      }

      if (options.heartbeat && !(await options.heartbeat())) {
        cronLost = true;
        break;
      }

      let already = false;
      try {
        const prior = await env.DB.prepare(
          "SELECT id FROM deliveries WHERE proxy_id = ? AND channel_id = ? AND status = 'sent' LIMIT 1"
        ).bind(claimed.id, target.channelId).first();
        already = !!prior;
      } catch (e) { /* نادیده */ }
      if (already) {
        perChannel.push({ channel: target.channelId, status: 'sent', skipped: true });
        continue;
      }

      const templateText = await getTemplateTextFor(env, target.templateId, activeTemplate);
      let text = buildProxyMessage(settings, templateText, claimed, adInline);
      if (adInline && text.length > 4000) {
        text = buildProxyMessage(settings, templateText, claimed, null);
        adSeparate = true;
      }
      if (!text.trim()) text = '🛡 پروکسی MTProto';
      const keyboard = publishKeyboard(settings, claimed);

      let result = null;
      let sendError = null;
      try {
        result = await tgCall(env, 'sendMessage', {
          chat_id: target.channelId,
          text: text,
          parse_mode: 'HTML',
          link_preview_options: { is_disabled: true },
          reply_markup: kb(keyboard),
        });
      } catch (e) {
        sendError = e;
      }

      const errMsg = sendError
        ? String((sendError && sendError.message) || sendError || 'unknown').slice(0, 400)
        : null;
      const isUnknown = sendError instanceof UnknownOutcomeError;
      if (isUnknown) anyUnknown = true;
      else if (sendError) anyFail = true;

      try {
        if (result) {
          await env.DB.prepare(
            `INSERT INTO deliveries (proxy_id, status, telegram_message_id, channel_id, sent_at, error)
             VALUES (?, 'sent', ?, ?, datetime('now'), NULL)`
          ).bind(claimed.id, result.message_id, target.channelId).run();
        } else {
          await env.DB.prepare(
            `INSERT INTO deliveries (proxy_id, status, channel_id, error) VALUES (?, ?, ?, ?)`
          ).bind(claimed.id, isUnknown ? 'unknown' : 'failed', target.channelId, errMsg).run();
        }
      } catch (e) {
        console.error('delivery insert failed:', e && e.message);
      }

      perChannel.push({
        channel: target.channelId,
        status: result ? 'sent' : isUnknown ? 'unknown' : 'failed',
        messageId: result ? result.message_id : null,
        error: errMsg,
      });
    }

    const sentCount = perChannel.filter((p) => p.status === 'sent').length;
    const allSent = targets.length > 0 && sentCount === targets.length;
    const attempts =
      claimed.attempts != null && claimed.attempts > 0
        ? claimed.attempts
        : await getAttemptCount(env, claimed.id);
    const finalStatus = allSent
      ? 'sent'
      : anyUnknown
        ? 'unknown'
        : attempts < MAX_SEND_ATTEMPTS ? 'pending' : 'failed';
    const aggError =
      (perChannel
        .filter((p) => p.error)
        .map((p) => truncate(p.channel, 24) + ': ' + p.error)
        .join(' | ') || '')
        .slice(0, 400) || null;

    const finalizeStmts = [
      env.DB.prepare('UPDATE proxies SET status = ?, sending_since = NULL WHERE id = ?')
        .bind(finalStatus, claimed.id),
      env.DB.prepare(
        `INSERT INTO queue_attempts (proxy_id, attempt_no, trigger_source, status, error)
         VALUES (?, ?, ?, ?, ?)`
      ).bind(
        claimed.id,
        attempts,
        String(trigger).slice(0, 40),
        allSent ? 'sent' : anyUnknown ? 'unknown' : 'failed',
        aggError
      ),
    ];
    if (allSent) {
      finalizeStmts.push(
        env.DB.prepare(
          `INSERT INTO settings (key, value, updated_at) VALUES ('last_publish_at', ?, datetime('now'))
           ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = datetime('now')`
        ).bind(String(Date.now()))
      );
    }
    try {
      await env.DB.batch(finalizeStmts);
    } catch (e) {
      console.error('finalize publish failed:', e && e.message);
    }

    if (allSent) {
      await logEvent(env, 'info', 'publish_ok', {
        proxy_id: claimed.id,
        channels: targets.length,
        trigger: trigger,
        attempt: attempts,
      });
      if (adSeparate) {
        for (const t of targets) {
          if (!(await extendLock(env, 'publish_lock', lock, PUBLISH_LOCK_TTL_MS))) break; 

          if (options.heartbeat && !(await options.heartbeat())) break;
          await sendAdMessage(env, settings, t.channelId);
        }
      }
      return {
        ok: true,
        proxy: claimed,
        messageId: perChannel[0] && perChannel[0].messageId ? perChannel[0].messageId : null,
        channels: perChannel,
      };
    }

    if (anyUnknown) {

      await logEvent(env, 'error', 'publish_unknown_outcome', {
        proxy_id: claimed.id,
        attempts: attempts,
        error: aggError,
        trigger: trigger,
      });
      await notifyOwner(
        env,
        'unknown_status',
        '⚠️ <b>ارسال با نتیجه نامشخص</b>\n\n' +
          '🖥 سرور: <code>' + escapeHtml(claimed.server) + '</code>\n' +
          '🔌 پورت: <code>' + toFa(claimed.port) + '</code>\n' +
          '❌ خطا: <code>' + escapeHtml(truncate(aggError || '', 150)) + '</code>\n\n' +
          'این پروکسی دوباره ارسال نمی‌شود (جلوگیری از انتشار تکراری).\n' +
          'مدیریت آن از بخش «🗂 پروکسی‌ها و صف» امکان‌پذیر است.'
      );
      return { ok: false, reason: 'unknown', error: aggError, proxy: claimed, channels: perChannel, lockLost: lockLost };
    }

    if (lockLost || cronLost) {

      if (lockLost) {
        await logEvent(env, 'warn', 'publish_lock_lost', {
          proxy_id: claimed.id,
          sent: sentCount,
          of_targets: targets.length,
          trigger: trigger,
        });
      }
      return {
        ok: false,
        reason: 'lock_lost',
        message: lockLost
          ? 'قفل انتشار توسط اجرای دیگری تصاحب شد؛ ادامه ارسال متوقف شد.'
          : 'مالکیت قفل Cron درون فاز انتشار از دست رفت؛ ادامه ارسال متوقف شد.',
        error: aggError,
        retryable: finalStatus === 'pending',
        proxy: claimed,
        channels: perChannel,
        lockLost: true,
        cronLost: cronLost,
      };
    }

    const retryable = finalStatus === 'pending';
    await logEvent(env, retryable ? 'warn' : 'error', retryable ? 'publish_retry_scheduled' : 'publish_failed_final', {
      proxy_id: claimed.id,
      attempts: attempts,
      error: aggError,
      trigger: trigger,
    });
    if (!retryable) {
      await notifyOwner(
        env,
        'publish_fail',
        '❌ <b>شکست نهایی انتشار</b>\n\n' +
          '🖥 سرور: <code>' + escapeHtml(claimed.server) + '</code>\n' +
          '🔌 پورت: <code>' + toFa(claimed.port) + '</code>\n' +
          '🔢 تلاش‌ها: ' + toFa(attempts) + '\n' +
          '❌ خطا: <code>' + escapeHtml(truncate(aggError || '', 150)) + '</code>\n\n' +
          'این پروکسی دیگر به‌صورت خودکار تلاش نمی‌شود.\n' +
          'بازگشت آن به صف از بخش «🗂 پروکسی‌ها و صف» ممکن است.'
      );
    }
    return {
      ok: false,
      reason: 'send_error',
      error: aggError,
      retryable: retryable,
      proxy: claimed,
      channels: perChannel,
      lockLost: lockLost,
    };
  } finally {
    await releaseLock(env, 'publish_lock', lock);
  }
}

function publishIntervalMinutes(settings) {
  return clampInt(settings.publish_interval_minutes, 1, 1440, DEFAULT_PUBLISH_INTERVAL);
}

function tehranHour(nowMs) {
  try {
    const h = Number(
      new Intl.DateTimeFormat('en-US', { timeZone: TZ, hour: 'numeric', hour12: false })
        .format(new Date(nowMs || Date.now()))
    );
    return Number.isInteger(h) ? h % 24 : new Date(nowMs || Date.now()).getUTCHours();
  } catch (e) {
    return new Date(nowMs || Date.now()).getUTCHours();
  }
}

function withinPublishHours(settings, nowMs) {
  const start = clampInt(settings.publish_hours_start, 0, 23, 0);
  const end = clampInt(settings.publish_hours_end, 0, 23, 0);
  if (start === end) return true;
  const h = tehranHour(nowMs);
  if (start < end) return h >= start && h < end;
  return h >= start || h < end;
}

function nextAllowedPublishTime(settings, nowMs) {
  if (withinPublishHours(settings, nowMs)) return nowMs;
  let t = nowMs;
  for (let i = 0; i < 24; i++) {
    t += 3600 * 1000;
    if (withinPublishHours(settings, t)) return t;
  }
  return nowMs;
}

async function recoverStuckSending(env) {
  try {
    const threshold = Date.now() - STUCK_SENDING_MS;

    const stuckSeconds = Math.round(STUCK_SENDING_MS / 1000);
    const results = await env.DB.batch([
      env.DB.prepare(
        `UPDATE proxies SET status = 'unknown', sending_since = NULL
         WHERE status = 'sending' AND (sending_since IS NULL OR sending_since <= ?)`
      ).bind(threshold),
      env.DB.prepare(
        `UPDATE deliveries SET status = 'unknown', error = COALESCE(error, 'بازیابی پس از گیر کردن ارسال')
         WHERE status = 'sending' AND created_at <= datetime('now', ?)`
      ).bind('-' + stuckSeconds + ' seconds'),
      env.DB.prepare(
        `UPDATE queue_attempts SET status = 'unknown', error = COALESCE(error, 'بازیابی پس از گیر کردن ارسال')
         WHERE status = 'attempting' AND created_at <= datetime('now', ?)`
      ).bind('-' + stuckSeconds + ' seconds'),
    ]);
    const n = (results[0] && results[0].meta && results[0].meta.changes) || 0;
    if (n > 0) {
      await logEvent(env, 'warn', 'stuck_sending_recovered', { count: n });
      await notifyOwner(
        env,
        'unknown_status',
        '⚠️ <b>' + toFa(n) + ' ارسال گیرکرده بازیابی شد</b>\n\n' +
          'این موارد به دلیل توقف ناگهانی Worker در وضعیت «نامشخص» قرار گرفتند و دوباره ارسال نمی‌شوند.\n' +
          'مدیریت آن‌ها از بخش «🗂 پروکسی‌ها و صف» ممکن است.'
      );
    }
  } catch (e) {
    console.error('recoverStuckSending failed:', e && e.message);
  }
}

async function cleanupProcessedUpdates(env) {
  try {
    await env.DB.prepare('DELETE FROM processed_updates WHERE created_at < ?')
      .bind(Date.now() - PROCESSED_UPDATES_TTL_MS)
      .run();
  } catch (e) {
    console.error('cleanupProcessedUpdates failed:', e && e.message);
  }
}

async function cleanupSystem(env, opts) {
  const options = opts || {};
  const settings = options.settings || (await loadSettings(env));
  const logDays = clampInt(settings.log_retention_days, 1, 365, 7);
  const attemptDays = clampInt(settings.attempts_retention_days, 1, 365, 30);
  const proxyDays = clampInt(settings.proxy_retention_days, 0, 3650, 0);
  const backupDays = clampInt(settings.backups_retention_days, 1, 365, 30);

  const report = {
    logs: 0, attempts: 0, checks: 0, processed_updates: 0, backups: 0, proxies: 0,
    panel_attempts: 0, panel_sessions: 0, panel_user_attempts: 0,
  };
  try {
    const results = await env.DB.batch([
      env.DB.prepare("DELETE FROM system_logs WHERE created_at < datetime('now', ?)").bind('-' + logDays + ' days'),
      env.DB.prepare("DELETE FROM queue_attempts WHERE created_at < datetime('now', ?)").bind('-' + attemptDays + ' days'),
      env.DB.prepare("DELETE FROM proxy_checks WHERE created_at < datetime('now', ?)").bind('-' + attemptDays + ' days'),
      env.DB.prepare('DELETE FROM processed_updates WHERE created_at < ?').bind(Date.now() - PROCESSED_UPDATES_TTL_MS),
      env.DB.prepare("DELETE FROM backups WHERE created_at < datetime('now', ?)").bind('-' + backupDays + ' days'),

      env.DB.prepare('DELETE FROM panel_login_attempts WHERE last_attempt_at < ?').bind(Date.now() - PANEL_ATTEMPT_TTL_MS),

      env.DB.prepare('DELETE FROM panel_sessions WHERE expires_at <= ? OR (revoked_at IS NOT NULL AND revoked_at <= ?)').bind(Date.now(), Date.now()),

      env.DB.prepare('DELETE FROM panel_login_user_attempts WHERE last_attempt_at < ?').bind(Date.now() - PANEL_ATTEMPT_TTL_MS),
    ]);
    const ch = (i) => (results[i] && results[i].meta && results[i].meta.changes) || 0;
    report.logs = ch(0);
    report.attempts = ch(1);
    report.checks = ch(2);
    report.processed_updates = ch(3);
    report.backups = ch(4);
    report.panel_attempts = ch(5);
    report.panel_sessions = ch(6);
    report.panel_user_attempts = ch(7);
  } catch (e) {
    console.error('cleanupSystem batch failed:', e && e.message);
    throw e; 
  }

  if (proxyDays > 0) {
    try {
      const cutoff = '-' + proxyDays + ' days';
      const children = await env.DB.batch([
        env.DB.prepare(
          `DELETE FROM proxy_checks WHERE proxy_id IN
             (SELECT id FROM proxies WHERE status IN ('sent','failed') AND last_seen_at < datetime('now', ?))`
        ).bind(cutoff),
        env.DB.prepare(
          `DELETE FROM queue_attempts WHERE proxy_id IN
             (SELECT id FROM proxies WHERE status IN ('sent','failed') AND last_seen_at < datetime('now', ?))`
        ).bind(cutoff),
        env.DB.prepare(
          `DELETE FROM deliveries WHERE proxy_id IN
             (SELECT id FROM proxies WHERE status IN ('sent','failed') AND last_seen_at < datetime('now', ?))`
        ).bind(cutoff),
      ]);
      const delProxies = await env.DB.prepare(
        `DELETE FROM proxies WHERE status IN ('sent','failed') AND last_seen_at < datetime('now', ?)`
      ).bind(cutoff).run();
      report.checks += (children[0] && children[0].meta && children[0].meta.changes) || 0;
      report.attempts += (children[1] && children[1].meta && children[1].meta.changes) || 0;
      report.proxies = (delProxies.meta && delProxies.meta.changes) || 0;
    } catch (e) {
      console.error('cleanupSystem proxies failed:', e && e.message);
      throw e; 
    }
  }

  const total =
    report.logs + report.attempts + report.checks +
    report.processed_updates + report.backups + report.proxies;
  if (total > 0 || options.manual) {
    await logEvent(env, 'info', 'cleanup_finished', Object.assign({}, report, { manual: !!options.manual }));
  }
  return report;
}

async function runCron(env) {
  if (!env.DB) {
    console.error('[cron] اتصال D1 با نام DB یافت نشد');
    return;
  }

  const cronLock = await acquireLock(env, 'cron_lock', CRON_LOCK_TTL_MS);
  if (!cronLock) return;

  try {

    let cronLockLostNotified = false;
    const cronStillMine = async (phase) => {
      if (cronLockLostNotified) return false; 
      if (await extendLock(env, 'cron_lock', cronLock, CRON_LOCK_TTL_MS)) return true;
      cronLockLostNotified = true;
      try {
        await logEvent(env, 'warn', 'cron_lock_lost', { phase: phase });
      } catch (e) { /* نادیده */ }
      return false;
    };

    try {
      await ensureSchema(env);
    } catch (e) {
      console.error('[cron] خطای آماده‌سازی دیتابیس:', e && e.message);
      await logEvent(env, 'error', 'cron_db_error', { error: String((e && e.message) || e) });
      await notifyOwner(
        env,
        'db_error',
        '🗄 <b>خطای دیتابیس در Cron</b>\n\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 200)) + '</code>'
      );
      return;
    }

    await recoverStuckSending(env);
    await cleanupProcessedUpdates(env);
    await setSetting(env, 'last_cron_at', String(Date.now()));

    const now = Date.now();
    let settings;
    try {
      settings = await loadSettings(env);
    } catch (e) {
      console.error('[cron] خطای خواندن تنظیمات:', e && e.message);
      await notifyOwner(
        env,
        'db_error',
        '🗄 <b>خطای دیتابیس در Cron</b>\n\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 200)) + '</code>'
      );
      return;
    }

    const collectEveryMs =
      clampInt(settings.collect_interval_minutes, 5, 1440, DEFAULT_COLLECT_INTERVAL) * 60 * 1000;
    const lastCollect = parseInt(settings.last_collect_at || '0', 10) || 0;
    if (now - lastCollect >= collectEveryMs) {
      try {
        const summary = await collectAllSources(env, 200000, () => cronStillMine('in_collect')); 
        if (summary && !summary.skipped && summary.added > 0) {
          await notifyOwner(
            env,
            'new_proxies',
            '📥 <b>پروکسی‌های جدید دریافت شد</b>\n\n' +
              '• پروکسی جدید: ' + toFa(summary.added) + '\n' +
              '• لینک معتبر: ' + toFa(summary.parsed) + '\n' +
              '• منابع پردازش‌شده: ' + toFa(summary.processed) + '\n' +
              (summary.remaining > 0
                ? '• ادامه جمع‌آوری در اجرای بعدی: ' + toFa(summary.remaining) + ' منبع\n'
                : '') +
              '\n📅 انتشار طبق زمان‌بندی انجام می‌شود.'
          );
        }
      } catch (e) {
        console.error('[cron] خطای جمع‌آوری منابع:', e && e.message);
        await notifyOwner(
          env,
          'cron_error',
          '🔄 <b>خطای جمع‌آوری منابع</b>\n\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 200)) + '</code>'
        );
      }
    }

    if (!(await cronStillMine('after_collect'))) return;

    if (settings.auto_check_enabled === 'true') {
      try {
        await runQualityChecks(env, AUTO_CHECK_PER_RUN);
      } catch (e) {
        console.error('[cron] خطای تست کیفیت:', e && e.message);
      }
    }

    if (!(await cronStillMine('after_quality_checks'))) return;

    const lastCleanup = parseInt(settings.last_cleanup_at || '0', 10) || 0;
    if (now - lastCleanup >= CLEANUP_INTERVAL_MS) {
      try {
        await cleanupSystem(env, { settings: settings });
        await setSetting(env, 'last_cleanup_at', String(Date.now()));
      } catch (e) {
        console.error('[cron] خطای پاک‌سازی:', e && e.message);
        await logEvent(env, 'error', 'cleanup_failed', { error: String((e && e.message) || e) });
      }
    }

    if (!(await cronStillMine('after_cleanup'))) return;

    const lastWbCheck = parseInt(settings.last_webhook_check || '0', 10) || 0;
    if (now - lastWbCheck >= WEBHOOK_CHECK_INTERVAL_MS) {
      await setSetting(env, 'last_webhook_check', String(now));
      const origin = await getSetting(env, 'worker_origin', null);
      if (origin) {
        try {
          const heal = await selfHealWebhook(env, origin);
          if (heal.action === 're-registered') {
            await logEvent(env, 'warn', 'webhook_self_healed', { url: heal.webhookUrl });
          }
        } catch (e) { /* نادیده */ }
      }
    }

    if (!(await cronStillMine('before_publish'))) return;

    const autoOn = settings.auto_publish_enabled === 'true';
    const nextAt = parseInt(settings.next_publish_at || '0', 10) || 0;
    if (autoOn && now >= nextAt) {
      if (settings.queue_paused === 'true') {
      } else if (!withinPublishHours(settings, now)) {
        const nextAllowed = nextAllowedPublishTime(settings, now);
        await setSetting(env, 'next_publish_at', String(Math.max(nextAllowed, now + 60 * 1000)));
        await logEvent(env, 'info', 'publish_outside_hours', {});
      } else {
        const intervalMs = publishIntervalMinutes(settings) * 60 * 1000;
        await setSetting(env, 'next_publish_at', String(now + intervalMs));
        try {
          const r = await publishNextProxy(env, { source: 'cron', heartbeat: () => cronStillMine('in_publish') });
          if (!r.ok && (r.reason === 'send_error' || r.reason === 'unknown')) {
            await setSetting(env, 'next_publish_at', String(Date.now() + FAILED_RETRY_DELAY_MIN * 60 * 1000));
            await logEvent(env, 'info', 'publish_retry_delayed', { minutes: FAILED_RETRY_DELAY_MIN });
          }
        } catch (e) {
          console.error('[cron] خطای انتشار:', e && e.message);
          await logEvent(env, 'error', 'publish_exception', { error: String((e && e.message) || e) });
          await setSetting(env, 'next_publish_at', String(Date.now() + FAILED_RETRY_DELAY_MIN * 60 * 1000));
          await notifyOwner(
            env,
            'cron_error',
            '❌ <b>خطای انتشار در Cron</b>\n\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 200)) + '</code>'
          );
        }
      }
    }
  } catch (e) {
    console.error('[cron] خطای کلی:', e && e.message);
    try {
      await logEvent(env, 'error', 'cron_error', { error: String((e && e.message) || e) });
    } catch (e2) { /* نادیده */ }
    await notifyOwner(
      env,
      'cron_error',
      '⚙️ <b>خطای کلی در اجرای زمان‌بندی‌شده</b>\n\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 200)) + '</code>'
    );
  } finally {
    await releaseLock(env, 'cron_lock', cronLock);
  }
}

function btn(text, action, arg) {
  return { text: text, callback_data: arg != null ? action + ':' + arg : action };
}

function onOff(value) {
  return value === 'true' ? '✅' : '❌';
}

async function screenMain(env) {
  const settings = await loadSettings(env);
  const pendingRow = await env.DB.prepare(
    'SELECT COUNT(*) AS c FROM proxies WHERE status = \'pending\''
  ).first();
  const autoOn = settings.auto_publish_enabled === 'true';
  const nextAt = parseInt(settings.next_publish_at || '0', 10) || 0;

  const lines = [
    '⚙️ <b>پنل مدیریت MTProto</b>',
    '',
    '📊 <b>وضعیت سیستم:</b>',
    '• انتشار خودکار: ' + (autoOn ? '✅ فعال' : '❌ غیرفعال'),
    '• فاصله انتشار: ' + toFa(publishIntervalMinutes(settings)) + ' دقیقه',
    '• پروکسی‌های در صف: ' + toFa((pendingRow && pendingRow.c) || 0),
  ];
  if (settings.queue_paused === 'true') lines.push('• وضعیت صف: ⏸ متوقف');
  if (autoOn) lines.push('• انتشار بعدی: ' + fmtTime(nextAt));
  lines.push('', '👇 بخش موردنظر را انتخاب کنید:');

  const keyboard = [
    [btn('📡 منابع', 'srcs'), btn('📝 قالب پیام', 'tpl')],
    [btn('📢 تبلیغات', 'ads'), btn('⏱ زمان‌بندی', 'sch')],
    [btn('🚀 ارسال دستی', 'man'), btn('📊 آمار', 'stats')],
    [btn('🗂 پروکسی‌ها و صف', 'queue'), btn('🖥 مانیتور', 'mon')],
    [btn('📢 کانال‌ها', 'chs'), btn('🔔 اعلان‌ها', 'ntf')],
    [btn('💾 بکاپ و بازیابی', 'bkp'), btn('📜 لاگ‌ها', 'logs')],
    [btn('⚙️ تنظیمات عمومی', 'gen'), btn('❓ راهنما', 'help')],
  ];
  return { text: lines.join('\n'), keyboard: keyboard };
}

const SRC_FILTERS = ['all', 'active', 'inactive', 'error'];
async function screenSources(env, page) {
  const s = await loadSettings(env);
  const filter = SRC_FILTERS.indexOf(s.ui_src_filter) !== -1 ? s.ui_src_filter : 'all';
  const search = String(s.ui_src_search || '').trim().toLowerCase();

  let where = '1=1';
  const params = [];
  if (filter === 'active') where += ' AND is_active = 1';
  else if (filter === 'inactive') where += ' AND is_active = 0';
  else if (filter === 'error') where += " AND last_error IS NOT NULL AND last_error != ''";
  if (search) {
    where += ' AND (LOWER(name) LIKE ? OR LOWER(url) LIKE ?)';
    params.push('%' + search + '%', '%' + search + '%');
  }

  const totalRow = await env.DB.prepare('SELECT COUNT(*) AS c FROM sources WHERE ' + where)
    .bind(...params)
    .first();
  const total = (totalRow && totalRow.c) || 0;
  const pageCount = Math.max(1, Math.ceil(total / SRC_PAGE_SIZE));
  const p = clampInt(page, 1, pageCount, 1);
  const res = await env.DB.prepare(
    'SELECT * FROM sources WHERE ' + where + ' ORDER BY priority DESC, id ASC LIMIT ? OFFSET ?'
  )
    .bind(...params, SRC_PAGE_SIZE, (p - 1) * SRC_PAGE_SIZE)
    .all();
  const list = res.results || [];

  const activeRow = await env.DB.prepare('SELECT COUNT(*) AS c FROM sources WHERE is_active = 1').first();
  const errorRow = await env.DB.prepare(
    "SELECT COUNT(*) AS c FROM sources WHERE last_error IS NOT NULL AND last_error != ''"
  ).first();

  const filterLabels = { all: 'همه', active: 'فعال', inactive: 'غیرفعال', error: 'خطادار' };
  const lines = [
    '📡 <b>مدیریت منابع</b>',
    '',
    'کل: ' + toFa(total) + ' | فعال: ' + toFa((activeRow && activeRow.c) || 0) +
      ' | خطادار: ' + toFa((errorRow && errorRow.c) || 0),
    'فلتر: ' + filterLabels[filter] + ' | صفحه ' + toFa(p) + ' از ' + toFa(pageCount),
    '🔎 جست‌وجو: ' + (search ? '«' + escapeHtml(truncate(search, 30)) + '»' : '—'),
    '',
  ];
  if (!list.length) {
    lines.push('موردی با این شرایط یافت نشد.', '');
  }

  const keyboard = [];
  list.forEach((src, i) => {
    let status = src.is_active === 1 ? '🟢' : src.auto_disabled === 1 ? '⛔️' : '🔴';
    if (src.last_error && String(src.last_error).trim()) status = '⚠️';
    keyboard.push([
      btn(toFa((p - 1) * SRC_PAGE_SIZE + i + 1) + '. ' + truncate(src.name, 26) + ' ' + status, 'src', src.id),
    ]);
  });
  if (pageCount > 1) {
    const navRow = [];
    if (p > 1) navRow.push(btn('◀️ قبلی', 'srcsp', p - 1));
    navRow.push(btn('📄 ' + toFa(p) + '/' + toFa(pageCount), 'srcsp', p));
    if (p < pageCount) navRow.push(btn('بعدی ▶️', 'srcsp', p + 1));
    keyboard.push(navRow);
  }
  keyboard.push([
    btn('فلتر: ' + filterLabels[filter], 'srcflt', filter === 'all' ? 'active' : filter === 'active' ? 'inactive' : filter === 'inactive' ? 'error' : 'all'),
    btn('🔎 جست‌وجو', 'srcsearch'),
  ]);
  if (search) keyboard.push([btn('✖️ حذف جست‌وجو', 'srcclr')]);
  keyboard.push([btn('➕ افزودن منبع', 'srcadd'), btn('🔄 دریافت مجدد', 'srcfetch')]);
  keyboard.push([btn('⬅️ بازگشت', 'panel')]);

  return { text: lines.join('\n'), keyboard: keyboard };
}

async function screenSource(env, sourceId) {
  const s = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(sourceId).first();
  if (!s) {
    return { text: '⚠️ منبع یافت نشد (احتمالاً حذف شده است).', keyboard: [[btn('⬅️ بازگشت', 'srcs')]] };
  }
  const hasError = s.last_error && String(s.last_error).trim();
  const statusTxt =
    s.is_active === 1
      ? '🟢 فعال'
      : s.auto_disabled === 1
        ? '⛔️ غیرفعال (خودکار — خطای مکرر)'
        : '🔴 غیرفعال';
  const text = [
    '📡 <b>منبع: ' + escapeHtml(truncate(s.name, 50)) + '</b>',
    '',
    '🆔 شناسه: <code>' + s.id + '</code>',
    '🔘 وضعیت: ' + statusTxt,
    '🎯 اولویت: ' + toFa(s.priority || 0),
    '🔗 آدرس:',
    '<code>' + escapeHtml(truncate(s.url, 200)) + '</code>',
    '',
    '<b>آخرین دریافت:</b>',
    '• زمان: ' + (s.last_checked_at ? fmtTime(s.last_checked_at) : '—'),
    '• لینک معتبر: ' + toFa(s.last_proxy_count || 0) +
      ' | جدید: ' + toFa(s.last_new_count || 0) +
      ' | تکراری: ' + toFa(s.last_dup_count || 0),
    '• آخرین موفقیت: ' + (s.last_success_at ? fmtTime(s.last_success_at) : '—'),
    '• خطاهای متوالی: ' + toFa(s.consecutive_errors || 0),
    '• آخرین خطا: ' + (hasError ? escapeHtml(truncate(s.last_error, 180)) : 'ندارد'),
    '',
    '<b>مجموع از زمان ثبت:</b>',
    '• دریافت موفق: ' + toFa(s.success_count || 0) + ' | خطا: ' + toFa(s.error_count || 0),
    '• کل لینک‌ها: ' + toFa(s.total_parsed || 0) + ' | پروکسی جدید: ' + toFa(s.total_new || 0),
  ].join('\n');

  const keyboard = [
    [btn('✏️ ویرایش URL', 'srcedit', s.id), btn('🧪 تست منبع', 'srctest', s.id)],
    [btn(s.is_active === 1 ? '🔴 غیرفعال' : '🟢 فعال', 'srctgl', s.id), btn('🎯 اولویت', 'srcprio', s.id)],
    [btn('🗑 حذف منبع', 'srcdel', s.id), btn('⬅️ بازگشت', 'srcs')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenTemplate(env) {
  const tpl = await getActiveTemplateRow(env);
  const text = [
    '📝 <b>تنظیمات قالب پیام</b>',
    '',
    'قالب فعال: «' + escapeHtml(tpl ? tpl.name : '—') + '»',
    '',
    'متن فعلی:',
    '<code>' + escapeHtml(truncate(tpl ? tpl.template : '—', 500)) + '</code>',
    '',
    'Placeholders:',
    '• <code>{title}</code> عنوان',
    '• <code>{server}</code> سرور',
    '• <code>{port}</code> پورت',
    '• <code>{secret}</code> سکرت',
    '',
    '💡 در قالب می‌توانید از HTML تلگرام (مانند &lt;b&gt;) استفاده کنید؛ مقادیر فیلدها خودکار Escape می‌شوند.',
    '💡 اگر Placeholder فیلدِ غیرفعال در قالب باشد، کل آن خط از پیام حذف می‌شود.',
  ].join('\n');
  const keyboard = [
    [btn('📝 تغییر قالب', 'tplchg'), btn('📚 همه قالب‌ها', 'tpls')],
    [btn('🖥 فیلدها', 'fld'), btn('🔘 دکمه‌ها', 'btns')],
    [btn('👁 پیش‌نمایش', 'prev'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenTemplates(env) {
  const res = await env.DB.prepare(
    'SELECT id, name, is_active FROM message_templates ORDER BY id ASC'
  ).all();
  const list = res.results || [];
  const lines = [
    '📚 <b>قالب‌های پیام</b>',
    '',
    'تعداد قالب‌ها: ' + toFa(list.length),
    '📌 = قالب فعال انتشار',
    '',
  ];
  if (!list.length) lines.push('هنوز قالبی ثبت نشده است.');
  const keyboard = [];
  for (const t of list) {
    keyboard.push([btn((t.is_active === 1 ? '📌 ' : '📄 ') + truncate(t.name, 30), 'tplo', t.id)]);
  }
  keyboard.push([btn('➕ قالب جدید', 'tplnew'), btn('⬅️ بازگشت', 'tpl')]);
  return { text: lines.join('\n'), keyboard: keyboard };
}

async function screenTemplateDetail(env, templateId) {
  const t = await env.DB.prepare('SELECT * FROM message_templates WHERE id = ?').bind(templateId).first();
  if (!t) {
    return { text: '⚠️ قالب یافت نشد.', keyboard: [[btn('⬅️ بازگشت', 'tpls')]] };
  }
  const text = [
    (t.is_active === 1 ? '📌 ' : '📄 ') + '<b>قالب: ' + escapeHtml(truncate(t.name, 50)) + '</b>',
    '',
    'وضعیت: ' + (t.is_active === 1 ? '✅ فعال (برای انتشار)' : 'غیرفعال'),
    '',
    'متن قالب:',
    '<code>' + escapeHtml(truncate(t.template, 500)) + '</code>',
    '',
    'Placeholders مجاز:',
    '• <code>{title}</code> عنوان\n• <code>{server}</code> سرور\n• <code>{port}</code> پورت\n• <code>{secret}</code> سکرت',
  ].join('\n');
  const keyboard = [];
  if (t.is_active !== 1) keyboard.push([btn('✅ فعال کن', 'tplact', t.id)]);
  keyboard.push([btn('✏️ ویرایش', 'tpled', t.id), btn('👁 پیش‌نمایش', 'tplprev', t.id)]);
  keyboard.push([btn('🗑 حذف', 'tpldel', t.id), btn('⬅️ بازگشت', 'tpls')]);
  return { text: text, keyboard: keyboard };
}

async function screenFields(env) {
  const s = await loadSettings(env);
  const text = [
    '🖥 <b>تنظیم فیلدهای اطلاعاتی پیام</b>',
    '',
    '• عنوان: ' + onOff(s.show_title),
    '• سرور: ' + onOff(s.show_server),
    '• پورت: ' + onOff(s.show_port),
    '• سکرت: ' + onOff(s.show_secret),
    '',
    'متن فعلی عنوان: «' + escapeHtml(truncate(s.title_text || '', 80)) + '»',
    '',
    '💡 ترکیب‌های دلخواه ممکن است؛ مثلاً فقط Server و Port، همه اطلاعات، یا هیچ‌کدام (فقط عنوان/تبلیغ).',
  ].join('\n');
  const keyboard = [
    [btn('🏷 عنوان ' + onOff(s.show_title), 'fldtgl', 'title'), btn('🖥 سرور ' + onOff(s.show_server), 'fldtgl', 'server')],
    [btn('🔌 پورت ' + onOff(s.show_port), 'fldtgl', 'port'), btn('🔑 سکرت ' + onOff(s.show_secret), 'fldtgl', 'secret')],
    [btn('✏️ متن عنوان', 'fldtitle'), btn('⬅️ بازگشت', 'tpl')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenButtons(env) {
  const s = await loadSettings(env);
  const text = [
    '🔘 <b>تنظیم دکمه‌ها</b>',
    '',
    'دکمه اتصال: ' + onOff(s.connect_button_enabled),
    'متن دکمه اتصال: «' + escapeHtml(truncate(s.connect_button_text || '', 60)) + '»',
    '',
    '💡 دکمه اتصال با لینک واقعی <code>tg://proxy</code> از اطلاعات همان پروکسی ساخته می‌شود.',
    '💡 تنظیمات دکمه تبلیغ در بخش «تبلیغات» است.',
  ].join('\n');
  const keyboard = [
    [btn('🔘 دکمه اتصال ' + onOff(s.connect_button_enabled), 'btntgl', 'connect'), btn('✏️ متن دکمه', 'btntxt', 'connect')],
    [btn('⬅️ بازگشت', 'tpl')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenAds(env) {
  const s = await loadSettings(env);
  const on = s.ad_enabled === 'true';
  const separate = s.ad_mode === 'separate';
  const text = [
    '📢 <b>تنظیمات تبلیغات</b>',
    '',
    'وضعیت: ' + (on ? '✅ فعال' : '❌ غیرفعال'),
    'متن: ' + (String(s.ad_text || '').trim() ? '«' + escapeHtml(truncate(s.ad_text, 150)) + '»' : '— تنظیم نشده —'),
    'لینک: ' + (s.ad_link ? escapeHtml(truncate(s.ad_link, 90)) : '— تنظیم نشده —'),
    'دکمه: ' + (s.ad_button_enabled === 'true' ? '✅ «' + escapeHtml(truncate(s.ad_button_text || '', 40)) + '»' : '❌ غیرفعال'),
    'نوع ارسال: ' + (separate ? '📤 پیام جداگانه پس از پروکسی' : '📥 همراه پیام پروکسی'),
    '',
    '💡 تبلیغات کاملاً مستقل از اطلاعات پروکسی است؛ با خاموش بودن، هیچ پیام تبلیغاتی ارسال نمی‌شود.',
  ].join('\n');
  const keyboard = [
    [btn(on ? '❌ توقف تبلیغات' : '✅ فعال کردن تبلیغات', 'adstgl'), btn('✏️ متن تبلیغ', 'adstxt')],
    [btn('🔗 لینک تبلیغ', 'adslnk'), btn('🔘 دکمه ' + onOff(s.ad_button_enabled), 'adsbtntgl')],
    [btn('✏️ متن دکمه', 'adsbtntxt'), btn('📤 ارسال: ' + (separate ? 'جداگانه' : 'همراه'), 'adsmode')],
    [btn('🗑 حذف کامل', 'adsdel'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenSchedule(env) {
  const s = await loadSettings(env);
  const on = s.auto_publish_enabled === 'true';
  const nextAt = parseInt(s.next_publish_at || '0', 10) || 0;
  const collectInt = clampInt(s.collect_interval_minutes, 5, 1440, DEFAULT_COLLECT_INTERVAL);
  const phStart = clampInt(s.publish_hours_start, 0, 23, 0);
  const phEnd = clampInt(s.publish_hours_end, 0, 23, 0);
  const hoursTxt = phStart === phEnd ? '۲۴ ساعته' : 'از ' + toFa(phStart) + ' تا ' + toFa(phEnd);
  const text = [
    '⏱ <b>زمان‌بندی انتشار</b>',
    '',
    'وضعیت انتشار خودکار: ' + (on ? '✅ فعال' : '❌ غیرفعال'),
    'فاصله انتشار: ' + toFa(publishIntervalMinutes(s)) + ' دقیقه',
    'آخرین انتشار: ' + fmtTime(s.last_publish_at),
    on ? 'انتشار بعدی: ' + fmtTime(nextAt) : null,
    '',
    '⏰ ساعات مجاز انتشار (به وقت تهران): ' + hoursTxt,
    '🛑 وضعیت صف: ' + (s.queue_paused === 'true' ? '⏸ متوقف' : '▶️ فعال'),
    '',
    '🔄 جمع‌آوری خودکار منابع: هر ' + toFa(collectInt) + ' دقیقه',
    'آخرین جمع‌آوری: ' + fmtTime(s.last_collect_at),
    '',
    '💡 زمان‌بندی در D1 ذخیره می‌شود و پس از اجرای مجدد Worker نیز پایدار است.',
    '💡 برای برداشتن محدودیت ساعتی، هر دو ساعت را ۰ کنید.',
  ]
    .filter((x) => x !== null)
    .join('\n');
  const keyboard = [
    [btn(on ? '⏸ توقف انتشار' : '▶️ شروع انتشار', on ? 'schstop' : 'schstart'), btn('⏱ فاصله انتشار', 'schint')],
    [btn('🌅 ساعت شروع', 'phstart'), btn('🌙 ساعت پایان', 'phend')],
    [btn('📅 ارسال بعدی', 'schnext'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenManual(env) {
  const pendingRow = await env.DB.prepare(
    'SELECT COUNT(*) AS c FROM proxies WHERE status = \'pending\''
  ).first();
  const text = [
    '🚀 <b>ارسال دستی</b>',
    '',
    '📥 پروکسی‌های در صف: ' + toFa((pendingRow && pendingRow.c) || 0),
    '',
    '• ارسال دستی از همان صف ترتیبی استفاده می‌کند (اولین پروکسی منتظر).',
    '• روی زمان‌بندی انتشار خودکار تأثیری ندارد.',
    '• پروکسی ارسال‌شده مجدداً ارسال نمی‌شود.',
  ].join('\n');
  const keyboard = [
    [btn('🚀 ارسال بعدی', 'mansend'), btn('👁 پیش‌نمایش', 'manprev')],
    [btn('📢 ارسال تبلیغ', 'manads'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenStats(env) {
  const s = await loadSettings(env);
  const r = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM sources) AS sources_total,
       (SELECT COUNT(*) FROM sources WHERE is_active = 1) AS sources_active,
       (SELECT COUNT(*) FROM sources WHERE last_error IS NOT NULL AND last_error != '') AS sources_error,
       (SELECT COUNT(*) FROM proxies) AS proxies_total,
       (SELECT COUNT(*) FROM proxies WHERE status = 'pending') AS proxies_pending,
       (SELECT COUNT(*) FROM proxies WHERE status = 'sending') AS proxies_sending,
       (SELECT COUNT(*) FROM proxies WHERE status = 'sent') AS proxies_sent,
       (SELECT COUNT(*) FROM proxies WHERE status = 'failed') AS proxies_failed,
       (SELECT COUNT(*) FROM proxies WHERE status = 'unknown') AS proxies_unknown,
       (SELECT COUNT(*) FROM deliveries) AS deliveries_total,
       (SELECT COUNT(*) FROM deliveries WHERE status = 'failed') AS deliveries_failed,
       (SELECT COUNT(*) FROM deliveries WHERE status = 'unknown') AS deliveries_unknown,
       (SELECT COUNT(*) FROM queue_attempts) AS attempts_total,
       (SELECT COALESCE(SUM(total_parsed), 0) FROM sources) AS all_parsed,
       (SELECT COALESCE(SUM(total_new), 0) FROM sources) AS all_new,
       (SELECT COUNT(*) FROM proxies WHERE first_seen_at >= date('now')) AS new_today,
       (SELECT COUNT(*) FROM proxies WHERE first_seen_at >= date('now','-7 days')) AS new_7d,
       (SELECT COUNT(*) FROM proxies WHERE first_seen_at >= date('now','-30 days')) AS new_30d,
       (SELECT COUNT(*) FROM deliveries WHERE status = 'sent' AND sent_at >= date('now')) AS sent_today,
       (SELECT COUNT(*) FROM deliveries WHERE status = 'sent' AND sent_at >= date('now','-7 days')) AS sent_7d,
       (SELECT COUNT(*) FROM deliveries WHERE status = 'sent' AND sent_at >= date('now','-30 days')) AS sent_30d,
       (SELECT COUNT(*) FROM system_logs WHERE level = 'error' AND created_at >= datetime('now','-1 day')) AS errors_24h,
       (SELECT COUNT(*) FROM system_logs WHERE level = 'error' AND created_at >= datetime('now','-7 days')) AS errors_7d,
       (SELECT CAST(AVG(quality_score) AS INTEGER) FROM proxies) AS avg_quality`
  ).first()) || {};

  const logs = await env.DB.prepare(
    'SELECT level, event, details, created_at FROM system_logs WHERE level IN (\'error\', \'warn\') ORDER BY id DESC LIMIT 5'
  ).all();
  const logLines = (logs.results || []).map(
    (l) => '• ' + fmtTime(l.created_at) + ' — <code>' + escapeHtml(truncate(String(l.event) + ' ' + String(l.details || ''), 90)) + '</code>'
  );

  const phStart = clampInt(s.publish_hours_start, 0, 23, 0);
  const phEnd = clampInt(s.publish_hours_end, 0, 23, 0);
  const hoursTxt = phStart === phEnd ? '۲۴ ساعته' : toFa(phStart) + ' تا ' + toFa(phEnd);

  const chart = await env.DB.prepare(
    `SELECT date(first_seen_at) AS d, COUNT(*) AS c FROM proxies
     WHERE first_seen_at >= date('now', '-6 days') GROUP BY d ORDER BY d ASC`
  ).all();
  const chartRows = chart.results || [];
  let maxC = 1;
  for (const row of chartRows) if (row.c > maxC) maxC = row.c;
  const chartLines = chartRows.map(
    (row) => '📅 ' + toFa(String(row.d).slice(5)) + ' | ' +
      '█'.repeat(Math.max(1, Math.round((row.c / maxC) * 10))) +
      ' ' + toFa(row.c)
  );

  const topRes = await env.DB.prepare(
    'SELECT name, total_new, total_parsed, error_count FROM sources ORDER BY total_new DESC, id ASC LIMIT 5'
  ).all();
  const topLines = (topRes.results || []).map(
    (t) => '• ' + escapeHtml(truncate(t.name, 24)) + ' → ' + toFa(t.total_new || 0) +
      ' جدید از ' + toFa(t.total_parsed || 0) + ' لینک (خطا: ' + toFa(t.error_count || 0) + ')'
  );

  const sentTotal = r.proxies_sent || 0;
  const sentFailed = r.proxies_failed || 0;
  const successRate =
    sentTotal + sentFailed > 0 ? Math.round((sentTotal / (sentTotal + sentFailed)) * 100) : null;

  const text = [
    '📊 <b>آمار و گزارش سیستم</b>',
    '',
    '<b>📡 منابع:</b>',
    '• کل: ' + toFa(r.sources_total || 0) + ' | فعال: ' + toFa(r.sources_active || 0) + ' | دارای خطا: ' + toFa(r.sources_error || 0),
    '',
    '<b>🖥 پروکسی‌ها:</b>',
    '• کل استخراج‌شده: ' + toFa(r.proxies_total || 0),
    '• در صف انتشار: ' + toFa(r.proxies_pending || 0),
    '• در حال ارسال: ' + toFa(r.proxies_sending || 0),
    '• منتشرشده: ' + toFa(sentTotal),
    '• ناموفق (نهایی): ' + toFa(sentFailed),
    '• نامشخص (نیاز به بررسی): ' + toFa(r.proxies_unknown || 0),
    '• میانگین امتیاز کیفیت: ' + (r.avg_quality != null ? toFa(r.avg_quality) + '٪' : '—'),
    '',
    '<b>📥 دریافت (از زمان ارتقا):</b>',
    '• کل لینک‌های معتبر: ' + toFa(r.all_parsed || 0) + ' | پروکسی جدید: ' + toFa(r.all_new || 0) +
      ' | تکراری: ' + toFa(Math.max(0, (r.all_parsed || 0) - (r.all_new || 0))),
    '• امروز: ' + toFa(r.new_today || 0) + ' | ۷ روز: ' + toFa(r.new_7d || 0) + ' | ۳۰ روز: ' + toFa(r.new_30d || 0),
    '',
    '<b>📤 انتشار:</b>',
    '• امروز: ' + toFa(r.sent_today || 0) + ' | ۷ روز: ' + toFa(r.sent_7d || 0) + ' | ۳۰ روز: ' + toFa(r.sent_30d || 0),
    '• کل تلاش‌های ثبت‌شده: ' + toFa(r.attempts_total || 0),
    '• میزان موفقیت (منتشرشده ÷ منتشرشده+ناموفق): ' +
      (successRate != null ? toFa(successRate) + '٪' : '—'),
    '• رکوردهای ارسال: ' + toFa(r.deliveries_total || 0) +
      ' (ناموفق: ' + toFa(r.deliveries_failed || 0) + ' | نامشخص: ' + toFa(r.deliveries_unknown || 0) + ')',
    '',
    '<b>⚠️ خطاها:</b>',
    '• ۲۴ ساعت اخیر: ' + toFa(r.errors_24h || 0) + ' | ۷ روز: ' + toFa(r.errors_7d || 0),
    '',
    '<b>📈 نمودار ۷ روز اخیر (پروکسی جدید در روز):</b>',
    chartLines.length ? chartLines.join('\n') : '• داده‌ای ثبت نشده',
    '',
    '<b>🏆 عملکرد منابع (۵ منبع برتر):</b>',
    topLines.length ? topLines.join('\n') : '• هنوز داده‌ای ثبت نشده',
    '',
    '<b>⏱ زمان‌بندی:</b>',
    '• آخرین انتشار: ' + fmtTime(s.last_publish_at),
    '• انتشار بعدی: ' + (s.auto_publish_enabled === 'true' ? fmtTime(s.next_publish_at) : 'غیرفعال'),
    '• آخرین جمع‌آوری: ' + fmtTime(s.last_collect_at) + ' (هر ' + toFa(clampInt(s.collect_interval_minutes, 5, 1440, DEFAULT_COLLECT_INTERVAL)) + ' دقیقه)',
    '• ساعات مجاز انتشار: ' + hoursTxt,
    '• وضعیت صف: ' + (s.queue_paused === 'true' ? '⏸ متوقف' : '▶️ فعال'),
    '',
    '<b>آخرین رویدادهای خطا:</b>',
    logLines.length ? logLines.join('\n') : '• موردی ثبت نشده',
  ].join('\n');
  const keyboard = [
    [btn('🔄 بروزرسانی', 'stats'), btn('🖥 مانیتور سیستم', 'mon')],
    [btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenGeneral(env) {
  const s = await loadSettings(env);
  const text = [
    '⚙️ <b>تنظیمات عمومی</b>',
    '',
    '📤 ارسال تبلیغ در صف خالی: ' + onOff(s.ad_when_empty),
    '📢 وضعیت تبلیغات: ' + (s.ad_enabled === 'true' ? 'فعال' : 'غیرفعال'),
    '🛑 وضعیت صف انتشار: ' + (s.queue_paused === 'true' ? '⏸ متوقف' : '▶️ فعال'),
    '',
    '📍 کانال مقصد: <code>' + escapeHtml(String(env.CHANNEL_ID || '— تنظیم نشده —')) + '</code>',
    '👤 شناسه مالک: <code>' + escapeHtml(String(env.OWNER_ID || '— تنظیم نشده —')) + '</code>',
    '',
    '💡 کانال مقصد و شناسه مالک از متغیرهای محیطی (CHANNEL_ID و OWNER_ID) خوانده می‌شوند.',
    '🏷 نسخه سیستم: <code>' + APP_VERSION + '</code>',
  ].join('\n');
  const keyboard = [
    [btn('📤 تبلیغ صف خالی ' + onOff(s.ad_when_empty), 'genadl'), btn('🧪 تست کانال', 'gentest')],
    [btn('🧹 پاک‌سازی و نگهداری', 'clean'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenQueue(env) {
  const s = await loadSettings(env);
  const r = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM proxies WHERE status = 'pending') AS pending,
       (SELECT COUNT(*) FROM proxies WHERE status = 'sending') AS sending,
       (SELECT COUNT(*) FROM proxies WHERE status = 'sent') AS sent,
       (SELECT COUNT(*) FROM proxies WHERE status = 'failed') AS failed,
       (SELECT COUNT(*) FROM proxies WHERE status = 'unknown') AS unknown,
       (SELECT COUNT(*) FROM proxies) AS total`
  ).first()) || {};
  const paused = s.queue_paused === 'true';
  const stuck = await env.DB.prepare(
    `SELECT COUNT(*) AS c FROM proxies
     WHERE status = 'sending' AND (sending_since IS NULL OR sending_since <= ?)`
  )
    .bind(Date.now() - STUCK_SENDING_MS)
    .first();
  const stuckCount = (stuck && stuck.c) || 0;
  const modeTxt = s.selection_mode === 'newest' ? 'جدیدترین' : 'ترتیبی (FIFO)';
  const cap = clampInt(s.queue_max_capacity, 0, 1000000, 0);
  const gate = s.publish_require_test === 'true';

  const text = [
    '🗂 <b>مدیریت پروکسی‌ها و صف</b>',
    '',
    'وضعیت صف: ' + (paused ? '⏸ متوقف' : '▶️ فعال'),
    'حالت انتخاب: ' + modeTxt,
    'ظرفیت صف: ' + (cap > 0 ? toFa(cap) + ' مورد' : 'نامحدود'),
    'گیت انتشار (فقط تست‌شده موفق): ' + (gate ? '✅ فعال' : '❌ غیرفعال'),
    '',
    '• کل پروکسی‌ها: ' + toFa(r.total || 0),
    '• در انتظار ارسال: ' + toFa(r.pending || 0),
    '• در حال ارسال: ' + toFa(r.sending || 0) + (stuckCount ? ' (⚠️ ' + toFa(stuckCount) + ' گیرکرده)' : ''),
    '• منتشرشده: ' + toFa(r.sent || 0),
    '• ناموفق (قطعی): ' + toFa(r.failed || 0),
    '• نامشخص: ' + toFa(r.unknown || 0),
    '',
    '💡 «توقف صف» انتشار خودکار را متوقف می‌کند؛ ارسال دستی همچنان کار می‌کند.',
    '💡 موارد گیرکرده خودکار به «نامشخص» منتقل می‌شوند و دوباره ارسال نمی‌شوند.',
    '💡 در حالت ترتیبی (پیش‌فرض)، ترتیب انتشار بدون اجازه شما تغییر نمی‌کند.',
  ].join('\n');
  const keyboard = [
    [btn(paused ? '▶️ ادامه صف' : '⏸ توقف صف', 'queuetgl'), btn('🔀 حالت: ' + modeTxt, 'qmode')],
    [btn('📋 لیست صف', 'qlist', 'pending:1'), btn('❓ لیست نامشخص‌ها', 'qlist', 'unknown:1')],
    [btn('❌ لیست ناموفق‌ها', 'qlist', 'failed:1'), btn('🩺 سلامت پروکسی‌ها', 'health')],
    [btn('⚙️ ظرفیت صف', 'qcap'), btn('🧹 حذف منتشرشده‌ها', 'queuedelsent')],
    [btn('♻️ بازگشت ناموفق‌ها', 'queuereq'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenHealth(env) {
  const s = await loadSettings(env);
  const r = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM proxies) AS total,
       (SELECT COUNT(*) FROM proxies WHERE validity = 'structurally_valid') AS sv,
       (SELECT COUNT(*) FROM proxies WHERE validity = 'reachable') AS ok,
       (SELECT COUNT(*) FROM proxies WHERE validity = 'unreachable') AS fail,
       (SELECT COUNT(*) FROM proxies WHERE check_result LIKE 'unsupported:%') AS unsup,
       (SELECT COUNT(*) FROM proxies WHERE validity = 'untested' AND (check_result IS NULL OR check_result NOT LIKE 'unsupported:%')) AS untested,
       (SELECT CAST(AVG(quality_score) AS INTEGER) FROM proxies) AS avg_score,
       (SELECT COUNT(*) FROM proxies WHERE last_seen_at < datetime('now', '-30 days')) AS stale`
  ).first()) || {};
  const auto = s.auto_check_enabled === 'true';
  const gate = s.publish_require_test === 'true';

  const text = [
    '🩺 <b>سلامت پروکسی‌ها</b>',
    '',
    'توزیع وضعیت اعتبار (از ' + toFa(r.total || 0) + ' پروکسی):',
    '• 🧩 معتبر ساختاری (تست نشده): ' + toFa(r.sv || 0),
    '• ✅ تست اتصال موفق: ' + toFa(r.ok || 0),
    '• ❌ تست اتصال ناموفق: ' + toFa(r.fail || 0),
    '• ⛔️ تست ممکن نیست: ' + toFa(r.unsup || 0),
    '• ❔ بررسی نشده (قدیمی): ' + toFa(r.untested || 0),
    '',
    '• میانگین امتیاز کیفیت: ' + (r.avg_score != null ? toFa(r.avg_score) + '٪' : '—'),
    '• پروکسی‌های قدیمی (بیش از ۳۰ روز دیده نشده): ' + toFa(r.stale || 0),
    '',
    '⚙️ تست خودکار در Cron: ' + (auto ? '✅ فعال (حداکثر ' + toFa(AUTO_CHECK_PER_RUN) + ' مورد در هر اجرا)' : '❌ غیرفعال'),
    '🚦 گیت انتشار (فقط تست‌شده موفق): ' + (gate ? '✅ فعال' : '❌ غیرفعال'),
    '',
    '⚠️ <b>نکته مهم:</b> تست اتصال در سطح TCP است (برقراری اتصال به سرور:پورت)؛',
    'اعتبار پروتکل MTProto یا کارکرد واقعی پروکسی را تضمین نمی‌کند.',
    '«معتبر ساختاری» فقط یعنی Server/Port/Secret شکل درستی دارند.',
    'طبق مستندات رسمی Cloudflare، پورت ۲۵ و IPهای خصوصی/داخلی قابل تست نیستند.',
  ].join('\n');
  const keyboard = [
    [btn('🧪 تست ' + toFa(MANUAL_CHECK_BATCH) + ' مورد بعدی', 'hlthchk'), btn('🔄 تست خودکار ' + (auto ? '✅' : '❌'), 'hlthatgl')],
    [btn('🚦 گیت انتشار ' + (gate ? '✅' : '❌'), 'hlthgtgl'), btn('⬅️ بازگشت', 'queue')],
  ];
  return { text: text, keyboard: keyboard };
}

const QUEUE_LIST_STATUSES = ['pending', 'unknown', 'failed'];
async function screenProxyList(env, status, page) {
  const st = QUEUE_LIST_STATUSES.indexOf(status) !== -1 ? status : 'pending';
  const titles = {
    pending: '📋 لیست صف انتشار',
    unknown: '❓ لیست موارد نامشخص',
    failed: '❌ لیست موارد ناموفق',
  };
  const totalRow = await env.DB.prepare(
    'SELECT COUNT(*) AS c FROM proxies WHERE status = ?'
  ).bind(st).first();
  const total = (totalRow && totalRow.c) || 0;
  const pageCount = Math.max(1, Math.ceil(total / QUEUE_PAGE_SIZE));
  const p = clampInt(page, 1, pageCount, 1);
  const res = await env.DB.prepare(
    `SELECT id, server, port, validity, quality_score FROM proxies
     WHERE status = ? ORDER BY id ASC LIMIT ? OFFSET ?`
  )
    .bind(st, QUEUE_PAGE_SIZE, (p - 1) * QUEUE_PAGE_SIZE)
    .all();
  const list = res.results || [];

  const badge = (q) => (q >= 70 ? '🟢' : q >= 40 ? '🟡' : '🔴');
  const lines = [
    titles[st] + ' — صفحه ' + toFa(p) + ' از ' + toFa(pageCount) + ' (' + toFa(total) + ' مورد)',
    '',
  ];
  if (!list.length) lines.push('موردی یافت نشد.');

  const keyboard = [];
  list.forEach((row) => {
    keyboard.push([
      btn(
        badge(row.quality_score || 0) + ' ' + truncate(row.server, 24) + ':' + toFa(row.port),
        'qp',
        row.id
      ),
    ]);
  });
  if (pageCount > 1) {
    const navRow = [];
    if (p > 1) navRow.push(btn('◀️ قبلی', 'qlist', st + ':' + (p - 1)));
    navRow.push(btn('📄 ' + toFa(p) + '/' + toFa(pageCount), 'qlist', st + ':' + p));
    if (p < pageCount) navRow.push(btn('بعدی ▶️', 'qlist', st + ':' + (p + 1)));
    keyboard.push(navRow);
  }
  keyboard.push([btn('⬅️ بازگشت', 'queue')]);
  return { text: lines.join('\n'), keyboard: keyboard };
}

async function screenProxyDetail(env, proxyId) {
  const p = await env.DB.prepare('SELECT * FROM proxies WHERE id = ?').bind(proxyId).first();
  if (!p) {
    return { text: '⚠️ پروکسی یافت نشد.', keyboard: [[btn('⬅️ بازگشت', 'queue')]] };
  }
  const attempts = await env.DB.prepare(
    'SELECT attempt_no, status, error, created_at FROM queue_attempts WHERE proxy_id = ? ORDER BY id DESC LIMIT 5'
  )
    .bind(proxyId)
    .all();
  const attemptLines = (attempts.results || []).map(
    (a) => '• ' + toFa(a.attempt_no) + ') ' + fmtTime(a.created_at) + ' — ' +
      (a.status === 'sent' ? '✅' : a.status === 'unknown' ? '❓' : '❌') +
      (a.error ? ' <code>' + escapeHtml(truncate(a.error, 60)) + '</code>' : '')
  );

  const statusLabels = {
    pending: '📥 در صف انتشار',
    sending: '📤 در حال ارسال',
    sent: '✅ منتشرشده',
    failed: '❌ ناموفق (قطعی)',
    unknown: '❓ نامشخص',
  };
  const text = [
    '🖥 <b>جزئیات پروکسی #' + toFa(p.id) + '</b>',
    '',
    '🖥 سرور: <code>' + escapeHtml(String(p.server)) + '</code>',
    '🔌 پورت: <code>' + toFa(p.port) + '</code>',
    '🔑 سکرت: <code>' + escapeHtml(truncate(String(p.secret), 22)) + '</code>',
    '',
    '📤 وضعیت انتشار: ' + (statusLabels[p.status] || p.status),
    '🔢 دفعات تلاش: ' + toFa(p.attempts || 0) + ' (حداکثر ' + toFa(MAX_SEND_ATTEMPTS) + ')',
    '',
    '🩺 اعتبار: ' + validityLabel(p.validity),
    '🕐 آخرین تست: ' + (p.last_check_at ? fmtTime(p.last_check_at) : '—'),
    p.check_result ? '🔎 نتیجه آخرین تست: <code>' + escapeHtml(truncate(String(p.check_result), 80)) + '</code>' : null,
    '✅ تست‌های موفق: ' + toFa(p.ok_checks || 0) + ' | ❌ ناموفق: ' + toFa(p.fail_checks || 0),
    '⭐️ امتیاز کیفیت: ' + toFa(p.quality_score || 0) + '٪',
    '👁 اولین دیدن: ' + fmtTime(p.first_seen_at),
    '👁 آخرین دیدن: ' + fmtTime(p.last_seen_at),
    '',
    '<b>آخرین تلاش‌های انتشار:</b>',
    attemptLines.length ? attemptLines.join('\n') : '• تلاشی ثبت نشده',
  ].filter((x) => x !== null).join('\n');

  const keyboard = [
    [btn('🧪 تست اتصال', 'qptest', p.id)],
  ];
  if (p.status === 'failed' || p.status === 'unknown') {
    keyboard.push([btn('🔁 بازگشت به صف', 'qpreq', p.id)]);
  }
  keyboard.push([btn('🗑 حذف پروکسی', 'qpdel', p.id), btn('⬅️ بازگشت', 'queue')]);
  return { text: text, keyboard: keyboard };
}

async function screenMonitor(env) {
  const s = await loadSettings(env);
  const now = Date.now();

  let d1Status = '❓ نامشخص';
  try {
    await env.DB.prepare('SELECT 1 AS ok').first();
    d1Status = '✅ آنلاین';
  } catch (e) {
    d1Status = '❌ خطا';
  }

  let tgStatus = '❓ نامشخص';
  let botName = '—';
  if (env.BOT_TOKEN) {
    try {
      const me = await tgCall(env, 'getMe', {});
      botName = me && me.username ? '@' + me.username : '—';
      tgStatus = '✅ آنلاین';
    } catch (e) {
      tgStatus = '❌ خطا';
    }
  } else {
    tgStatus = '❌ تنظیم نشده';
  }

  let whStatus = '❓ نامشخص';
  let whNote = '—';
  if (env.BOT_TOKEN) {
    try {
      const info = await tgCall(env, 'getWebhookInfo', {});
      const origin = await getSetting(env, 'worker_origin', null);
      const target = origin ? origin.replace(/\/+$/, '') + WEBHOOK_PATH : null;
      const pending = (info && info.pending_update_count) || 0;
      if (info && info.last_error_message) {
        whStatus = '⚠️ هشدار';
        whNote = escapeHtml(truncate(String(info.last_error_message), 80));
      } else if (info && info.url && target && info.url === target) {
        whStatus = pending > 100 ? '⚠️ هشدار' : '✅ سالم';
        whNote = pending > 100 ? 'انباشت ' + toFa(pending) + ' آپدیت پردازش‌نشده' : 'ثبت‌شده و بدون خطا';
      } else if (info && info.url) {
        whStatus = '⚠️ هشدار';
        whNote = 'آدرس ثبت‌شده با این Worker یکی نیست';
      } else {
        whStatus = '❌ ثبت نشده';
        whNote = 'وب‌هوک تنظیم نشده است';
      }
    } catch (e) {
      whStatus = '❌ خطا';
      whNote = escapeHtml(truncate(String((e && e.message) || ''), 60));
    }
  }

  const lastCron = parseInt(s.last_cron_at || '0', 10) || 0;
  let cronStatus = '❓ نامشخص';
  let cronNote = 'هنوز اجرایی ثبت نشده است';
  if (lastCron > 0) {
    const age = now - lastCron;
    cronNote = 'آخرین اجرا: ' + fmtTime(lastCron);
    if (age < 3 * 60 * 1000) cronStatus = '✅ فعال';
    else if (age < 15 * 60 * 1000) cronStatus = '⚠️ هشدار';
    else cronStatus = '❌ قطع';
  }

  const r = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM proxies) AS proxies_total,
       (SELECT COUNT(*) FROM proxies WHERE status = 'pending') AS pending,
       (SELECT COUNT(*) FROM sources WHERE is_active = 1) AS sources_active,
       (SELECT COUNT(*) FROM system_logs WHERE level = 'error' AND created_at >= datetime('now','-1 day')) AS errors_24h`
  ).first()) || {};
  const lastErrors = await env.DB.prepare(
    "SELECT event, details, created_at FROM system_logs WHERE level = 'error' ORDER BY id DESC LIMIT 3"
  ).all();
  const errLines = (lastErrors.results || []).map(
    (l) => '• ' + fmtTime(l.created_at) + ' — <code>' + escapeHtml(truncate(String(l.event), 40)) + '</code>'
  );
  const lastBackup = await env.DB.prepare(
    'SELECT kind, size_bytes, created_at FROM backups ORDER BY id DESC LIMIT 1'
  ).first();

  const text = [
    '🖥 <b>مانیتور سیستم</b>',
    '',
    '<b>وضعیت اجزا:</b>',
    '• اجرای Worker: ✅ در حال اجرا',
    '• دیتابیس D1: ' + d1Status,
    '• Telegram Bot API: ' + tgStatus + (botName !== '—' ? ' (' + botName + ')' : ''),
    '• Webhook: ' + whStatus + '\n  ↳ ' + whNote,
    '• Cron Trigger: ' + cronStatus + '\n  ↳ ' + cronNote,
    '',
    '<b>آخرین عملیات:</b>',
    '• جمع‌آوری: ' + fmtTime(s.last_collect_at),
    '• انتشار: ' + fmtTime(s.last_publish_at),
    '• پاک‌سازی خودکار: ' + fmtTime(s.last_cleanup_at),
    '',
    '<b>وضعیت کلی:</b>',
    '• پروکسی‌ها: ' + toFa(r.proxies_total || 0) + ' | در صف: ' + toFa(r.pending || 0),
    '• منابع فعال: ' + toFa(r.sources_active || 0),
    '• خطاهای ۲۴ ساعت اخیر: ' + toFa(r.errors_24h || 0),
    '• آخرین بکاپ: ' + (lastBackup ? fmtTime(lastBackup.created_at) + ' (' + toFa(lastBackup.size_bytes || 0) + ' بایت)' : '—'),
    '',
    '<b>آخرین خطاها:</b>',
    errLines.length ? errLines.join('\n') : '• موردی ثبت نشده',
    '',
    '💡 وضعیت‌ها فقط از داده‌های واقعی خوانده می‌شوند؛ در نبود اطلاعات، «نامشخص» نمایش داده می‌شود.',
  ].join('\n');
  const keyboard = [
    [btn('🔄 بروزرسانی', 'mon'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenChannels(env) {
  const s = await loadSettings(env);
  const mc = s.multichannel_enabled === 'true';
  const res = await env.DB.prepare('SELECT * FROM channels ORDER BY id ASC').all();
  const list = res.results || [];
  const stats = await env.DB.prepare(
    "SELECT channel_id, COUNT(*) AS c FROM deliveries WHERE status = 'sent' GROUP BY channel_id"
  ).all();
  const sentMap = {};
  for (const row of stats.results || []) sentMap[String(row.channel_id)] = row.c;

  const lines = [
    '📢 <b>مدیریت کانال‌ها</b>',
    '',
    'انتشار چندکاناله: ' + (mc ? '✅ فعال (هر پروکسی به همه کانال‌های فعال می‌رود)' : '❌ غیرفعال (فقط کانال پیش‌فرض)'),
    'تعداد کانال‌های ثبت‌شده: ' + toFa(list.length) + ' (سقف ' + toFa(MAX_CHANNELS) + ')',
    '',
  ];
  if (!list.length) lines.push('کانالی ثبت نشده — کانال پیش‌فرض از متغیر CHANNEL_ID استفاده می‌شود.');
  if (!mc) {
    lines.push('💡 با فعال کردن حالت چندکاناله، هر پروکسی یک‌بار در هر کانال فعال منتشر می‌شود.');
    lines.push('💡 در حالت تک‌کاناله، عملکرد دقیقاً مثل قبل از کانال پیش‌فرض (CHANNEL_ID) است.');
    lines.push('');
  }

  const keyboard = [];
  for (const c of list) {
    const sent = sentMap[String(c.channel_id)] || 0;
    keyboard.push([
      btn(
        (c.is_active === 1 ? '🟢 ' : '🔴 ') + truncate(c.title || c.channel_id, 24) + ' (' + toFa(sent) + ')',
        'ch',
        c.id
      ),
    ]);
  }
  keyboard.push([btn('➕ افزودن کانال', 'chadd'), btn('🔀 چندکاناله ' + (mc ? '✅' : '❌'), 'chmctgl')]);
  keyboard.push([btn('⬅️ بازگشت', 'panel')]);
  return { text: lines.join('\n'), keyboard: keyboard };
}

async function screenChannel(env, channelId) {
  const c = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(channelId).first();
  if (!c) {
    return { text: '⚠️ کانال یافت نشد.', keyboard: [[btn('⬅️ بازگشت', 'chs')]] };
  }
  let tplName = 'پیش‌فرض (قالب فعال)';
  if (c.template_id) {
    const t = await env.DB.prepare('SELECT name FROM message_templates WHERE id = ?').bind(c.template_id).first();
    if (t) tplName = '«' + truncate(t.name, 30) + '»';
  }
  const stats = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM deliveries WHERE channel_id = ? AND status = 'sent') AS sent,
       (SELECT COUNT(*) FROM deliveries WHERE channel_id = ? AND status = 'failed') AS failed`
  ).bind(String(c.channel_id), String(c.channel_id)).first()) || {};

  const text = [
    '📢 <b>کانال: ' + escapeHtml(truncate(c.title || c.channel_id, 50)) + '</b>',
    '',
    '🆔 شناسه: <code>' + escapeHtml(String(c.channel_id)) + '</code>',
    '🔘 وضعیت: ' + (c.is_active === 1 ? '🟢 فعال' : '🔴 غیرفعال'),
    '📝 قالب اختصاصی: ' + tplName,
    '📤 منتشرشده: ' + toFa(stats.sent || 0) + ' | ناموفق: ' + toFa(stats.failed || 0),
  ].join('\n');
  const keyboard = [
    [btn(c.is_active === 1 ? '🔴 غیرفعال' : '🟢 فعال', 'chtgl', c.id), btn('✏️ عنوان', 'cht', c.id)],
    [btn('📝 قالب', 'chtpl', c.id), btn('🧪 تست ارسال', 'chtest', c.id)],
    [btn('🗑 حذف', 'chdel', c.id), btn('⬅️ بازگشت', 'chs')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenChannelTemplate(env, channelId) {
  const c = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(channelId).first();
  if (!c) {
    return { text: '⚠️ کانال یافت نشد.', keyboard: [[btn('⬅️ بازگشت', 'chs')]] };
  }
  const res = await env.DB.prepare(
    "SELECT id, name, is_active FROM message_templates WHERE kind = 'proxy' ORDER BY id ASC"
  ).all();
  const list = res.results || [];
  const lines = [
    '📝 <b>قالب اختصاصی کانال</b>',
    '',
    'کانال: ' + escapeHtml(truncate(c.title || c.channel_id, 40)),
    'قالب فعلی: ' + (c.template_id ? '—' : 'پیش‌فرض (قالب فعال)'),
    '',
    'قالب موردنظر را انتخاب کنید:',
  ];
  const keyboard = [];
  if (c.template_id) {
    keyboard.push([btn('↩️ پیش‌فرض (قالب فعال)', 'chtplx', c.id)]);
  }
  for (const t of list) {
    keyboard.push([
      btn((c.template_id === t.id ? '✅ ' : '📄 ') + truncate(t.name, 30), 'chtpls', c.id + '.' + t.id),
    ]);
  }
  keyboard.push([btn('⬅️ بازگشت', 'ch', c.id)]);
  return { text: lines.join('\n'), keyboard: keyboard };
}

async function screenCleanup(env) {
  const s = await loadSettings(env);
  const counts = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM system_logs) AS logs,
       (SELECT COUNT(*) FROM queue_attempts) AS attempts,
       (SELECT COUNT(*) FROM proxy_checks) AS checks,
       (SELECT COUNT(*) FROM processed_updates) AS updates,
       (SELECT COUNT(*) FROM backups) AS backups`
  ).first()) || {};
  const proxyDays = clampInt(s.proxy_retention_days, 0, 3650, 0);

  const text = [
    '🧹 <b>پاک‌سازی و نگهداری</b>',
    '',
    '<b>تنظیمات مدت نگهداری:</b>',
    '• لاگ‌ها: ' + toFa(clampInt(s.log_retention_days, 1, 365, 7)) + ' روز',
    '• تاریخچه تلاش‌ها و تست‌ها: ' + toFa(clampInt(s.attempts_retention_days, 1, 365, 30)) + ' روز',
    '• پروکسی‌های قدیمی (منتشرشده/ناموفق): ' + (proxyDays > 0 ? toFa(proxyDays) + ' روز' : 'هرگز حذف نمی‌شوند'),
    '• سوابق بکاپ: ' + toFa(clampInt(s.backups_retention_days, 1, 365, 30)) + ' روز',
    '',
    '<b>حجم فعلی جداول:</b>',
    '• لاگ‌ها: ' + toFa(counts.logs || 0),
    '• تلاش‌های انتشار: ' + toFa(counts.attempts || 0),
    '• تاریخچه تست اتصال: ' + toFa(counts.checks || 0),
    '• سابقه آپدیت‌ها: ' + toFa(counts.updates || 0),
    '• سوابق بکاپ: ' + toFa(counts.backups || 0),
    '',
    '💡 پاک‌سازی خودکار هر ۲۴ ساعت در Cron اجرا می‌شود.',
    '💡 تنظیمات، منابع، قالب‌ها، پروکسی‌های صف و موارد نامشخص هرگز حذف نمی‌شوند.',
  ].join('\n');
  const keyboard = [
    [btn('🧹 اجرای پاک‌سازی', 'cleanrun'), btn('📅 لاگ‌ها', 'setret', 'log')],
    [btn('🔁 تلاش‌ها', 'setret', 'att'), btn('🗄 پروکسی‌ها', 'setret', 'proxy')],
    [btn('💾 بکاپ‌ها', 'setret', 'bkp'), btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenNotify(env) {
  const rows = await env.DB.prepare('SELECT key, enabled FROM notification_settings ORDER BY key ASC').all();
  const map = {};
  for (const row of rows.results || []) map[row.key] = row.enabled === 1;
  const labels = {};
  for (const pair of NOTIFY_EVENTS) labels[pair[0]] = pair[1];

  const text = [
    '🔔 <b>تنظیمات اعلان‌ها</b>',
    '',
    'اعلان‌ها به گفت‌وگوی خصوصی مالک ارسال می‌شوند.',
    'برای جلوگیری از اسپم، هر رویداد حداکثر یک اعلان در هر ۱۵ دقیقه و ۳ اعلان در ساعت ارسال می‌کند.',
    '',
    'برای فعال/غیرفعال کردن هر رویداد، روی آن بزنید:',
  ].join('\n');

  const keyboard = [];
  const keys = NOTIFY_EVENTS.map((pair) => pair[0]);
  for (let i = 0; i < keys.length; i += 2) {
    const row = [];
    for (let j = i; j < i + 2 && j < keys.length; j++) {
      const k = keys[j];
      row.push(btn((map[k] !== false ? '✅ ' : '❌ ') + (labels[k] || k), 'ntftgl', k));
    }
    keyboard.push(row);
  }
  keyboard.push([btn('⬅️ بازگشت', 'panel')]);
  return { text: text, keyboard: keyboard };
}

async function screenBackup(env) {
  const last = await env.DB.prepare(
    'SELECT kind, size_bytes, created_at FROM backups ORDER BY id DESC LIMIT 3'
  ).all();
  const text = [
    '💾 <b>بکاپ و بازیابی</b>',
    '',
    '📦 بکاپ شامل: منابع، تنظیمات، قالب‌های پیام، تنظیمات اعلان، پروکسی‌ها (تا ' + toFa(MAX_BACKUP_PROXIES) + ' مورد) و تاریخچه ارسال (تا ' + toFa(MAX_BACKUP_DELIVERIES) + ' مورد) است.',
    '',
    '⚠️ بازیابی، تنظیمات/منابع/قالب‌ها/اعلان‌ها را با فایل بازنویسی می‌کند.',
    '✔️ پروکسی‌های موجود حذف نمی‌شوند و وضعیت «منتشرشده» آن‌ها تغییر نمی‌کند.',
    'ℹ️ تاریخچه ارسال فقط داخل فایل بکاپ حفظ می‌شود و به دیتابیس برنمی‌گردد.',
  ];
  const hist = last.results || [];
  if (hist.length) {
    text.push('', '<b>آخرین بکاپ‌ها:</b>');
    for (const b of hist) {
      const kindTxt = b.kind === 'manual' ? '📦 دستی' : b.kind === 'restore' ? '♻️ بازیابی' : '🤖 خودکار';
      text.push('• ' + fmtTime(b.created_at) + ' — ' + kindTxt + ' (' + toFa(b.size_bytes || 0) + ' بایت)');
    }
  }
  const keyboard = [
    [btn('📦 دریافت فایل بکاپ', 'bkpget'), btn('♻️ بازیابی از فایل', 'bkprestore')],
    [btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text.join('\n'), keyboard: keyboard };
}

async function screenLogs(env) {
  const counts = (await env.DB.prepare(
    `SELECT
       (SELECT COUNT(*) FROM system_logs) AS total,
       (SELECT COUNT(*) FROM system_logs WHERE level = 'error') AS errors,
       (SELECT COUNT(*) FROM system_logs WHERE level = 'warn') AS warns`
  ).first()) || {};
  const logs = await env.DB.prepare(
    'SELECT level, event, details, created_at FROM system_logs ORDER BY id DESC LIMIT 8'
  ).all();

  const levelIcon = (lv) => (lv === 'error' ? '🔴' : lv === 'warn' ? '🟡' : '🔵');
  const logLines = (logs.results || []).map(
    (l) =>
      levelIcon(l.level) + ' <code>' + fmtTime(l.created_at) + '</code> — ' +
      escapeHtml(truncate(String(l.event) + (l.details ? ' ' + l.details : ''), 80))
  );

  const text = [
    '📜 <b>لاگ‌های سیستم</b>',
    '',
    '• کل: ' + toFa(counts.total || 0) + ' | خطا: ' + toFa(counts.errors || 0) + ' | هشدار: ' + toFa(counts.warns || 0),
    '',
    '<b>آخرین رویدادها:</b>',
    logLines.length ? logLines.join('\n') : '• موردی ثبت نشده',
    '',
    '💡 لاگ‌های قدیمی‌تر از ۷ روز به‌صورت خودکار پاک می‌شوند.',
  ].join('\n');
  const keyboard = [
    [btn('🔄 بروزرسانی', 'logs'), btn('🧹 پاک‌سازی قدیمی‌ها', 'genclean')],
    [btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function screenHelp(env) {
  const text = [
    '📚 <b>راهنمای ربات مدیریت MTProto</b>',
    '',
    '<b>دستورات:</b>',
    '• /start یا /panel — نمایش پنل اصلی',
    '• /setup — راه‌اندازی/به‌روزرسانی دیتابیس (تکرارپذیر)',
    '• /cancel — لغو عملیات در انتظار ورودی',
    '• /help — همین راهنما',
    '',
    '<b>بخش‌های پنل:</b>',
    '• 📡 منابع — افزودن/ویرایش/تست/اولویت منابع + صفحه‌بندی و جست‌وجو',
    '• 📝 قالب پیام — قالب فعال، فیلدها، دکمه‌ها و مدیریت همه قالب‌ها',
    '• 📢 تبلیغات — سیستم تبلیغاتی مستقل',
    '• ⏱ زمان‌بندی — فاصله انتشار و ساعات مجاز',
    '• 🚀 ارسال دستی — ارسال فوری از صف',
    '• 📊 آمار — گزارش کامل + نمودار ۷ روز اخیر',
    '• 🗂 پروکسی‌ها و صف — توقف/ادامه، لیست‌ها، سلامت و مدیریت تک‌تک آیتم‌ها',
    '• 🖥 مانیتور — وضعیت واقعی Worker، D1، Bot API، Webhook و Cron',
    '• 📢 کانال‌ها — مدیریت چند کانال و قالب اختصاصی هر کانال',
    '• 🔔 اعلان‌ها — فعال/غیرفعال کردن اعلان هر رویداد',
    '• 💾 بکاپ و بازیابی — فایل JSON کامل سیستم',
    '• 📜 لاگ‌ها — آخرین رویدادهای ثبت‌شده',
    '',
    '<b>وضعیت‌های اعتبار پروکسی:</b>',
    '• 🧩 معتبر ساختاری — Server/Port/Secret شکل درست دارند (سالم بودن تضمین نمی‌شود)',
    '• ✅ تست اتصال موفق — اتصال TCP به سرور برقرار شد (سطح TCP، نه پروتکل MTProto)',
    '• ❌ تست اتصال ناموفق — اتصال TCP برقرار نشد',
    '• ⛔️ تست ممکن نیست — پورت ۲۵ یا مقصد غیرقابل تست',
    '• ❔ بررسی نشده — رکورد قدیمی بدون ارزیابی',
    '',
    '<b>Placeholders قالب پیام:</b>',
    '<code>{title}</code> | <code>{server}</code> | <code>{port}</code> | <code>{secret}</code>',
    '',
    '<b>نکته‌ها:</b>',
    '• انتشار خودکار و دستی هر دو از یک صف واحد استفاده می‌کنند (پیش‌فرض: ترتیبی FIFO).',
    '• پروکسی تکراری (سرور + پورت + سکرت یکسان) فقط یک رکورد دارد.',
    '• حذف منبع، پروکسی‌ها و تاریخچه انتشار را حذف نمی‌کند.',
    '• ارسال با نتیجه نامشخص هرگز دوباره تلاش نمی‌شود تا پیام تکراری منتشر نشود.',
    '• جمع‌آوری منابع ادامه‌پذیر است؛ با اتمام بودجه، از همان‌جا ادامه می‌یابد.',
    '• همه زمان‌ها به وقت تهران هستند.',
    '',
    '🔒 این ربات فقط توسط مالک قابل استفاده است.',
  ].join('\n');
  const keyboard = [
    [btn('⬅️ بازگشت', 'panel')],
  ];
  return { text: text, keyboard: keyboard };
}

async function sendPreview(env, chatId, title, templateOverride) {
  const settings = await loadSettings(env);
  const tplRow = await getActiveTemplateRow(env);
  const next = await env.DB.prepare(
    'SELECT server, port, secret FROM proxies WHERE status = \'pending\' ORDER BY id ASC LIMIT 1'
  ).first();
  const proxy = next || { server: 'proxy.example.com', port: 443, secret: 'dd' + '0123456789abcdef'.repeat(2) };
  const templateText = templateOverride != null ? templateOverride : (tplRow ? tplRow.template : '');

  let body = '';
  let adNote = '';
  let adInline = null;
  if (settings.ad_enabled === 'true' && String(settings.ad_text || '').trim()) {
    if (settings.ad_mode === 'separate') {
      adNote = '\n\n————————\n📤 <i>پیام تبلیغاتی جداگانه پس از این پیام:</i>\n' + String(settings.ad_text).trim();
    } else {
      adInline = String(settings.ad_text).trim();
    }
  }
  body = buildProxyMessage(settings, templateText, proxy, adInline);

  const header =
    '👁 <b>' + (title || 'پیش‌نمایش پیام') + '</b>' +
    (next ? '' : ' <i>(مقادیر نمونه — صف خالی است)</i>') +
    '\n————————\n';
  const keyboard = publishKeyboard(settings, proxy);

  try {
    await sendMsg(env, chatId, header + body + adNote, keyboard);
  } catch (e) {
    await sendMsg(
      env,
      chatId,
      '❌ <b>خطا در ساخت پیام</b> (احتمالاً HTML نامعتبر در قالب یا متن تبلیغ):\n<code>' +
        escapeHtml(truncate(String((e && e.message) || e), 250)) +
        '</code>'
    );
  }
}

async function loadInputState(env) {
  const raw = await getSetting(env, 'input_state', null);
  if (!raw) return null;
  try {
    const state = JSON.parse(raw);
    if (state && state.action) return state;
  } catch (e) { /* نامعتبر */ }
  return null;
}

async function setInputState(env, action, data) {
  await setSetting(env, 'input_state', JSON.stringify({ action: action, data: data || null, ts: Date.now() }));
}

async function clearInputState(env) {
  await setSetting(env, 'input_state', '');
}

async function handleOwnerInput(env, chatId, state, text) {
  const action = state.action || '';
  const data = state.data || {};

  if (action === 'add_source_url') {
    const v = await validateSourceUrl(env, text);
    if (!v.ok) {
      await logEvent(env, 'warn', 'source_url_rejected', {
        reason: truncate(String(v.reason).replace(/<[^>]*>/g, ''), 200),
        input: truncate(cleanInvisible(text), 300),
      });
      await sendMsg(env, chatId, '❌ ' + v.reason + '\n\n🔗 دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    const dup = await env.DB.prepare('SELECT id, name FROM sources WHERE url = ?').bind(v.url).first();
    if (dup) {
      await clearInputState(env);
      await sendMsg(env, chatId, '⚠️ این آدرس قبلاً برای منبع «' + escapeHtml(truncate(dup.name, 40)) + '» ثبت شده است.');
      await sendScreen(env, chatId, await screenSources(env, 1));
      return;
    }
    await setInputState(env, 'add_source_name', { url: v.url });
    await sendMsg(
      env,
      chatId,
      '✅ آدرس معتبر است:\n<code>' + escapeHtml(truncate(v.url, 300)) + '</code>\n\n🏷 حالا نام منبع را بفرستید (حداکثر ۶۰ کاراکتر) یا برای نام خودکار /skip بفرستید:'
    );
    return;
  }

  if (action === 'add_source_name') {
    const url = data.url;
    if (!url) {
      await clearInputState(env);
      await sendMsg(env, chatId, '⚠️ خطای داخلی حالت. دوباره تلاش کنید.');
      return;
    }
    let name = text === '/skip' ? '' : cleanText(text, 60);
    if (!name) {
      try {
        name = new URL(url).hostname;
      } catch (e) {
        name = 'منبع ' + new Date().toISOString().slice(0, 10);
      }
    }
    let inserted;
    try {
      inserted = await env.DB.prepare('INSERT INTO sources (name, url) VALUES (?, ?)').bind(name, url).run();
    } catch (e) {
      await clearInputState(env);
      await sendMsg(env, chatId, '⚠️ این آدرس قبلاً ثبت شده یا خطای دیتابیس رخ داد.');
      await sendScreen(env, chatId, await screenSources(env, 1));
      return;
    }
    const newId = inserted.meta ? inserted.meta.last_row_id : null;
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ منبع «' + escapeHtml(name) + '» اضافه شد.\n\n⏳ در حال دریافت آزمایشی...');

    if (newId != null) {
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(newId).first();
      if (src) {
        const r = await collectFromSource(env, src);
        await sendMsg(
          env,
          chatId,
          r.error
            ? '⚠️ نتیجه دریافت: <b>خطا</b>\n<code>' + escapeHtml(truncate(r.error, 250)) + '</code>\n\n💡 منبع ذخیره شد؛ می‌توانید بعداً دوباره تست کنید.'
            : '📥 نتیجه دریافت: ' + toFa(r.parsed) + ' لینک معتبر (' + toFa(r.added) + ' پروکسی جدید)'
        );
      }
    }
    await sendScreen(env, chatId, await screenSources(env, 1));
    return;
  }

  if (action === 'edit_source_url') {
    const id = parseInt(data.id, 10);
    const v = await validateSourceUrl(env, text);
    if (!v.ok) {
      await logEvent(env, 'warn', 'source_url_rejected', {
        reason: truncate(String(v.reason).replace(/<[^>]*>/g, ''), 200),
        input: truncate(cleanInvisible(text), 300),
        source_id: id,
      });
      await sendMsg(env, chatId, '❌ ' + v.reason + '\n\nآدرس جدید را دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    const dup = await env.DB.prepare('SELECT id, name FROM sources WHERE url = ? AND id != ?').bind(v.url, id).first();
    if (dup) {
      await sendMsg(env, chatId, '⚠️ این آدرس برای منبع «' + escapeHtml(truncate(dup.name, 40)) + '» ثبت شده است. آدرس دیگری بفرستید یا /cancel را بزنید.');
      return;
    }
    await env.DB.prepare('UPDATE sources SET url = ?, last_error = NULL WHERE id = ?').bind(v.url, id).run();
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ آدرس منبع به‌روزرسانی شد.');
    await sendScreen(env, chatId, await screenSource(env, id));
    return;
  }

  if (action === 'set_template') {
    const v = validateTemplateText(text);
    if (!v.ok) {
      await sendMsg(env, chatId, '❌ ' + v.reason + '\n\nدوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await saveActiveTemplate(env, v.text);
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ قالب ذخیره شد.\n\n');
    await sendPreview(env, chatId, 'پیش‌نمایش قالب جدید');
    return;
  }

  if (action === 'set_title') {
    const t = cleanText(text, 100);
    if (!t) {
      await sendMsg(env, chatId, '⚠️ متن عنوان خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'title_text', t);
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ متن عنوان ذخیره شد: «' + escapeHtml(truncate(t, 80)) + '»');
    await sendScreen(env, chatId, await screenFields(env));
    return;
  }

  if (action === 'set_connect_btn_text') {
    const t = cleanText(text, 60);
    if (!t) {
      await sendMsg(env, chatId, '⚠️ متن دکمه خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'connect_button_text', t);
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ متن دکمه اتصال ذخیره شد.');
    await sendScreen(env, chatId, await screenButtons(env));
    return;
  }

  if (action === 'set_ad_text') {
    const t = cleanMultiline(text, MAX_AD_LEN);
    if (!t) {
      await sendMsg(env, chatId, '⚠️ متن تبلیغ خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'ad_text', t);
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ متن تبلیغ ذخیره شد.');
    await sendScreen(env, chatId, await screenAds(env));
    return;
  }

  if (action === 'set_ad_link') {
    const v = validateAdLink(text);
    if (!v.ok) {
      await sendMsg(env, chatId, '❌ ' + v.reason + '\n\nلینک را دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'ad_link', v.url);
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ لینک تبلیغ ذخیره شد.');
    await sendScreen(env, chatId, await screenAds(env));
    return;
  }

  if (action === 'set_ad_btn_text') {
    const t = cleanText(text, 60);
    if (!t) {
      await sendMsg(env, chatId, '⚠️ متن دکمه خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'ad_button_text', t);
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ متن دکمه تبلیغ ذخیره شد.');
    await sendScreen(env, chatId, await screenAds(env));
    return;
  }

  if (action === 'set_interval') {
    const n = parseInt(faDigitsToEn(text).replace(/[^0-9]/g, ''), 10);
    if (!Number.isInteger(n) || n < 1 || n > 1440) {
      await sendMsg(env, chatId, '❌ عدد نامعتبر است. عددی بین ۱ تا ۱۴۴۰ (دقیقه) بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'publish_interval_minutes', String(n));
    const s = await loadSettings(env);
    if (s.auto_publish_enabled === 'true') {
      await setSetting(env, 'next_publish_at', String(Date.now() + n * 60 * 1000));
    }
    await clearInputState(env);
    await sendMsg(
      env,
      chatId,
      '✅ فاصله انتشار به ' + toFa(n) + ' دقیقه تغییر کرد.' +
        (s.auto_publish_enabled === 'true' ? '\n📅 انتشار بعدی: ' + fmtTime(Date.now() + n * 60 * 1000) : '')
    );
    await sendScreen(env, chatId, await screenSchedule(env));
    return;
  }

  if (action === 'set_ph_start' || action === 'set_ph_end') {
    const n = parseInt(faDigitsToEn(text).replace(/[^0-9]/g, ''), 10);
    if (!Number.isInteger(n) || n < 0 || n > 23) {
      await sendMsg(env, chatId, '❌ عدد نامعتبر است. عددی بین ۰ تا ۲۳ بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, action === 'set_ph_start' ? 'publish_hours_start' : 'publish_hours_end', String(n));
    await clearInputState(env);
    const s2 = await loadSettings(env);
    const a = clampInt(s2.publish_hours_start, 0, 23, 0);
    const b = clampInt(s2.publish_hours_end, 0, 23, 0);
    await sendMsg(
      env,
      chatId,
      a === b
        ? '✅ محدودیت ساعتی برداشته شد — انتشار ۲۴ ساعته است.'
        : '✅ ساعات مجاز انتشار: از ' + toFa(a) + ' تا ' + toFa(b) + ' (به وقت تهران).'
    );
    await sendScreen(env, chatId, await screenSchedule(env));
    return;
  }

  if (action === 'restore_wait') {
    await sendMsg(env, chatId, '⏳ در انتظار فایل JSON بکاپ هستم — فایل را بفرستید یا /cancel را بزنید.');
    return;
  }
  if (action === 'restore_confirm') {
    await sendMsg(env, chatId, '⏳ روی دکمه «✅ شروع بازیابی» بزنید یا /cancel بفرستید.');
    return;
  }

  if (action === 'src_search') {
    if (text === '/skip' || text === '-') {
      await setSetting(env, 'ui_src_search', '');
      await clearInputState(env);
      await sendMsg(env, chatId, '✖️ جست‌وجو حذف شد.');
      await sendScreen(env, chatId, await screenSources(env, 1));
      return;
    }
    const q = cleanText(text, 40);
    if (!q) {
      await sendMsg(env, chatId, '⚠️ عبارت خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'ui_src_search', q);
    await clearInputState(env);
    await sendScreen(env, chatId, await screenSources(env, 1));
    return;
  }

  if (action === 'set_src_priority') {
    const id = parseInt(data.id, 10);
    const n = parseInt(faDigitsToEn(text).replace(/[^0-9]/g, ''), 10);
    if (!Number.isInteger(n) || n < 0 || n > 100) {
      await sendMsg(env, chatId, '❌ عدد نامعتبر است. عددی بین ۰ تا ۱۰۰ بفرستید یا /cancel را بزنید.');
      return;
    }
    await env.DB.prepare('UPDATE sources SET priority = ? WHERE id = ?').bind(n, id).run();
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ اولویت منبع به ' + toFa(n) + ' تغییر کرد.');
    await sendScreen(env, chatId, await screenSource(env, id));
    return;
  }

  if (action === 'add_channel') {
    const chId = cleanText(text, 60);
    if (!/^(-?\d{4,}|@[A-Za-z0-9_]{4,32})$/.test(chId)) {
      await sendMsg(
        env,
        chatId,
        '❌ شناسه کانال نامعتبر است.\nنمونه صحیح: <code>@username</code> یا <code>-1001234567890</code>\n\nدوباره بفرستید یا /cancel را بزنید.'
      );
      return;
    }
    const dup = await env.DB.prepare('SELECT id FROM channels WHERE channel_id = ?').bind(chId).first();
    if (dup) {
      await clearInputState(env);
      await sendMsg(env, chatId, '⚠️ این کانال قبلاً ثبت شده است.');
      await sendScreen(env, chatId, await screenChannels(env));
      return;
    }
    const cnt = await env.DB.prepare('SELECT COUNT(*) AS c FROM channels').first();
    if (((cnt && cnt.c) || 0) >= MAX_CHANNELS) {
      await clearInputState(env);
      await sendMsg(env, chatId, '⚠️ سقف تعداد کانال‌ها (' + toFa(MAX_CHANNELS) + ') پر است.');
      await sendScreen(env, chatId, await screenChannels(env));
      return;
    }
    const ins = await env.DB.prepare(
      'INSERT INTO channels (channel_id, title, is_active) VALUES (?, ?, 1)'
    ).bind(chId, chId).run();
    const newId = ins.meta ? ins.meta.last_row_id : null;
    await clearInputState(env);
    await sendMsg(
      env,
      chatId,
      '✅ کانال ثبت شد.\n\n⏳ در حال بررسی دسترسی ربات به کانال...'
    );
    try {
      const chatInfo = await tgCall(env, 'getChat', { chat_id: chId });
      if (chatInfo && chatInfo.title) {
        await env.DB.prepare('UPDATE channels SET title = ? WHERE id = ?')
          .bind(cleanText(chatInfo.title, 60), newId)
          .run();
      }
      await sendMsg(env, chatId, '✅ ربات به کانال دسترسی دارد.');
    } catch (e) {
      await sendMsg(
        env,
        chatId,
        '⚠️ دسترسی ربات به کانال تایید نشد:\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 200)) + '</code>\n\n' +
        '💡 مطمئن شوید ربات ادمین کانال است. کانال ذخیره شد و می‌توانید با «🧪 تست ارسال» دوباره بررسی کنید.'
      );
    }
    await sendScreen(env, chatId, await screenChannels(env));
    return;
  }

  if (action === 'set_ch_title') {
    const id = parseInt(data.id, 10);
    const t = cleanText(text, 60);
    if (!t) {
      await sendMsg(env, chatId, '⚠️ عنوان خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await env.DB.prepare('UPDATE channels SET title = ? WHERE id = ?').bind(t, id).run();
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ عنوان کانال ذخیره شد.');
    await sendScreen(env, chatId, await screenChannel(env, id));
    return;
  }

  if (action === 'tpl_new_name') {
    const name = cleanText(text, 40);
    if (!name) {
      await sendMsg(env, chatId, '⚠️ نام قالب خالی است. دوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await setInputState(env, 'tpl_new_text', { name: name });
    await sendMsg(
      env,
      chatId,
      '📝 متن قالب «' + escapeHtml(name) + '» را بفرستید (HTML مجاز است):\n\n' +
      'Placeholders مجاز: {title} {server} {port} {secret}\n' +
      '⚠️ Placeholder ناشناخته پذیرفته نمی‌شود.\n' +
      'برای انصراف /cancel بفرستید.'
    );
    return;
  }

  if (action === 'tpl_new_text') {
    const name = cleanText(data.name, 40) || 'قالب جدید';
    const v = validateTemplateText(text);
    if (!v.ok) {
      await sendMsg(env, chatId, '❌ ' + v.reason + '\n\nدوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await env.DB.prepare(
      "INSERT INTO message_templates (name, template, is_active, kind) VALUES (?, ?, 0, 'proxy')"
    ).bind(name, v.text).run();
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ قالب «' + escapeHtml(name) + '» ساخته شد.\n💡 برای فعال‌سازی از فهرست قالب‌ها، «✅ فعال کن» را بزنید.');
    await sendScreen(env, chatId, await screenTemplates(env));
    return;
  }

  if (action === 'tpl_edit') {
    const id = parseInt(data.id, 10);
    const v = validateTemplateText(text);
    if (!v.ok) {
      await sendMsg(env, chatId, '❌ ' + v.reason + '\n\nدوباره بفرستید یا /cancel را بزنید.');
      return;
    }
    await env.DB.prepare(
      "UPDATE message_templates SET template = ?, updated_at = datetime('now') WHERE id = ?"
    ).bind(v.text, id).run();
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ قالب به‌روزرسانی شد.');
    await sendScreen(env, chatId, await screenTemplateDetail(env, id));
    return;
  }

  if (action === 'set_queue_cap') {
    const n = parseInt(faDigitsToEn(text).replace(/[^0-9]/g, ''), 10);
    if (!Number.isInteger(n) || n < 0 || n > 1000000) {
      await sendMsg(env, chatId, '❌ عدد نامعتبر است. عددی بین ۰ تا ۱۰۰۰۰۰۰ بفرستید یا /cancel را بزنید.');
      return;
    }
    await setSetting(env, 'queue_max_capacity', String(n));
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ ظرفیت صف: ' + (n > 0 ? toFa(n) + ' مورد' : 'نامحدود'));
    await sendScreen(env, chatId, await screenQueue(env));
    return;
  }

  if (action === 'set_retention') {
    const key = String(data.key || '');
    const min = parseInt(data.min, 10) || 0;
    const max = parseInt(data.max, 10) || 3650;
    const n = parseInt(faDigitsToEn(text).replace(/[^0-9]/g, ''), 10);
    if (!Number.isInteger(n) || n < min || n > max) {
      await sendMsg(
        env,
        chatId,
        '❌ عدد نامعتبر است. عددی بین ' + toFa(min) + ' تا ' + toFa(max) + ' بفرستید یا /cancel را بزنید.'
      );
      return;
    }
    await setSetting(env, key, String(n));
    await clearInputState(env);
    await sendMsg(env, chatId, '✅ مدت نگهداری ذخیره شد.');
    await sendScreen(env, chatId, await screenCleanup(env));
    return;
  }

  await clearInputState(env);
  await sendMsg(env, chatId, '⚠️ حالت نامعتبر بود و پاک‌سازی شد. /panel را بفرستید.');
}

function parseCallbackData(data) {
  const m = /^([a-z0-9_]+)(?::([a-zA-Z0-9_.-]{1,56}))?(?::([a-zA-Z0-9_.-]{1,8}))?$/.exec(String(data || ''));
  if (!m) return null;
  return { action: m[1], arg: m[2] || null, arg2: m[3] || null };
}

async function handleCallback(env, cb) {
  const cbId = cb.id;
  const from = cb.from;

  if (!isOwner(env, from)) {
    await answerCb(env, cbId, '⛔️ غیرمجاز', false);
    await logEvent(env, 'warn', 'unauthorized_callback', {
      user_id: from && from.id,
      data: truncate(String(cb.data || ''), 60),
    });
    await notifyOwner(
      env,
      'security',
      '🔒 <b>تلاش غیرمجاز برای استفاده از ربات</b>\n\n' +
        '👤 کاربر: <code>' + escapeHtml(String((from && from.id) || 'نامشخص')) + '</code>' +
        ((from && from.username) ? ' (@' + escapeHtml(from.username) + ')' : '') + '\n' +
        '🔘 دکمه: <code>' + escapeHtml(truncate(String(cb.data || ''), 60)) + '</code>'
    );
    return;
  }

  const msg = cb.message;
  if (!msg || !msg.chat) {
    await answerCb(env, cbId);
    return;
  }
  const chatId = msg.chat.id;
  const messageId = msg.message_id;

  const parsed = parseCallbackData(cb.data);
  if (!parsed) {
    await answerCb(env, cbId, '⚠️ درخواست نامعتبر');
    return;
  }

  if (isDuplicateClick(String((from && from.id) || 'x') + ':' + String(cb.data || ''))) {
    await answerCb(env, cbId, '⏳ در حال پردازش درخواست قبلی...');
    return;
  }

  try {
    await routeCallback(env, chatId, messageId, parsed.action, parsed.arg, cbId, parsed.arg2);
  } catch (e) {
    console.error('callback error:', parsed.action, e && e.message);
    await logEvent(env, 'error', 'callback_error', { action: parsed.action, error: String((e && e.message) || e) });
    await answerCb(env, cbId, '❌ خطایی رخ داد', true);
  }
}

async function routeCallback(env, chatId, messageId, action, arg, cbId, arg2) {
  switch (action) {

    case 'panel':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenMain(env));

    case 'srcs':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenSources(env, 1));

    case 'srcsp': {
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenSources(env, parseInt(arg, 10) || 1));
    }

    case 'srcflt': {
      const f = SRC_FILTERS.indexOf(String(arg)) !== -1 ? String(arg) : 'all';
      await setSetting(env, 'ui_src_filter', f);
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenSources(env, 1));
    }

    case 'srcsearch': {
      await setInputState(env, 'src_search', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '🔎 عبارت جست‌وجو را بفرستید (در نام و آدرس منابع جست‌وجو می‌شود):\n\n' +
        'برای حذف جست‌وجو، /skip بفرستید. برای انصراف /cancel.'
      );
      return;
    }

    case 'srcclr': {
      await setSetting(env, 'ui_src_search', '');
      await answerCb(env, cbId, '✖️ جست‌وجو حذف شد');
      return editScreen(env, chatId, messageId, await screenSources(env, 1));
    }

    case 'srcprio': {
      const id = parseInt(arg, 10);
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(id).first();
      if (!src) return editScreen(env, chatId, messageId, await screenSources(env, 1));
      await setInputState(env, 'set_src_priority', { id: id });
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '🎯 اولویت منبع «' + escapeHtml(truncate(src.name, 40)) + '» را بفرستید:\n\n' +
        'عددی بین ۰ تا ۱۰۰ — عدد بالاتر زودتر پردازش می‌شود.\n' +
        'اولویت فعلی: ' + toFa(src.priority || 0) + '\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'src': {
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenSource(env, parseInt(arg, 10)));
    }

    case 'srcadd': {
      await setInputState(env, 'add_source_url', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '➕ <b>افزودن منبع جدید</b>\n\n' +
        '🔗 آدرس منبع را بفرستید — یک فایل یا صفحه متنی که لینک‌های پروکسی داخلش است.\n' +
        'نمونه:\n<code>https://raw.githubusercontent.com/SoliSpirit/mtproto/refs/heads/master/all_proxies.txt</code>\n\n' +
        '✔️ اگر متن اضافه‌ای دور لینک باشد مشکلی نیست — خودش آدرس را پیدا می‌کند.\n' +
        '✔️ آدرس‌های http به‌صورت خودکار به https تبدیل می‌شوند.\n' +
        '✔️ فرمت لینک‌های پروکسی داخل منبع مهم نیست؛ همه شکل‌ها خوانده می‌شوند.\n\n' +
        '🔒 آدرس‌های داخلی، localhost و شبکه‌های خصوصی مسدود هستند.\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'srctgl': {
      const id = parseInt(arg, 10);
      await env.DB.prepare(
        `UPDATE sources SET
           is_active = CASE WHEN is_active = 1 THEN 0 ELSE 1 END,
           auto_disabled = 0,
           consecutive_errors = CASE WHEN is_active = 1 THEN consecutive_errors ELSE 0 END
         WHERE id = ?`
      )
        .bind(id)
        .run();
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenSource(env, id));
    }

    case 'srctest': {
      const id = parseInt(arg, 10);
      await answerCb(env, cbId, '⏳ در حال تست منبع...');
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(id).first();
      if (!src) return editScreen(env, chatId, messageId, await screenSources(env, 1));
      const r = await collectFromSource(env, src);
      const line = r.error
        ? '❌ خطا: <code>' + escapeHtml(truncate(r.error, 250)) + '</code>'
        : '✅ دریافت موفق — ' + toFa(r.parsed) + ' لینک معتبر، ' + toFa(r.added) + ' پروکسی جدید';
      await sendMsg(env, chatId, '🧪 تست منبع «' + escapeHtml(truncate(src.name, 40)) + '»:\n\n' + line);
      return editScreen(env, chatId, messageId, await screenSource(env, id));
    }

    case 'srcedit': {
      const id = parseInt(arg, 10);
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(id).first();
      if (!src) return editScreen(env, chatId, messageId, await screenSources(env, 1));
      await setInputState(env, 'edit_source_url', { id: id });
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ آدرس جدید منبع «' + escapeHtml(truncate(src.name, 40)) + '» را بفرستید.\n\n' +
        'آدرس فعلی:\n<code>' + escapeHtml(truncate(src.url, 200)) + '</code>\n\n' +
        '🔒 فقط HTTPS عمومی مجاز است.\nبرای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'srcdel': {
      const id = parseInt(arg, 10);
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(id).first();
      if (!src) return editScreen(env, chatId, messageId, await screenSources(env, 1));
      await answerCb(env, cbId);
      const text =
        '🗑 <b>حذف منبع</b>\n\n' +
        'آیا از حذف منبع «' + escapeHtml(truncate(src.name, 50)) + '» مطمئن هستید؟\n\n' +
        '⚠️ پروکسی‌های ذخیره‌شده و تاریخچه انتشار حذف <b>نخواهند شد</b>.';
      const keyboard = [
        [btn('✅ بله، حذف کن', 'srcdelc', id), btn('❌ انصراف', 'src', id)],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'srcdelc': {
      const id = parseInt(arg, 10);
      await env.DB.prepare('DELETE FROM sources WHERE id = ?').bind(id).run();
      await answerCb(env, cbId, '🗑 منبع حذف شد');
      return editScreen(env, chatId, messageId, await screenSources(env, 1));
    }

    case 'srcfetch': {
      await answerCb(env, cbId, '⏳ در حال دریافت منابع...');
      const r = await collectAllSources(env, 25000); 
      if (r.skipped) {
        await sendMsg(env, chatId, '⏳ یک عملیات دریافت دیگر در جریان است. کمی بعد دوباره تلاش کنید.');
      } else {
        await sendMsg(
          env,
          chatId,
          '🔄 <b>دریافت منابع</b>\n\n' +
            '• پردازش‌شده در این اجرا: ' + toFa(r.processed) + '\n' +
            '• لینک‌های معتبر: ' + toFa(r.parsed) + '\n' +
            '• پروکسی‌های جدید: ' + toFa(r.added) + ' | تکراری: ' + toFa(r.dup) + '\n' +
            '• منابع بدون تغییر: ' + toFa(r.unchanged) + '\n' +
            '• منابع دارای خطا: ' + toFa(r.errors) + '\n' +
            (r.skippedByCapacity > 0 ? '• ردشده به دلیل ظرفیت صف: ' + toFa(r.skippedByCapacity) + '\n' : '') +
            (r.autoDisabled > 0 ? '⛔️ ' + toFa(r.autoDisabled) + ' منبع به‌صورت خودکار غیرفعال شد\n' : '') +
            (r.remaining > 0
              ? '\n⏭ ' + toFa(r.remaining) + ' منبع باقی مانده — جمع‌آوری در اجرای بعدی Cron از همان‌جا ادامه می‌یابد.'
              : '\n✅ دور جمع‌آوری کامل شد.')
        );
      }
      return editScreen(env, chatId, messageId, await screenSources(env, 1));
    }

    case 'tpl':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenTemplate(env));

    case 'tplchg': {
      await setInputState(env, 'set_template', null);
      const tpl = await getActiveTemplateRow(env);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '📝 قالب جدید را بفرستید (HTML مجاز است):\n\n' +
        'Placeholders:\n' +
        '• <code>{title}</code> عنوان\n' +
        '• <code>{server}</code> سرور\n' +
        '• <code>{port}</code> پورت\n' +
        '• <code>{secret}</code> سکرت\n\n' +
        'قالب فعلی:\n<code>' + escapeHtml(truncate(tpl ? tpl.template : '', 800)) + '</code>\n\n' +
        '💡 اگر Placeholder فیلدِ غیرفعال در قالب باشد، کل آن خط حذف می‌شود.\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'fld':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenFields(env));

    case 'fldtgl': {
      const map = { title: 'show_title', server: 'show_server', port: 'show_port', secret: 'show_secret' };
      const key = map[String(arg)];
      if (!key) {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      const s = await loadSettings(env);
      await setSetting(env, key, s[key] === 'true' ? 'false' : 'true');
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenFields(env));
    }

    case 'fldtitle': {
      const s = await loadSettings(env);
      await setInputState(env, 'set_title', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ متن عنوان را بفرستید (حداکثر ۱۰۰ کاراکتر):\n\n' +
        'متن فعلی: «' + escapeHtml(truncate(s.title_text || '', 80)) + '»\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'btns':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenButtons(env));

    case 'btntgl': {
      if (String(arg) !== 'connect') {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      const s = await loadSettings(env);
      await setSetting(env, 'connect_button_enabled', s.connect_button_enabled === 'true' ? 'false' : 'true');
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenButtons(env));
    }

    case 'btntxt': {
      if (String(arg) !== 'connect') {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      const s = await loadSettings(env);
      await setInputState(env, 'set_connect_btn_text', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ متن دکمه اتصال را بفرستید (حداکثر ۶۰ کاراکتر):\n\n' +
        'متن فعلی: «' + escapeHtml(truncate(s.connect_button_text || '', 60)) + '»\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'prev':
    case 'manprev':
      await answerCb(env, cbId);
      return sendPreview(env, chatId, 'پیش‌نمایش پیام انتشار');

    case 'ads':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenAds(env));

    case 'adstgl': {
      const s = await loadSettings(env);
      await setSetting(env, 'ad_enabled', s.ad_enabled === 'true' ? 'false' : 'true');
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenAds(env));
    }

    case 'adstxt': {
      const s = await loadSettings(env);
      await setInputState(env, 'set_ad_text', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ متن تبلیغ را بفرستید (حداکثر ۳۰۰۰ کاراکتر — HTML مجاز است):\n\n' +
        'متن فعلی:\n' + (String(s.ad_text || '').trim() ? escapeHtml(truncate(s.ad_text, 400)) : '—') + '\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'adslnk': {
      const s = await loadSettings(env);
      await setInputState(env, 'set_ad_link', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '🔗 لینک تبلیغ را بفرستید (https یا tg):\n\n' +
        'لینک فعلی: ' + (s.ad_link ? '<code>' + escapeHtml(truncate(s.ad_link, 120)) + '</code>' : '—') + '\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'adsbtntgl': {
      const s = await loadSettings(env);
      await setSetting(env, 'ad_button_enabled', s.ad_button_enabled === 'true' ? 'false' : 'true');
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenAds(env));
    }

    case 'adsbtntxt': {
      const s = await loadSettings(env);
      await setInputState(env, 'set_ad_btn_text', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ متن دکمه تبلیغ را بفرستید (حداکثر ۶۰ کاراکتر):\n\n' +
        'متن فعلی: «' + escapeHtml(truncate(s.ad_button_text || '', 60)) + '»\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'adsmode': {
      const s = await loadSettings(env);
      await setSetting(env, 'ad_mode', s.ad_mode === 'separate' ? 'inline' : 'separate');
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenAds(env));
    }

    case 'adsdel': {
      await answerCb(env, cbId);
      const text =
        '🗑 <b>حذف کامل تبلیغات</b>\n\n' +
        'تبلیغات غیرفعال و متن، لینک و تنظیمات دکمه آن پاک می‌شود.\n' +
        'آیا مطمئن هستید؟';
      const keyboard = [
        [btn('✅ بله، حذف کن', 'adsdelc'), btn('❌ انصراف', 'ads')],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'adsdelc': {
      await setSetting(env, 'ad_enabled', 'false');
      await setSetting(env, 'ad_text', '');
      await setSetting(env, 'ad_link', '');
      await setSetting(env, 'ad_button_enabled', 'true');
      await answerCb(env, cbId, '🗑 تبلیغات حذف شد');
      return editScreen(env, chatId, messageId, await screenAds(env));
    }

    case 'sch':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenSchedule(env));

    case 'schstart': {
      const s = await loadSettings(env);
      await setSetting(env, 'auto_publish_enabled', 'true');
      const nextAt = parseInt(s.next_publish_at || '0', 10) || 0;
      if (nextAt < Date.now()) {
        await setSetting(env, 'next_publish_at', String(Date.now() + publishIntervalMinutes(s) * 60 * 1000));
      }
      await answerCb(env, cbId, '▶️ انتشار خودکار فعال شد');
      return editScreen(env, chatId, messageId, await screenSchedule(env));
    }

    case 'schstop': {
      await setSetting(env, 'auto_publish_enabled', 'false');
      await answerCb(env, cbId, '⏸ انتشار خودکار متوقف شد');
      return editScreen(env, chatId, messageId, await screenSchedule(env));
    }

    case 'schint': {
      await setInputState(env, 'set_interval', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '⏱ فاصله انتشار را بر حسب دقیقه بفرستید (عدد بین ۱ تا ۱۴۴۰):\n\n' +
        'فاصله فعلی: ' + toFa(publishIntervalMinutes(await loadSettings(env))) + ' دقیقه\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'schnext': {
      const s = await loadSettings(env);
      const nextAt = parseInt(s.next_publish_at || '0', 10) || 0;
      await answerCb(
        env,
        cbId,
        s.auto_publish_enabled === 'true'
          ? '📅 انتشار بعدی: ' + fmtTime(nextAt)
          : '⏸ انتشار خودکار غیرفعال است',
        false
      );
      return editScreen(env, chatId, messageId, await screenSchedule(env));
    }

    case 'man':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenManual(env));

    case 'mansend': {
      await answerCb(env, cbId, '⏳ در حال ارسال...');
      const r = await publishNextProxy(env, { manual: true, source: 'manual' });
      let report;
      if (r.ok && r.empty) {
        report = r.adSent
          ? '📭 صف انتشار خالی بود؛ پیام تبلیغاتی ارسال شد.'
          : '📭 صف انتشار خالی است. ابتدا منبعی اضافه کنید و منابع را دریافت کنید.';
      } else if (r.ok) {
        const chList = (r.channels || [])
          .map((c) => (c.status === 'sent' ? '✅ ' : '❌ ') + truncate(String(c.channel), 24))
          .join('\n');
        report =
          '✅ ارسال شد!\n\n🖥 سرور: <code>' + escapeHtml(r.proxy.server) + '</code>\n' +
          '🔌 پورت: <code>' + toFa(r.proxy.port) + '</code>\n' +
          '📢 کانال‌ها:\n' + (chList || '—');
      } else if (r.reason === 'busy') {
        report = '⏳ ' + r.message;
      } else if (r.reason === 'config') {
        report = '❌ ' + r.message;
      } else if (r.reason === 'gated_empty') {
        report =
          '🚦 ' + r.message + '\n\n' +
          '💡 از بخش «🗂 پروکسی‌ها و صف ← 🩺 سلامت پروکسی‌ها» می‌توانید تست اتصال را اجرا کنید یا گیت را خاموش کنید.';
      } else {
        report =
          '❌ ارسال ناموفق: <code>' + escapeHtml(truncate(String(r.error || r.message || ''), 250)) + '</code>' +
          (r.retryable ? '\n\n🔄 این پروکسی در چرخه بعدی دوباره تلاش می‌شود.' : '');
      }
      await sendMsg(env, chatId, report);
      return editScreen(env, chatId, messageId, await screenManual(env));
    }

    case 'manads': {
      await answerCb(env, cbId, '⏳ در حال ارسال...');
      const settings = await loadSettings(env);
      if (settings.ad_enabled !== 'true' || !String(settings.ad_text || '').trim()) {
        await sendMsg(env, chatId, '⚠️ تبلیغات فعال نیست یا متن تبلیغ خالی است.\n\n💡 از بخش «تنظیمات تبلیغات» تنظیم کنید.');
        return;
      }
      const targets = await getPublishTargets(env, settings);
      if (!targets.length) {
        await sendMsg(
          env,
          chatId,
          '❌ کانال مقصدی برای ارسال تنظیم نشده است.\n\n💡 در حالت تک‌کاناله، متغیر CHANNEL_ID را تنظیم کنید؛ در حالت چندکاناله از بخش «📢 کانال‌ها» کانال فعال کنید.'
        );
        return;
      }
      let okCount = 0;
      const parts = [];
      for (const t of targets) {
        const r = await sendAdMessage(env, settings, t.channelId);
        if (r.ok) {
          okCount++;
          parts.push('✅ ' + truncate(String(t.channelId), 24) + ' (پیام ' + toFa(r.messageId) + ')');
        } else {
          parts.push('❌ ' + truncate(String(t.channelId), 24) + ': <code>' + escapeHtml(truncate(String(r.error || r.reason || 'خطای نامشخص'), 100)) + '</code>');
        }
      }
      await sendMsg(
        env,
        chatId,
        (okCount ? '✅ پیام تبلیغاتی ارسال شد:\n\n' : '❌ ارسال ناموفق:\n\n') + parts.join('\n')
      );
      return;
    }

    case 'stats':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenStats(env));

    case 'gen':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenGeneral(env));

    case 'genadl': {
      const s = await loadSettings(env);
      await setSetting(env, 'ad_when_empty', s.ad_when_empty === 'true' ? 'false' : 'true');
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenGeneral(env));
    }

    case 'gentest': {
      await answerCb(env, cbId, '⏳ در حال ارسال پیام آزمایشی...');
      if (!env.CHANNEL_ID) {
        await sendMsg(env, chatId, '❌ CHANNEL_ID تنظیم نشده است.');
        return;
      }
      try {
        const res = await tgCall(env, 'sendMessage', {
          chat_id: env.CHANNEL_ID,
          text: '🧪 پیام آزمایشی ربات مدیریت MTProto — اتصال کانال برقرار است.',
          parse_mode: 'HTML',
        });
        await sendMsg(env, chatId, '✅ پیام آزمایشی با موفقیت به کانال ارسال شد (شماره پیام: ' + toFa(res.message_id) + ').');
      } catch (e) {
        await sendMsg(
          env,
          chatId,
          '❌ ارسال به کانال ناموفق بود:\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 250)) + '</code>\n\n' +
          '💡 مطمئن شوید ربات ادمین کانال است و CHANNEL_ID درست تنظیم شده باشد.'
        );
      }
      return;
    }

    case 'queue':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenQueue(env));

    case 'queuetgl': {
      const s = await loadSettings(env);
      const paused = s.queue_paused === 'true';
      await setSetting(env, 'queue_paused', paused ? 'false' : 'true');
      if (paused && s.auto_publish_enabled === 'true') {
        await setSetting(env, 'next_publish_at', String(Date.now() + 60 * 1000));
      }
      await answerCb(env, cbId, paused ? '▶️ صف ادامه یافت' : '⏸ صف متوقف شد');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'queuedelsent': {
      const r = await env.DB.prepare('SELECT COUNT(*) AS c FROM proxies WHERE status = \'sent\'').first();
      const n = (r && r.c) || 0;
      await answerCb(env, cbId);
      const text =
        '🧹 <b>حذف پروکسی‌های منتشرشده</b>\n\n' +
        'تعداد: ' + toFa(n) + '\n\n' +
        'این موارد به همراه تاریخچه ارسالشان از دیتابیس حذف می‌شوند تا حجم دیتابیس کم شود.\n' +
        'آیا مطمئن هستید؟';
      const keyboard = [
        [btn('✅ بله، حذف کن', 'queuedelsentc'), btn('❌ انصراف', 'queue')],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'queuedelsentc': {
      const ids = await env.DB.prepare('SELECT id FROM proxies WHERE status = \'sent\'').all();
      const idList = (ids.results || []).map((x) => x.id);
      let deleted = 0;
      if (idList.length) {
        for (let i = 0; i < idList.length; i += 90) {
          const chunk = idList.slice(i, i + 90);
          const ph = chunk.map(() => '?').join(',');
          await env.DB.prepare('DELETE FROM deliveries WHERE proxy_id IN (' + ph + ')').bind(...chunk).run();
          await env.DB.prepare('DELETE FROM queue_attempts WHERE proxy_id IN (' + ph + ')').bind(...chunk).run();
        }
        const r2 = await env.DB.prepare('DELETE FROM proxies WHERE status = \'sent\'').run();
        deleted = (r2.meta && r2.meta.changes) || 0;
      }
      await logEvent(env, 'info', 'sent_proxies_deleted', { count: deleted });
      await answerCb(env, cbId, '🧹 ' + toFa(deleted) + ' مورد حذف شد');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'queuereq': {
      const r = await env.DB.prepare(
        'UPDATE proxies SET status = \'pending\', sending_since = NULL, attempts = 0 WHERE status = \'failed\''
      ).run();
      const n = (r.meta && r.meta.changes) || 0;
      await logEvent(env, 'info', 'failed_requeued_by_owner', { count: n });
      await answerCb(env, cbId, '♻️ ' + toFa(n) + ' پروکسی به صف بازگشت');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'queueunk':
    case 'genreset': { 
      const r = await env.DB.prepare('SELECT COUNT(*) AS c FROM proxies WHERE status = \'unknown\'').first();
      const n = (r && r.c) || 0;
      await answerCb(env, cbId);
      const text =
        '❓ <b>مدیریت پروکسی‌های نامشخص</b>\n\n' +
        'تعداد: ' + toFa(n) + '\n\n' +
        'این موارد در لحظه ارسال، پاسخ قطعی از تلگرام نگرفتند؛ ممکن است پیام منتشر شده باشد یا نشده باشد.\n' +
        'به همین دلیل هرگز به‌صورت خودکار دوباره ارسال نمی‌شوند.\n\n' +
        '🔹 «بستن بدون ارسال» — به وضعیت ناموفق تبدیل می‌شوند و دیگر پردازش نمی‌شوند (امن).\n' +
        '🔸 «بازگشت به صف» — دوباره ارسال می‌شوند؛ اگر قبلاً منتشر شده باشند، پیام تکراری در کانال خواهد بود.';
      const keyboard = [
        [btn('🔹 بستن بدون ارسال', 'queueunkfail'), btn('🔸 بازگشت به صف', 'queueunkreq')],
        [btn('⬅️ بازگشت', 'queue')],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'queueunkfail': {
      const r = await env.DB.prepare(
        'UPDATE proxies SET status = \'failed\', sending_since = NULL WHERE status = \'unknown\''
      ).run();
      const n = (r.meta && r.meta.changes) || 0;
      await env.DB.prepare(
        'UPDATE deliveries SET status = \'failed\', error = COALESCE(error, \'بسته‌سازی توسط مالک\') WHERE status = \'unknown\''
      ).run();
      await logEvent(env, 'info', 'unknown_closed_by_owner', { count: n });
      await answerCb(env, cbId, '🔹 ' + toFa(n) + ' مورد بسته شد');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'queueunkreq': {
      const r = await env.DB.prepare(
        'UPDATE proxies SET status = \'pending\', sending_since = NULL, attempts = 0 WHERE status = \'unknown\''
      ).run();
      const n = (r.meta && r.meta.changes) || 0;
      await logEvent(env, 'warn', 'unknown_requeued_by_owner', { count: n });
      await answerCb(env, cbId, '🔸 ' + toFa(n) + ' مورد به صف بازگشت');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'ntf':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenNotify(env));

    case 'ntftgl': {
      const validKeys = NOTIFY_EVENTS.map((pair) => pair[0]);
      if (validKeys.indexOf(String(arg)) === -1) {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      const row = await env.DB.prepare('SELECT enabled FROM notification_settings WHERE key = ?')
        .bind(String(arg))
        .first();
      const newVal = row && row.enabled === 1 ? 0 : 1;
      await env.DB.prepare(
        'UPDATE notification_settings SET enabled = ?, updated_at = datetime(\'now\') WHERE key = ?'
      )
        .bind(newVal, String(arg))
        .run();
      await answerCb(env, cbId, newVal === 1 ? '✅ فعال شد' : '❌ غیرفعال شد');
      return editScreen(env, chatId, messageId, await screenNotify(env));
    }

    case 'bkp':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenBackup(env));

    case 'bkpget': {
      await answerCb(env, cbId, '⏳ در حال ساخت فایل بکاپ...');
      try {
        const built = await buildBackupJson(env);
        await recordBackup(env, 'manual', built.json.length, built.summary);
        await sendDocumentFile(
          env,
          chatId,
          'mtproto-backup-' + new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-') + '.json',
          built.json,
          '📦 بکاپ سیستم — ' + toFa(built.summary.proxies_included || 0) + ' پروکسی از ' + toFa(built.summary.proxies_total || 0) + ' مورد'
        );
      } catch (e) {
        await sendMsg(env, chatId, '❌ ساخت بکاپ ناموفق بود:\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 250)) + '</code>');
      }
      return;
    }

    case 'bkprestore': {
      await setInputState(env, 'restore_wait', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '♻️ <b>بازیابی از فایل</b>\n\n' +
        'اکنون فایل JSON بکاپ را در همین گفت‌وگو بفرستید (حداکثر ۲ مگابایت).\n\n' +
        '⚠️ تنظیمات، منابع، قالب‌ها و تنظیمات اعلان با محتوای فایل بازنویسی می‌شوند.\n' +
        '✔️ پروکسی‌های موجود حذف نمی‌شوند؛ موارد جدید به صف می‌روند.\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'restorego': {
      await answerCb(env, cbId, '⏳ در حال بازیابی...');
      const state = await loadInputState(env);
      if (!state || state.action !== 'restore_confirm' || !state.data || !state.data.file_id) {
        await clearInputState(env);
        await sendMsg(env, chatId, '⚠️ حالت بازیابی یافت نشد. دوباره از بخش «💾 بکاپ و بازیابی» شروع کنید.');
        return editScreen(env, chatId, messageId, await screenBackup(env));
      }
      const res = await downloadAndRestore(env, state.data.file_id);
      await clearInputState(env);
      if (res.ok) {
        await recordBackup(env, 'restore', 0, res.report);
        await logEvent(env, 'info', 'restore_applied', res.report);
        await sendMsg(env, chatId, '✅ <b>بازیابی انجام شد</b>\n\n' + formatRestoreReport(res.report));
      } else {
        await sendMsg(
          env,
          chatId,
          '❌ بازیابی ناموفق:\n<code>' + escapeHtml(truncate(String(res.error || ''), 300)) + '</code>\n\n💡 اگر فایل قدیمی است، دوباره بکاپ را بفرستید.'
        );
      }
      return editScreen(env, chatId, messageId, await screenBackup(env));
    }

    case 'logs':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenLogs(env));

    case 'help':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenHelp(env));

    case 'phstart':
    case 'phend': {
      const isStart = action === 'phstart';
      await setInputState(env, isStart ? 'set_ph_start' : 'set_ph_end', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        (isStart ? '🌅 <b>ساعت شروع انتشار</b>' : '🌙 <b>ساعت پایان انتشار</b>') + '\n\n' +
        'عددی بین ۰ تا ۲۳ بفرستید (به وقت تهران).\n\n' +
        '💡 برای برداشتن محدودیت ساعتی، هر دو ساعت را ۰ کنید.\n' +
        '💡 بازه‌های شبانه (مثلاً شروع ۲۲ و پایان ۶) پشتیبانی می‌شوند.\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'genclean':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenCleanup(env));

    case 'mon':
      await answerCb(env, cbId, '⏳ در حال بررسی اجزا...');
      return editScreen(env, chatId, messageId, await screenMonitor(env));

    case 'chs':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenChannels(env));

    case 'ch': {
      const chId = parseInt(arg, 10);
      if (!Number.isInteger(chId)) {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenChannel(env, chId));
    }

    case 'chtgl': {
      const chId = parseInt(arg, 10);
      await env.DB.prepare('UPDATE channels SET is_active = CASE WHEN is_active = 1 THEN 0 ELSE 1 END WHERE id = ?')
        .bind(chId)
        .run();
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenChannel(env, chId));
    }

    case 'cht': {
      const chId = parseInt(arg, 10);
      const ch = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(chId).first();
      if (!ch) return editScreen(env, chatId, messageId, await screenChannels(env));
      await setInputState(env, 'set_ch_title', { id: chId });
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ عنوان جدید کانال را بفرستید (حداکثر ۶۰ کاراکتر):\n\n' +
        'عنوان فعلی: «' + escapeHtml(truncate(ch.title || ch.channel_id, 40)) + '»\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'chtpl': {
      const chId = parseInt(arg, 10);
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenChannelTemplate(env, chId));
    }

    case 'chtpls': {
      const parts = String(arg || '').split('.');
      const chId = parseInt(parts[0], 10);
      const tplId = parseInt(parts[1], 10);
      if (!Number.isInteger(chId) || !Number.isInteger(tplId)) {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      await env.DB.prepare('UPDATE channels SET template_id = ? WHERE id = ?').bind(tplId, chId).run();
      await answerCb(env, cbId, '✅ قالب اختصاصی ثبت شد');
      return editScreen(env, chatId, messageId, await screenChannel(env, chId));
    }

    case 'chtplx': {
      const chId = parseInt(arg, 10);
      await env.DB.prepare('UPDATE channels SET template_id = NULL WHERE id = ?').bind(chId).run();
      await answerCb(env, cbId, '↩️ قالب پیش‌فرض فعال شد');
      return editScreen(env, chatId, messageId, await screenChannel(env, chId));
    }

    case 'chtest': {
      const chId = parseInt(arg, 10);
      const ch = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(chId).first();
      if (!ch) return editScreen(env, chatId, messageId, await screenChannels(env));
      await answerCb(env, cbId, '⏳ در حال ارسال پیام آزمایشی...');
      try {
        const res = await tgCall(env, 'sendMessage', {
          chat_id: ch.channel_id,
          text: '🧪 پیام آزمایشی ربات مدیریت MTProto — اتصال این کانال برقرار است.',
          parse_mode: 'HTML',
        });
        await sendMsg(env, chatId, '✅ ارسال به کانال موفق بود (شماره پیام: ' + toFa(res.message_id) + ').');
      } catch (e) {
        await sendMsg(
          env,
          chatId,
          '❌ ارسال به این کانال ناموفق بود:\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 250)) + '</code>\n\n' +
          '💡 ربات باید ادمین کانال باشد و شناسه کانال درست باشد.'
        );
      }
      return editScreen(env, chatId, messageId, await screenChannel(env, chId));
    }

    case 'chdel': {
      const chId = parseInt(arg, 10);
      const ch = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(chId).first();
      if (!ch) return editScreen(env, chatId, messageId, await screenChannels(env));
      await answerCb(env, cbId);
      const text =
        '🗑 <b>حذف کانال</b>\n\n' +
        'کانال: «' + escapeHtml(truncate(ch.title || ch.channel_id, 50)) + '»\n\n' +
        '⚠️ تاریخچه ارسال‌های این کانال حذف نمی‌شود؛ فقط مقصد انتشار از فهرست خارج می‌شود.';
      const keyboard = [
        [btn('✅ بله، حذف کن', 'chdelc', chId), btn('❌ انصراف', 'ch', chId)],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'chdelc': {
      const chId = parseInt(arg, 10);
      await env.DB.prepare('DELETE FROM channels WHERE id = ?').bind(chId).run();
      await answerCb(env, cbId, '🗑 کانال حذف شد');
      return editScreen(env, chatId, messageId, await screenChannels(env));
    }

    case 'chadd': {
      await setInputState(env, 'add_channel', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '➕ <b>افزودن کانال جدید</b>\n\n' +
        'شناسه کانال را بفرستید:\n' +
        '• کانال عمومی: <code>@username</code>\n' +
        '• کانال خصوصی: <code>-100xxxxxxxxxx</code>\n\n' +
        '⚠️ ربات باید ادمین آن کانال باشد.\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'chmctgl': {
      const s = await loadSettings(env);
      const newVal = s.multichannel_enabled === 'true' ? 'false' : 'true';
      await setSetting(env, 'multichannel_enabled', newVal);
      await answerCb(env, cbId, newVal === 'true' ? '✅ انتشار چندکاناله فعال شد' : '❌ انتشار چندکاناله غیرفعال شد');
      return editScreen(env, chatId, messageId, await screenChannels(env));
    }

    case 'health':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenHealth(env));

    case 'hlthchk': {
      await answerCb(env, cbId, '⏳ در حال تست اتصال...');
      const summary = await runQualityChecks(env, MANUAL_CHECK_BATCH);
      await sendMsg(
        env,
        chatId,
        '🧪 <b>نتیجه تست اتصال</b>\n\n' +
        '• تست‌شده: ' + toFa(summary.checked) + '\n' +
        '• ✅ موفق: ' + toFa(summary.ok) + '\n' +
        '• ❌ ناموفق: ' + toFa(summary.fail) + '\n' +
        '• ⛔️ غیرقابل تست: ' + toFa(summary.unsupported) + '\n\n' +
        (summary.checked > 0
          ? '💡 موارد بیشتری نیاز به تست دارند؟ دوباره این دکمه را بزنید.'
          : '📭 موردی برای تست باقی نمانده است (در ۲۴ ساعت اخیر تست شده‌اند).')
      );
      return editScreen(env, chatId, messageId, await screenHealth(env));
    }

    case 'hlthatgl': {
      const s = await loadSettings(env);
      const newVal = s.auto_check_enabled === 'true' ? 'false' : 'true';
      await setSetting(env, 'auto_check_enabled', newVal);
      await answerCb(env, cbId, newVal === 'true' ? '✅ تست خودکار فعال شد' : '❌ تست خودکار غیرفعال شد');
      return editScreen(env, chatId, messageId, await screenHealth(env));
    }

    case 'hlthgtgl': {
      const s = await loadSettings(env);
      const newVal = s.publish_require_test === 'true' ? 'false' : 'true';
      await setSetting(env, 'publish_require_test', newVal);
      if (newVal === 'true') {
        const okRow = await env.DB.prepare(
          "SELECT COUNT(*) AS c FROM proxies WHERE status = 'pending' AND validity = 'reachable'"
        ).first();
        const allRow = await env.DB.prepare(
          "SELECT COUNT(*) AS c FROM proxies WHERE status = 'pending'"
        ).first();
        await answerCb(env, cbId, '🚦 گیت انتشار فعال شد');
        await sendMsg(
          env,
          chatId,
          '🚦 <b>گیت انتشار فعال شد</b>\n\n' +
          'از این پس فقط پروکسی‌های با تست اتصال موفق (TCP) منتشر می‌شوند.\n' +
          '• واجد شرایط فعلی: ' + toFa((okRow && okRow.c) || 0) + ' از ' + toFa((allRow && allRow.c) || 0) + ' مورد صف\n\n' +
          '⚠️ اگر هیچ پروکسی‌ای تست موفق نداشته باشید، انتشار متوقف می‌ماند تا تست‌ها انجام شود.'
        );
      } else {
        await answerCb(env, cbId, 'گیت انتشار غیرفعال شد');
      }
      return editScreen(env, chatId, messageId, await screenHealth(env));
    }

    case 'qlist': {
      const st = String(arg || 'pending');
      const page = parseInt(arg2, 10) || 1;
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenProxyList(env, st, page));
    }

    case 'qp': {
      const pid = parseInt(arg, 10);
      if (!Number.isInteger(pid)) {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenProxyDetail(env, pid));
    }

    case 'qptest': {
      const pid = parseInt(arg, 10);
      await answerCb(env, cbId, '⏳ در حال تست اتصال...');
      const r = await checkSingleProxy(env, pid);
      if (!r.ok) {
        await sendMsg(env, chatId, '❌ ' + escapeHtml(r.error || 'خطای نامشخص'));
      } else {
        const p = r.probe;
        const labels = {
          tcp_ok: '✅ اتصال TCP برقرار شد' + (p.durationMs != null ? ' (' + toFa(p.durationMs) + 'ms)' : ''),
          tcp_fail: '❌ اتصال TCP برقرار نشد' + (p.error ? ': <code>' + escapeHtml(truncate(p.error, 120)) + '</code>' : ''),
          unsupported: '⛔️ تست در این محیط ممکن نیست' + (p.error ? ' (' + escapeHtml(String(p.error)) + ')' : ''),
        };
        await sendMsg(
          env,
          chatId,
          '🧪 <b>نتیجه تست اتصال</b>\n\n' + (labels[p.result] || p.result) +
          (r.score != null ? '\n\n⭐️ امتیاز کیفیت جدید: ' + toFa(r.score) + '٪' : '') +
          '\n\n⚠️ تست در سطح TCP است و کارکرد واقعی پروکسی MTProto را تضمین نمی‌کند.'
        );
      }
      return editScreen(env, chatId, messageId, await screenProxyDetail(env, pid));
    }

    case 'qpreq': {
      const pid = parseInt(arg, 10);
      const p = await env.DB.prepare('SELECT * FROM proxies WHERE id = ?').bind(pid).first();
      if (!p) return editScreen(env, chatId, messageId, await screenQueue(env));
      await answerCb(env, cbId);
      const isUnknown = p.status === 'unknown';
      const text =
        '🔁 <b>بازگشت پروکسی به صف</b>\n\n' +
        '🖥 سرور: <code>' + escapeHtml(String(p.server)) + '</code>\n' +
        '📤 وضعیت فعلی: ' + (isUnknown ? '❓ نامشخص' : '❌ ناموفق') + '\n\n' +
        (isUnknown
          ? '⚠️ این مورد ممکن است قبلاً در کانال منتشر شده باشد؛ بازگشت به صف می‌تواند پیام تکراری ایجاد کند.'
          : 'این مورد قطعاً منتشر نشده است و بازگشت آن به صف امن است.') +
        '\n\nادامه می‌دهید؟ (شمارنده تلاش‌ها صفر می‌شود؛ تاریخچه حفظ می‌شود)';
      const keyboard = [
        [btn('✅ بله، بازگشت به صف', 'qpreqc', pid), btn('❌ انصراف', 'qp', pid)],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'qpreqc': {
      const pid = parseInt(arg, 10);
      await env.DB.prepare(
        "UPDATE proxies SET status = 'pending', sending_since = NULL, attempts = 0 WHERE id = ? AND status IN ('failed', 'unknown')"
      ).bind(pid).run();
      await logEvent(env, 'warn', 'proxy_requeued_by_owner', { proxy_id: pid });
      await answerCb(env, cbId, '🔁 پروکسی به صف بازگشت');
      return editScreen(env, chatId, messageId, await screenProxyDetail(env, pid));
    }

    case 'qpdel': {
      const pid = parseInt(arg, 10);
      const p = await env.DB.prepare('SELECT * FROM proxies WHERE id = ?').bind(pid).first();
      if (!p) return editScreen(env, chatId, messageId, await screenQueue(env));
      await answerCb(env, cbId);
      const text =
        '🗑 <b>حذف پروکسی</b>\n\n' +
        '🖥 سرور: <code>' + escapeHtml(String(p.server)) + '</code>\n' +
        '🔌 پورت: <code>' + toFa(p.port) + '</code>\n\n' +
        'پروکسی به همراه تاریخچه ارسال و تست‌هایش حذف می‌شود. ادامه می‌دهید؟';
      const keyboard = [
        [btn('✅ بله، حذف کن', 'qpdelc', pid), btn('❌ انصراف', 'qp', pid)],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'qpdelc': {
      const pid = parseInt(arg, 10);
      await env.DB.batch([
        env.DB.prepare('DELETE FROM deliveries WHERE proxy_id = ?').bind(pid),
        env.DB.prepare('DELETE FROM queue_attempts WHERE proxy_id = ?').bind(pid),
        env.DB.prepare('DELETE FROM proxy_checks WHERE proxy_id = ?').bind(pid),
        env.DB.prepare('DELETE FROM proxies WHERE id = ?').bind(pid),
      ]);
      await logEvent(env, 'info', 'proxy_deleted_by_owner', { proxy_id: pid });
      await answerCb(env, cbId, '🗑 پروکسی حذف شد');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'qmode': {
      const s = await loadSettings(env);
      const newMode = s.selection_mode === 'newest' ? 'fifo' : 'newest';
      await setSetting(env, 'selection_mode', newMode);
      await answerCb(env, cbId, newMode === 'newest' ? '🔀 حالت: جدیدترین' : '🔀 حالت: ترتیبی (FIFO)');
      return editScreen(env, chatId, messageId, await screenQueue(env));
    }

    case 'qcap': {
      const s = await loadSettings(env);
      await setInputState(env, 'set_queue_cap', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '⚙️ حداکثر ظرفیت صف را بفرستید:\n\n' +
        '• عددی بین ۰ تا ۱۰۰۰۰۰۰\n' +
        '• ۰ = نامحدود\n' +
        '• مقدار فعلی: ' + (clampInt(s.queue_max_capacity, 0, 1000000, 0) > 0 ? toFa(clampInt(s.queue_max_capacity, 0, 1000000, 0)) : 'نامحدود') + '\n\n' +
        '💡 هنگام پر بودن صف، پروکسی‌های جدید از منابع دریافت نمی‌شوند.\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'tpls':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenTemplates(env));

    case 'tplo': {
      const tid = parseInt(arg, 10);
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenTemplateDetail(env, tid));
    }

    case 'tplact': {
      const tid = parseInt(arg, 10);
      await env.DB.prepare(
        'UPDATE message_templates SET is_active = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE kind = \'proxy\''
      ).bind(tid).run();
      await answerCb(env, cbId, '✅ قالب فعال شد');
      return editScreen(env, chatId, messageId, await screenTemplateDetail(env, tid));
    }

    case 'tpled': {
      const tid = parseInt(arg, 10);
      const t = await env.DB.prepare('SELECT * FROM message_templates WHERE id = ?').bind(tid).first();
      if (!t) return editScreen(env, chatId, messageId, await screenTemplates(env));
      await setInputState(env, 'tpl_edit', { id: tid });
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '✏️ متن جدید قالب «' + escapeHtml(truncate(t.name, 40)) + '» را بفرستید (HTML مجاز است):\n\n' +
        'متن فعلی:\n<code>' + escapeHtml(truncate(t.template, 600)) + '</code>\n\n' +
        'Placeholders مجاز: {title} {server} {port} {secret}\n' +
        '⚠️ Placeholder ناشناخته پذیرفته نمی‌شود.\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'tplprev': {
      const tid = parseInt(arg, 10);
      const t = await env.DB.prepare('SELECT template FROM message_templates WHERE id = ?').bind(tid).first();
      if (!t) return editScreen(env, chatId, messageId, await screenTemplates(env));
      await answerCb(env, cbId);
      await sendPreview(env, chatId, 'پیش‌نمایش قالب انتخاب‌شده', t.template);
      return;
    }

    case 'tpldel': {
      const tid = parseInt(arg, 10);
      const t = await env.DB.prepare('SELECT * FROM message_templates WHERE id = ?').bind(tid).first();
      if (!t) return editScreen(env, chatId, messageId, await screenTemplates(env));
      await answerCb(env, cbId);
      const text =
        '🗑 <b>حذف قالب</b>\n\n' +
        'قالب: «' + escapeHtml(truncate(t.name, 50)) + '»' +
        (t.is_active === 1 ? '\n\n⚠️ این قالب فعال است؛ پس از حذف، اولین قالب دیگر فعال می‌شود.' : '');
      const keyboard = [
        [btn('✅ بله، حذف کن', 'tpldelc', tid), btn('❌ انصراف', 'tplo', tid)],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'tpldelc': {
      const tid = parseInt(arg, 10);
      await env.DB.prepare('DELETE FROM message_templates WHERE id = ?').bind(tid).run();
      const active = await env.DB.prepare(
        "SELECT id FROM message_templates WHERE kind = 'proxy' AND is_active = 1 LIMIT 1"
      ).first();
      if (!active) {
        await env.DB.prepare(
          "UPDATE message_templates SET is_active = 1 WHERE id = (SELECT id FROM message_templates WHERE kind = 'proxy' ORDER BY id ASC LIMIT 1)"
        ).run();
      }
      await answerCb(env, cbId, '🗑 قالب حذف شد');
      return editScreen(env, chatId, messageId, await screenTemplates(env));
    }

    case 'tplnew': {
      await setInputState(env, 'tpl_new_name', null);
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '➕ <b>قالب جدید</b>\n\n' +
        'نام قالب را بفرستید (حداکثر ۴۰ کاراکتر):\n\n' +
        'برای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'clean':
      await answerCb(env, cbId);
      return editScreen(env, chatId, messageId, await screenCleanup(env));

    case 'setret': {
      const kinds = {
        log: ['log_retention_days', 'لاگ‌ها', 1, 365],
        att: ['attempts_retention_days', 'تاریخچه تلاش‌ها و تست‌ها', 1, 365],
        proxy: ['proxy_retention_days', 'پروکسی‌های قدیمی (۰ = هرگز)', 0, 3650],
        bkp: ['backups_retention_days', 'سوابق بکاپ', 1, 365],
      };
      const k = kinds[String(arg || '')];
      if (!k) {
        await answerCb(env, cbId, '⚠️ نامعتبر');
        return;
      }
      await setInputState(env, 'set_retention', { key: k[0], title: k[1], min: k[2], max: k[3] });
      await answerCb(env, cbId);
      await sendMsg(
        env,
        chatId,
        '📅 مدت نگهداری «' + k[1] + '» را بر حسب روز بفرستید:\n\n' +
        '• عددی بین ' + toFa(k[2]) + ' تا ' + toFa(k[3]) + '\n' +
        (k[2] === 0 ? '• ۰ یعنی هرگز حذف نشود\n' : '') +
        '\nبرای انصراف /cancel بفرستید.'
      );
      return;
    }

    case 'cleanrun': {
      await answerCb(env, cbId);
      const text =
        '🧹 <b>اجرای پاک‌سازی</b>\n\n' +
        'طبق تنظیمات نگهداری فعلی، داده‌های قدیمی حذف می‌شوند.\n' +
        'تنظیمات، منابع، قالب‌ها، پروکسی‌های صف و موارد نامشخص حذف نمی‌شوند.\n\nادامه می‌دهید؟';
      const keyboard = [
        [btn('✅ اجرا کن', 'cleanrunc'), btn('❌ انصراف', 'clean')],
      ];
      return editScreen(env, chatId, messageId, { text: text, keyboard: keyboard });
    }

    case 'cleanrunc': {
      await answerCb(env, cbId, '⏳ در حال پاک‌سازی...');
      try {
        const rep = await cleanupSystem(env, { manual: true });
        await sendMsg(
          env,
          chatId,
          '🧹 <b>نتیجه پاک‌سازی</b>\n\n' +
          '• لاگ‌ها: ' + toFa(rep.logs) + ' رکورد\n' +
          '• تلاش‌های انتشار: ' + toFa(rep.attempts) + '\n' +
          '• تاریخچه تست اتصال: ' + toFa(rep.checks) + '\n' +
          '• سابقه آپدیت‌ها: ' + toFa(rep.processed_updates) + '\n' +
          '• سوابق بکاپ: ' + toFa(rep.backups) + '\n' +
          '• پروکسی‌های قدیمی: ' + toFa(rep.proxies)
        );
      } catch (e) {
        await logEvent(env, 'error', 'cleanup_failed', { error: String((e && e.message) || e), manual: true });
        await sendMsg(
          env,
          chatId,
          '❌ پاک‌سازی ناموفق بود (هیچ موردی «موفق» ثبت نشد):\n<code>' +
            escapeHtml(truncate(String((e && e.message) || e), 250)) + '</code>'
        );
      }
      return editScreen(env, chatId, messageId, await screenCleanup(env));
    }

    default:
      await answerCb(env, cbId, '⚠️ عملیات ناشناخته');
  }
}

function isOwner(env, from) {
  if (!env.OWNER_ID || !from || !from.id) return false;
  return String(from.id) === String(env.OWNER_ID).trim();
}

async function showMainMenu(env, chatId, note) {
  const screen = await screenMain(env);
  await sendMsg(env, chatId, (note ? note + '\n\n' : '') + screen.text, screen.keyboard);
}

async function cmdSetup(env, chatId) {
  try {
    await runMigrations(env);
    await sendMsg(
      env,
      chatId,
      '✅ <b>راه‌اندازی اولیه با موفقیت انجام شد.</b>\n\n' +
      '• جداول ساخته/به‌روزرسانی شدند:\n' +
      '  sources، proxies، deliveries، settings، message_templates، system_logs\n' +
      '  locks، processed_updates، notification_settings، backups، queue_attempts\n' +
      '• تنظیمات پیش‌فرض، قالب اولیه پیام و تنظیمات اعلان ایجاد شد\n\n' +
      '💡 این دستور تکرارپذیر است و به داده‌های موجود آسیبی نمی‌زند.\n\n' +
      'برای شروع /panel را بفرستید. 🚀'
    );
  } catch (e) {
    await sendMsg(
      env,
      chatId,
      '❌ <b>خطا در راه‌اندازی دیتابیس:</b>\n<code>' + escapeHtml(truncate(String((e && e.message) || e), 300)) + '</code>\n\n' +
      '💡 اتصال D1 با نام دقیق DB را در تنظیمات Worker بررسی کنید.'
    );
  }
}
async function cmdHelp(env, chatId) {
  const screen = await screenHelp(env);
  await sendMsg(env, chatId, screen.text, screen.keyboard);
}
async function handleMessage(env, msg) {
  if (!msg || !msg.chat || !msg.from) return;

  if (msg.chat.type && msg.chat.type !== 'private') return;

  if (!isOwner(env, msg.from)) {
    await logEvent(env, 'warn', 'unauthorized_message', {
      user_id: msg.from.id,
      username: msg.from.username || null,
      text: truncate(String(msg.text || ''), 100),
    });
    await notifyOwner(
      env,
      'security',
      '🔒 <b>تلاش غیرمجاز برای استفاده از ربات</b>\n\n' +
        '👤 کاربر: <code>' + escapeHtml(String(msg.from.id)) + '</code>' +
        (msg.from.username ? ' (@' + escapeHtml(msg.from.username) + ')' : '') + '\n' +
        '💬 پیام: ' + escapeHtml(truncate(String(msg.text || msg.caption || '(بدون متن)'), 100))
    );
    try {
      await sendMsg(
        env,
        msg.chat.id,
        '⛔️ شما مجاز به استفاده از این ربات نیستید.\n\n' +
        '👤 شناسه تلگرام شما: <code>' + escapeHtml(String(msg.from.id)) + '</code>\n' +
        '💡 اگر مالک ربات هستید، این شناسه را در متغیر OWNER_ID ورکر قرار دهید.'
      );
    } catch (e) { /* نادیده */ }
    return;
  }

  const chatId = msg.chat.id;
  const text = String(msg.text || '').trim();

  let state = null;
  try {
    state = await loadInputState(env);
  } catch (e) {
    state = null;
  }

  if (msg.document) {
    const st = state && Date.now() - (state.ts || 0) <= INPUT_STATE_TTL_MS ? state : null;
    if (st && st.action === 'restore_wait') return handleRestoreFile(env, chatId, msg.document);
    await clearInputState(env);
    await sendMsg(
      env,
      chatId,
      '⚠️ فایل دریافت شد، اما بازیابی در انتظار نیست.\n\n' +
      '💡 ابتدا از بخش «💾 بکاپ و بازیابی» گزینه «♻️ بازیابی از فایل» را انتخاب کنید.'
    );
    return;
  }

  if (!text) {
    await sendMsg(env, chatId, '⚠️ فقط پیام متنی پشتیبانی می‌شود.');
    return;
  }

  if (text.startsWith('/')) {
    const cmd = text.split(/[\s@]+/)[0].toLowerCase();

    const skipAwareActions = { add_source_name: 1, src_search: 1 };
    if (!(state && cmd === '/skip' && skipAwareActions[state.action])) {
      if (state) await clearInputState(env);

      if (cmd === '/cancel') {
        await showMainMenu(env, chatId, '✅ عملیات لغو شد.');
        return;
      }
      if (cmd === '/start' || cmd === '/panel') {
        await showMainMenu(env, chatId);
        return;
      }
      if (cmd === '/setup') {
        await cmdSetup(env, chatId);
        return;
      }
      if (cmd === '/help') {
        await cmdHelp(env, chatId);
        return;
      }
      await sendMsg(env, chatId, '❓ دستور ناشناخته است. /panel را امتحان کنید.');
      return;
    }
  }

  if (state) {
    if (Date.now() - (state.ts || 0) > INPUT_STATE_TTL_MS) {
      await clearInputState(env);
    } else {
      return handleOwnerInput(env, chatId, state, text);
    }
  }

  await showMainMenu(env, chatId, '👋 برای مدیریت سیستم، از پنل زیر استفاده کنید:');
}

async function handleUpdate(env, update) {
  if (!update || !env.DB) return;
  try {
    await ensureSchema(env);
  } catch (e) {
    console.error('ensureSchema failed:', e && e.message);
    return;
  }

  const updateId = update.update_id;
  const trackable = Number.isInteger(updateId) && updateId > 0;
  if (trackable) {
    try {
      const claimed = await env.DB.prepare(
        `INSERT INTO processed_updates (update_id, status, created_at)
         VALUES (?, 'processing', ?)
         ON CONFLICT(update_id) DO NOTHING`
      )
        .bind(updateId, Date.now())
        .run();
      const changed = claimed && claimed.meta && claimed.meta.changes ? claimed.meta.changes : 0;
      if (changed !== 1) {
        const row = await env.DB.prepare(
          'SELECT status, created_at FROM processed_updates WHERE update_id = ?'
        )
          .bind(updateId)
          .first();
        if (row) {
          if (row.status === 'done') return; 
          if (row.status === 'processing' && Date.now() - (row.created_at || 0) < 120 * 1000) {
            return; 
          }
          await env.DB.prepare(
            `UPDATE processed_updates SET status = 'processing', created_at = ? WHERE update_id = ?`
          )
            .bind(Date.now(), updateId)
            .run();
        }
      }
    } catch (e) {
    }
  }

  let outcome = 'done';
  try {
    if (update.message) await handleMessage(env, update.message);
    else if (update.callback_query) await handleCallback(env, update.callback_query);
  } catch (e) {
    outcome = 'failed';
    throw e;
  } finally {
    if (trackable) {
      try {
        await env.DB.prepare(
          'UPDATE processed_updates SET status = ?, processed_at = ? WHERE update_id = ?'
        )
          .bind(outcome, Date.now(), updateId)
          .run();
      } catch (e) { /* نادیده */ }
    }
  }
}

async function selfHealWebhook(env, origin) {
  const out = { bot: null, webhookUrl: '', action: 'skipped', pendingUpdates: 0, lastError: null };
  if (!env.BOT_TOKEN) {
    out.action = 'BOT_TOKEN not configured';
    return out;
  }
  const targetUrl = origin.replace(/\/+$/, '') + WEBHOOK_PATH;

  let info = null;
  try {
    info = await tgCall(env, 'getWebhookInfo', {});
  } catch (e) {
    out.action = 'getWebhookInfo failed: ' + String((e && e.message) || e);
    return out;
  }
  try {
    const me = await tgCall(env, 'getMe', {});
    out.bot = me && me.username ? '@' + me.username : null;
  } catch (e) {
    out.bot = 'getMe failed: ' + String((e && e.message) || e);
  }

  out.webhookUrl = (info && info.url) || '';
  out.pendingUpdates = info && info.pending_update_count != null ? info.pending_update_count : 0;
  out.lastError = (info && info.last_error_message) || null;

  const needsFix = out.webhookUrl !== targetUrl || !!out.lastError;
  if (needsFix) {
    const secret = String(env.WEBHOOK_SECRET || '').trim();
    const params = {
      url: targetUrl,
      allowed_updates: ['message', 'callback_query'],
      drop_pending_updates: false,
    };
    if (secret) params.secret_token = secret;
    try {
      await tgCall(env, 'setWebhook', params);
      out.action = 're-registered';
      out.webhookUrl = targetUrl;
      try {
        const fresh = await tgCall(env, 'getWebhookInfo', {});
        out.pendingUpdates = fresh && fresh.pending_update_count != null ? fresh.pending_update_count : 0;
        out.lastError = (fresh && fresh.last_error_message) || null;
      } catch (e) { /* نادیده */ }
      try {
        const lastNotify = parseInt((await getSetting(env, 'last_webhook_fix_notify', '0')) || '0', 10) || 0;
        if (env.OWNER_ID && Date.now() - lastNotify > 3600 * 1000) {
          await setSetting(env, 'last_webhook_fix_notify', String(Date.now()));
          await sendMsg(
            env,
            env.OWNER_ID,
            '✅ <b>وب‌هوک ربات با موفقیت ثبت/ترمیم شد.</b>\n\n' +
            '🔗 آدرس: <code>' + escapeHtml(targetUrl) + '</code>\n' +
            '🤖 ربات: ' + (out.bot && out.bot.startsWith('@') ? out.bot : '—') + '\n\n' +
            'اکنون ربات کاملاً فعال است. برای شروع /panel را بفرستید. 🚀'
          );
        }
      } catch (e) { /* نادیده */ }
    } catch (e) {
      out.action = 'setWebhook failed: ' + String((e && e.message) || e);
    }
  } else {
    out.action = 'ok (already registered)';
  }
  return out;
}

const PANEL_DEFAULT_PATH = '/panel';
const PANEL_SESSION_COOKIE = 'mt_panel_sess';
const PANEL_SESSION_TTL_MS = 8 * 3600 * 1000;      
const PANEL_LOGIN_MAX_FAILS = 5;                    
const PANEL_LOCKOUT_MS = 15 * 60 * 1000;            
const PANEL_ATTEMPT_TTL_MS = 30 * 24 * 3600 * 1000; 
const PANEL_LOGIN_JSON_LIMIT = 4 * 1024;            
const PANEL_JSON_LIMIT = 64 * 1024;                 
const PANEL_TG_CACHE_MS = 5 * 60 * 1000;            

const PANEL_EDITABLE_SETTINGS = {
  show_title: { t: 'bool', label: 'نمایش عنوان' },
  show_server: { t: 'bool', label: 'نمایش سرور' },
  show_port: { t: 'bool', label: 'نمایش پورت' },
  show_secret: { t: 'bool', label: 'نمایش سکرت' },
  title_text: { t: 'text', max: 100, label: 'متن عنوان' },
  connect_button_enabled: { t: 'bool', label: 'دکمه اتصال' },
  connect_button_text: { t: 'text', max: 60, label: 'متن دکمه اتصال' },
  ad_when_empty: { t: 'bool', label: 'تبلیغ در صف خالی' },
  publish_interval_minutes: { t: 'int', min: 1, max: 1440, label: 'فاصله انتشار (دقیقه)' },
  publish_hours_start: { t: 'int', min: 0, max: 23, label: 'ساعت شروع انتشار' },
  publish_hours_end: { t: 'int', max: 23, min: 0, label: 'ساعت پایان انتشار' },
  queue_max_capacity: { t: 'int', min: 0, max: 1000000, label: 'ظرفیت صف' },
  max_proxy_age_days: { t: 'int', min: 0, max: 3650, label: 'حداکثر عمر پروکسی (روز)' },
  log_retention_days: { t: 'int', min: 1, max: 365, label: 'نگهداری لاگ‌ها (روز)' },
  attempts_retention_days: { t: 'int', min: 1, max: 365, label: 'نگهداری تلاش‌ها (روز)' },
  proxy_retention_days: { t: 'int', min: 0, max: 3650, label: 'نگهداری پروکسی‌های قدیمی (روز)' },
  backups_retention_days: { t: 'int', min: 1, max: 365, label: 'نگهداری سوابق بکاپ (روز)' },
  source_max_consecutive_errors: { t: 'int', min: 3, max: 100, label: 'آستانه خطای متوالی منبع' },
  selection_mode: { t: 'enum', vals: ['fifo', 'newest'], label: 'حالت انتخاب صف' },
  auto_check_enabled: { t: 'bool', label: 'تست اتصال خودکار' },
  publish_require_test: { t: 'bool', label: 'گیت انتشار (فقط تست‌شده)' },
  multichannel_enabled: { t: 'bool', label: 'انتشار چندکاناله' },
  auto_publish_enabled: { t: 'bool', label: 'انتشار خودکار' },
  queue_paused: { t: 'bool', label: 'توقف صف' },
  ad_enabled: { t: 'bool', label: 'تبلیغات فعال' },
  ad_text: { t: 'text', max: 3000, multiline: true, label: 'متن تبلیغ' },
  ad_link: { t: 'url', max: 1000, label: 'لینک تبلیغ' },
  ad_button_enabled: { t: 'bool', label: 'دکمه تبلیغ' },
  ad_button_text: { t: 'text', max: 60, label: 'متن دکمه تبلیغ' },
  ad_mode: { t: 'enum', vals: ['inline', 'separate'], label: 'حالت ارسال تبلیغ' },
};

function getPanelPath(env) {

  const isSet = env.PANEL_PATH !== undefined && env.PANEL_PATH !== null;
  const raw = isSet ? String(env.PANEL_PATH).trim() : PANEL_DEFAULT_PATH;
  if (!raw) return { ok: false, reason: 'PANEL_PATH نمی‌تواند خالی باشد.' };
  if (raw === '/') return { ok: false, reason: 'PANEL_PATH نمی‌تواند فقط / باشد.' };
  const norm = raw.replace(/\/+$/, '');
  if (!norm) return { ok: false, reason: 'PANEL_PATH نمی‌تواند فقط / باشد.' };
  if (!/^\/[A-Za-z0-9._-]{1,40}$/.test(norm)) {
    return { ok: false, reason: 'PANEL_PATH باید یک بخش با حروف، عدد، نقطه، زیرخط یا خط تیره باشد (مثال: /panel).' };
  }
  const lower = norm.toLowerCase();
  if (lower === '/webhook' || lower === '/setup') {
    return { ok: false, reason: 'PANEL_PATH با مسیرهای رزرو (/webhook و /setup) تداخل دارد.' };
  }
  return { ok: true, path: norm };
}

let _panelDisabledLogged = false;
function panelLogDisabledOnce(reason) {
  if (_panelDisabledLogged) return;
  _panelDisabledLogged = true;
  console.error('[panel] غیرفعال — PANEL_PATH نامعتبر:', reason);
}

function fakeBadGatewayPage() {
  const rid = crypto.randomUUID().replace(/-/g, '').slice(0, 16);
  const html =
    '<!doctype html>\n' +
    '<html lang="en">\n' +
    '<head>\n' +
    '  <title>502 Bad Gateway</title>\n' +
    '  <style>\n' +
    '    body{margin:0;font-family:Helvetica,Arial,sans-serif;background:#fff;color:#000}\n' +
    '    .w{max-width:600px;margin:12vh auto;padding:0 20px;text-align:center}\n' +
    '    h1{font-size:3.2em;font-weight:400;letter-spacing:-.03em;margin:0 0 .4em}\n' +
    '    .r{font-size:.95em;color:#666;margin:1.6em 0}\n' +
    '    .c{font-size:.85em;color:#999}\n' +
    '  </style>\n' +
    '</head>\n' +
    '<body>\n' +
    '  <div class="w">\n' +
    '    <h1>502 Bad Gateway</h1>\n' +
    '    <div class="c">cloudflare</div>\n' +
    '    <p>Please try again in a few minutes.</p>\n' +
    '    <div class="r">Ray ID: ' + rid + '</div>\n' +
    '  </div>\n' +
    '</body>\n' +
    '</html>';
  return new Response(html, {
    status: 200, /* v2.2.0 — ظاهر ۵۰2 نمایشی؛ پاسخ HTTP سالم */
    headers: { 'content-type': 'text/html; charset=utf-8' },
  });
}

function getPanelCredentials(env) {

  const raw = String(env.USPS == null ? '' : env.USPS);
  if (!raw.trim()) return { ok: false, reason: 'not_set' };
  const comma = raw.indexOf(',');
  if (comma === -1) return { ok: false, reason: 'bad_format' };
  const username = raw.slice(0, comma).trim();
  const password = raw.slice(comma + 1); /* بدون Trim — فاصله‌ها بخشی از رمزند */
  if (!username || !password.trim() || username.length > 100 || password.length > 200) {
    return { ok: false, reason: 'bad_format' };
  }
  return { ok: true, username: username, password: password };
}

function panelConfigReady(env) {
  return getPanelCredentials(env).ok && !!String(env.PANEL_SESSION_SECRET || '').trim();
}

async function panelHmacHex(secret, data) {
  const key = await crypto.subtle.importKey(
    'raw',
    new TextEncoder().encode(secret),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign']
  );
  const sig = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(data));
  const bytes = new Uint8Array(sig);
  let hex = '';
  for (const b of bytes) hex += b.toString(16).padStart(2, '0');
  return hex;
}

function panelB64u(obj) {
  let s = btoa(JSON.stringify(obj));
  s = s.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  return s;
}

function panelUnb64u(str) {
  let s = String(str || '').replace(/-/g, '+').replace(/_/g, '/');
  while (s.length % 4) s += '=';
  try {
    return JSON.parse(atob(s));
  } catch (e) {
    return null;
  }
}

function panelRandomToken(nBytes) {
  const buf = new Uint8Array(nBytes || 24);
  crypto.getRandomValues(buf);
  let hex = '';
  for (const b of buf) hex += b.toString(16).padStart(2, '0');
  return hex;
}

async function panelCreateSession(env) {
  const secret = String(env.PANEL_SESSION_SECRET || '');
  const now = Date.now();
  const sid = panelRandomToken(32); 
  const cs = panelRandomToken(24);  
  const exp = now + PANEL_SESSION_TTL_MS;

  await env.DB.prepare(
    'INSERT INTO panel_sessions (sid, created_at, expires_at, revoked_at, cs_hash) VALUES (?, ?, ?, NULL, ?)'
  ).bind(sid, now, exp, await sha256Hex(cs)).run();
  const payload = {
    v: 2,
    sid: sid,
    iat: now,
    exp: exp,
    cs: cs,
  };
  const body = panelB64u(payload);
  const sig = await panelHmacHex(secret, body);
  return { token: body + '.' + sig, csrf: payload.cs, exp: payload.exp, sid: sid };
}

function parseCookieHeader(header, name) {
  for (const part of String(header || '').split(';')) {
    const eq = part.indexOf('=');
    if (eq === -1) continue;
    if (part.slice(0, eq).trim() === name) return part.slice(eq + 1).trim();
  }
  return null;
}

async function panelVerifySession(env, request) {
  const secret = String(env.PANEL_SESSION_SECRET || '').trim();
  if (!secret) return null;
  const cookie = parseCookieHeader(request.headers.get('cookie'), PANEL_SESSION_COOKIE);
  if (!cookie) return null;
  const dot = cookie.lastIndexOf('.');
  if (dot <= 0) return null;
  const body = cookie.slice(0, dot);
  const sig = cookie.slice(dot + 1);
  const expect = await panelHmacHex(secret, body);
  if (!safeEqual(expect, sig)) return null;
  const payload = panelUnb64u(body);
  if (!payload || typeof payload.exp !== 'number' || payload.exp <= Date.now()) return null;
  if (typeof payload.cs !== 'string' || payload.cs.length < 16) return null;

  if (typeof payload.sid !== 'string' || !/^[0-9a-f]{32,64}$/.test(payload.sid)) return null;
  let row = null;
  try {
    row = await env.DB.prepare(
      'SELECT expires_at, revoked_at, cs_hash FROM panel_sessions WHERE sid = ?'
    ).bind(payload.sid).first();
  } catch (e) {
    return null; 
  }
  if (!row) return null;                       
  if (row.revoked_at != null) return null;      
  if (row.expires_at <= Date.now()) return null; 
  const csHash = await sha256Hex(payload.cs);
  if (typeof row.cs_hash !== 'string' || csHash !== row.cs_hash) return null; 
  return payload;
}

async function panelLoginGate(env, ip, username) {
  let retryAfterSec = 0;
  let blocked = null;
  const key = username ? String(username).slice(0, 100) : null; 
  try {
    const ipRow = await env.DB.prepare(
      'SELECT fail_count, locked_until FROM panel_login_attempts WHERE ip = ?'
    ).bind(ip).first();
    if (ipRow && ipRow.locked_until && ipRow.locked_until > Date.now()) {
      blocked = 'ip';
      retryAfterSec = Math.max(retryAfterSec, Math.ceil((ipRow.locked_until - Date.now()) / 1000));
    }
  } catch (e) {

  }
  if (!blocked && key) {
    try {
      const uRow = await env.DB.prepare(
        'SELECT fail_count, locked_until FROM panel_login_user_attempts WHERE username = ?'
      ).bind(key).first();
      if (uRow && uRow.locked_until && uRow.locked_until > Date.now()) {
        blocked = 'username';
        retryAfterSec = Math.max(retryAfterSec, Math.ceil((uRow.locked_until - Date.now()) / 1000));
      }
    } catch (e) {

    }
  }
  return { allowed: !blocked, retryAfterSec: retryAfterSec, blocked: blocked };
}

const PANEL_ATTEMPT_UPSERT_SQL = (table, keyCol) =>
  `INSERT INTO ${table} (${keyCol}, fail_count, locked_until, last_attempt_at)
   VALUES (?, 1, 0, ?)
   ON CONFLICT(${keyCol}) DO UPDATE SET
     fail_count = CASE WHEN last_attempt_at < ? THEN 1 ELSE fail_count + 1 END,
     locked_until = CASE
       WHEN (CASE WHEN last_attempt_at < ? THEN 1 ELSE fail_count + 1 END) >= ? THEN ?
       ELSE locked_until END,
     last_attempt_at = excluded.last_attempt_at`;

async function panelLoginFailed(env, ip, username) {
  const now = Date.now();
  const windowStart = now - PANEL_LOCKOUT_MS;
  const key = username ? String(username).slice(0, 100) : null;
  try {
    await env.DB.prepare(PANEL_ATTEMPT_UPSERT_SQL('panel_login_attempts', 'ip'))
      .bind(ip, now, windowStart, windowStart, PANEL_LOGIN_MAX_FAILS, now + PANEL_LOCKOUT_MS)
      .run();
  } catch (e) {
    console.error('panelLoginFailed(ip):', e && e.message);
  }
  if (key) {
    try {
      await env.DB.prepare(PANEL_ATTEMPT_UPSERT_SQL('panel_login_user_attempts', 'username'))
        .bind(key, now, windowStart, windowStart, PANEL_LOGIN_MAX_FAILS, now + PANEL_LOCKOUT_MS)
        .run();
    } catch (e) {
      console.error('panelLoginFailed(username):', e && e.message);
    }
  }
}

async function panelLoginSucceeded(env, ip, username) {
  try {
    await env.DB.prepare('DELETE FROM panel_login_attempts WHERE ip = ?').bind(ip).run();
  } catch (e) {

  }
  if (username) {
    try {
      await env.DB.prepare('DELETE FROM panel_login_user_attempts WHERE username = ?')
        .bind(String(username).slice(0, 100)).run();
    } catch (e) {

    }
  }
}

function panelJson(data, status, extraHeaders) {
  return new Response(JSON.stringify(data), {
    status: status || 200,
    headers: Object.assign(
      {
        'content-type': 'application/json; charset=utf-8',
        'cache-control': 'no-store',
        'x-content-type-options': 'nosniff',
      },
      extraHeaders || {}
    ),
  });
}

function panelOk(data) {
  return panelJson(Object.assign({ ok: true }, data || {}));
}

function panelErr(status, code, message) {
  return panelJson({ ok: false, error: message, code: code }, status);
}

function panelHtml(body, status, nonce) {
  const csp =
    "default-src 'none'; style-src 'nonce-" + nonce + "'; script-src 'nonce-" + nonce + "'; " +
    "connect-src 'self'; img-src 'self' data:; font-src data:; base-uri 'none'; " +
    "frame-ancestors 'none'; form-action 'none'";
  return new Response(body, {
    status: status || 200,
    headers: {
      'content-type': 'text/html; charset=utf-8',
      'cache-control': 'no-store',
      'x-content-type-options': 'nosniff',
      'x-frame-options': 'DENY',
      'referrer-policy': 'no-referrer',
      'content-security-policy': csp,
    },
  });
}

async function panelReadJson(request, limit) {
  let buf;
  try {
    buf = await request.arrayBuffer();
  } catch (e) {
    return { err: panelErr(400, 'bad_body', 'خواندن بدنه درخواست ناموفق بود.') };
  }
  if (buf.byteLength > limit) {
    return { err: panelErr(413, 'too_large', 'حجم درخواست بیش از حد مجاز است.') };
  }
  try {
    return { json: JSON.parse(new TextDecoder().decode(buf)) };
  } catch (e) {
    return { err: panelErr(400, 'bad_json', 'ساختار JSON نامعتبر است.') };
  }
}

async function panelDoLogin(env, request, panelPath) {
  const ip = String(request.headers.get('cf-connecting-ip') || 'unknown');
  if (!panelConfigReady(env)) {
    return panelErr(503, 'not_configured', 'تنظیمات ورود پنل (USPS / PANEL_SESSION_SECRET) کامل نیست.');
  }

  const body = await panelReadJson(request, PANEL_LOGIN_JSON_LIMIT);
  if (body.err) return body.err;
  const username = String((body.json && body.json.username) || '');
  const password = String((body.json && body.json.password) || '');
  const gate = await panelLoginGate(env, ip, username);
  if (!gate.allowed) {
    return panelErr(
      429,
      'locked',
      'به دلیل تلاش‌های ناموفق زیاد، ورود موقتاً قفل شده است. حدود ' +
        toFa(Math.ceil(gate.retryAfterSec / 60)) + ' دقیقه دیگر دوباره امتحان کنید.'
    );
  }
  const creds = getPanelCredentials(env);
  const userOk = safeEqual(creds.username, username);
  const passOk = safeEqual(creds.password, password);
  if (!userOk || !passOk) {
    await panelLoginFailed(env, ip, username);
    await logEvent(env, 'warn', 'panel_login_failed', { ip: ip }); 
    const gate2 = await panelLoginGate(env, ip, username);
    return panelErr(
      401,
      'bad_credentials',
      gate2.allowed
        ? 'نام کاربری یا رمز عبور اشتباه است.'
        : 'تلاش‌های ناموفق زیاد بود؛ ورود به مدت ۱۵ دقیقه قفل شد.'
    );
  }
  await panelLoginSucceeded(env, ip, username);
  await logEvent(env, 'info', 'panel_login_ok', { ip: ip });
  let sess;
  try {
    sess = await panelCreateSession(env);
  } catch (e) {

    console.error('panelCreateSession failed:', e && e.message);
    return panelErr(500, 'session_error', 'ساخت نشست ناموفق بود. لطفاً دوباره تلاش کنید.');
  }
  return panelJson(
    { ok: true, csrf: sess.csrf, expires_at: sess.exp },
    200,
    {
      'set-cookie':
        PANEL_SESSION_COOKIE + '=' + sess.token +
        '; Path=' + panelPath + '; HttpOnly; Secure; SameSite=Lax; Max-Age=' +
        Math.floor(PANEL_SESSION_TTL_MS / 1000),
    }
  );
}

async function panelDoLogout(env, request, panelPath, session) {
  if (!session || typeof session.sid !== 'string') {
    return panelErr(401, 'unauthorized', 'نشست معتبر نیست.');
  }
  try {
    await env.DB.prepare(
      'UPDATE panel_sessions SET revoked_at = ? WHERE sid = ? AND revoked_at IS NULL'
    ).bind(Date.now(), session.sid).run();
  } catch (e) {
    console.error('panel logout revoke failed:', e && e.message);

    return panelErr(500, 'revoke_failed', 'ابطال نشست ناموفق بود؛ لطفاً دوباره تلاش کنید.');
  }
  await logEvent(env, 'info', 'panel_logout', { ip: String(request.headers.get('cf-connecting-ip') || 'unknown') });
  return panelJson({ ok: true }, 200, {
    'set-cookie':
      PANEL_SESSION_COOKIE + '=; Path=' + panelPath + '; HttpOnly; Secure; SameSite=Lax; Max-Age=0',
  });
}

const _panelTgCache = { at: 0, me: null, wh: null, down: false };

async function panelTgStatus(env) {
  if (!env.BOT_TOKEN) return { status: 'offline', label: 'تنظیم نشده', bot: null };
  const now = Date.now();
  if (_panelTgCache.at && now - _panelTgCache.at < PANEL_TG_CACHE_MS) {
    if (_panelTgCache.down) return { status: 'error', label: 'خطا در ارتباط', bot: null };
    return { status: 'online', label: 'آنلاین', bot: _panelTgCache.me, webhook: _panelTgCache.wh };
  }
  try {
    const me = await tgCall(env, 'getMe', {});
    let wh = null;
    try {
      wh = await tgCall(env, 'getWebhookInfo', {});
    } catch (e) {
      wh = null;
    }
    _panelTgCache.at = now;
    _panelTgCache.me = (me && me.username) || null;
    _panelTgCache.wh = wh;
    _panelTgCache.down = false;
    return { status: 'online', label: 'آنلاین', bot: _panelTgCache.me, webhook: wh };
  } catch (e) {
    _panelTgCache.at = now;
    _panelTgCache.down = true;
    return { status: 'error', label: 'خطا در ارتباط', bot: null };
  }
}

async function panelWebhookStatus(env, tgInfo) {
  const wh = tgInfo && tgInfo.webhook;
  if (!wh) return { status: 'unknown', label: 'نامشخص', note: '' };
  const origin = await getSetting(env, 'worker_origin', null);
  const target = origin ? origin.replace(/\/+$/, '') + WEBHOOK_PATH : null;
  const pending = wh.pending_update_count || 0;
  if (wh.last_error_message) {
    return { status: 'warning', label: 'هشدار', note: truncate(String(wh.last_error_message), 120) };
  }
  if (wh.url && target && wh.url === target) {
    return pending > 100
      ? { status: 'warning', label: 'هشدار', note: 'انباشت ' + pending + ' آپدیت پردازش‌نشده' }
      : { status: 'online', label: 'سالم', note: 'ثبت‌شده و بدون خطا' };
  }
  if (wh.url) {
    return { status: 'warning', label: 'هشدار', note: 'آدرس ثبت‌شده با این Worker یکی نیست' };
  }
  return { status: 'offline', label: 'ثبت نشده', note: 'وب‌هوک تنظیم نشده است' };
}

const _panelMonCache = { at: 0, data: null };

async function panelMonitorData(env, fresh) {
  const now = Date.now();
  if (!fresh && _panelMonCache.at && now - _panelMonCache.at < 10000 && _panelMonCache.data) {
    return _panelMonCache.data;
  }
  let settings = {};
  let counts = {};
  let lastBackup = null;
  let activity = [];
  let d1 = { status: 'online', label: 'آنلاین' };
  try {
    const results = await env.DB.batch([
      env.DB.prepare('SELECT key, value FROM settings'),
      env.DB.prepare('SELECT 1 AS ok'),
      env.DB.prepare(
        `SELECT
           (SELECT COUNT(*) FROM proxies) AS proxies_total,
           (SELECT COUNT(*) FROM proxies WHERE status = 'pending') AS pending,
           (SELECT COUNT(*) FROM proxies WHERE status = 'sending') AS sending,
           (SELECT COUNT(*) FROM proxies WHERE status = 'sent') AS sent,
           (SELECT COUNT(*) FROM proxies WHERE status = 'failed') AS failed,
           (SELECT COUNT(*) FROM proxies WHERE status = 'unknown') AS unknown,
           (SELECT COUNT(*) FROM sources) AS sources_total,
           (SELECT COUNT(*) FROM sources WHERE is_active = 1) AS sources_active,
           (SELECT COUNT(*) FROM sources WHERE last_error IS NOT NULL AND last_error != '') AS sources_error,
           (SELECT COUNT(*) FROM channels) AS channels_total,
           (SELECT COUNT(*) FROM channels WHERE is_active = 1) AS channels_active,
           (SELECT COUNT(*) FROM system_logs WHERE level = 'error' AND created_at >= datetime('now','-1 day')) AS errors_24h,
           (SELECT CAST(AVG(quality_score) AS INTEGER) FROM proxies) AS avg_quality,
           (SELECT COUNT(*) FROM proxies WHERE status = 'sending' AND (sending_since IS NULL OR sending_since <= ?)) AS stuck`
      ).bind(now - STUCK_SENDING_MS),
      env.DB.prepare('SELECT kind, size_bytes, created_at FROM backups ORDER BY id DESC LIMIT 1'),
      env.DB.prepare(
        "SELECT level, event, substr(details,1,300) AS details, operation, created_at FROM system_logs ORDER BY id DESC LIMIT 14"
      ),
    ]);
    for (const row of results[0].results || []) settings[row.key] = row.value;
    for (const key of Object.keys(DEFAULT_SETTINGS)) {
      if (settings[key] == null) settings[key] = DEFAULT_SETTINGS[key];
    }
    counts = results[2].results[0] || {};
    lastBackup = (results[3].results || [])[0] || null;
    activity = results[4].results || [];
  } catch (e) {

    d1 = { status: 'error', label: 'خطا' };
  }

  const tg = await panelTgStatus(env);
  const wh = await panelWebhookStatus(env, tg);

  const lastCron = parseInt(settings.last_cron_at || '0', 10) || 0;
  let cron = { status: 'unknown', label: 'نامشخص', note: 'هنوز اجرایی ثبت نشده', at: 0 };
  if (lastCron > 0) {
    const age = now - lastCron;
    cron = {
      status: age < 3 * 60 * 1000 ? 'online' : age < 15 * 60 * 1000 ? 'warning' : 'error',
      label: age < 3 * 60 * 1000 ? 'فعال' : age < 15 * 60 * 1000 ? 'هشدار' : 'قطع',
      note: '',
      at: lastCron,
    };
  }

  const data = {
    worker: { status: 'online', label: 'در حال اجرا', version: APP_VERSION },
    d1: d1,
    telegram: { status: tg.status, label: tg.label, bot: tg.bot },
    webhook: wh,
    cron: cron,
    counts: counts,
    schedule: {
      auto_publish_enabled: settings.auto_publish_enabled === 'true',
      publish_interval_minutes: publishIntervalMinutes(settings),
      next_publish_at: parseInt(settings.next_publish_at || '0', 10) || 0,
      last_publish_at: parseInt(settings.last_publish_at || '0', 10) || 0,
      last_collect_at: parseInt(settings.last_collect_at || '0', 10) || 0,
      queue_paused: settings.queue_paused === 'true',
    },
    recent_activity: activity,
    recent_errors: activity.filter((l) => l.level === 'error' || l.level === 'warn').slice(0, 5),
    last_backup: lastBackup,
  };
  if (d1.status === 'online') {
    _panelMonCache.at = now;
    _panelMonCache.data = data;
  }
  return data;
}

async function panelApplySettings(env, patch) {
  const applied = [];
  const errors = [];
  if (!patch || typeof patch !== 'object') return { applied: applied, errors: ['بدنه تنظیمات نامعتبر است.'] };
  for (const [key, rawValue] of Object.entries(patch)) {
    const spec = PANEL_EDITABLE_SETTINGS[key];
    if (!spec) {
      errors.push('کلید ناشناخته: ' + key);
      continue;
    }
    let value = null;
    if (spec.t === 'bool') {
      if (typeof rawValue === 'boolean') value = rawValue ? 'true' : 'false';
      else if (rawValue === 'true' || rawValue === 'false' || rawValue === '1' || rawValue === '0') {
        value = rawValue === 'true' || rawValue === '1' ? 'true' : 'false';
      } else {
        errors.push(key + ': مقدار بولی نامعتبر است.');
        continue;
      }
    } else if (spec.t === 'int') {
      const n = parseInt(faDigitsToEn(String(rawValue)).replace(/[^0-9-]/g, ''), 10);
      if (!Number.isInteger(n) || n < spec.min || n > spec.max) {
        errors.push(key + ': عددی بین ' + spec.min + ' تا ' + spec.max + ' لازم است.');
        continue;
      }
      value = String(n);
    } else if (spec.t === 'enum') {
      const v = String(rawValue || '');
      if (spec.vals.indexOf(v) === -1) {
        errors.push(key + ': فقط ' + spec.vals.join(' یا ') + ' مجاز است.');
        continue;
      }
      value = v;
    } else if (spec.t === 'url') {
      const v = validateAdLink(String(rawValue || ''));
      if (!v.ok) {
        errors.push(key + ': ' + v.reason);
        continue;
      }
      value = v.url;
    } else {

      const cleaned = spec.multiline
        ? cleanMultiline(rawValue, spec.max)
        : cleanText(rawValue, spec.max);
      if (key === 'title_text' || key === 'connect_button_text' || key === 'ad_button_text' || key === 'ad_text') {
        if (!cleaned && key !== 'ad_text') {
          errors.push(key + ': مقدار خالی مجاز نیست.');
          continue;
        }
      }
      value = cleaned;
    }
    if (value === null) continue;
    await setSetting(env, key, value);
    applied.push(key);
  }

  const settings = await loadSettings(env);
  if (applied.indexOf('publish_interval_minutes') !== -1 && settings.auto_publish_enabled === 'true') {
    await setSetting(env, 'next_publish_at', String(Date.now() + publishIntervalMinutes(settings) * 60 * 1000));
  }
  if (applied.indexOf('auto_publish_enabled') !== -1) {
    if (settings.auto_publish_enabled === 'true') {
      const nextAt = parseInt(settings.next_publish_at || '0', 10) || 0;
      if (nextAt < Date.now()) {
        await setSetting(env, 'next_publish_at', String(Date.now() + publishIntervalMinutes(settings) * 60 * 1000));
      }
    }
  }
  if (applied.indexOf('queue_paused') !== -1 && settings.queue_paused === 'false' && settings.auto_publish_enabled === 'true') {
    await setSetting(env, 'next_publish_at', String(Date.now() + 60 * 1000));
  }
  return { applied: applied, errors: errors };
}

async function panelBuildPreview(env, templateOverride) {
  const settings = await loadSettings(env);
  const tplRow = await getActiveTemplateRow(env);
  const next = await env.DB.prepare(
    "SELECT server, port, secret FROM proxies WHERE status = 'pending' ORDER BY id ASC LIMIT 1"
  ).first();
  const proxy = next || { server: 'proxy.example.com', port: 443, secret: 'dd' + '0123456789abcdef'.repeat(2) };
  const templateText = templateOverride != null ? templateOverride : (tplRow ? tplRow.template : '');
  let adInline = null;
  if (settings.ad_enabled === 'true' && String(settings.ad_text || '').trim()) {
    if (settings.ad_mode !== 'separate') adInline = String(settings.ad_text).trim();
  }
  let text = buildProxyMessage(settings, templateText, proxy, adInline);
  if (!text.trim()) text = '🛡 پروکسی MTProto';
  return {
    text: text,
    sample: !next,
    connect_url: buildConnectUrl(proxy),
    has_ad_inline: !!adInline,
  };
}

async function panelApiRoute(env, request, method, rest, url, session) {
  const q = url.searchParams;
  const idOf = (v) => {
    const n = parseInt(faDigitsToEn(String(v || '')), 10);
    return Number.isInteger(n) && n > 0 ? n : null;
  };

  if (method === 'GET' && rest.length === 1 && rest[0] === 'session') {
    return panelOk({ expires_at: session.exp, csrf: session.cs });
  }

  if (method === 'GET' && rest.length === 1 && rest[0] === 'monitor') {
    return panelOk(await panelMonitorData(env, q.get('fresh') === '1'));
  }

  if (method === 'GET' && rest.length === 1 && rest[0] === 'charts') {
    const days = clampInt(faDigitsToEn(q.get('days')), 7, 30, 14);
    const since = '-' + days + ' days';
    const res = await env.DB.batch([
      env.DB.prepare(
        "SELECT date(first_seen_at) AS d, COUNT(*) AS c FROM proxies WHERE first_seen_at >= date('now', ?) GROUP BY d ORDER BY d ASC"
      ).bind(since),
      env.DB.prepare(
        "SELECT date(sent_at) AS d, COUNT(*) AS c FROM deliveries WHERE status = 'sent' AND sent_at >= date('now', ?) GROUP BY d ORDER BY d ASC"
      ).bind(since),
      env.DB.prepare(
        "SELECT date(created_at) AS d, COUNT(*) AS c FROM deliveries WHERE status = 'failed' AND created_at >= date('now', ?) GROUP BY d ORDER BY d ASC"
      ).bind(since),
      env.DB.prepare(
        "SELECT date(created_at) AS d, COUNT(*) AS c FROM system_logs WHERE level = 'error' AND created_at >= date('now', ?) GROUP BY d ORDER BY d ASC"
      ).bind(since),
    ]);
    const rowsOf = (i) => (res[i] && res[i].results) || [];
    const sum = (rows) => rows.reduce((acc, r) => acc + (Number(r.c) || 0), 0);
    const published = rowsOf(1);
    const failed = rowsOf(2);
    return panelOk({
      days: days,
      fetched: rowsOf(0),
      published: published,
      failed: failed,
      errors: rowsOf(3),
      success: { sent: sum(published), failed: sum(failed) },
    });
  }

  if (rest[0] === 'sources') {
    if (method === 'GET' && rest.length === 1) {
      const filter = ['all', 'active', 'inactive', 'error'].indexOf(q.get('filter')) !== -1 ? q.get('filter') : 'all';
      const search = String(q.get('search') || '').trim().toLowerCase().slice(0, 40);
      const pageSize = clampInt(faDigitsToEn(q.get('page_size')), 5, 50, 10);
      let where = '1=1';
      const params = [];
      if (filter === 'active') where += ' AND is_active = 1';
      else if (filter === 'inactive') where += ' AND is_active = 0';
      else if (filter === 'error') where += " AND last_error IS NOT NULL AND last_error != ''";
      if (search) {
        where += ' AND (LOWER(name) LIKE ? OR LOWER(url) LIKE ?)';
        params.push('%' + search + '%', '%' + search + '%');
      }
      const totalRow = await env.DB.prepare('SELECT COUNT(*) AS c FROM sources WHERE ' + where)
        .bind(...params).first();
      const total = (totalRow && totalRow.c) || 0;
      const pageCount = Math.max(1, Math.ceil(total / pageSize));
      const page = clampInt(faDigitsToEn(q.get('page')), 1, pageCount, 1);
      const res = await env.DB.prepare(
        'SELECT * FROM sources WHERE ' + where + ' ORDER BY priority DESC, id ASC LIMIT ? OFFSET ?'
      ).bind(...params, pageSize, (page - 1) * pageSize).all();
      const stats = (await env.DB.prepare(
        `SELECT
           (SELECT COUNT(*) FROM sources) AS total,
           (SELECT COUNT(*) FROM sources WHERE is_active = 1) AS active,
           (SELECT COUNT(*) FROM sources WHERE last_error IS NOT NULL AND last_error != '') AS error`
      ).first()) || {};
      return panelOk({
        rows: res.results || [], total: total, page: page, page_count: pageCount,
        page_size: pageSize, filter: filter, search: search, stats: stats,
      });
    }
    if (method === 'POST' && rest.length === 1) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const name = cleanText(body.json && body.json.name, 60);
      const rawUrl = String((body.json && body.json.url) || '');
      const v = await validateSourceUrl(env, rawUrl);
      if (!v.ok) return panelErr(400, 'invalid_url', String(v.reason).replace(/<[^>]*>/g, ''));
      const dup = await env.DB.prepare('SELECT id FROM sources WHERE url = ?').bind(v.url).first();
      if (dup) return panelErr(409, 'duplicate', 'این آدرس قبلاً ثبت شده است.');
      let finalName = name;
      if (!finalName) {
        try {
          finalName = new URL(v.url).hostname;
        } catch (e) {
          finalName = 'منبع ' + new Date().toISOString().slice(0, 10);
        }
      }
      const ins = await env.DB.prepare('INSERT INTO sources (name, url) VALUES (?, ?)')
        .bind(finalName, v.url).run();
      const newId = ins.meta ? ins.meta.last_row_id : null;
      await logEvent(env, 'info', 'panel_source_added', { id: newId });
      let testResult = null;
      if (newId != null) {
        const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(newId).first();
        if (src) {
          const r = await collectFromSource(env, src);
          testResult = { error: r.error || null, parsed: r.parsed, added: r.added, dup: r.dup };
        }
      }
      return panelOk({ id: newId, name: finalName, url: v.url, test_result: testResult });
    }
    if (method === 'POST' && rest.length === 2 && rest[1] === 'collect') {
      const r = await collectAllSources(env, 25000);
      if (r.skipped) return panelErr(409, 'busy', 'یک عملیات دریافت دیگر در جریان است.');
      await logEvent(env, 'info', 'panel_collect_run', {
        processed: r.processed, added: r.added, errors: r.errors,
      });
      return panelOk({ summary: r });
    }
    const srcId = rest.length >= 2 ? idOf(rest[1]) : null;
    if (srcId == null) return panelErr(400, 'bad_id', 'شناسه منبع نامعتبر است.');
    if (method === 'GET' && rest.length === 2) {
      const s = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(srcId).first();
      if (!s) return panelErr(404, 'not_found', 'منبع یافت نشد.');
      return panelOk({ source: s });
    }
    if (method === 'POST' && rest.length === 2) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const j = body.json || {};
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(srcId).first();
      if (!src) return panelErr(404, 'not_found', 'منبع یافت نشد.');
      const sets = [];
      const vals = [];
      if (j.name != null) {
        const name = cleanText(j.name, 60);
        if (!name) return panelErr(400, 'invalid_name', 'نام منبع خالی است.');
        sets.push('name = ?');
        vals.push(name);
      }
      if (j.url != null && String(j.url) !== src.url) {
        const v = await validateSourceUrl(env, String(j.url));
        if (!v.ok) return panelErr(400, 'invalid_url', String(v.reason).replace(/<[^>]*>/g, ''));
        const dup = await env.DB.prepare('SELECT id FROM sources WHERE url = ? AND id != ?').bind(v.url, srcId).first();
        if (dup) return panelErr(409, 'duplicate', 'این آدرس برای منبع دیگری ثبت شده است.');
        sets.push('url = ?');
        vals.push(v.url);
        sets.push('last_error = NULL');
      }
      if (j.priority != null) {
        const n = parseInt(faDigitsToEn(String(j.priority)).replace(/[^0-9]/g, ''), 10);
        if (!Number.isInteger(n) || n < 0 || n > 100) {
          return panelErr(400, 'invalid_priority', 'اولویت باید بین ۰ تا ۱۰۰ باشد.');
        }
        sets.push('priority = ?');
        vals.push(n);
      }
      if (!sets.length) return panelOk({ updated: false });
      await env.DB.prepare('UPDATE sources SET ' + sets.join(', ') + ' WHERE id = ?')
        .bind(...vals, srcId).run();
      await logEvent(env, 'info', 'panel_source_updated', { id: srcId });
      return panelOk({ updated: true });
    }
    if (method === 'POST' && rest.length === 3 && rest[2] === 'toggle') {
      await env.DB.prepare(
        `UPDATE sources SET
           is_active = CASE WHEN is_active = 1 THEN 0 ELSE 1 END,
           auto_disabled = 0,
           consecutive_errors = CASE WHEN is_active = 1 THEN consecutive_errors ELSE 0 END
         WHERE id = ?`
      ).bind(srcId).run();
      await logEvent(env, 'info', 'panel_source_toggled', { id: srcId });
      return panelOk({ updated: true });
    }
    if (method === 'POST' && rest.length === 3 && rest[2] === 'test') {
      const src = await env.DB.prepare('SELECT * FROM sources WHERE id = ?').bind(srcId).first();
      if (!src) return panelErr(404, 'not_found', 'منبع یافت نشد.');
      const r = await collectFromSource(env, src);
      return panelOk({ result: r });
    }
    if (method === 'DELETE' && rest.length === 2) {
      await env.DB.prepare('DELETE FROM sources WHERE id = ?').bind(srcId).run();
      await logEvent(env, 'info', 'panel_source_deleted', { id: srcId });
      return panelOk({ deleted: true });
    }
  }

  if (rest[0] === 'templates') {
    if (method === 'GET' && rest.length === 1) {
      const res = await env.DB.prepare(
        'SELECT id, name, template, is_active, updated_at FROM message_templates ORDER BY id ASC'
      ).all();
      const settings = await loadSettings(env);
      return panelOk({
        rows: res.results || [],
        fields: {
          show_title: settings.show_title,
          show_server: settings.show_server,
          show_port: settings.show_port,
          show_secret: settings.show_secret,
          title_text: settings.title_text || '',
          connect_button_enabled: settings.connect_button_enabled,
          connect_button_text: settings.connect_button_text || '',
        },
      });
    }
    if (method === 'POST' && rest.length === 1) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT + 3500);
      if (body.err) return body.err;
      const name = cleanText(body.json && body.json.name, 40);
      if (!name) return panelErr(400, 'invalid_name', 'نام قالب خالی است.');
      const v = validateTemplateText((body.json && body.json.template) || '');
      if (!v.ok) return panelErr(400, 'invalid_template', String(v.reason).replace(/<[^>]*>/g, ''));
      const ins = await env.DB.prepare(
        "INSERT INTO message_templates (name, template, is_active, kind) VALUES (?, ?, 0, 'proxy')"
      ).bind(name, v.text).run();
      await logEvent(env, 'info', 'panel_template_added', { id: ins.meta ? ins.meta.last_row_id : null });
      return panelOk({ id: ins.meta ? ins.meta.last_row_id : null });
    }
    if (method === 'POST' && rest.length === 2 && rest[1] === 'preview') {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT + 3500);
      if (body.err) return body.err;
      const override = body.json && body.json.template != null ? String(body.json.template) : null;
      return panelOk(await panelBuildPreview(env, override));
    }
    const tplId = rest.length >= 2 ? idOf(rest[1]) : null;
    if (tplId == null) return panelErr(400, 'bad_id', 'شناسه قالب نامعتبر است.');
    if (method === 'POST' && rest.length === 2) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT + 3500);
      if (body.err) return body.err;
      const j = body.json || {};
      const t = await env.DB.prepare('SELECT * FROM message_templates WHERE id = ?').bind(tplId).first();
      if (!t) return panelErr(404, 'not_found', 'قالب یافت نشد.');
      const sets = [];
      const vals = [];
      if (j.name != null) {
        const name = cleanText(j.name, 40);
        if (!name) return panelErr(400, 'invalid_name', 'نام قالب خالی است.');
        sets.push('name = ?');
        vals.push(name);
      }
      if (j.template != null) {
        const v = validateTemplateText(String(j.template));
        if (!v.ok) return panelErr(400, 'invalid_template', String(v.reason).replace(/<[^>]*>/g, ''));
        sets.push('template = ?');
        vals.push(v.text);
      }
      if (!sets.length) return panelOk({ updated: false });
      sets.push("updated_at = datetime('now')");
      await env.DB.prepare('UPDATE message_templates SET ' + sets.join(', ') + ' WHERE id = ?')
        .bind(...vals, tplId).run();
      await logEvent(env, 'info', 'panel_template_updated', { id: tplId });
      return panelOk({ updated: true });
    }
    if (method === 'POST' && rest.length === 3 && rest[2] === 'activate') {
      await env.DB.prepare(
        "UPDATE message_templates SET is_active = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE kind = 'proxy'"
      ).bind(tplId).run();
      await logEvent(env, 'info', 'panel_template_activated', { id: tplId });
      return panelOk({ updated: true });
    }
    if (method === 'DELETE' && rest.length === 2) {
      await env.DB.prepare('DELETE FROM message_templates WHERE id = ?').bind(tplId).run();
      const active = await env.DB.prepare(
        "SELECT id FROM message_templates WHERE kind = 'proxy' AND is_active = 1 LIMIT 1"
      ).first();
      if (!active) {
        await env.DB.prepare(
          "UPDATE message_templates SET is_active = 1 WHERE id = (SELECT id FROM message_templates WHERE kind = 'proxy' ORDER BY id ASC LIMIT 1)"
        ).run();
      }
      await logEvent(env, 'info', 'panel_template_deleted', { id: tplId });
      return panelOk({ deleted: true });
    }
  }

  if (rest[0] === 'fields' && method === 'POST' && rest.length === 1) {
    const body = await panelReadJson(request, PANEL_JSON_LIMIT);
    if (body.err) return body.err;
    const r = await panelApplySettings(env, body.json || {});
    if (r.errors.length) return panelErr(400, 'invalid_fields', r.errors.join(' | '));
    await logEvent(env, 'info', 'panel_fields_updated', { keys: r.applied.join(',') });
    return panelOk({ applied: r.applied });
  }

  if (rest[0] === 'ads') {
    if (method === 'GET' && rest.length === 1) {
      const s = await loadSettings(env);
      return panelOk({
        ad_enabled: s.ad_enabled === 'true',
        ad_text: s.ad_text || '',
        ad_link: s.ad_link || '',
        ad_button_enabled: s.ad_button_enabled === 'true',
        ad_button_text: s.ad_button_text || '',
        ad_mode: s.ad_mode || 'inline',
        ad_when_empty: s.ad_when_empty === 'true',
      });
    }
    if (method === 'POST' && rest.length === 1) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT + 3000);
      if (body.err) return body.err;
      const r = await panelApplySettings(env, body.json || {});
      if (r.errors.length) return panelErr(400, 'invalid_ads', r.errors.join(' | '));
      await logEvent(env, 'info', 'panel_ads_updated', { keys: r.applied.join(',') });
      return panelOk({ applied: r.applied });
    }
    if (method === 'POST' && rest.length === 2 && rest[1] === 'preview') {
      return panelOk(await panelBuildPreview(env, null));
    }
  }

  if (rest[0] === 'schedule') {
    if (method === 'GET' && rest.length === 1) {
      const s = await loadSettings(env);
      return panelOk({
        auto_publish_enabled: s.auto_publish_enabled === 'true',
        publish_interval_minutes: publishIntervalMinutes(s),
        publish_hours_start: clampInt(s.publish_hours_start, 0, 23, 0),
        publish_hours_end: clampInt(s.publish_hours_end, 0, 23, 0),
        next_publish_at: parseInt(s.next_publish_at || '0', 10) || 0,
        last_publish_at: parseInt(s.last_publish_at || '0', 10) || 0,
        queue_paused: s.queue_paused === 'true',
        collect_interval_minutes: clampInt(s.collect_interval_minutes, 5, 1440, DEFAULT_COLLECT_INTERVAL),
        last_collect_at: parseInt(s.last_collect_at || '0', 10) || 0,
      });
    }
    if (method === 'POST' && rest.length === 1) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const r = await panelApplySettings(env, body.json || {});
      if (r.errors.length) return panelErr(400, 'invalid_schedule', r.errors.join(' | '));
      await logEvent(env, 'info', 'panel_schedule_updated', { keys: r.applied.join(',') });
      return panelOk({ applied: r.applied });
    }
  }

  if (rest[0] === 'manual') {
    if (method === 'POST' && rest.length === 2 && rest[1] === 'send') {
      const pendingRow = await env.DB.prepare(
        "SELECT COUNT(*) AS c FROM proxies WHERE status = 'pending'"
      ).first();
      const r = await publishNextProxy(env, { manual: true, source: 'manual' });
      await logEvent(env, 'info', 'panel_manual_publish', { ok: !!r.ok, reason: r.reason || null });
      if (r.ok && r.empty) {
        return panelOk({ empty: true, ad_sent: !!(r.adSent && r.adSent.ok), pending_before: (pendingRow && pendingRow.c) || 0 });
      }
      if (r.ok) {
        return panelOk({
          empty: false,
          proxy: { id: r.proxy.id, server: r.proxy.server, port: r.proxy.port },
          message_id: r.messageId || null,
          channels: (r.channels || []).map((c) => ({
            channel: c.channel, status: c.status,
            message_id: c.messageId || null, error: c.error || null,
          })),
        });
      }
      return panelJson(
        {
          ok: false,
          error: r.message || r.error || 'ارسال ناموفق بود.',
          code: r.reason || 'error',
          retryable: !!r.retryable,
        },
        r.reason === 'busy' ? 409 : r.reason === 'config' || r.reason === 'gated_empty' || r.reason === 'paused' ? 400 : 502
      );
    }
    if (method === 'POST' && rest.length === 2 && rest[1] === 'preview') {
      return panelOk(await panelBuildPreview(env, null));
    }
    if (method === 'POST' && rest.length === 2 && rest[1] === 'ad') {
      const settings = await loadSettings(env);
      if (settings.ad_enabled !== 'true' || !String(settings.ad_text || '').trim()) {
        return panelErr(400, 'ad_not_ready', 'تبلیغات فعال نیست یا متن تبلیغ خالی است.');
      }
      const targets = await getPublishTargets(env, settings);
      if (!targets.length) {
        return panelErr(400, 'no_channel', 'کانال مقصدی برای ارسال تنظیم نشده است.');
      }
      const parts = [];
      let okCount = 0;
      for (const t of targets) {
        const r = await sendAdMessage(env, settings, t.channelId);
        if (r.ok) {
          okCount++;
          parts.push({ channel: t.channelId, ok: true, message_id: r.messageId });
        } else {
          parts.push({ channel: t.channelId, ok: false, error: r.error || r.reason || 'خطا' });
        }
      }
      await logEvent(env, 'info', 'panel_manual_ad', { ok: okCount, of: targets.length });
      return panelOk({ results: parts, ok_count: okCount });
    }
  }

  if (method === 'GET' && rest[0] === 'stats' && rest.length === 1) {
    const r = (await env.DB.prepare(
      `SELECT
         (SELECT COUNT(*) FROM sources) AS sources_total,
         (SELECT COUNT(*) FROM sources WHERE is_active = 1) AS sources_active,
         (SELECT COUNT(*) FROM sources WHERE last_error IS NOT NULL AND last_error != '') AS sources_error,
         (SELECT COUNT(*) FROM proxies) AS proxies_total,
         (SELECT COUNT(*) FROM proxies WHERE status = 'pending') AS proxies_pending,
         (SELECT COUNT(*) FROM proxies WHERE status = 'sending') AS proxies_sending,
         (SELECT COUNT(*) FROM proxies WHERE status = 'sent') AS proxies_sent,
         (SELECT COUNT(*) FROM proxies WHERE status = 'failed') AS proxies_failed,
         (SELECT COUNT(*) FROM proxies WHERE status = 'unknown') AS proxies_unknown,
         (SELECT COUNT(*) FROM deliveries) AS deliveries_total,
         (SELECT COUNT(*) FROM deliveries WHERE status = 'failed') AS deliveries_failed,
         (SELECT COUNT(*) FROM deliveries WHERE status = 'unknown') AS deliveries_unknown,
         (SELECT COUNT(*) FROM queue_attempts) AS attempts_total,
         (SELECT COALESCE(SUM(total_parsed), 0) FROM sources) AS all_parsed,
         (SELECT COALESCE(SUM(total_new), 0) FROM sources) AS all_new,
         (SELECT COUNT(*) FROM proxies WHERE first_seen_at >= date('now')) AS new_today,
         (SELECT COUNT(*) FROM proxies WHERE first_seen_at >= date('now','-7 days')) AS new_7d,
         (SELECT COUNT(*) FROM proxies WHERE first_seen_at >= date('now','-30 days')) AS new_30d,
         (SELECT COUNT(*) FROM deliveries WHERE status = 'sent' AND sent_at >= date('now')) AS sent_today,
         (SELECT COUNT(*) FROM deliveries WHERE status = 'sent' AND sent_at >= date('now','-7 days')) AS sent_7d,
         (SELECT COUNT(*) FROM deliveries WHERE status = 'sent' AND sent_at >= date('now','-30 days')) AS sent_30d,
         (SELECT COUNT(*) FROM system_logs WHERE level = 'error' AND created_at >= datetime('now','-1 day')) AS errors_24h,
         (SELECT COUNT(*) FROM system_logs WHERE level = 'error' AND created_at >= datetime('now','-7 days')) AS errors_7d,
         (SELECT CAST(AVG(quality_score) AS INTEGER) FROM proxies) AS avg_quality`
    ).first()) || {};
    const chartNew = await env.DB.prepare(
      `SELECT date(first_seen_at) AS d, COUNT(*) AS c FROM proxies
       WHERE first_seen_at >= date('now', '-6 days') GROUP BY d ORDER BY d ASC`
    ).all();
    const chartSent = await env.DB.prepare(
      `SELECT date(sent_at) AS d, COUNT(*) AS c FROM deliveries
       WHERE status = 'sent' AND sent_at >= date('now', '-29 days') GROUP BY d ORDER BY d ASC`
    ).all();
    const chartErrors = await env.DB.prepare(
      `SELECT date(created_at) AS d, COUNT(*) AS c FROM system_logs
       WHERE level = 'error' AND created_at >= date('now', '-6 days') GROUP BY d ORDER BY d ASC`
    ).all();
    const topSources = await env.DB.prepare(
      'SELECT name, total_new, total_parsed, error_count FROM sources ORDER BY total_new DESC, id ASC LIMIT 5'
    ).all();
    const sentTotal = r.proxies_sent || 0;
    const sentFailed = r.proxies_failed || 0;
    return panelOk({
      cards: r,
      success_rate: sentTotal + sentFailed > 0 ? Math.round((sentTotal / (sentTotal + sentFailed)) * 100) : null,
      charts: {
        new_7d: chartNew.results || [],
        sent_30d: chartSent.results || [],
        errors_7d: chartErrors.results || [],
      },
      top_sources: topSources.results || [],
    });
  }

  if (rest[0] === 'queue' && method === 'GET' && rest.length === 1) {
    const s = await loadSettings(env);
    const r = (await env.DB.prepare(
      `SELECT
         (SELECT COUNT(*) FROM proxies WHERE status = 'pending') AS pending,
         (SELECT COUNT(*) FROM proxies WHERE status = 'sending') AS sending,
         (SELECT COUNT(*) FROM proxies WHERE status = 'sent') AS sent,
         (SELECT COUNT(*) FROM proxies WHERE status = 'failed') AS failed,
         (SELECT COUNT(*) FROM proxies WHERE status = 'unknown') AS unknown,
         (SELECT COUNT(*) FROM proxies) AS total,
         (SELECT COUNT(*) FROM proxies WHERE status = 'sending' AND (sending_since IS NULL OR sending_since <= ?)) AS stuck`
    ).bind(Date.now() - STUCK_SENDING_MS).first()) || {};
    return panelOk({
      counts: r,
      paused: s.queue_paused === 'true',
      selection_mode: s.selection_mode === 'newest' ? 'newest' : 'fifo',
      max_capacity: clampInt(s.queue_max_capacity, 0, 1000000, 0),
      gate: s.publish_require_test === 'true',
      auto_check: s.auto_check_enabled === 'true',
    });
  }
  if (rest[0] === 'queue' && method === 'POST' && rest.length === 2) {
    const action = rest[1];
    if (action === 'toggle') {
      const s = await loadSettings(env);
      const paused = s.queue_paused === 'true';
      await setSetting(env, 'queue_paused', paused ? 'false' : 'true');
      if (paused && s.auto_publish_enabled === 'true') {
        await setSetting(env, 'next_publish_at', String(Date.now() + 60 * 1000));
      }
      await logEvent(env, 'info', 'panel_queue_toggled', { paused: !paused });
      return panelOk({ paused: !paused });
    }
    if (action === 'mode') {
      const s = await loadSettings(env);
      const newMode = s.selection_mode === 'newest' ? 'fifo' : 'newest';
      await setSetting(env, 'selection_mode', newMode);
      return panelOk({ selection_mode: newMode });
    }
    if (action === 'gate') {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const r = await panelApplySettings(env, { publish_require_test: (body.json && body.json.enabled) ? 'true' : 'false' });
      if (r.errors.length) return panelErr(400, 'invalid', r.errors.join(' | '));
      return panelOk({ gate: (body.json && body.json.enabled) ? true : false });
    }
    if (action === 'auto-check') {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const r = await panelApplySettings(env, { auto_check_enabled: (body.json && body.json.enabled) ? 'true' : 'false' });
      if (r.errors.length) return panelErr(400, 'invalid', r.errors.join(' | '));
      return panelOk({ auto_check: (body.json && body.json.enabled) ? true : false });
    }
    if (action === 'capacity') {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const n = parseInt(faDigitsToEn(String((body.json && body.json.capacity) || '')).replace(/[^0-9]/g, ''), 10);
      if (!Number.isInteger(n) || n < 0 || n > 1000000) {
        return panelErr(400, 'invalid_capacity', 'عددی بین ۰ تا ۱۰۰۰۰۰۰ لازم است.');
      }
      await setSetting(env, 'queue_max_capacity', String(n));
      return panelOk({ max_capacity: n });
    }
    if (action === 'requeue-failed') {
      const r = await env.DB.prepare(
        "UPDATE proxies SET status = 'pending', sending_since = NULL, attempts = 0 WHERE status = 'failed'"
      ).run();
      const n = (r.meta && r.meta.changes) || 0;
      await logEvent(env, 'info', 'failed_requeued_by_owner', { count: n, via: 'panel' });
      return panelOk({ count: n });
    }
    if (action === 'unknown') {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const act = String((body.json && body.json.action) || '');
      if (act === 'close') {
        const r = await env.DB.prepare(
          "UPDATE proxies SET status = 'failed', sending_since = NULL WHERE status = 'unknown'"
        ).run();
        await env.DB.prepare(
          "UPDATE deliveries SET status = 'failed', error = COALESCE(error, 'بسته‌سازی توسط مالک') WHERE status = 'unknown'"
        ).run();
        const n = (r.meta && r.meta.changes) || 0;
        await logEvent(env, 'info', 'unknown_closed_by_owner', { count: n, via: 'panel' });
        return panelOk({ count: n });
      }
      if (act === 'requeue') {
        const r = await env.DB.prepare(
          "UPDATE proxies SET status = 'pending', sending_since = NULL, attempts = 0 WHERE status = 'unknown'"
        ).run();
        const n = (r.meta && r.meta.changes) || 0;
        await logEvent(env, 'warn', 'unknown_requeued_by_owner', { count: n, via: 'panel' });
        return panelOk({ count: n });
      }
      return panelErr(400, 'invalid_action', 'عملیات نامعتبر است.');
    }
    if (action === 'delete-sent') {
      const ids = await env.DB.prepare("SELECT id FROM proxies WHERE status = 'sent'").all();
      const idList = (ids.results || []).map((x) => x.id);
      let deleted = 0;
      if (idList.length) {
        for (let i = 0; i < idList.length; i += 90) {
          const chunk = idList.slice(i, i + 90);
          const ph = chunk.map(() => '?').join(',');
          await env.DB.prepare('DELETE FROM deliveries WHERE proxy_id IN (' + ph + ')').bind(...chunk).run();
          await env.DB.prepare('DELETE FROM queue_attempts WHERE proxy_id IN (' + ph + ')').bind(...chunk).run();
        }
        const r2 = await env.DB.prepare("DELETE FROM proxies WHERE status = 'sent'").run();
        deleted = (r2.meta && r2.meta.changes) || 0;
      }
      await logEvent(env, 'info', 'sent_proxies_deleted', { count: deleted, via: 'panel' });
      return panelOk({ count: deleted });
    }
    if (action === 'check-batch') {
      const summary = await runQualityChecks(env, MANUAL_CHECK_BATCH);
      return panelOk({ summary: summary });
    }
  }

  if (rest[0] === 'proxies') {
    if (method === 'GET' && rest.length === 1) {
      const statuses = ['pending', 'sending', 'sent', 'failed', 'unknown', 'all'];
      const st = statuses.indexOf(q.get('status')) !== -1 ? q.get('status') : 'pending';
      const search = String(q.get('search') || '').trim().toLowerCase().slice(0, 60);
      const pageSize = clampInt(faDigitsToEn(q.get('page_size')), 5, 50, 10);
      let where = "1=1";
      const params = [];
      if (st !== 'all') {
        where += ' AND status = ?';
        params.push(st);
      }
      if (search) {
        where += ' AND (LOWER(server) LIKE ? OR CAST(port AS TEXT) LIKE ?)';
        params.push('%' + search + '%', '%' + search + '%');
      }
      const totalRow = await env.DB.prepare('SELECT COUNT(*) AS c FROM proxies WHERE ' + where)
        .bind(...params).first();
      const total = (totalRow && totalRow.c) || 0;
      const pageCount = Math.max(1, Math.ceil(total / pageSize));
      const page = clampInt(faDigitsToEn(q.get('page')), 1, pageCount, 1);
      const res = await env.DB.prepare(
        `SELECT id, server, port, status, validity, quality_score, attempts,
                first_seen_at, last_seen_at, last_check_at
         FROM proxies WHERE ` + where + ` ORDER BY id ASC LIMIT ? OFFSET ?`
      ).bind(...params, pageSize, (page - 1) * pageSize).all();
      const countsRes = await env.DB.prepare(
        'SELECT status, COUNT(*) AS c FROM proxies GROUP BY status'
      ).all();
      const counts = {};
      for (const row of countsRes.results || []) counts[row.status] = row.c;
      return panelOk({
        rows: res.results || [], total: total, page: page, page_count: pageCount,
        page_size: pageSize, status: st, search: search, counts: counts,
      });
    }
    const pid = rest.length >= 2 ? idOf(rest[1]) : null;
    if (pid == null) return panelErr(400, 'bad_id', 'شناسه پروکسی نامعتبر است.');
    if (method === 'GET' && rest.length === 2) {
      const p = await env.DB.prepare('SELECT * FROM proxies WHERE id = ?').bind(pid).first();
      if (!p) return panelErr(404, 'not_found', 'پروکسی یافت نشد.');
      const attempts = await env.DB.prepare(
        'SELECT attempt_no, status, error, created_at FROM queue_attempts WHERE proxy_id = ? ORDER BY id DESC LIMIT 10'
      ).bind(pid).all();
      const checks = await env.DB.prepare(
        'SELECT result, error, duration_ms, created_at FROM proxy_checks WHERE proxy_id = ? ORDER BY id DESC LIMIT 10'
      ).bind(pid).all();
      const deliveries = await env.DB.prepare(
        'SELECT status, attempts, telegram_message_id, channel_id, sent_at, error, created_at FROM deliveries WHERE proxy_id = ? ORDER BY id DESC LIMIT 10'
      ).bind(pid).all();
      return panelOk({
        proxy: p,
        attempts: attempts.results || [],
        checks: checks.results || [],
        deliveries: deliveries.results || [],
      });
    }
    if (method === 'POST' && rest.length === 3 && rest[2] === 'check') {
      const r = await checkSingleProxy(env, pid);
      if (!r.ok) return panelErr(404, 'not_found', r.error || 'پروکسی یافت نشد.');
      return panelOk({ probe: r.probe, score: r.score });
    }
    if (method === 'POST' && rest.length === 3 && rest[2] === 'requeue') {
      const p = await env.DB.prepare('SELECT status FROM proxies WHERE id = ?').bind(pid).first();
      if (!p) return panelErr(404, 'not_found', 'پروکسی یافت نشد.');
      if (p.status !== 'failed' && p.status !== 'unknown') {
        return panelErr(400, 'not_allowed', 'بازگشت به صف فقط برای موارد ناموفق/نامشخص مجاز است.');
      }
      await env.DB.prepare(
        "UPDATE proxies SET status = 'pending', sending_since = NULL, attempts = 0 WHERE id = ? AND status IN ('failed', 'unknown')"
      ).bind(pid).run();
      await logEvent(env, 'warn', 'proxy_requeued_by_owner', { proxy_id: pid, via: 'panel' });
      return panelOk({ updated: true });
    }
    if (method === 'DELETE' && rest.length === 2) {
      await env.DB.batch([
        env.DB.prepare('DELETE FROM deliveries WHERE proxy_id = ?').bind(pid),
        env.DB.prepare('DELETE FROM queue_attempts WHERE proxy_id = ?').bind(pid),
        env.DB.prepare('DELETE FROM proxy_checks WHERE proxy_id = ?').bind(pid),
        env.DB.prepare('DELETE FROM proxies WHERE id = ?').bind(pid),
      ]);
      await logEvent(env, 'info', 'proxy_deleted_by_owner', { proxy_id: pid, via: 'panel' });
      return panelOk({ deleted: true });
    }
  }

  if (rest[0] === 'channels') {
    if (method === 'GET' && rest.length === 1) {
      const s = await loadSettings(env);
      const res = await env.DB.prepare('SELECT * FROM channels ORDER BY id ASC').all();
      const stats = await env.DB.prepare(
        "SELECT channel_id, COUNT(*) AS c FROM deliveries WHERE status = 'sent' GROUP BY channel_id"
      ).all();
      const sentMap = {};
      for (const row of stats.results || []) sentMap[String(row.channel_id)] = row.c;
      const templates = await env.DB.prepare(
        "SELECT id, name FROM message_templates WHERE kind = 'proxy' ORDER BY id ASC"
      ).all();
      return panelOk({
        rows: (res.results || []).map((c) => Object.assign({}, c, { sent_count: sentMap[String(c.channel_id)] || 0 })),
        multichannel: s.multichannel_enabled === 'true',
        max_channels: MAX_CHANNELS,
        templates: templates.results || [],
        default_channel: String(env.CHANNEL_ID || '').trim(),
      });
    }
    if (method === 'POST' && rest.length === 1) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const chId = cleanText(body.json && body.json.channel_id, 60);
      if (!/^(-?\d{4,}|@[A-Za-z0-9_]{4,32})$/.test(chId)) {
        return panelErr(400, 'invalid_channel', 'شناسه کانال نامعتبر است (نمونه: @username یا -1001234567890).');
      }
      const dup = await env.DB.prepare('SELECT id FROM channels WHERE channel_id = ?').bind(chId).first();
      if (dup) return panelErr(409, 'duplicate', 'این کانال قبلاً ثبت شده است.');
      const cnt = await env.DB.prepare('SELECT COUNT(*) AS c FROM channels').first();
      if (((cnt && cnt.c) || 0) >= MAX_CHANNELS) {
        return panelErr(400, 'cap', 'سقف تعداد کانال‌ها (' + MAX_CHANNELS + ') پر است.');
      }
      const ins = await env.DB.prepare(
        'INSERT INTO channels (channel_id, title, is_active) VALUES (?, ?, 1)'
      ).bind(chId, chId).run();
      const newId = ins.meta ? ins.meta.last_row_id : null;
      await logEvent(env, 'info', 'panel_channel_added', { id: newId });
      let access = { ok: true, title: chId };
      try {
        const chatInfo = await tgCall(env, 'getChat', { chat_id: chId });
        if (chatInfo && chatInfo.title) {
          await env.DB.prepare('UPDATE channels SET title = ? WHERE id = ?')
            .bind(cleanText(chatInfo.title, 60), newId).run();
          access = { ok: true, title: cleanText(chatInfo.title, 60) };
        }
      } catch (e) {
        access = { ok: false, error: truncate(String((e && e.message) || e), 200) };
      }
      return panelOk({ id: newId, channel_id: chId, access: access });
    }
    if (method === 'POST' && rest.length === 2 && rest[1] === 'multichannel') {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const r = await panelApplySettings(env, { multichannel_enabled: (body.json && body.json.enabled) ? 'true' : 'false' });
      if (r.errors.length) return panelErr(400, 'invalid', r.errors.join(' | '));
      return panelOk({ multichannel: (body.json && body.json.enabled) ? true : false });
    }
    const chId = rest.length >= 2 ? idOf(rest[1]) : null;
    if (chId == null) return panelErr(400, 'bad_id', 'شناسه کانال نامعتبر است.');
    if (method === 'POST' && rest.length === 2) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const j = body.json || {};
      const ch = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(chId).first();
      if (!ch) return panelErr(404, 'not_found', 'کانال یافت نشد.');
      const sets = [];
      const vals = [];
      if (j.title != null) {
        const t = cleanText(j.title, 60);
        if (!t) return panelErr(400, 'invalid_title', 'عنوان خالی است.');
        sets.push('title = ?');
        vals.push(t);
      }
      if (j.is_active != null) {
        sets.push('is_active = ?');
        vals.push(j.is_active ? 1 : 0);
      }
      if (j.template_id !== undefined) {
        if (j.template_id == null || j.template_id === '') {
          sets.push('template_id = NULL');
        } else {
          const tid = idOf(j.template_id);
          const tpl = tid
            ? await env.DB.prepare("SELECT id FROM message_templates WHERE id = ? AND kind = 'proxy'").bind(tid).first()
            : null;
          if (!tpl) return panelErr(400, 'invalid_template', 'قالب یافت نشد.');
          sets.push('template_id = ?');
          vals.push(tid);
        }
      }
      if (!sets.length) return panelOk({ updated: false });
      await env.DB.prepare('UPDATE channels SET ' + sets.join(', ') + ' WHERE id = ?')
        .bind(...vals, chId).run();
      await logEvent(env, 'info', 'panel_channel_updated', { id: chId });
      return panelOk({ updated: true });
    }
    if (method === 'POST' && rest.length === 3 && rest[2] === 'test') {
      const ch = await env.DB.prepare('SELECT * FROM channels WHERE id = ?').bind(chId).first();
      if (!ch) return panelErr(404, 'not_found', 'کانال یافت نشد.');
      try {
        const res = await tgCall(env, 'sendMessage', {
          chat_id: ch.channel_id,
          text: '🧪 پیام آزمایشی پنل مدیریت MTProto — اتصال این کانال برقرار است.',
          parse_mode: 'HTML',
        });
        return panelOk({ message_id: res.message_id });
      } catch (e) {
        return panelErr(502, 'send_failed', truncate(String((e && e.message) || e), 250));
      }
    }
    if (method === 'DELETE' && rest.length === 2) {
      await env.DB.prepare('DELETE FROM channels WHERE id = ?').bind(chId).run();
      await logEvent(env, 'info', 'panel_channel_deleted', { id: chId });
      return panelOk({ deleted: true });
    }
  }

  if (rest[0] === 'notifications') {
    if (method === 'GET' && rest.length === 1) {
      const res = await env.DB.prepare('SELECT key, enabled FROM notification_settings ORDER BY key ASC').all();
      const map = {};
      for (const row of res.results || []) map[row.key] = row.enabled === 1;
      const labels = {};
      for (const pair of NOTIFY_EVENTS) labels[pair[0]] = pair[1];
      return panelOk({ rows: map, labels: labels });
    }
    if (method === 'POST' && rest.length === 2) {
      const key = String(rest[1] || '');
      const validKeys = NOTIFY_EVENTS.map((pair) => pair[0]);
      if (validKeys.indexOf(key) === -1) return panelErr(400, 'invalid_key', 'رویداد ناشناخته است.');
      const body = await panelReadJson(request, PANEL_JSON_LIMIT);
      if (body.err) return body.err;
      const enabled = !!(body.json && body.json.enabled);
      await env.DB.prepare(
        `INSERT INTO notification_settings (key, enabled, updated_at) VALUES (?, ?, datetime('now'))
         ON CONFLICT(key) DO UPDATE SET enabled = excluded.enabled, updated_at = datetime('now')`
      ).bind(key, enabled ? 1 : 0).run();
      await logEvent(env, 'info', 'panel_notification_toggled', { key: key, enabled: enabled });
      return panelOk({ key: key, enabled: enabled });
    }
  }

  if (rest[0] === 'backups') {
    if (method === 'GET' && rest.length === 1) {
      const res = await env.DB.prepare(
        'SELECT id, kind, size_bytes, summary, created_at FROM backups ORDER BY id DESC LIMIT 20'
      ).all();
      const s = await loadSettings(env);
      return panelOk({
        rows: res.results || [],
        limits: {
          proxies: MAX_BACKUP_PROXIES,
          deliveries: MAX_BACKUP_DELIVERIES,
          max_restore_bytes: MAX_RESTORE_BYTES,
        },
        retention_days: clampInt(s.backups_retention_days, 1, 365, 30),
      });
    }
    if (method === 'GET' && rest.length === 2 && rest[1] === 'download') {
      const built = await buildBackupJson(env);
      await recordBackup(env, 'manual', built.json.length, built.summary);
      const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-');
      return new Response(built.json, {
        status: 200,
        headers: {
          'content-type': 'application/json; charset=utf-8',
          'content-disposition': 'attachment; filename="mtproto-backup-' + stamp + '.json"',
          'cache-control': 'no-store',
          'x-content-type-options': 'nosniff',
        },
      });
    }
    if (method === 'POST' && (rest[1] === 'validate' || rest[1] === 'restore')) {
      const body = await panelReadJson(request, MAX_RESTORE_BYTES + 1024);
      if (body.err) return body.err;
      const payload = body.json;
      if (!payload || payload.format !== BACKUP_FORMAT || typeof payload.settings !== 'object' || !Array.isArray(payload.sources)) {
        return panelErr(400, 'invalid_backup', 'این فایل، بکاپ معتبر این سیستم نیست.');
      }
      if (rest[1] === 'validate') {
        return panelOk({ counts: payload.counts || {} });
      }
      try {
        const report = await applyRestore(env, payload);
        await recordBackup(env, 'restore', 0, report);
        await logEvent(env, 'info', 'restore_applied', { via: 'panel', report: report });
        return panelOk({ report: report });
      } catch (e) {
        return panelErr(500, 'restore_failed', truncate(String((e && e.message) || e), 250));
      }
    }
  }

  if (method === 'GET' && rest[0] === 'logs' && rest.length === 1) {
    const levels = ['all', 'error', 'warn', 'info'];
    const level = levels.indexOf(q.get('level')) !== -1 ? q.get('level') : 'all';
    const search = String(q.get('search') || '').trim().toLowerCase().slice(0, 40);
    const pageSize = clampInt(faDigitsToEn(q.get('page_size')), 5, 50, 15);
    let where = '1=1';
    const params = [];
    if (level !== 'all') {
      where += ' AND level = ?';
      params.push(level);
    }
    if (search) {
      where += ' AND (LOWER(event) LIKE ? OR LOWER(COALESCE(details,\'\')) LIKE ?)';
      params.push('%' + search + '%', '%' + search + '%');
    }
    const totalRow = await env.DB.prepare('SELECT COUNT(*) AS c FROM system_logs WHERE ' + where)
      .bind(...params).first();
    const total = (totalRow && totalRow.c) || 0;
    const pageCount = Math.max(1, Math.ceil(total / pageSize));
    const page = clampInt(faDigitsToEn(q.get('page')), 1, pageCount, 1);
    const res = await env.DB.prepare(
      'SELECT id, level, event, details, operation, error_code, created_at FROM system_logs WHERE ' +
      where + ' ORDER BY id DESC LIMIT ? OFFSET ?'
    ).bind(...params, pageSize, (page - 1) * pageSize).all();
    const counts = (await env.DB.prepare(
      `SELECT
         (SELECT COUNT(*) FROM system_logs) AS total,
         (SELECT COUNT(*) FROM system_logs WHERE level = 'error') AS errors,
         (SELECT COUNT(*) FROM system_logs WHERE level = 'warn') AS warns,
         (SELECT COUNT(*) FROM system_logs WHERE level = 'info') AS infos`
    ).first()) || {};
    return panelOk({
      rows: res.results || [], total: total, page: page, page_count: pageCount,
      page_size: pageSize, level: level, search: search, counts: counts,
    });
  }

  if (rest[0] === 'settings') {
    if (method === 'GET' && rest.length === 1) {
      const s = await loadSettings(env);
      const values = {};
      for (const key of Object.keys(PANEL_EDITABLE_SETTINGS)) {
        values[key] = s[key] != null ? s[key] : (PANEL_EDITABLE_SETTINGS[key].t === 'bool' ? 'false' : '');
      }
      const spec = {};
      for (const [key, v] of Object.entries(PANEL_EDITABLE_SETTINGS)) {
        spec[key] = { t: v.t, label: v.label, min: v.min, max: v.max, vals: v.vals, multiline: !!v.multiline };
      }
      return panelOk({
        values: values,
        spec: spec,
        env_info: {
          channel_id: String(env.CHANNEL_ID || '').trim(),
          owner_id: String(env.OWNER_ID || '').trim(),
          has_bot_token: !!env.BOT_TOKEN,
          has_webhook_secret: !!String(env.WEBHOOK_SECRET || '').trim(),
          has_panel_auth: getPanelCredentials(env).ok,
          has_session_secret: !!String(env.PANEL_SESSION_SECRET || '').trim(),
          version: APP_VERSION,
        },
      });
    }
    if (method === 'POST' && rest.length === 1) {
      const body = await panelReadJson(request, PANEL_JSON_LIMIT + 3200);
      if (body.err) return body.err;
      const patch = (body.json && body.json.values) || body.json;
      const r = await panelApplySettings(env, patch);
      if (r.errors.length) return panelErr(400, 'invalid_settings', r.errors.join(' | '));
      await logEvent(env, 'info', 'panel_settings_updated', { keys: r.applied.join(',') });
      return panelOk({ applied: r.applied });
    }
  }

  if (method === 'POST' && rest[0] === 'cleanup' && rest.length === 1) {
    try {
      const rep = await cleanupSystem(env, { manual: true });
      await logEvent(env, 'info', 'panel_cleanup_run', rep);
      return panelOk({ report: rep });
    } catch (e) {
      await logEvent(env, 'error', 'cleanup_failed', { error: String((e && e.message) || e), manual: true, via: 'panel' });
      return panelErr(500, 'cleanup_failed', truncate(String((e && e.message) || e), 250));
    }
  }

  if (method === 'POST' && rest[0] === 'general' && rest[1] === 'test-channel' && rest.length === 2) {
    if (!env.CHANNEL_ID) return panelErr(400, 'no_channel', 'CHANNEL_ID تنظیم نشده است.');
    try {
      const res = await tgCall(env, 'sendMessage', {
        chat_id: env.CHANNEL_ID,
        text: '🧪 پیام آزمایشی پنل مدیریت MTProto — اتصال کانال برقرار است.',
        parse_mode: 'HTML',
      });
      return panelOk({ message_id: res.message_id });
    } catch (e) {
      return panelErr(502, 'send_failed', truncate(String((e && e.message) || e), 250));
    }
  }

  return panelErr(404, 'not_found', 'مسیر API یافت نشد.');
}

async function panelApiDispatch(env, request, sub, session, url, panelPath) {
  const method = request.method;
  const parts = sub.split('/').filter(Boolean); 
  const rest = parts.slice(1);

  if (rest.length === 1 && rest[0] === 'login') {
    if (method !== 'POST') return panelErr(405, 'method', 'متد مجاز نیست.');
    try {
      return await panelDoLogin(env, request, panelPath);
    } catch (e) {

      console.error('panel login error:', e && e.message);
      return panelErr(500, 'internal', 'خطای داخلی سرور رخ داد.');
    }
  }

  if (!session) {
    return panelErr(401, 'unauthorized', 'نشست معتبر نیست. دوباره وارد شوید.');
  }

  if (method !== 'GET' && method !== 'HEAD') {
    const token = String(request.headers.get('x-csrf-token') || '');
    if (!token || !safeEqual(token, session.cs)) {
      return panelErr(403, 'csrf', 'توکن CSRF نامعتبر است.');
    }
  }
  if (rest.length === 1 && rest[0] === 'logout') {
    if (method !== 'POST') return panelErr(405, 'method', 'متد مجاز نیست.');
    return panelDoLogout(env, request, panelPath, session);
  }
  if (method !== 'GET' && method !== 'POST' && method !== 'DELETE') {
    return panelErr(405, 'method', 'متد مجاز نیست.');
  }

  try {
    return await panelApiRoute(env, request, method, rest, url, session);
  } catch (e) {
    console.error('panel api error:', e && e.message);
    return panelErr(500, 'internal', 'خطای داخلی سرور رخ داد.');
  }
}

async function handlePanelRequest(env, request, url, path, panelPath) {
  const sub = path.slice(panelPath.length) || '/';
  const isApi = sub === '/api' || sub.startsWith('/api/');

  if (!env.DB) {
    if (isApi) return panelErr(503, 'no_db', 'اتصال دیتابیس (D1) تنظیم نشده است.');
    const nc = panelRandomToken(18);
    return panelHtml(panelErrorPageHtml('خطای پیکربندی', 'اتصال دیتابیس D1 با نام DB تنظیم نشده است.', nc), 503, nc);
  }
  try {
    await ensureSchema(env);
  } catch (e) {
    if (isApi) return panelErr(503, 'db_error', 'آماده‌سازی دیتابیس ناموفق بود.');
    const nc = panelRandomToken(18);
    return panelHtml(panelErrorPageHtml('خطای دیتابیس', 'آماده‌سازی دیتابیس ناموفق بود.', nc), 503, nc);
  }

  let session = null;
  try {
    session = await panelVerifySession(env, request);
  } catch (e) {
    session = null;
  }

  if (isApi) {
    return panelApiDispatch(env, request, sub, session, url, panelPath);
  }

  const method = request.method;
  if (method !== 'GET' && method !== 'HEAD') {
    return panelErr(405, 'method', 'متد مجاز نیست.');
  }

  if (path !== panelPath) {
    return panelErr(404, 'not_found', 'یافت نشد.');
  }

  if (!panelConfigReady(env)) {
    const creds = getPanelCredentials(env);
    let msg = 'تنظیمات ورود پنل کامل نیست — پنل غیرفعال است.';
    if (!creds.ok) msg += '\n(سرویس USPS به شکل «username,password» تنظیم نشده است.)';
    if (!String(env.PANEL_SESSION_SECRET || '').trim()) {
      msg += '\n(متغیر PANEL_SESSION_SECRET تنظیم نشده است.)';
    }
    const nc = panelRandomToken(18);
    return panelHtml(panelErrorPageHtml('پنل غیرفعال', msg, nc), 503, nc);
  }

  if (!session) {
    const nc = panelRandomToken(18);
    return panelHtml(panelLoginPageHtml(panelPath, nc), 200, nc);
  }
  const nc = panelRandomToken(18);
  return panelHtml(panelDashboardHtml(session, panelPath, nc), 200, nc);
}

const PANEL_FONT_FACE_REGULAR = '@font-face{font-family:\'Vazirmatn\';font-style:normal;font-weight:400;font-display:swap;src:url(data:font/woff2;base64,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) format(\'woff2\')}';

function panelErrorPageHtml(title, message, nonce) {
  return (
    '<!doctype html>\n' +
    '<html lang="fa" dir="rtl">\n' +
    '<head>\n' +
    '<meta charset="utf-8">\n' +
    '<meta name="viewport" content="width=device-width, initial-scale=1">\n' +
    '<meta name="robots" content="noindex,nofollow">\n' +
    '<title>پنل مدیریت</title>\n' +
    '<style nonce="' + nonce + '">\n' +
    '*{box-sizing:border-box;margin:0;padding:0}\n' +
    ":root{--bg:#0b1220;--card:#121c2e;--border:#1f2d45;--text:#e4ebf5;--muted:#8192aa;--err:#f87171}\n" +
    "body{font-family:'Vazirmatn','Segoe UI',Tahoma,'Noto Naskh Arabic',sans-serif;background:var(--bg);color:var(--text);\n" +
    '  min-height:100vh;display:flex;align-items:center;justify-content:center;padding:20px}\n' +
    '.card{background:var(--card);border:1px solid var(--border);border-radius:16px;padding:38px 34px;\n' +
    '  max-width:440px;width:100%;text-align:center;box-shadow:0 24px 70px rgba(0,0,0,.5)}\n' +
    '.mark{width:64px;height:64px;margin:0 auto 16px;border-radius:18px;display:flex;align-items:center;\n' +
    '  justify-content:center;background:rgba(248,113,113,.1);border:1px solid rgba(248,113,113,.25)}\n' +
    '.mark svg{width:30px;height:30px;color:var(--err)}\n' +
    'h1{font-size:19px;font-weight:700;margin-bottom:10px;color:#fca5a5}\n' +
    'p{font-size:13.5px;line-height:2.1;color:var(--muted);white-space:pre-line;text-align:right}\n' +
    '</style>\n' +
    '</head>\n' +
    '<body>\n' +
    '<div class="card">\n' +
    '<div class="mark"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"\n' +
    '  stroke-linecap="round" stroke-linejoin="round"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/>' +
    '<line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg></div>\n' +
    '<h1>' + escapeHtml(title) + '</h1>\n' +
    '<p>' + escapeHtml(message) + '</p>\n' +
    '</div>\n' +
    '</body>\n' +
    '</html>'
  );
}

function panelLoginPageHtml(panelPath, nonce) {
  return (
    '<!doctype html>\n' +
    '<html lang="fa" dir="rtl">\n' +
    '<head>\n' +
    '<meta charset="utf-8">\n' +
    '<meta name="viewport" content="width=device-width, initial-scale=1">\n' +
    '<meta name="robots" content="noindex,nofollow">\n' +
    '<meta name="color-scheme" content="dark">\n' +
    '<title>ورود به پنل مدیریت</title>\n' +
    '<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns=%27http://www.w3.org/2000/svg%27 viewBox=%270 0 24 24%27 fill=%27none%27 stroke=%27%233997d5%27 stroke-width=%272%27%3E%3Cpath d=%27M13 2L3 14h7l-1 8 10-12h-7l1-8z%27/%3E%3C/svg%3E">\n' +
    '<style nonce="' + nonce + '">\n' +
    '*{box-sizing:border-box;margin:0;padding:0}\n' +
    '/*__FONTFACE_REGULAR__*/' +
    ":root{--bg:#0b1220;--card:#121c2e;--card2:#172338;--line:#1f2d45;--text:#e4ebf5;--muted:#8192aa;\n" +
    "  --err:#f87171;--err-strong:#fca5a5;--acc:#3997d5;--acc-deep:#1d6fa3;--acc-soft:rgba(57,151,213,.14);\n" +
    "  --font:'Vazirmatn',Tahoma,sans-serif}\n" +
    'html[data-theme="light"]{--bg:#f3f6fa;--card:#ffffff;--card2:#eef3f8;--line:#d8e1ea;--text:#1a2433;\n' +
    '  --muted:#5d6f84;--err:#d63b3b;--err-strong:#bb2f2f}\n' +
    'html[data-accent="blue"]{--acc:#3997d5;--acc-deep:#1d6fa3;--acc-soft:rgba(57,151,213,.14)}\n' +
    'html[data-accent="purple"]{--acc:#9273df;--acc-deep:#6b4fc4;--acc-soft:rgba(146,115,223,.16)}\n' +
    'html[data-accent="green"]{--acc:#32ad87;--acc-deep:#1d7d5f;--acc-soft:rgba(50,173,135,.15)}\n' +
    'html[data-accent="rose"]{--acc:#dc718d;--acc-deep:#b34f68;--acc-soft:rgba(220,113,141,.15)}\n' +
    'html[data-accent="orange"]{--acc:#dc984d;--acc-deep:#b57433;--acc-soft:rgba(220,152,77,.16)}\n' +
    "html[data-font=\"vazir\"]{--font:'Vazirmatn',Tahoma,sans-serif}\n" +
    "html[data-font=\"system\"]{--font:system-ui,sans-serif}\n" +
    "html[data-font=\"tahoma\"]{--font:Tahoma,sans-serif}\n" +
    "html[data-font=\"arial\"]{--font:Arial,sans-serif}\n" +
    'body{font-family:var(--font);min-height:100vh;display:flex;\n' +
    '  align-items:center;justify-content:center;padding:20px;color:var(--text);\n' +
    '  background:radial-gradient(1100px 520px at 85% -10%,rgba(57,151,213,.09) 0%,var(--bg) 58%),var(--bg)}\n' +
    '.card{background:var(--card);border:1px solid var(--line);border-radius:16px;\n' +
    '  padding:42px 38px;width:100%;max-width:410px;box-shadow:0 24px 70px rgba(0,0,0,.45);\n' +
    '  animation:up .5s cubic-bezier(.2,.8,.2,1)}\n' +
    '@keyframes up{from{opacity:0;transform:translateY(18px)}to{opacity:1;transform:none}}\n' +
    '.logo{width:64px;height:64px;margin:0 auto 18px;border-radius:16px;display:flex;\n' +
    '  align-items:center;justify-content:center;background:var(--acc);color:#04201c;\n' +
    '  font-size:28px;font-weight:700;font-family:var(--font)}\n' +
    'h1{font-size:19px;font-weight:700;text-align:center;margin-bottom:6px}\n' +
    '.sub{font-size:12.5px;color:var(--muted);text-align:center;margin-bottom:26px}\n' +
    '.field{margin-bottom:14px}\n' +
    '.field label{display:block;font-size:12.5px;color:var(--muted);margin-bottom:7px;font-weight:600}\n' +
    '.inwrap{position:relative}\n' +
    '.field input{width:100%;background:var(--card2);border:1px solid var(--line);border-radius:9px;\n' +
    '  color:var(--text);padding:12px 14px;font-size:14px;font-family:inherit;outline:none;\n' +
    '  transition:border-color .2s}\n' +
    '.field input:focus{border-color:var(--acc)}\n' +
    '.eye{position:absolute;left:6px;top:50%;transform:translateY(-50%);background:none;border:none;\n' +
    '  color:var(--muted);cursor:pointer;padding:6px;border-radius:8px;display:flex}\n' +
    '.eye:hover{color:var(--text)}\n' +
    '.eye svg{width:17px;height:17px}\n' +
    '.btn{width:100%;margin-top:10px;background:var(--acc);border:1px solid var(--acc);color:#04201c;\n' +
    '  border-radius:9px;padding:13px;font-size:14.5px;font-weight:700;cursor:pointer;\n' +
    '  font-family:inherit;transition:filter .2s,transform .1s}\n' +
    '.btn:hover{filter:brightness(1.08)}\n' +
    '.btn:active{transform:scale(.985)}\n' +
    '.btn:disabled{opacity:.55;cursor:not-allowed}\n' +
    '.msg{border-radius:9px;padding:11px 13px;font-size:13px;line-height:1.9;margin-bottom:16px;\n' +
    '  display:none;animation:up .3s ease}\n' +
    '.msg.err{display:flex;gap:9px;align-items:flex-start;background:rgba(248,113,113,.1);\n' +
    '  border:1px solid rgba(248,113,113,.3);color:var(--err-strong)}\n' +
    '.msg svg{width:16px;height:16px;flex-shrink:0;margin-top:4px}\n' +
    '.spin{display:inline-block;width:15px;height:15px;border:2px solid rgba(0,0,0,.25);\n' +
    '  border-top-color:#04201c;border-radius:50%;vertical-align:-3px;margin-left:8px;\n' +
    '  animation:rot .7s linear infinite}\n' +
    '@keyframes rot{to{transform:rotate(360deg)}}\n' +
    '.foot{margin-top:24px;text-align:center;font-size:11px;color:var(--muted)}\n' +
    '</style>\n' +
    '<script nonce="' + nonce + '">(function(){try{var T=["dark","light"],A=["blue","purple","green","rose","orange"],F=["vazir","system","tahoma","arial"];function g(k,d){try{var v=localStorage.getItem(k);return v===null?d:v}catch(e){return d}}\n' +
    'var t=g("mtp-theme","dark");if(T.indexOf(t)<0)t="dark";var a=g("mtp-accent","blue");if(A.indexOf(a)<0)a="blue";var f=g("mtp-font","vazir");if(F.indexOf(f)<0)f="vazir";\n' +
    'var d=document.documentElement;d.dataset.theme=t;d.dataset.accent=a;d.dataset.font=f;\n' +
    'var m=document.querySelector("meta[name=color-scheme]");if(m)m.setAttribute("content",t==="light"?"light":"dark")}catch(e){}})();</' + 'script>\n' +
    '</head>\n' +
    '<body>\n' +
    '<div class="card">\n' +
    '<div class="logo">M</div>\n' +
    '<h1>MTProto Manager</h1>\n' +
    '<div class="sub">برای ورود، نام کاربری و رمز عبور را وارد کنید</div>\n' +
    '<div class="msg" id="msg"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="12"/><line x1="12" y1="16" x2="12.01" y2="16"/></svg><span id="msgTxt"></span></div>\n' +
    '<form id="form" autocomplete="off" novalidate>\n' +
    '<div class="field"><label for="u">نام کاربری</label>\n' +
    '<input id="u" name="username" type="text" required maxlength="100" autocomplete="username" dir="ltr"></div>\n' +
    '<div class="field"><label for="p">رمز عبور</label>\n' +
    '<div class="inwrap"><input id="p" name="password" type="password" required maxlength="200" autocomplete="current-password" dir="ltr">\n' +
    '<button type="button" class="eye" id="eyeBtn" title="نمایش/پنهان‌سازی رمز"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"/><circle cx="12" cy="12" r="3"/></svg></button></div></div>\n' +
    '<button class="btn" id="btn" type="submit">ورود</button>\n' +
    '</form>\n' +
    '<div class="foot">نشست ۸ ساعته — قابل ابطال از سرور</div>\n' +
    '</div>\n' +
    '<script nonce="' + nonce + '">\n' +
    "(function(){\n" +
    "  var form = document.getElementById('form');\n" +
    "  var msg = document.getElementById('msg');\n" +
    "  var msgTxt = document.getElementById('msgTxt');\n" +
    "  var btn = document.getElementById('btn');\n" +
    "  var eye = document.getElementById('eyeBtn');\n" +
    "  var pass = document.getElementById('p');\n" +
    "  eye.onclick = function(){\n" +
    "    pass.type = pass.type === 'password' ? 'text' : 'password';\n" +
    "  };\n" +
    "  function fail(text){\n" +
    "    msgTxt.textContent = text;\n" +
    "    msg.className = 'msg err';\n" +
    "    btn.disabled = false;\n" +
    "    btn.textContent = 'ورود';\n" +
    "  }\n" +
    "  form.addEventListener('submit', function(ev){\n" +
    "    ev.preventDefault();\n" +
    "    msg.className = 'msg';\n" +
    "    var u = document.getElementById('u').value;\n" +
    "    var p = pass.value;\n" +
    "    if (!u || !p) { fail('نام کاربری و رمز عبور را وارد کنید.'); return; }\n" +
    "    btn.disabled = true;\n" +
    "    btn.innerHTML = 'در حال ورود<span class=\"spin\"></span>';\n" +
    "    fetch('__PANEL_BASE__/api/login', {\n" +
    "      method: 'POST',\n" +
    "      headers: { 'content-type': 'application/json' },\n" +
    "      body: JSON.stringify({ username: u, password: p })\n" +
    "    }).then(function(r){ return r.json().then(function(j){ return { s: r.status, j: j }; }); })\n" +
    "      .then(function(out){\n" +
    "        if (out.s === 200 && out.j.ok) { location.href = '__PANEL_BASE__'; return; }\n" +
    "        fail((out.j && out.j.error) || 'ورود ناموفق بود.');\n" +
    "      })\n" +
    "      .catch(function(){ fail('خطای ارتباط با سرور — دوباره تلاش کنید.'); });\n" +
    "  });\n" +
    "})();\n" +
    '</scr' + 'ipt>\n' +
    '</body>\n' +
    '</html>'
  )
    .split('__PANEL_BASE__').join(panelPath || PANEL_DEFAULT_PATH)
    .split('/*__FONTFACE_REGULAR__*/').join(PANEL_FONT_FACE_REGULAR);
}

function panelDashboardHtml(session, panelPath, nonce) {
  return (
    PANEL_DASHBOARD_TEMPLATE
      .split('__PANEL_BASE__').join(panelPath)
      .split('__CSRF__').join(session.cs)
      .split('__APP_VERSION_TXT__').join(APP_VERSION)
      .split('__SESS_EXP_MS__').join(String(session.exp))
      .split('__MOCK_FLAG__').join('0')
      .split(' nonce="__NONCE__"').join(nonce ? ' nonce="' + nonce + '"' : '')
  );
}

const PANEL_DASHBOARD_TEMPLATE = `<!doctype html>
<html lang="fa" dir="rtl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="robots" content="noindex,nofollow">
<meta name="color-scheme" content="dark">
<title>پنل مدیریت</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns=%27http://www.w3.org/2000/svg%27 viewBox=%270 0 24 24%27 fill=%27none%27 stroke=%27%233997d5%27 stroke-width=%272%27%3E%3Cpath d=%27M13 2L3 14h9l-1 8 10-12h-9l1-8z%27/%3E%3C/svg%3E">
<style nonce="__NONCE__">
@font-face{font-family:'Vazirmatn';font-style:normal;font-weight:400;font-display:swap;src:url(data:font/woff2;base64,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) format('woff2')}
@font-face{font-family:'Vazirmatn';font-style:normal;font-weight:700;font-display:swap;src:url(data:font/woff2;base64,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) format('woff2')}

:root{--bg:#0b1220;--side:#0e1728;--card:#121c2e;--card2:#172338;--line:#1f2d45;--text:#e4ebf5;--mute:#8192aa;--acc:#3997d5;--acc-deep:#1d6fa3;--acc-soft:rgba(57,151,213,.14);--ok:#34d399;--warn:#fbbf24;--bad:#f87171;--r:14px;--rs:9px}
body[data-theme=light]{--bg:#f3f6fa;--side:#ffffff;--card:#ffffff;--card2:#eef3f8;--line:#d8e1ea;--text:#1a2433;--mute:#5d6f84}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.7 Vazirmatn,Tahoma,sans-serif}
button,input,select,textarea{font:inherit;color:inherit}
button{cursor:pointer}
:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
.app{display:grid;grid-template-columns:232px minmax(0,1fr);min-height:100vh}
aside{background:var(--side);border-left:1px solid var(--line);padding:18px 12px;position:sticky;top:0;height:100vh;overflow:auto;display:flex;flex-direction:column}
.brand{display:flex;gap:11px;align-items:center;padding:4px 8px 16px;border-bottom:1px solid var(--line)}
.logo{width:38px;height:38px;border-radius:11px;background:var(--acc);color:#04201c;display:grid;place-items:center;font-weight:700;flex:none}
.brand b{display:block}.brand small{color:var(--mute);font-size:11px}
.grp{color:#5d7089;font-size:11px;padding:14px 10px 4px}
.nav{display:flex;align-items:center;gap:8px;width:100%;background:none;border:0;color:var(--mute);text-align:right;padding:8px 11px;border-radius:var(--rs);transition:background .15s,color .15s}
.nav:hover{background:var(--card);color:var(--text)}
.nav[aria-current=page]{background:var(--acc-soft);color:var(--acc)}
.foot{margin-top:auto;padding-top:14px;border-top:1px solid var(--line);color:var(--mute);font-size:12px}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--ok);box-shadow:0 0 10px var(--ok);margin-left:6px}
.dot.warn{background:var(--warn);box-shadow:0 0 10px var(--warn)}
.dot.bad{background:var(--bad);box-shadow:0 0 10px var(--bad)}
main{padding:22px clamp(14px,3vw,36px) 48px;min-width:0}
.top{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:20px}
.top h1{font-size:21px;margin:0}.sub{color:var(--mute);font-size:12px;margin:0}
.menu{display:none;background:var(--card);border:1px solid var(--line);color:var(--text);border-radius:var(--rs);width:40px;height:40px}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:14px}
.card{background:var(--card);border:1px solid var(--line);border-radius:var(--r);padding:16px;min-width:0;margin-bottom:14px}
.stat .k{color:var(--mute);font-size:12px}.stat .v{font-size:22px;font-weight:700;margin-top:4px}
.stat .vs{font-size:11px;color:var(--mute);font-weight:400;margin-top:3px}
.ch{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:12px;flex-wrap:wrap}
.ch h3{margin:0;font-size:14px}
.card h3{margin:0 0 10px;font-size:14px}
.tw{overflow-x:auto}
table{width:100%;border-collapse:collapse;white-space:nowrap}
th,td{padding:10px;text-align:right;border-bottom:1px solid var(--line);font-size:13px}
th{color:var(--mute);background:var(--card2);font-weight:600;font-size:12px}
tr:last-child td{border-bottom:0}
.mono{font-family:Consolas,monospace;direction:ltr;unicode-bidi:embed;color:var(--mute)}
.td-sub{font-size:11px;color:var(--mute);margin-top:2px;white-space:normal}
.acts{display:flex;gap:5px;flex-wrap:wrap}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
.row:last-child{margin-bottom:0}
.row.end{justify-content:flex-end}
.btn{background:var(--card2);border:1px solid var(--line);border-radius:var(--rs);padding:7px 13px;transition:border-color .15s}
.btn:hover{border-color:#355078}
body[data-theme=light] .btn:hover{border-color:#a9bdd4}
.btn.pri{background:var(--acc);border-color:var(--acc);color:#04201c;font-weight:600}
.btn.sm{padding:4px 9px;font-size:12px}
.btn.bad{color:var(--bad)}
.btn.pri:disabled,.btn:disabled{opacity:.55;cursor:not-allowed}
.btn[aria-pressed=true]{border-color:var(--acc);color:var(--acc)}
input:not([type=checkbox]),select,textarea{background:var(--bg);border:1px solid var(--line);border-radius:var(--rs);padding:8px 11px;min-width:0}
body[data-theme=light] input:not([type=checkbox]),body[data-theme=light] select,body[data-theme=light] textarea{background:#fff}
textarea{width:100%;min-height:90px;resize:vertical}
input:focus,select:focus,textarea:focus{outline:none;border-color:var(--acc)}
.field{display:flex;flex-direction:column;gap:4px;margin-bottom:10px}
.field label{color:var(--mute);font-size:12px}
.grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:12px}
.tg{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:9px 0;border-bottom:1px solid var(--line)}
.tg:last-child{border:0}
.tg .note{font-size:11px;color:var(--mute)}
.switch{position:relative;width:40px;height:22px;flex:none}
.switch input{opacity:0;width:0;height:0;position:absolute}
.switch span{position:absolute;inset:0;background:#2a3a55;border-radius:99px;transition:background .2s}
body[data-theme=light] .switch span{background:#c9d6e5}
.switch span::before{content:"";position:absolute;width:16px;height:16px;right:3px;top:3px;background:#fff;border-radius:50%;transition:transform .2s}
.switch input:checked+span{background:var(--acc)}
.switch input:checked+span::before{transform:translateX(-18px)}
.pill{display:inline-block;font-size:11px;padding:1px 9px;border-radius:99px;border:1px solid transparent}
.pill.ok{background:rgba(52,211,153,.12);color:var(--ok);border-color:rgba(52,211,153,.3)}
.pill.warn{background:rgba(251,191,36,.12);color:var(--warn);border-color:rgba(251,191,36,.3)}
.pill.bad-p{background:rgba(248,113,113,.12);color:var(--bad);border-color:rgba(248,113,113,.3)}
.pill.off{background:#1a2538;color:var(--mute);border-color:var(--line)}
body[data-theme=light] .pill.off{background:#e8eef5}
.pill.info{background:rgba(110,201,245,.12);color:#6ec9f5;border-color:rgba(110,201,245,.3)}
body[data-theme=light] .pill.info{color:#1f7cb4}
.pill.purple{background:rgba(146,115,223,.14);color:#a78bfa;border-color:rgba(146,115,223,.32)}
body[data-theme=light] .pill.purple{color:#6f52c6}
.chart{height:150px;display:flex;align-items:flex-end;gap:10px;border-bottom:1px solid var(--line)}
.chart.dense{gap:5px}
.col{flex:1;display:flex;flex-direction:column;justify-content:flex-end;align-items:center;height:100%;gap:5px;min-width:0}
.bar{width:100%;max-width:28px;border-radius:6px 6px 2px 2px;background:linear-gradient(0deg,var(--acc-deep),var(--acc))}
.chart.dense .bar{max-width:14px;border-radius:4px 4px 1px 1px}
.bar.bad{background:linear-gradient(0deg,#993a3a,var(--bad))}
.lbl{color:var(--mute);font-size:10px;white-space:nowrap}
.chart-note{color:var(--mute);font-size:11px;margin-top:8px}
.result{margin-top:10px;padding:11px 13px;border-radius:var(--rs);background:var(--card2);border:1px solid var(--line);white-space:pre-wrap}
.note{color:var(--mute);font-size:12px}
.note.pre{white-space:pre-wrap}
.toast{position:fixed;bottom:18px;left:18px;background:var(--card2);border:1px solid var(--acc);padding:10px 15px;border-radius:var(--rs);opacity:0;transition:.25s;pointer-events:none;z-index:60;max-width:min(420px,86vw)}
.toast.show{opacity:1}
.toast.ok{border-color:var(--ok)}
.toast.err{border-color:var(--bad)}
.toast.info{border-color:var(--warn)}
@media(max-width:820px){.app{grid-template-columns:1fr}aside{position:fixed;right:0;top:0;width:260px;transform:translateX(105%);transition:transform .25s;z-index:10}aside.open{transform:none}.menu{display:inline-grid;place-items:center}}
.nb{margin-right:auto;font-size:10px;padding:1px 7px;border-radius:99px;background:var(--card2);color:var(--mute)}
.top-actions{display:flex;gap:9px;align-items:center;flex-wrap:wrap}
.chip{display:inline-flex;align-items:center;gap:7px;font-size:12px;color:var(--ok);background:rgba(52,211,153,.1);border:1px solid rgba(52,211,153,.3);padding:4px 11px;border-radius:99px}
.chip i{width:7px;height:7px;border-radius:50%;background:var(--ok)}
.chip.warn{color:var(--warn);background:rgba(251,191,36,.1);border-color:rgba(251,191,36,.35)}
.chip.warn i{background:var(--warn)}
.chip.bad{color:var(--bad);background:rgba(248,113,113,.1);border-color:rgba(248,113,113,.35)}
.chip.bad i{background:var(--bad)}
.overlay{position:fixed;inset:0;background:rgba(2,6,14,.7);display:none;align-items:center;justify-content:center;padding:16px;z-index:30}
.overlay.show{display:flex}
.modal{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:20px;width:min(440px,100%);max-height:92vh;overflow:auto}
.modal.wide{width:min(680px,100%)}
.modal h3{margin:0 0 6px}
.mfoot{display:flex;gap:8px;justify-content:flex-end;margin-top:14px;flex-wrap:wrap}
.sw-dot{width:28px;height:28px;border-radius:50%;border:2px solid transparent;cursor:pointer;padding:0}
.sw-dot[aria-pressed=true]{border-color:var(--text)}
.sw-dot.blue{background:#3997d5}.sw-dot.purple{background:#9273df}.sw-dot.green{background:#32ad87}
.sw-dot.rose{background:#dc718d}.sw-dot.orange{background:#dc984d}
.shade{display:none}
.shade.show{display:block;position:fixed;inset:0;background:rgba(2,6,14,.55);z-index:9}
.menu-close{display:none;background:var(--card2);border:1px solid var(--line);color:var(--text);border-radius:var(--rs);width:34px;height:34px;margin-inline-start:auto}
@media(max-width:820px){.menu-close{display:inline-grid;place-items:center}}

.tabs{display:flex;gap:7px;flex-wrap:wrap;margin:0 0 12px}
.tab{background:var(--card2);border:1px solid var(--line);color:var(--mute);border-radius:99px;padding:4px 13px;font-size:12px;transition:border-color .15s,color .15s}
.tab:hover{color:var(--text)}
.tab.on{background:var(--acc-soft);border-color:var(--acc);color:var(--acc);font-weight:600}
.pager{display:flex;gap:7px;align-items:center;justify-content:center;margin:12px 0 2px;font-size:12px;color:var(--mute)}
.pg-cur{min-width:70px;text-align:center}
.toolbar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
.toolbar input[type=search]{flex:1;min-width:170px}
.qb{display:inline-flex;align-items:center;gap:7px}
.qb .tr{width:54px;height:5px;border-radius:99px;background:var(--card2);overflow:hidden;display:inline-block}
.qb .fl{height:100%;border-radius:99px;background:linear-gradient(90deg,var(--acc-deep),var(--acc));display:block}
.qb .qn{font-size:11px;color:var(--mute)}
.kv{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid var(--line);font-size:13px}
.kv:last-child{border:0}
.kv .k{color:var(--mute);flex:none}
.kv .v{text-align:left;word-break:break-word;min-width:0}
.code{background:var(--bg);border:1px solid var(--line);border-radius:var(--rs);padding:10px 12px;font-family:Consolas,monospace;direction:ltr;unicode-bidi:embed;font-size:12px;line-height:1.8;white-space:pre-wrap;word-break:break-word;max-height:320px;overflow:auto}
body[data-theme=light] .code{background:#f6f9fc}
.empty{text-align:center;padding:30px 12px;color:var(--mute)}
.empty .ei{font-size:24px;opacity:.75;display:block;margin-bottom:8px}
.empty b{display:block;color:var(--text);font-size:14px;margin-bottom:3px}
.empty span{font-size:12px}
.empty .row{justify-content:center;margin-top:12px;margin-bottom:0}
.skl{background:var(--card2);border-radius:var(--rs);position:relative;overflow:hidden}
.skl::after{content:"";position:absolute;inset:0;background:linear-gradient(90deg,transparent,rgba(255,255,255,.05),transparent);animation:shm 1.1s infinite}
@keyframes shm{from{transform:translateX(100%)}to{transform:translateX(-100%)}}
.skl.c{height:88px}
.skl.r{height:38px;margin-bottom:8px}
.skl.b{height:180px;margin-bottom:14px}
.spin{display:inline-block;width:12px;height:12px;border:2px solid transparent;border-top-color:currentColor;border-right-color:currentColor;border-radius:50%;animation:rot .7s linear infinite;vertical-align:-2px;margin-left:6px}
@keyframes rot{to{transform:rotate(360deg)}}
.ferr{color:var(--bad);font-size:11px;min-height:15px;margin-top:2px}
.frow.has-err input,.frow.has-err textarea,.frow.has-err select{border-color:var(--bad)}
.mt{margin-top:12px}
.loading{display:flex;align-items:center;justify-content:center;gap:10px;color:var(--mute);padding:48px 0}
@media(max-width:820px){
  main{padding:16px 13px 40px}
  table{min-width:540px}
  .top{flex-wrap:wrap}
  .top-actions{width:100%;justify-content:flex-start}
}
@media(max-width:480px){
  .chip{display:none}
  .stats{grid-template-columns:repeat(auto-fit,minmax(140px,1fr))}
}
@media(prefers-reduced-motion:reduce){*{transition:none!important;animation:none!important}}
</style>
</head>
<body>
<script nonce="__NONCE__">(function(){try{var T=['dark','light'],A=['blue','purple','green','rose','orange'],F=['vazir','system','tahoma','arial'];function g(k,d){try{var v=localStorage.getItem(k);return v===null?d:v}catch(e){return d}}
var t=g('mtp-theme','dark');if(T.indexOf(t)<0)t='dark';var a=g('mtp-accent','blue');if(A.indexOf(a)<0)a='blue';var f=g('mtp-font','vazir');if(F.indexOf(f)<0)f='vazir';
var M={blue:['#3997d5','#1d6fa3','rgba(57,151,213,.14)','rgba(57,151,213,.12)'],purple:['#9273df','#6b4fc4','rgba(146,115,223,.16)','rgba(146,115,223,.13)'],green:['#32ad87','#1d7d5f','rgba(50,173,135,.15)','rgba(50,173,135,.12)'],rose:['#dc718d','#b34f68','rgba(220,113,141,.15)','rgba(220,113,141,.12)'],orange:['#dc984d','#b57433','rgba(220,152,77,.16)','rgba(220,152,77,.13)']};
var c=M[a];document.body.dataset.theme=t;var r=document.documentElement.style;r.setProperty('--acc',c[0]);r.setProperty('--acc-deep',c[1]);r.setProperty('--acc-soft',t==='light'?c[3]:c[2]);
var FM={vazir:'Vazirmatn, Tahoma, sans-serif',system:'system-ui, sans-serif',tahoma:'Tahoma, sans-serif',arial:'Arial, sans-serif'};document.body.style.fontFamily=FM[f];
var m=document.querySelector('meta[name=color-scheme]');if(m)m.setAttribute('content',t==='light'?'light':'dark')}catch(e){}})();</` + `script>
<div class="shade" id="shade"></div>
<div class="app">
<aside id="side">
  <div class="brand"><div class="logo">M</div><div><b>MTProto Manager</b><small>CONTROL CENTER · v__APP_VERSION_TXT__</small></div><button class="menu-close" id="mclose" aria-label="بستن منو">✕</button></div>
  <div id="nav"></div>
  <div class="foot"><span class="dot" id="footDot"></span><span id="footTxt">در حال دریافت وضعیت…</span></div>
</aside>
<main>
  <header class="top">
    <button class="menu" id="menu" aria-label="منو" aria-expanded="false">☰</button>
    <div><h1 id="title"></h1><p class="sub" id="sub"></p></div>
    <div class="top-actions">
      <span class="chip" id="sysChip"><i></i><span id="sysChipTxt">در حال دریافت…</span></span>
      <button class="btn" id="aa" aria-label="شخصی‌سازی ظاهر" title="شخصی‌سازی ظاهر (تم، رنگ، فونت)">Aa</button>
      <button class="btn" id="refreshBtn" title="بروزرسانی داده‌ها" aria-label="بروزرسانی داده‌ها">↻</button>
      <button class="btn bad" id="logoutBtn" title="خروج و ابطال نشست">خروج</button>
    </div>
  </header>
  <div id="content"></div>
</main>
</div>
<div class="overlay" id="ap" role="dialog" aria-modal="true" aria-labelledby="aptitle">
  <div class="modal"><h3 id="aptitle">شخصی‌سازی ظاهر</h3><p class="sub">تم، رنگ اصلی و فونت پنل را انتخاب کنید. این تنظیمات در همین مرورگر ذخیره می‌شوند.</p>
  <div class="field mt"><label>حالت نمایش</label><div class="row"><button class="btn" data-theme-set="dark">دارک</button><button class="btn" data-theme-set="light">لایت</button></div></div>
  <div class="field"><label>رنگ اصلی</label><div class="row">
    <button class="sw-dot blue" data-accent="blue" aria-label="آبی"></button>
    <button class="sw-dot purple" data-accent="purple" aria-label="بنفش"></button>
    <button class="sw-dot green" data-accent="green" aria-label="سبز"></button>
    <button class="sw-dot rose" data-accent="rose" aria-label="صورتی"></button>
    <button class="sw-dot orange" data-accent="orange" aria-label="نارنجی"></button></div></div>
  <div class="field"><label for="font">فونت</label><select id="font"><option value="vazir">Vazirmatn</option><option value="system">System UI</option><option value="tahoma">Tahoma</option><option value="arial">Arial</option></select></div>
  <div class="row end"><button class="btn" id="apreset">پیش‌فرض</button><button class="btn pri" id="apclose">بستن</button></div></div>
</div>
<div class="overlay" id="modalRoot"></div>
<div class="toast" id="toast" role="status" aria-live="polite"></div>
<script nonce="__NONCE__">
window.__PB = '__PANEL_BASE__';
window.__CSRF = '__CSRF__';
window.__APP_VERSION__ = '__APP_VERSION_TXT__';
window.__MOCK__ = __MOCK_FLAG__;
window.__SESS_EXP__ = __SESS_EXP_MS__;

function qs(sel, root){ return (root || document).querySelector(sel); }
function qsa(sel, root){ return Array.prototype.slice.call((root || document).querySelectorAll(sel)); }
function esc(s){ return String(s == null ? '' : s).replace(/&/g,'&amp;').replace(/</g,'&lt;')
  .replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function nf(n){ try { return new Intl.NumberFormat('fa-IR').format(Number(n) || 0); } catch(e){ return String(n); } }
function fmtTime(v){
  if (v == null || v === 0 || v === '' || v === '0') return '—';
  var d;
  if (typeof v === 'number') d = new Date(v);
  else {
    var s = String(v);
    if (/^\\d{10,}$/.test(s)) { d = new Date(Number(s)); }
    else { d = new Date(s.indexOf('T') !== -1 ? s : s.replace(' ','T') + 'Z'); }
  }
  if (!d || isNaN(d.getTime())) return '—';
  try {
    return new Intl.DateTimeFormat('fa-IR',{timeZone:'Asia/Tehran',dateStyle:'short',timeStyle:'short'}).format(d);
  } catch(e){ return d.toISOString(); }
}
function fmtRel(ms){
  var diff = Math.floor((Date.now() - ms) / 1000);
  if (diff < 5) return 'همین حالا';
  if (diff < 60) return nf(diff) + ' ثانیه پیش';
  if (diff < 3600) return nf(Math.floor(diff / 60)) + ' دقیقه پیش';
  if (diff < 86400) return nf(Math.floor(diff / 3600)) + ' ساعت پیش';
  return nf(Math.floor(diff / 86400)) + ' روز پیش';
}
function bytesFmt(b){ b = Number(b) || 0;
  if (b < 1024) return nf(b) + ' بایت';
  if (b < 1048576) return nf(Math.round(b/1024)) + ' KB';
  return nf(Math.round(b/10485.76)/100) + ' MB'; }
function debounce(fn, ms){
  var t = null;
  return function(){
    var args = arguments, self = this;
    clearTimeout(t);
    t = setTimeout(function(){ fn.apply(self, args); }, ms || 350);
  };
}
var _toastT = null;
function toast(msg, type){
  var t = qs('#toast');
  if (!t) return;
  t.textContent = msg;
  t.className = 'toast show' + (type === 'ok' ? ' ok' : type === 'err' ? ' err' : type === 'info' ? ' info' : '');
  clearTimeout(_toastT);
  _toastT = setTimeout(function(){ t.classList.remove('show'); }, 2600);
}

var S = {
  monitorData: null,
  monitorAt: 0,
  monitorAuto: true,
  monitorTimer: null,
  chartsCache: null,
  chartsAt: 0,
  dirty: false,
  sessExp: Number(window.__SESS_EXP__ || 0)
};
var currentSection = null;

var ACC = {
  blue:   { base:'#3997d5', deep:'#1d6fa3', softD:'rgba(57,151,213,.14)',  softL:'rgba(57,151,213,.12)',  label:'آبی' },
  purple: { base:'#9273df', deep:'#6b4fc4', softD:'rgba(146,115,223,.16)', softL:'rgba(146,115,223,.13)', label:'بنفش' },
  green:  { base:'#32ad87', deep:'#1d7d5f', softD:'rgba(50,173,135,.15)',  softL:'rgba(50,173,135,.12)',  label:'سبز' },
  rose:   { base:'#dc718d', deep:'#b34f68', softD:'rgba(220,113,141,.15)', softL:'rgba(220,113,141,.12)', label:'صورتی' },
  orange: { base:'#dc984d', deep:'#b57433', softD:'rgba(220,152,77,.16)',  softL:'rgba(220,152,77,.13)',  label:'نارنجی' }
};
var FONTS = {
  vazir: 'Vazirmatn, Tahoma, sans-serif',
  system: 'system-ui, sans-serif',
  tahoma: 'Tahoma, sans-serif',
  arial: 'Arial, sans-serif'
};
function store(k, v){ try { localStorage.setItem(k, v); } catch(e){} }
function getStore(k, d){ try { var v = localStorage.getItem(k); return v === null ? d : v; } catch(e){ return d; } }
function curTheme(){ var t = getStore('mtp-theme', 'dark'); return t === 'light' ? 'light' : 'dark'; }
function curAccent(){ var a = getStore('mtp-accent', 'blue'); return ACC[a] ? a : 'blue'; }
function curFont(){ var f = getStore('mtp-font', 'vazir'); return FONTS[f] ? f : 'vazir'; }
function applyAppearance(){
  var t = curTheme(), a = curAccent(), f = curFont(), c = ACC[a];
  document.body.dataset.theme = t;
  var r = document.documentElement.style;
  r.setProperty('--acc', c.base);
  r.setProperty('--acc-deep', c.deep);
  r.setProperty('--acc-soft', t === 'light' ? c.softL : c.softD);
  document.body.style.fontFamily = FONTS[f];
  var m = document.querySelector('meta[name="color-scheme"]');
  if (m) m.setAttribute('content', t === 'light' ? 'light' : 'dark');
  qsa('[data-accent]').forEach(function(b){ b.setAttribute('aria-pressed', String(b.dataset.accent === a)); });
  qsa('[data-theme-set]').forEach(function(b){ b.setAttribute('aria-pressed', String(b.dataset.themeSet === t)); });
  var sel = qs('#font');
  if (sel) sel.value = f;
}

async function api(path, opts){
  opts = opts || {};
  if (opts.method && opts.method !== 'GET' && opts.method !== 'HEAD') S.dirty = true;
  if (window.__MOCK__ && window.MockApi) return window.MockApi.request(path, opts);
  var init = { method: opts.method || 'GET', headers: {} };
  if (opts.body !== undefined) {
    init.headers['content-type'] = 'application/json';
    init.body = JSON.stringify(opts.body);
  }
  if (init.method !== 'GET') init.headers['x-csrf-token'] = window.__CSRF;
  var res = await fetch(window.__PB + '/api/' + path, init);
  var j = null;
  try { j = await res.json(); } catch(e){}
  if (res.status === 401) { location.href = window.__PB; throw new Error('نشست منقضی شد'); }
  if (!j) throw new Error('پاسخ نامعتبر از سرور');
  if (!j.ok) { var err = new Error(j.error || 'خطای نامشخص'); err.code = j.code; throw err; }
  return j;
}
async function fetchMonitor(fresh){
  var d = await api('monitor' + ((fresh || S.dirty) ? '?fresh=1' : ''));
  S.monitorData = d;
  S.monitorAt = Date.now();
  S.dirty = false;
  updateHeaderStatus();
  updateFoot();
  buildNav();
  return d;
}
async function fetchCharts(force){
  var now = Date.now();
  if (!force && S.chartsCache && now - S.chartsAt < 300000) return S.chartsCache;
  var d = await api('charts?days=14');
  S.chartsCache = d;
  S.chartsAt = now;
  return d;
}

var ST_TXT = { online:'فعال', warning:'هشدار', error:'خطا', offline:'غیرفعال', unknown:'نامشخص',
  info:'اطلاع', ok:'موفق', sent:'منتشر شد', pending:'در صف', failed:'ناموفق', sending:'در حال ارسال' };
function pill(st, label){
  var cls = 'off';
  if (st === 'online' || st === 'ok' || st === 'sent') cls = 'ok';
  else if (st === 'warning' || st === 'pending') cls = 'warn';
  else if (st === 'error' || st === 'failed') cls = 'bad-p';
  else if (st === 'sending' || st === 'info') cls = 'info';
  else if (st === 'purple') cls = 'purple';
  return '<span class="pill ' + cls + '">' + esc(label || ST_TXT[st] || st) + '</span>';
}
function sw(id, on, attrs){
  return '<label class="switch"><input type="checkbox" id="' + id + '"' + (on ? ' checked' : '') + (attrs || '') + '><span></span></label>';
}
function tg(label, inner, note){
  return '<div class="tg"><span>' + label + (note ? '<div class="note">' + note + '</div>' : '') + '</span>' + inner + '</div>';
}
function statCard(k, v, sub){
  return '<div class="card stat"><div class="k">' + k + '</div><div class="v">' + v +
    (sub ? '<div class="vs">' + sub + '</div>' : '') + '</div></div>';
}
function skelCards(n){
  var h = '<div class="stats">';
  for (var i = 0; i < n; i++) h += '<div class="skl c"></div>';
  return h + '</div>';
}
function skelBlock(){ return '<div class="skl b"></div>'; }
function skelRows(n){
  var h = '';
  for (var i = 0; i < n; i++) h += '<div class="skl r"></div>';
  return h;
}
function emptyState(icon, title, sub, actionHtml){
  return '<div class="empty"><span class="ei">' + icon + '</span><b>' + esc(title) + '</b>' +
    '<span>' + esc(sub || '') + '</span>' + (actionHtml ? '<div class="row">' + actionHtml + '</div>' : '') + '</div>';
}
function errorState(e, secId){
  return '<div class="card">' + emptyState('⚠', 'بارگذاری بخش ناموفق بود',
    (e && e.message) || 'خطای نامشخص',
    '<button class="btn sm" data-retry="' + esc(secId || '') + '">تلاش مجدد</button>') + '</div>';
}
function loadingHtml(){ return '<div class="loading"><span class="spin"></span>در حال بارگذاری…</div>'; }

function hydrate(root){
  qsa('[data-h]', root || document).forEach(function(el){ el.style.height = el.getAttribute('data-h') + '%'; });
  qsa('[data-w]', root || document).forEach(function(el){ el.style.width = el.getAttribute('data-w') + '%'; });
}

function modal(title, bodyHtml, opts){
  opts = opts || {};
  var root = qs('#modalRoot');
  root.innerHTML = '<div class="modal' + (opts.wide ? ' wide' : '') + '"><h3>' + esc(title) + '</h3>' +
    bodyHtml + (opts.footer ? '<div class="mfoot">' + opts.footer + '</div>' : '') + '</div>';
  root.classList.add('show');
  var close = function(){ root.classList.remove('show'); root.innerHTML = ''; document.onkeydown = null; };
  root.onclick = function(e){ if (e.target === root) close(); };
  document.onkeydown = function(e){ if (e.key === 'Escape') close(); };
  hydrate(root);
  return { root: root, close: close };
}
function confirmDlg(title, msg, okLabel, onOk){
  var m = modal(title, '<p class="note pre">' + esc(msg).replace(/\\n/g, '<br>') + '</p>',
    { footer: '<button class="btn bad" id="cfGo">' + esc(okLabel) + '</button><button class="btn" id="cfNo">انصراف</button>' });
  qs('#cfGo', m.root).onclick = function(){ m.close(); onOk(); };
  qs('#cfNo', m.root).onclick = m.close;
  return m;
}

function fldInput(label, id, value, type, attrs, hint, key){
  return '<div class="frow field" data-key="' + esc(key || id) + '"><label for="' + id + '">' + esc(label) + '</label>' +
    '<input id="' + id + '" type="' + (type || 'text') + '" value="' + esc(value == null ? '' : value) + '" ' + (attrs || '') + '>' +
    (hint ? '<div class="note">' + hint + '</div>' : '') + '<div class="ferr"></div></div>';
}
function fldArea(label, id, value, attrs, hint, key){
  return '<div class="frow field" data-key="' + esc(key || id) + '"><label for="' + id + '">' + esc(label) + '</label>' +
    '<textarea id="' + id + '" ' + (attrs || '') + '>' + esc(value == null ? '' : value) + '</textarea>' +
    (hint ? '<div class="note">' + hint + '</div>' : '') + '<div class="ferr"></div></div>';
}
function fldSelect(label, id, optionsHtml, hint, key){
  return '<div class="frow field" data-key="' + esc(key || id) + '"><label for="' + id + '">' + esc(label) + '</label>' +
    '<select id="' + id + '">' + optionsHtml + '</select>' +
    (hint ? '<div class="note">' + hint + '</div>' : '') + '<div class="ferr"></div></div>';
}
function showFieldErrors(root, errors){
  var list = Array.isArray(errors) ? errors : [errors];
  qsa('.frow', root).forEach(function(f){ f.classList.remove('has-err'); var eb = qs('.ferr', f); if (eb) eb.textContent = ''; });
  var rest = [];
  list.forEach(function(e){
    var m = /^([a-z_0-9]+):\\s*(.+)$/i.exec(String(e || ''));
    if (m) {
      var fld = qs('[data-key="' + m[1] + '"]', root);
      if (fld) {
        fld.classList.add('has-err');
        var errBox = qs('.ferr', fld);
        if (errBox) errBox.textContent = m[2];
        return;
      }
    }
    rest.push(String(e));
  });
  return rest;
}

function pagerHtml(page, pageCount){
  if (pageCount <= 1) return '';
  var h = '<div class="pager">';
  h += '<button class="btn sm" data-pg="' + (page - 1) + '"' + (page <= 1 ? ' disabled' : '') + '>قبلی</button>';
  h += '<span class="pg-cur">' + nf(page) + ' از ' + nf(pageCount) + '</span>';
  h += '<button class="btn sm" data-pg="' + (page + 1) + '"' + (page >= pageCount ? ' disabled' : '') + '>بعدی</button>';
  h += '</div>';
  return h;
}
function bindPager(root, onPage){
  qsa('[data-pg]', root).forEach(function(b){
    b.onclick = function(){
      var p = parseInt(b.getAttribute('data-pg'), 10);
      if (p >= 1) onPage(p);
    };
  });
}

function qbar(score){
  var s = Math.max(0, Math.min(100, Number(score) || 0));
  return '<span class="qb" title="امتیاز کیفیت: ' + s + '٪"><span class="tr"><span class="fl" data-w="' + s + '"></span></span><span class="qn">' + nf(s) + '٪</span></span>';
}

function toFaDigits(s){ return String(s).replace(/\\d/g, function(x){ return '۰۱۲۳۴۵۶۷۸۹'[Number(x)]; }); }
function chartDays(n){
  var out = [];
  for (var i = n - 1; i >= 0; i--) {
    var d = new Date(Date.now() - i * 86400000);
    var mm = String(d.getUTCMonth() + 1).padStart(2, '0');
    var dd = String(d.getUTCDate()).padStart(2, '0');
    out.push(d.getUTCFullYear() + '-' + mm + '-' + dd);
  }
  return out;
}
function fillDays(rows, days){
  var map = {};
  (rows || []).forEach(function(r){ map[String(r.d).slice(0, 10)] = Number(r.c) || 0; });
  return chartDays(days).map(function(d){ return { d: d, c: map[d] || 0 }; });
}
function dayLabel(d){
  var wd = ['ی','د','س','چ','پ','ج','ش'];
  return wd[new Date(String(d) + 'T00:00:00Z').getUTCDay()];
}
function chartBars(rows, opts){
  opts = opts || {};
  if (!rows || !rows.length) return emptyState('▦', 'داده‌ای ثبت نشده است', 'پس از ثبت داده، نمودار به‌صورت خودکار ساخته می‌شود');
  var mx = 1, total = 0;
  rows.forEach(function(r){ if (Number(r.c) > mx) mx = Number(r.c); total += Number(r.c) || 0; });
  var n = rows.length;
  var showEvery = n <= 8 ? 1 : n <= 16 ? 2 : Math.ceil(n / 7);
  var h = '<div class="chart' + (n > 16 ? ' dense' : '') + '">';
  rows.forEach(function(r, i){
    var v = Number(r.c) || 0;
    var bh = Math.max(v > 0 ? 3 : 1, Math.round(v / mx * 100));
    var lbl = (i % showEvery === 0 || i === n - 1)
      ? '<span class="lbl">' + (n <= 8 ? dayLabel(r.d) : toFaDigits(String(r.d).slice(8))) + '</span>' : '';
    h += '<div class="col"><div class="bar' + (opts.cls ? ' ' + opts.cls : '') + '" data-h="' + bh +
      '" title="' + toFaDigits(String(r.d)) + ' — ' + nf(v) + '"></div>' + lbl + '</div>';
  });
  h += '</div>';
  if (opts.note) h += '<div class="chart-note">' + opts.note + '</div>';
  else h += '<div class="chart-note">مجموع بازه: ' + nf(total) + ' — بیشترین: ' + nf(mx) + ' در روز</div>';
  return h;
}

var SECTIONS = [
  { id: 'monitor',       title: 'مانیتورینگ',    sub: 'وضعیت لحظه‌ای اجزای سیستم' },
  { id: 'stats',         title: 'آمار',          sub: 'آمار دوره‌ای و نمودارها' },
  { id: 'sources',       title: 'منابع',          sub: 'مدیریت منابع دریافت پروکسی' },
  { id: 'proxies',       title: 'پروکسی‌ها و صف', sub: 'مدیریت صف، وضعیت‌ها و عملیات گروهی' },
  { id: 'manual',        title: 'ارسال دستی',    sub: 'ارسال فوری پروکسی و تبلیغ' },
  { id: 'schedule',      title: 'زمان‌بندی',      sub: 'انتشار خودکار و ساعات مجاز' },
  { id: 'templates',     title: 'قالب پیام',     sub: 'قالب‌های پیام انتشار و فیلدها' },
  { id: 'ads',           title: 'تبلیغات',        sub: 'تنظیمات پیام‌های تبلیغاتی' },
  { id: 'channels',      title: 'کانال‌ها',       sub: 'کانال‌های مقصد انتشار' },
  { id: 'notifications', title: 'اعلان‌ها',       sub: 'اعلان‌های تلگرامی مالک' },
  { id: 'backup',        title: 'بکاپ و بازیابی', sub: 'نسخه پشتیبان و بازیابی امن' },
  { id: 'logs',          title: 'لاگ‌ها',         sub: 'رویدادهای ثبت‌شده سیستم' },
  { id: 'settings',      title: 'تنظیمات عمومی', sub: 'همه تنظیمات قابل ویرایش' },
  { id: 'help',          title: 'راهنما',        sub: 'راهنمای کامل پنل' }
];
var NAV_GROUPS = [
  { g: 'عمومی', ids: ['monitor', 'stats'] },
  { g: 'جمع‌آوری و انتشار', ids: ['sources', 'proxies', 'manual', 'schedule'] },
  { g: 'محتوا', ids: ['templates', 'ads'] },
  { g: 'ارتباط', ids: ['channels', 'notifications'] },
  { g: 'سیستم', ids: ['backup', 'logs', 'settings', 'help'] }
];
function secById(id){
  for (var i = 0; i < SECTIONS.length; i++) if (SECTIONS[i].id === id) return SECTIONS[i];
  return null;
}
function buildNav(){
  var d = S.monitorData, c = (d && d.counts) || {};
  var badges = {
    sources: c.sources_total != null ? Number(c.sources_total) : null,
    proxies: c.pending != null ? Number(c.pending) : null,
    channels: c.channels_total != null ? Number(c.channels_total) : null,
    logs: c.errors_24h != null ? Number(c.errors_24h) : null
  };
  var h = '', g = '';
  NAV_GROUPS.forEach(function(gr){
    gr.ids.forEach(function(id){
      var sec = secById(id);
      if (!sec) return;
      if (gr.g !== g) { g = gr.g; h += '<div class="grp">' + gr.g + '</div>'; }
      var b = badges[id];
      h += '<button class="nav" data-id="' + id + '"' + (currentSection === id ? ' aria-current="page"' : '') + '>' +
        sec.title + (b ? ' <span class="nb">' + nf(b) + '</span>' : '') + '</button>';
    });
  });
  qs('#nav').innerHTML = h;
  qsa('#nav .nav').forEach(function(btn){
    btn.onclick = function(){ navTo(btn.getAttribute('data-id')); };
  });
}
function navTo(id){
  if (location.hash !== '#' + id) { location.hash = '#' + id; return; }
  showSection(id);
}
function showSection(id){
  var sec = secById(id);
  if (!sec) sec = SECTIONS[0];
  currentSection = sec.id;
  if (S.monitorTimer) { clearInterval(S.monitorTimer); S.monitorTimer = null; }
  buildNav();
  qs('#title').textContent = sec.title;
  qs('#sub').textContent = sec.sub || '';
  document.title = sec.title + ' — پنل مدیریت';
  toggleSide(false);
  var c = qs('#content');
  c.innerHTML = loadingHtml();
  var fn = RENDERERS[sec.id];
  Promise.resolve().then(function(){ return fn(c); }).then(function(){
    hydrate(c);
  }).catch(function(e){
    if (e && e.message === 'نشست منقضی شد') return;
    c.innerHTML = errorState(e, sec.id);
    var rb = qs('[data-retry]', c);
    if (rb) rb.onclick = function(){ showSection(rb.getAttribute('data-retry') || sec.id); };
  });
}

var RENDERERS = {};

function monCompRow(name, part, info){
  var note = '';
  if (info) note = ' <span class="note">' + info + '</span>';
  return tg(name + note, pill(part && part.status, part && part.label));
}
function fillMonitorCharts(charts){
  var el = qs('#mon-charts');
  if (!el) return;
  if (!charts) { el.innerHTML = '<div class="card">' + emptyState('▦', 'داده نمودار در دسترس نیست', 'نتایج انتشار و دریافت پس از اولین فعالیت نمایش داده می‌شوند') + '</div>'; return; }
  var days = charts.days || 14;
  var h = '<div class="grid2">';
  h += '<div class="card"><div class="ch"><h3>روند انتشار — ' + nf(days) + ' روز اخیر</h3></div>' +
    chartBars(fillDays(charts.published, days), { note: 'مجموع ارسال موفق: ' + nf((charts.success && charts.success.sent) || 0) }) + '</div>';
  h += '<div class="card"><div class="ch"><h3>پروکسی‌های دریافت‌شده — ' + nf(days) + ' روز اخیر</h3></div>' +
    chartBars(fillDays(charts.fetched, days)) + '</div>';
  h += '</div><div class="grid2 mt">';
  h += '<div class="card"><div class="ch"><h3>خطاهای سیستم — ' + nf(days) + ' روز اخیر</h3></div>' +
    chartBars(fillDays(charts.errors, days), { cls: 'bad' }) + '</div>';
  var sent = (charts.success && charts.success.sent) || 0;
  var failed = (charts.success && charts.success.failed) || 0;
  var rate = (sent + failed) > 0 ? Math.round(sent / (sent + failed) * 100) : null;
  h += '<div class="card"><div class="ch"><h3>نرخ موفقیت ارسال</h3></div>' +
    (rate != null
      ? '<div class="stats"><div class="card stat"><div class="k">نرخ موفقیت کل بازه</div><div class="v">' + nf(rate) + '٪</div><div class="vs">' + nf(sent) + ' موفق از ' + nf(sent + failed) + ' تلاش</div></div></div>'
      : emptyState('▦', 'داده در دسترس نیست', 'پس از اولین ارسال، نرخ موفقیت محاسبه می‌شود')) + '</div>';
  h += '</div>';
  el.innerHTML = h;
  hydrate(el);
}
function refreshMonitorDom(){
  var d = S.monitorData;
  if (!d) return;
  var el = qs('#mon-stats');
  if (el) {
    var cnt = d.counts || {}, sc = d.schedule || {};
    var h = '<div class="stats">';
    h += statCard('کل پروکسی‌ها', nf(cnt.proxies_total), 'در صف: ' + nf(cnt.pending) + ' — منتشرشده: ' + nf(cnt.sent));
    h += statCard('در صف انتشار', nf(cnt.pending) + (sc.queue_paused ? ' ' + pill('warning', 'متوقف') : ''), sc.queue_paused ? 'صف انتشار متوقف است' : 'صف فعال');
    h += statCard('منتشرشده', nf(cnt.sent), 'ناموفق: ' + nf(cnt.failed) + ' — نامشخص: ' + nf(cnt.unknown));
    h += statCard('میانگین کیفیت', cnt.avg_quality != null ? nf(cnt.avg_quality) + '٪' : '—', 'امتیاز تست‌شده‌ها');
    h += statCard('خطاهای ۲۴ ساعت', nf(cnt.errors_24h), 'رویدادهای سطح خطا در system_logs');
    h += statCard('منابع فعال', nf(cnt.sources_active) + ' <span class="note">از ' + nf(cnt.sources_total) + '</span>', (cnt.sources_error > 0 ? nf(cnt.sources_error) + ' منبع خطادار' : 'همه سالم'));
    h += statCard('انتشار خودکار', sc.auto_publish_enabled ? pill('online', 'فعال') : pill('offline', 'غیرفعال'), 'فاصله: ' + nf(sc.publish_interval_minutes) + ' دقیقه');
    h += statCard('انتشار بعدی', fmtTime(sc.next_publish_at), 'آخرین انتشار: ' + fmtTime(sc.last_publish_at));
    h += '</div>';
    el.innerHTML = h;
  }
  var comp = qs('#mon-comp');
  if (comp) {
    var h2 = '';
    h2 += monCompRow('Worker', d.worker, 'نسخه <span class="mono">' + esc(d.worker && d.worker.version || '—') + '</span>');
    h2 += monCompRow('دیتابیس D1', d.d1, 'کوئری‌های پنل روی همین اتصال اجرا می‌شوند');
    h2 += monCompRow('تلگرام', d.telegram, d.telegram && d.telegram.bot ? '<span class="mono">@' + esc(d.telegram.bot) + '</span>' : 'ربات شناسایی نشد');
    h2 += monCompRow('وب‌هوک', d.webhook, d.webhook && d.webhook.note ? esc(d.webhook.note) : '');
    h2 += monCompRow('Cron', d.cron, 'آخرین اجرا: ' + fmtTime(d.cron && d.cron.at));
    comp.innerHTML = h2;
  }
  var act = qs('#mon-activity');
  if (act) {
    var acts = d.recent_activity || [];
    if (!acts.length) {
      act.innerHTML = emptyState('◔', 'فعالیتی ثبت نشده است', 'رویدادهای سیستم اینجا نمایش داده می‌شوند');
    } else {
      var h3 = '<div class="tw"><table><thead><tr><th>رویداد</th><th>زمان</th><th>وضعیت</th></tr></thead><tbody>';
      acts.slice(0, 6).forEach(function(a){
        h3 += '<tr><td class="mono">' + esc(a.event) + (a.details ? '<div class="td-sub">' + esc(String(a.details).slice(0, 80)) + '</div>' : '') + '</td>' +
          '<td>' + fmtTime(a.created_at) + '</td><td>' + pill(a.level) + '</td></tr>';
      });
      h3 += '</tbody></table></div>';
      act.innerHTML = h3;
    }
  }
  var errsEl = qs('#mon-errors');
  if (errsEl) {
    var errs = (d.recent_activity || []).filter(function(l){ return l.level === 'error' || l.level === 'warn'; }).slice(0, 5);
    if (!errs.length) {
      errsEl.innerHTML = emptyState('✓', 'بدون خطا و هشدار اخیر', 'وضعیت سیستم پایدار است');
    } else {
      var h4 = '<div class="tw"><table><thead><tr><th>زمان</th><th>سطح</th><th>رویداد</th><th>جزئیات</th></tr></thead><tbody>';
      errs.forEach(function(l){
        h4 += '<tr><td>' + fmtTime(l.created_at) + '</td><td>' + pill(l.level, l.level === 'error' ? 'خطا' : 'هشدار') + '</td>' +
          '<td class="mono">' + esc(l.event) + '</td><td class="note">' + esc(String(l.details || '').slice(0, 90)) + '</td></tr>';
      });
      h4 += '</tbody></table></div>';
      errsEl.innerHTML = h4;
    }
  }
}
RENDERERS.monitor = async function(c){
  c.innerHTML = skelCards(6) + '<div class="grid2">' + skelBlock() + skelBlock() + '</div>';
  var d = S.monitorData;
  var fetching = fetchMonitor(true).catch(function(e){ throw e; });
  var chartP = fetchCharts().then(function(ch){ fillMonitorCharts(ch); }).catch(function(){ fillMonitorCharts(null); });
  await fetching;
  var h = '<div id="mon-stats">' + skelCards(6) + '</div>';
  h += '<div class="card"><div class="ch"><h3>وضعیت اجزا</h3><div class="row">' +
    '<label class="note" for="monAuto"><input type="checkbox" id="monAuto"' + (S.monitorAuto ? ' checked' : '') + '> به‌روزرسانی خودکار (۳۰ ثانیه)</label>' +
    '<button class="btn sm" id="monRefresh">بروزرسانی</button></div></div><div id="mon-comp">' + skelRows(5) + '</div></div>';
  h += '<div id="mon-charts"><div class="grid2">' + skelBlock() + skelBlock() + '</div></div>';
  h += '<div class="grid2"><div class="card"><div class="ch"><h3>آخرین رویدادها</h3><button class="btn sm" data-nav="logs">مشاهده گزارش کامل</button></div><div id="mon-activity">' + skelRows(4) + '</div></div>';
  h += '<div class="card"><div class="ch"><h3>خطاها و هشدارهای اخیر</h3></div><div id="mon-errors">' + skelRows(3) + '</div></div></div>';
  c.innerHTML = h;
  refreshMonitorDom();

  if (S.chartsCache) fillMonitorCharts(S.chartsCache);
  var nv = qs('[data-nav="logs"]', c);
  if (nv) nv.onclick = function(){ navTo('logs'); };
  qs('#monRefresh').onclick = async function(){
    var btn = this;
    btn.disabled = true;
    try { await fetchMonitor(true); refreshMonitorDom(); fillMonitorCharts(S.chartsCache); toast('داده‌ها بروزرسانی شد', 'ok'); }
    catch (e) { toast(e.message, 'err'); }
    btn.disabled = false;
  };
  qs('#monAuto').onchange = function(){
    S.monitorAuto = this.checked;
    toast(S.monitorAuto ? 'به‌روزرسانی خودکار فعال شد' : 'به‌روزرسانی خودکار متوقف شد', 'info');
  };
  if (S.monitorTimer) clearInterval(S.monitorTimer);
  S.monitorTimer = setInterval(function(){
    if (currentSection === 'monitor' && S.monitorAuto && qs('#monAuto') && qs('#monAuto').checked) {
      fetchMonitor(false).then(refreshMonitorDom).catch(function(){});
    }
  }, 30000);
};

RENDERERS.stats = async function(c){
  c.innerHTML = skelCards(6) + skelBlock();
  var d = await api('stats');
  var r = d.cards || {};
  var h = '<div class="stats">';
  h += statCard('نرخ موفقیت', d.success_rate != null ? nf(d.success_rate) + '٪' : '—', 'نسبت منتشرشده به ناموفق');
  h += statCard('کل پروکسی‌ها', nf(r.proxies_total));
  h += statCard('در صف', nf(r.proxies_pending));
  h += statCard('منتشرشده', nf(r.proxies_sent));
  h += statCard('میانگین کیفیت', r.avg_quality != null ? nf(r.avg_quality) + '٪' : '—');
  h += statCard('خطاهای ۲۴ ساعت', nf(r.errors_24h));
  h += statCard('دریافت امروز', nf(r.new_today), '۷ روز: ' + nf(r.new_7d) + ' — ۳۰ روز: ' + nf(r.new_30d));
  h += statCard('انتشار امروز', nf(r.sent_today), '۷ روز: ' + nf(r.sent_7d) + ' — ۳۰ روز: ' + nf(r.sent_30d));
  h += '</div>';
  h += '<div class="grid2">';
  h += '<div class="card"><div class="ch"><h3>پروکسی جدید — ۷ روز اخیر</h3></div>' + chartBars(fillDays(d.charts.new_7d, 7)) + '</div>';
  h += '<div class="card"><div class="ch"><h3>انتشار موفق — ۳۰ روز اخیر</h3></div>' + chartBars(fillDays(d.charts.sent_30d, 30)) + '</div>';
  h += '</div><div class="grid2 mt">';
  h += '<div class="card"><div class="ch"><h3>خطاها — ۷ روز اخیر</h3></div>' + chartBars(fillDays(d.charts.errors_7d, 7), { cls: 'bad' }) + '</div>';
  h += '<div class="card"><div class="ch"><h3>عملکرد منابع (۵ منبع برتر)</h3></div>';
  if (d.top_sources && d.top_sources.length) {
    h += '<div class="tw"><table><thead><tr><th>منبع</th><th>پروکسی جدید</th><th>کل لینک‌ها</th><th>خطاها</th></tr></thead><tbody>';
    d.top_sources.forEach(function(t){
      h += '<tr><td>' + esc(t.name) + '</td><td>' + nf(t.total_new) + '</td><td>' + nf(t.total_parsed) + '</td><td>' + pill('failed', nf(t.error_count)) + '</td></tr>';
    });
    h += '</tbody></table></div>';
  } else {
    h += emptyState('☌', 'داده‌ای ثبت نشده است', 'پس از اولین دریافت از منابع، عملکرد آن‌ها اینجا نمایش داده می‌شود');
  }
  h += '</div></div>';
  c.innerHTML = h;
};

RENDERERS.sources = async function(c){
  var state = RENDERERS.sources._s || { page: 1, filter: 'all', search: '' };
  RENDERERS.sources._s = state;
  c.innerHTML = skelCards(3) + skelBlock();
  var d = await api('sources?filter=' + encodeURIComponent(state.filter) +
    '&search=' + encodeURIComponent(state.search) + '&page=' + state.page + '&page_size=10');
  function go(){ showSection('sources'); }
  var h = '<div class="card"><div class="ch"><h3>افزودن منبع</h3></div><div class="grid2">';
  h += fldInput('نام منبع (اختیاری)', 'sName', '', 'text', 'maxlength="60" placeholder="خودکار از آدرس"', null, 'name');
  h += fldArea('آدرس منبع (HTTPS)', 'sUrl', '', 'placeholder="https://example.com/proxies.txt" minlength="8"', 'آدرس باید HTTPS عمومی باشد؛ آدرس‌های داخلی مسدود هستند. پس از ثبت، یک دریافت آزمایشی انجام می‌شود.', 'url');
  h += '</div><div class="row"><button class="btn pri" id="sAdd">ثبت منبع</button><button class="btn" id="sCollect">دریافت همه</button></div></div>';
  h += '<div class="stats">';
  h += statCard('کل منابع', nf(d.stats.total));
  h += statCard('فعال', nf(d.stats.active));
  h += statCard('خطادار', nf(d.stats.error));
  h += '</div>';
  h += '<div class="card"><div class="ch"><h3>فهرست منابع</h3><div class="row">' +
    '<input type="search" id="sSearch" placeholder="جست‌وجو در نام و آدرس…" value="' + esc(state.search) + '" maxlength="40">' +
    '<select id="sFilter" aria-label="فیلتر منابع">' +
    ['all:همه', 'active:فعال', 'inactive:غیرفعال', 'error:خطادار'].map(function(o){
      var p = o.split(':');
      return '<option value="' + p[0] + '"' + (state.filter === p[0] ? ' selected' : '') + '>' + p[1] + '</option>';
    }).join('') + '</select></div></div>';
  if (d.rows.length) {
    h += '<div class="tw"><table><thead><tr><th>منبع</th><th>وضعیت</th><th>آخرین دریافت</th><th>موفق / خطا</th><th>آخرین نتیجه</th><th>عملیات</th></tr></thead><tbody>';
    d.rows.forEach(function(s){
      var st = s.is_active === 1 ? pill('online', 'فعال') : (s.auto_disabled === 1 ? pill('error', 'خودکار خاموش') : pill('offline', 'غیرفعال'));
      var lastRes = s.last_error
        ? '<span class="note">' + esc(String(s.last_error).slice(0, 40)) + '</span>'
        : nf(s.last_new_count) + ' جدید / ' + nf(s.last_dup_count) + ' تکراری';
      h += '<tr><td><b>' + esc(s.name) + '</b><div class="td-sub mono">' + esc(s.url) + '</div></td>' +
        '<td>' + st + (s.last_error ? '<div class="td-sub">' + esc(String(s.last_error).slice(0, 30)) + '</div>' : '') + '</td>' +
        '<td>' + fmtTime(s.last_checked_at) + '<div class="td-sub">موفق: ' + fmtTime(s.last_success_at) + '</div></td>' +
        '<td>' + nf(s.success_count || 0) + ' / ' + nf(s.error_count || 0) +
        (s.consecutive_errors > 0 ? '<div class="td-sub">متوالی: ' + nf(s.consecutive_errors) + '</div>' : '') + '</td>' +
        '<td class="note">' + lastRes + '</td>' +
        '<td><div class="acts">' +
        '<button class="btn sm" data-act="srcToggle" data-id="' + s.id + '">' + (s.is_active === 1 ? 'توقف' : 'فعال‌سازی') + '</button>' +
        '<button class="btn sm" data-act="srcTest" data-id="' + s.id + '">تست</button>' +
        '<button class="btn sm" data-act="srcEdit" data-id="' + s.id + '">ویرایش</button>' +
        '<button class="btn sm bad" data-act="srcDel" data-id="' + s.id + '">حذف</button></div></td></tr>';
    });
    h += '</tbody></table></div>' + pagerHtml(d.page, d.page_count);
  } else {
    h += emptyState('☌', 'منبعی یافت نشد',
      (state.search || state.filter !== 'all') ? 'فیلتر یا جست‌وجوی فعلی نتیجه‌ای ندارد' : 'هنوز منبعی ثبت نشده است');
  }
  h += '</div>';
  c.innerHTML = h;

  function openAddSource(){
    var m = modal('افزودن منبع',
      fldInput('نام منبع (اختیاری)', 'nsName', '', 'text', 'maxlength="60" placeholder="خودکار از آدرس"', null, 'name') +
      fldArea('آدرس منبع (HTTPS)', 'nsUrl', '', 'placeholder="https://example.com/proxies.txt" minlength="8"', null, 'url'),
      { footer: '<button class="btn pri" id="nsGo">ثبت منبع</button><button class="btn" id="nsNo">انصراف</button>' });
    qs('#nsGo', m.root).onclick = async function(){
      this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ثبت…';
      try {
        var r = await api('sources', { method: 'POST', body: { name: qs('#nsName', m.root).value, url: qs('#nsUrl', m.root).value } });
        m.close();
        var tr = r.test_result;
        toast('منبع ثبت شد' + (tr ? (tr.error ? ' — دریافت آزمایشی خطا داد: ' + String(tr.error).slice(0, 60) : ' — ' + nf(tr.added) + ' پروکسی جدید') : ''), tr && tr.error ? 'err' : 'ok');
        go();
      } catch (e) {
        this.disabled = false; this.innerHTML = 'ثبت منبع';
        var rest = showFieldErrors(m.root, e.message ? e.message.split(' | ') : []);
        if (rest.length) toast(rest.join(' — '), 'err');
      }
    };
    qs('#nsNo', m.root).onclick = m.close;
  }
  qs('#sAdd').onclick = openAddSource;
  qs('#sCollect').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال دریافت…';
    try {
      var r = await api('sources/collect', { method: 'POST' });
      var sm = r.summary;
      toast('دریافت انجام شد — ' + nf(sm.added) + ' جدید، ' + nf(sm.errors) + ' خطا' + (sm.remaining > 0 ? '، ادامه در Cron' : ''), 'ok');
      go();
    } catch (e) { this.disabled = false; this.innerHTML = 'دریافت همه'; toast(e.message, 'err'); }
  };
  qs('#sSearch').addEventListener('input', debounce(function(){
    state.search = this.value.trim(); state.page = 1; go();
  }, 450));
  qs('#sFilter').onchange = function(){ state.filter = this.value; state.page = 1; go(); };
  bindPager(c, function(p){ state.page = p; go(); });
  var rowById = function(id){
    for (var i = 0; i < d.rows.length; i++) if (String(d.rows[i].id) === String(id)) return d.rows[i];
    return null;
  };
  function editSource(id, row){
    if (!row) return;
    var m = modal('ویرایش منبع',
      fldInput('نام', 'esName', row.name, 'text', 'maxlength="60"', null, 'name') +
      fldArea('آدرس (HTTPS)', 'esUrl', row.url, 'maxlength="1000"', null, 'url') +
      fldInput('اولویت (۰ تا ۱۰۰ — بالاتر زودتر)', 'esPrio', row.priority || 0, 'number', 'min="0" max="100"', null, 'priority'),
      { footer: '<button class="btn pri" id="esGo">ذخیره</button><button class="btn" id="esNo">انصراف</button>' });
    qs('#esGo', m.root).onclick = async function(){
      this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
      try {
        await api('sources/' + id, { method: 'POST', body: {
          name: qs('#esName', m.root).value, url: qs('#esUrl', m.root).value, priority: qs('#esPrio', m.root).value } });
        m.close(); toast('منبع به‌روزرسانی شد', 'ok'); go();
      } catch (e) {
        this.disabled = false; this.innerHTML = 'ذخیره';
        var rest = showFieldErrors(m.root, e.message ? e.message.split(' | ') : []);
        if (rest.length) toast(rest.join(' — '), 'err');
      }
    };
    qs('#esNo', m.root).onclick = m.close;
  }
  qsa('button[data-act]', c).forEach(function(b){
    b.onclick = async function(){
      var id = b.getAttribute('data-id'), act = b.getAttribute('data-act');
      try {
        if (act === 'srcToggle') {
          await api('sources/' + id + '/toggle', { method: 'POST' });
          toast('وضعیت منبع تغییر کرد', 'ok'); go();
        } else if (act === 'srcTest') {
          toast('دریافت آزمایشی آغاز شد…', 'info');
          var r = await api('sources/' + id + '/test', { method: 'POST' });
          var rr = r.result;
          toast(rr.error ? 'خطا: ' + String(rr.error).slice(0, 80) : nf(rr.parsed) + ' لینک، ' + nf(rr.added) + ' جدید', rr.error ? 'err' : 'ok');
          go();
        } else if (act === 'srcEdit') {
          editSource(id, rowById(id));
        } else if (act === 'srcDel') {
          confirmDlg('حذف منبع', 'این منبع حذف شود؟\\n\\nپروکسی‌های ذخیره‌شده و تاریخچه انتشار حذف نمی‌شوند.', 'بله، حذف کن', async function(){
            try { await api('sources/' + id, { method: 'DELETE' }); toast('منبع حذف شد', 'ok'); go(); }
            catch (e) { toast(e.message, 'err'); }
          });
        }
      } catch (e) { toast(e.message, 'err'); }
    };
  });
};

RENDERERS.proxies = async function(c){
  var state = RENDERERS.proxies._s || { page: 1, status: 'pending', search: '' };
  RENDERERS.proxies._s = state;
  c.innerHTML = skelCards(5) + skelBlock();
  var q = await api('queue');
  var d = await api('proxies?status=' + encodeURIComponent(state.status) +
    '&search=' + encodeURIComponent(state.search) + '&page=' + state.page + '&page_size=10');
  var cnt = q.counts || {};
  function go(){ showSection('proxies'); }
  var h = '<div class="stats">';
  h += statCard('در صف', nf(cnt.pending) + (q.paused ? ' ' + pill('warning', 'متوقف') : ''), q.paused ? 'صف انتشار متوقف است' : 'صف فعال');
  h += statCard('در حال ارسال', nf(cnt.sending), cnt.stuck > 0 ? nf(cnt.stuck) + ' مورد گیرکرده' : '—');
  h += statCard('منتشرشده', nf(cnt.sent));
  h += statCard('ناموفق', nf(cnt.failed));
  h += statCard('نامشخص', nf(cnt.unknown));
  h += '</div>';
  h += '<div class="grid2">';
  h += '<div class="card"><div class="ch"><h3>تنظیمات صف</h3></div>' +
    tg('توقف صف', sw('qPause', q.paused), 'قطع موقت انتشار خودکار') +
    tg('گیت انتشار', sw('qGate', q.gate), 'فقط پروکسی‌های با تست موفق منتشر شوند') +
    tg('تست خودکار', sw('qAuto', q.auto_check), 'تست اتصال TCP در Cron') +
    fldSelect('حالت انتخاب', 'qMode',
      '<option value="fifo"' + (q.selection_mode === 'fifo' ? ' selected' : '') + '>قدیمی‌ترین اول (FIFO)</option>' +
      '<option value="newest"' + (q.selection_mode === 'newest' ? ' selected' : '') + '>جدیدترین اول</option>', null, 'selection_mode') +
    fldInput('ظرفیت صف (۰ = نامحدود)', 'qCap', q.max_capacity, 'number', 'min="0" max="1000000"', null, 'queue_max_capacity') +
    '</div>';
  h += '<div class="card"><div class="ch"><h3>عملیات گروهی</h3></div><div class="row">' +
    '<button class="btn" id="qReqFailed">بازگشت همه ناموفق‌ها به صف (' + nf(cnt.failed) + ')</button>' +
    '<button class="btn" id="qUnkClose">بستن همه نامشخص‌ها (بدون ارسال) (' + nf(cnt.unknown) + ')</button>' +
    '<button class="btn" id="qUnkReq">بازگشت همه نامشخص‌ها (ریسک تکرار)</button>' +
    '<button class="btn" id="qDelSent">حذف منتشرشده‌ها (' + nf(cnt.sent) + ')</button>' +
    '<button class="btn" id="qCheck">تست ۱۰ مورد بعدی</button></div>' +
    '<p class="note">موارد «نامشخص» ممکن است قبلاً منتشر شده باشند؛ بازگشت آن‌ها به صف می‌تواند پیام تکراری بسازد.</p></div>';
  h += '</div>';
  var tabs = [['pending', 'صف'], ['sending', 'در حال ارسال'], ['sent', 'منتشرشده'], ['failed', 'ناموفق'], ['unknown', 'نامشخص'], ['all', 'همه']];
  h += '<div class="card"><div class="ch"><h3>فهرست پروکسی‌ها</h3></div>';
  h += '<div class="tabs">' + tabs.map(function(t){
    var n = t[0] === 'all' ? (cnt.total || 0) : (cnt[t[0]] || 0);
    return '<button class="tab' + (state.status === t[0] ? ' on' : '') + '" data-st="' + t[0] + '">' + esc(t[1]) + ' (' + nf(n) + ')</button>';
  }).join('') + '</div>';
  h += '<div class="row"><input type="search" id="pxSearch" placeholder="جست‌وجوی سرور یا پورت…" value="' + esc(state.search) + '" maxlength="60"></div>';
  var stMap = { sent: 'sent', pending: 'pending', failed: 'failed', unknown: 'unknown', sending: 'sending' };
  var vlMap = { reachable: 'تست موفق', unreachable: 'تست ناموفق', structurally_valid: 'معتبر ساختاری', invalid: 'نامعتبر' };
  if (d.rows.length) {
    h += '<div class="tw"><table><thead><tr><th>شناسه</th><th>سرور</th><th>وضعیت</th><th>اعتبار</th><th>کیفیت</th><th>تلاش</th><th>آخرین دیدن</th><th>عملیات</th></tr></thead><tbody>';
    d.rows.forEach(function(p){
      h += '<tr><td class="mono">#' + nf(p.id) + '</td><td class="mono">' + esc(p.server) + ':' + nf(p.port) + '</td>' +
        '<td>' + pill(stMap[p.status] || 'unknown', p.status) + '</td>' +
        '<td class="note">' + esc(vlMap[p.validity] || 'بررسی نشده') + '</td>' +
        '<td>' + qbar(p.quality_score) + '</td>' +
        '<td>' + nf(p.attempts || 0) + '</td><td>' + fmtTime(p.last_seen_at) + '</td>' +
        '<td><div class="acts">' +
        '<button class="btn sm" data-act="pInfo" data-id="' + p.id + '">جزئیات</button>' +
        '<button class="btn sm" data-act="pCheck" data-id="' + p.id + '">تست اتصال</button>' +
        (p.status === 'failed' || p.status === 'unknown' ? '<button class="btn sm" data-act="pRequeue" data-id="' + p.id + '">بازگشت به صف</button>' : '') +
        '<button class="btn sm bad" data-act="pDel" data-id="' + p.id + '">حذف</button></div></td></tr>';
    });
    h += '</tbody></table></div>' + pagerHtml(d.page, d.page_count);
  } else {
    h += emptyState('◇', 'موردی یافت نشد',
      (state.search || state.status !== 'pending') ? 'فیلتر یا جست‌وجوی فعلی نتیجه‌ای ندارد' : 'صف انتشار خالی است — با افزودن منبع، پروکسی‌ها دریافت می‌شوند');
  }
  h += '</div>';
  c.innerHTML = h;

  qs('#qPause').onchange = async function(){
    var self = this;
    try { await api('queue/toggle', { method: 'POST' }); toast(self.checked ? 'صف متوقف شد' : 'صف ادامه یافت', 'ok'); go(); }
    catch (e) { self.checked = !self.checked; toast(e.message, 'err'); }
  };
  qs('#qGate').onchange = async function(){
    var self = this;
    try { await api('queue/gate', { method: 'POST', body: { enabled: self.checked } }); toast('گیت انتشار ' + (self.checked ? 'فعال' : 'غیرفعال') + ' شد', 'ok'); }
    catch (e) { self.checked = !self.checked; toast(e.message, 'err'); }
  };
  qs('#qAuto').onchange = async function(){
    var self = this;
    try { await api('queue/auto-check', { method: 'POST', body: { enabled: self.checked } }); toast('تست خودکار ' + (self.checked ? 'فعال' : 'غیرفعال') + ' شد', 'ok'); }
    catch (e) { self.checked = !self.checked; toast(e.message, 'err'); }
  };
  qs('#qMode').onchange = async function(){
    try { await api('queue/mode', { method: 'POST' }); toast('حالت انتخاب صف تغییر کرد', 'ok'); go(); }
    catch (e) { toast(e.message, 'err'); }
  };
  qs('#qCap').addEventListener('change', async function(){
    try { await api('queue/capacity', { method: 'POST', body: { capacity: this.value } }); toast('ظرفیت صف ذخیره شد', 'ok'); }
    catch (e) { toast(e.message, 'err'); }
  });
  qs('#qReqFailed').onclick = function(){
    confirmDlg('بازگشت ناموفق‌ها', 'همه پروکسی‌های ناموفق به صف بازگردند؟\\n(ناموفق = قطعاً ارسال نشده — امن است)', 'بله، بازگردان', async function(){
      try { var r = await api('queue/requeue-failed', { method: 'POST' }); toast(nf(r.count) + ' مورد بازگشت', 'ok'); go(); } catch (e) { toast(e.message, 'err'); }
    });
  };
  qs('#qUnkClose').onclick = function(){
    confirmDlg('بستن موارد نامشخص', 'همه موارد نامشخص به «ناموفق» تبدیل شوند؟\\n(بدون ارسال مجدد — امن است)', 'بله، ببند', async function(){
      try { var r = await api('queue/unknown', { method: 'POST', body: { action: 'close' } }); toast(nf(r.count) + ' مورد بسته شد', 'ok'); go(); } catch (e) { toast(e.message, 'err'); }
    });
  };
  qs('#qUnkReq').onclick = function(){
    confirmDlg('بازگشت موارد نامشخص', 'همه موارد نامشخص به صف بازگردند؟\\n\\nاگر قبلاً منتشر شده باشند، پیام تکراری در کانال خواهد بود.', 'متوجه‌ام، بازگردان', async function(){
      try { var r = await api('queue/unknown', { method: 'POST', body: { action: 'requeue' } }); toast(nf(r.count) + ' مورد بازگشت', 'ok'); go(); } catch (e) { toast(e.message, 'err'); }
    });
  };
  qs('#qDelSent').onclick = function(){
    confirmDlg('حذف منتشرشده‌ها', 'همه پروکسی‌های منتشرشده + تاریخچه آن‌ها حذف شوند؟\\n(برای کاهش حجم دیتابیس)', 'بله، حذف کن', async function(){
      try { var r = await api('queue/delete-sent', { method: 'POST' }); toast(nf(r.count) + ' مورد حذف شد', 'ok'); go(); } catch (e) { toast(e.message, 'err'); }
    });
  };
  qs('#qCheck').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال تست…';
    try {
      var r = await api('queue/check-batch', { method: 'POST' });
      var sm = r.summary;
      toast('تست ' + nf(sm.checked) + ' مورد — ' + nf(sm.ok) + ' موفق، ' + nf(sm.fail) + ' ناموفق', 'ok');
      go();
    } catch (e) { this.disabled = false; this.innerHTML = 'تست ۱۰ مورد بعدی'; toast(e.message, 'err'); }
  };
  qsa('.tab', c).forEach(function(t){
    t.onclick = function(){ state.status = t.getAttribute('data-st'); state.page = 1; go(); };
  });
  qs('#pxSearch').addEventListener('input', debounce(function(){
    state.search = this.value.trim(); state.page = 1; go();
  }, 450));
  bindPager(c, function(p){ state.page = p; go(); });
  function proxyCheck(pid){
    toast('تست اتصال آغاز شد…', 'info');
    api('proxies/' + pid + '/check', { method: 'POST' }).then(function(rr){
      toast(rr.probe.result === 'tcp_ok' ? 'اتصال برقرار شد' : rr.probe.result === 'tcp_fail' ? 'اتصال ناموفق' : 'تست ممکن نیست',
        rr.probe.result === 'tcp_ok' ? 'ok' : 'err');
      go();
    }).catch(function(e){ toast(e.message, 'err'); });
  }
  function showProxyModal(pid){
    api('proxies/' + pid).then(function(r){
      var p = r.proxy;
      var h2 = '<div class="grid2"><div class="card"><h3>اطلاعات</h3>' +
        '<div class="kv"><span class="k">سرور</span><span class="v mono">' + esc(p.server) + '</span></div>' +
        '<div class="kv"><span class="k">پورت</span><span class="v mono">' + nf(p.port) + '</span></div>' +
        '<div class="kv"><span class="k">سکرت</span><span class="v mono">' + esc(String(p.secret).slice(0, 18)) + '…</span></div>' +
        '<div class="kv"><span class="k">وضعیت</span><span class="v">' + pill(stMap[p.status] || 'unknown', p.status) + '</span></div>' +
        '<div class="kv"><span class="k">اعتبار</span><span class="v">' + esc(vlMap[p.validity] || p.validity || '—') + '</span></div>' +
        '<div class="kv"><span class="k">تلاش‌ها</span><span class="v">' + nf(p.attempts || 0) + '</span></div>' +
        '<div class="kv"><span class="k">امتیاز کیفیت</span><span class="v">' + nf(p.quality_score || 0) + '٪</span></div>' +
        '<div class="kv"><span class="k">اولین دیدن</span><span class="v">' + fmtTime(p.first_seen_at) + '</span></div>' +
        '<div class="kv"><span class="k">آخرین تست</span><span class="v">' + fmtTime(p.last_check_at) + '</span></div></div>';
      h2 += '<div class="card"><h3>عملیات</h3><div class="row">' +
        '<button class="btn" id="dpTest">تست اتصال</button>' +
        ((p.status === 'failed' || p.status === 'unknown') ? '<button class="btn" id="dpReq">بازگشت به صف</button>' : '') +
        '<button class="btn bad" id="dpDel">حذف پروکسی</button></div>' +
        '<p class="note">تست در سطح TCP است و کارکرد واقعی MTProto را تضمین نمی‌کند.</p></div></div>';
      h2 += '<h3 class="mt">تلاش‌های انتشار</h3>';
      h2 += r.attempts.length ? '<div class="tw"><table><thead><tr><th>#</th><th>وضعیت</th><th>خطا</th><th>زمان</th></tr></thead><tbody>' +
        r.attempts.map(function(a){
          return '<tr><td>' + nf(a.attempt_no) + '</td><td>' + esc(a.status) + '</td><td class="note">' +
            esc(String(a.error || '—').slice(0, 80)) + '</td><td>' + fmtTime(a.created_at) + '</td></tr>';
        }).join('') + '</tbody></table></div>' : '<p class="note">تلاشی ثبت نشده</p>';
      h2 += '<h3 class="mt">تست‌های اتصال</h3>';
      h2 += r.checks.length ? '<div class="tw"><table><thead><tr><th>نتیجه</th><th>خطا</th><th>زمان (ms)</th><th>زمان</th></tr></thead><tbody>' +
        r.checks.map(function(ch){
          return '<tr><td>' + esc(ch.result) + '</td><td class="note">' + esc(String(ch.error || '—').slice(0, 60)) + '</td><td>' + nf(ch.duration_ms) + '</td><td>' + fmtTime(ch.created_at) + '</td></tr>';
        }).join('') + '</tbody></table></div>' : '<p class="note">تستی ثبت نشده</p>';
      h2 += '<h3 class="mt">تحویل به کانال‌ها</h3>';
      h2 += r.deliveries.length ? '<div class="tw"><table><thead><tr><th>کانال</th><th>وضعیت</th><th>پیام</th><th>زمان</th></tr></thead><tbody>' +
        r.deliveries.map(function(dv){
          return '<tr><td class="mono">' + esc(dv.channel_id || '—') + '</td><td>' + esc(dv.status) + '</td><td>' +
            (dv.telegram_message_id ? nf(dv.telegram_message_id) : '—') + '</td><td>' + fmtTime(dv.sent_at || dv.created_at) + '</td></tr>';
        }).join('') + '</tbody></table></div>' : '<p class="note">رکوردی ندارد</p>';
      var m = modal('پروکسی #' + nf(p.id), h2, { wide: true });
      qs('#dpTest', m.root).onclick = function(){
        var self = this;
        self.disabled = true; self.innerHTML = '<span class="spin"></span>در حال تست…';
        api('proxies/' + pid + '/check', { method: 'POST' }).then(function(rr){
          toast(rr.probe.result === 'tcp_ok' ? 'اتصال برقرار شد' : rr.probe.result === 'tcp_fail' ? 'اتصال ناموفق' : 'تست ممکن نیست',
            rr.probe.result === 'tcp_ok' ? 'ok' : 'err');
          m.close(); go();
        }).catch(function(e){ self.disabled = false; self.innerHTML = 'تست اتصال'; toast(e.message, 'err'); });
      };
      var reqBtn = qs('#dpReq', m.root);
      if (reqBtn) reqBtn.onclick = function(){
        confirmDlg('بازگشت به صف', 'این پروکسی به صف بازگردد؟' + (p.status === 'unknown' ? '\\n\\nممکن است قبلاً منتشر شده باشد — ریسک پیام تکراری.' : ''), 'بله، بازگردان', async function(){
          try { await api('proxies/' + pid + '/requeue', { method: 'POST' }); toast('به صف بازگشت', 'ok'); m.close(); go(); }
          catch (e) { toast(e.message, 'err'); }
        });
      };
      qs('#dpDel', m.root).onclick = function(){
        confirmDlg('حذف پروکسی', 'این پروکسی به همراه تاریخچه ارسال و تست‌هایش حذف شود؟', 'بله، حذف کن', async function(){
          try { await api('proxies/' + pid, { method: 'DELETE' }); toast('حذف شد', 'ok'); m.close(); go(); }
          catch (e) { toast(e.message, 'err'); }
        });
      };
    }).catch(function(e){ toast(e.message, 'err'); });
  }
  qsa('button[data-act]', c).forEach(function(b){
    b.onclick = function(){
      var pid = b.getAttribute('data-id'), act = b.getAttribute('data-act');
      if (act === 'pInfo') showProxyModal(pid);
      else if (act === 'pCheck') proxyCheck(pid);
      else if (act === 'pRequeue') {
        confirmDlg('بازگشت به صف', 'این پروکسی به صف بازگردد؟', 'بله، بازگردان', async function(){
          try { await api('proxies/' + pid + '/requeue', { method: 'POST' }); toast('به صف بازگشت', 'ok'); go(); }
          catch (e) { toast(e.message, 'err'); }
        });
      } else if (act === 'pDel') {
        confirmDlg('حذف پروکسی', 'این پروکسی به همراه تاریخچه ارسال و تست‌هایش حذف شود؟', 'بله، حذف کن', async function(){
          try { await api('proxies/' + pid, { method: 'DELETE' }); toast('حذف شد', 'ok'); go(); }
          catch (e) { toast(e.message, 'err'); }
        });
      }
    };
  });
};

RENDERERS.manual = async function(c){
  c.innerHTML = skelCards(4) + skelBlock();
  var d = await api('queue');
  var cnt = d.counts || {};
  var h = '<div class="stats">';
  h += statCard('در صف', nf(cnt.pending) + (d.paused ? ' ' + pill('warning', 'متوقف') : ''));
  h += statCard('در حال ارسال', nf(cnt.sending), cnt.stuck > 0 ? nf(cnt.stuck) + ' مورد گیرکرده' : '—');
  h += statCard('منتشرشده', nf(cnt.sent));
  h += statCard('ناموفق / نامشخص', nf(cnt.failed) + ' / ' + nf(cnt.unknown));
  h += '</div>';
  h += '<div class="card"><div class="ch"><h3>انتشار فوری</h3></div>' +
    '<p class="note">• ارسال دستی از همان صف ترتیبی استفاده می‌کند (اولین پروکسی منتظر).<br>' +
    '• روی زمان‌بندی خودکار تأثیری ندارد و پروکسی ارسال‌شده مجدداً ارسال نمی‌شود.<br>' +
    '• هم‌زمانی دو ارسال با قفل انتشار سراسری مهار می‌شود.</p>' +
    '<div class="row mt">' +
    '<button class="btn pri" id="mSend">ارسال پروکسی بعدی</button>' +
    '<button class="btn" id="mPrev">پیش‌نمایش پیام</button>' +
    '<button class="btn" id="mAd">ارسال تبلیغ</button></div>' +
    '<div class="result" id="mres">نتیجه‌ای ثبت نشده است.</div></div>';
  c.innerHTML = h;
  qs('#mSend').onclick = async function(){
    var btn = this;
    btn.disabled = true; btn.innerHTML = '<span class="spin"></span>در حال ارسال…';
    try {
      var r = await api('manual/send', { method: 'POST' });
      var res = qs('#mres');
      if (r.empty) {
        res.textContent = r.ad_sent ? 'صف انتشار خالی بود؛ پیام تبلیغاتی به‌جای پروکسی ارسال شد.' : 'صف انتشار خالی است — پروکسی جدیدی برای ارسال موجود نیست.';
      } else {
        var lines = ['ارسال شد: ' + r.proxy.server + ':' + r.proxy.port];
        (r.channels || []).forEach(function(ch){
          lines.push((ch.status === 'sent' ? '✓ ' : '✗ ') + ch.channel + (ch.error ? ' — ' + String(ch.error).slice(0, 80) : ''));
        });
        res.textContent = lines.join('\\n');
      }
      toast('عملیات انجام شد', 'ok');
    } catch (e) {
      qs('#mres').textContent = 'ارسال ناموفق بود: ' + e.message + (e.retryable ? '\\n(این پروکسی در چرخه بعدی دوباره تلاش می‌شود.)' : '');
      toast(e.message, 'err');
    }
    btn.disabled = false; btn.innerHTML = 'ارسال پروکسی بعدی';
  };
  qs('#mPrev').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ساخت…';
    try {
      var r = await api('manual/preview', { method: 'POST' });
      modal('پیش‌نمایش پیام' + (r.sample ? ' (مقادیر نمونه — صف خالی است)' : ''),
        '<pre class="code">' + esc(r.text) + '</pre>' +
        (r.connect_url ? '<p class="note mt">دکمه اتصال: <span class="mono">' + esc(r.connect_url) + '</span></p>' : ''), { wide: true });
    } catch (e) { toast(e.message, 'err'); }
    this.disabled = false; this.innerHTML = 'پیش‌نمایش پیام';
  };
  qs('#mAd').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ارسال…';
    try {
      var r = await api('manual/ad', { method: 'POST' });
      toast(r.ok_count > 0 ? 'پیام تبلیغاتی به ' + nf(r.ok_count) + ' کانال ارسال شد' : 'ارسال تبلیغ ناموفق بود', r.ok_count > 0 ? 'ok' : 'err');
    } catch (e) { toast(e.message, 'err'); }
    this.disabled = false; this.innerHTML = 'ارسال تبلیغ';
  };
};

RENDERERS.schedule = async function(c){
  c.innerHTML = '<div class="grid2">' + skelBlock() + skelBlock() + '</div>';
  var d = await api('schedule');
  var h = '<div class="grid2">';
  h += '<div class="card"><div class="ch"><h3>انتشار خودکار</h3></div>' +
    tg('انتشار خودکار', sw('scAuto', d.auto_publish_enabled), 'ارسال طبق زمان‌بندی از صف') +
    '<div class="grid2 mt">' +
    fldInput('فاصله انتشار (دقیقه)', 'scInt', d.publish_interval_minutes, 'number', 'min="1" max="1440"', null, 'publish_interval_minutes') +
    '</div><div class="grid2">' +
    fldInput('ساعت شروع (۰-۲۳)', 'scHS', d.publish_hours_start, 'number', 'min="0" max="23"', null, 'publish_hours_start') +
    fldInput('ساعت پایان (۰-۲۳)', 'scHE', d.publish_hours_end, 'number', 'min="0" max="23"', null, 'publish_hours_end') +
    '</div><p class="note">هر دو ساعت ۰ = انتشار ۲۴ ساعته — بازه‌های شبانه (عبور از نیمه‌شب) پشتیبانی می‌شوند.</p></div>';
  h += '<div class="card"><div class="ch"><h3>وضعیت فعلی</h3></div>' +
    '<div class="kv"><span class="k">انتشار بعدی</span><span class="v">' + fmtTime(d.next_publish_at) + '</span></div>' +
    '<div class="kv"><span class="k">آخرین انتشار</span><span class="v">' + fmtTime(d.last_publish_at) + '</span></div>' +
    '<div class="kv"><span class="k">جمع‌آوری منابع</span><span class="v">هر ' + nf(d.collect_interval_minutes) + ' دقیقه</span></div>' +
    '<div class="kv"><span class="k">آخرین جمع‌آوری</span><span class="v">' + fmtTime(d.last_collect_at) + '</span></div>' +
    tg('توقف صف انتشار', sw('scPause', d.queue_paused), 'توقف انتشار خودکار (ارسال دستی کار می‌کند)') + '</div>';
  h += '</div><div class="row mt"><button class="btn pri" id="scSave">ذخیره زمان‌بندی</button></div>';
  c.innerHTML = h;
  qs('#scSave').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
    try {
      await api('schedule', { method: 'POST', body: {
        auto_publish_enabled: qs('#scAuto').checked,
        publish_interval_minutes: qs('#scInt').value,
        publish_hours_start: qs('#scHS').value,
        publish_hours_end: qs('#scHE').value,
        queue_paused: qs('#scPause').checked } });
      toast('زمان‌بندی ذخیره شد', 'ok'); showSection('schedule');
    } catch (e) {
      this.disabled = false; this.innerHTML = 'ذخیره زمان‌بندی';
      var rest = showFieldErrors(c, e.message ? e.message.split(' | ') : []);
      toast(rest.length ? rest.join(' — ') : e.message, 'err');
    }
  };
};

RENDERERS.templates = async function(c){
  c.innerHTML = skelBlock() + skelBlock();
  var d = await api('templates');
  var f = d.fields;
  var h = '<div class="card"><div class="ch"><h3>قالب جدید</h3></div>';
  h += fldInput('نام قالب', 'tName', '', 'text', 'maxlength="40"', null, 'name');
  h += fldArea('متن قالب (HTML تلگرام مجاز است)', 'tBody', '', 'min-height:150px maxlength="3500" placeholder="<b>{title}</b>&#10;🖥 {server}&#10;🔌 {port}&#10;🔑 {secret}"',
    'Placeholderهای مجاز: {title} {server} {port} {secret} — ناشناخته‌ها رد می‌شوند.', 'template');
  h += '<div class="row"><button class="btn pri" id="tAdd">ایجاد قالب</button></div></div>';
  h += '<div class="grid2">';
  if (d.rows.length) {
    d.rows.forEach(function(t){
      h += '<div class="card"><div class="ch"><h3>' + esc(t.name) + '</h3>' + (t.is_active === 1 ? pill('online', 'فعال') : '') + '</div>' +
        '<pre class="code">' + esc(String(t.template).slice(0, 400)) + '</pre>' +
        '<div class="row mt">' +
        (t.is_active === 1 ? '' : '<button class="btn sm pri" data-act="tplAct" data-id="' + t.id + '">فعال‌سازی</button>') +
        '<button class="btn sm" data-act="tplPrev" data-id="' + t.id + '">پیش‌نمایش</button>' +
        '<button class="btn sm" data-act="tplEdit" data-id="' + t.id + '">ویرایش</button>' +
        '<button class="btn sm bad" data-act="tplDel" data-id="' + t.id + '">حذف</button></div></div>';
    });
  } else {
    h += '<div class="card">' + emptyState('▤', 'قالبی ثبت نشده است', 'قالب فعال برای ساخت پیام انتشار استفاده می‌شود') + '</div>';
  }
  h += '</div>';
  h += '<div class="grid2"><div class="card"><div class="ch"><h3>فیلدهای پیام</h3></div>' +
    tg('نمایش عنوان', sw('fTitle', f.show_title === 'true'), 'عنوان پیام ({title})') +
    tg('نمایش سرور', sw('fServer', f.show_server === 'true'), 'آدرس سرور ({server})') +
    tg('نمایش پورت', sw('fPort', f.show_port === 'true'), 'شماره پورت ({port})') +
    tg('نمایش سکرت', sw('fSecret', f.show_secret === 'true'), 'کلید اتصال ({secret})') +
    fldInput('متن عنوان', 'fTitleText', f.title_text, 'text', 'maxlength="100"', null, 'title_text') +
    '</div>';
  h += '<div class="card"><div class="ch"><h3>دکمه اتصال</h3></div>' +
    tg('دکمه اتصال', sw('fConn', f.connect_button_enabled === 'true'), 'دکمه tg://proxy زیر پیام') +
    fldInput('متن دکمه اتصال', 'fConnText', f.connect_button_text, 'text', 'maxlength="60"', null, 'connect_button_text') +
    '<p class="note">فیلد غیرفعال → کل خط حاوی Placeholder آن از پیام حذف می‌شود.</p></div></div>';
  h += '<div class="row mt"><button class="btn pri" id="fSave">ذخیره فیلدها</button></div>';
  c.innerHTML = h;

  function tplById(id){
    for (var i = 0; i < d.rows.length; i++) if (String(d.rows[i].id) === String(id)) return d.rows[i];
    return null;
  }
  qs('#tAdd').onclick = function(){
    var m = modal('قالب جدید',
      fldInput('نام قالب', 'ntName', '', 'text', 'maxlength="40"', null, 'name') +
      fldArea('متن قالب', 'ntText', '', 'min-height:150px maxlength="3500"',
        'Placeholderهای مجاز: {title} {server} {port} {secret}', 'template'),
      { footer: '<button class="btn pri" id="ntGo">ایجاد قالب</button><button class="btn" id="ntNo">انصراف</button>' });
    qs('#ntGo', m.root).onclick = async function(){
      this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ایجاد…';
      try {
        await api('templates', { method: 'POST', body: { name: qs('#ntName', m.root).value, template: qs('#ntText', m.root).value } });
        m.close(); toast('قالب ساخته شد — برای استفاده، دکمه فعال‌سازی را بزنید', 'ok'); showSection('templates');
      } catch (e) {
        this.disabled = false; this.innerHTML = 'ایجاد قالب';
        var rest = showFieldErrors(m.root, e.message ? e.message.split(' | ') : []);
        if (rest.length) toast(rest.join(' — '), 'err');
      }
    };
    qs('#ntNo', m.root).onclick = m.close;
  };
  qs('#fSave').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
    try {
      await api('fields', { method: 'POST', body: {
        show_title: qs('#fTitle').checked, show_server: qs('#fServer').checked,
        show_port: qs('#fPort').checked, show_secret: qs('#fSecret').checked,
        title_text: qs('#fTitleText').value,
        connect_button_enabled: qs('#fConn').checked,
        connect_button_text: qs('#fConnText').value } });
      toast('فیلدها ذخیره شد', 'ok'); showSection('templates');
    } catch (e) { this.disabled = false; this.innerHTML = 'ذخیره فیلدها'; toast(e.message, 'err'); }
  };
  qsa('button[data-act]', c).forEach(function(b){
    b.onclick = async function(){
      var id = b.getAttribute('data-id'), act = b.getAttribute('data-act');
      try {
        if (act === 'tplAct') {
          await api('templates/' + id + '/activate', { method: 'POST' }); toast('قالب فعال شد', 'ok'); showSection('templates');
        } else if (act === 'tplDel') {
          confirmDlg('حذف قالب', 'این قالب حذف شود؟ در صورت فعال بودن، اولین قالب باقی‌مانده فعال می‌شود.', 'بله، حذف کن', async function(){
            try { await api('templates/' + id, { method: 'DELETE' }); toast('قالب حذف شد', 'ok'); showSection('templates'); }
            catch (e) { toast(e.message, 'err'); }
          });
        } else if (act === 'tplPrev') {
          var row = tplById(id);
          var r = await api('templates/preview', { method: 'POST', body: { template: row ? row.template : null } });
          modal('پیش‌نمایش پیام' + (r.sample ? ' (مقادیر نمونه — صف خالی است)' : ''),
            '<pre class="code">' + esc(r.text) + '</pre>' +
            (r.connect_url ? '<p class="note mt">دکمه اتصال: <span class="mono">' + esc(r.connect_url) + '</span></p>' : ''), { wide: true });
        } else if (act === 'tplEdit') {
          var row2 = tplById(id);
          if (!row2) return;
          var m = modal('ویرایش قالب',
            fldInput('نام', 'etName', row2.name, 'text', 'maxlength="40"', null, 'name') +
            fldArea('متن قالب', 'etText', row2.template, 'min-height:150px maxlength="3500"', null, 'template'),
            { footer: '<button class="btn pri" id="etGo">ذخیره</button><button class="btn" id="etNo">انصراف</button>' });
          qs('#etGo', m.root).onclick = async function(){
            this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
            try {
              await api('templates/' + id, { method: 'POST', body: { name: qs('#etName', m.root).value, template: qs('#etText', m.root).value } });
              m.close(); toast('قالب به‌روزرسانی شد', 'ok'); showSection('templates');
            } catch (e) {
              this.disabled = false; this.innerHTML = 'ذخیره';
              var rest = showFieldErrors(m.root, e.message ? e.message.split(' | ') : []);
              if (rest.length) toast(rest.join(' — '), 'err');
            }
          };
          qs('#etNo', m.root).onclick = m.close;
        }
      } catch (e) { toast(e.message, 'err'); }
    };
  });
};

RENDERERS.ads = async function(c){
  c.innerHTML = '<div class="grid2">' + skelBlock() + skelBlock() + '</div>';
  var d = await api('ads');
  var h = '<div class="grid2">';
  h += '<div class="card"><div class="ch"><h3>تنظیمات تبلیغات</h3></div>' +
    tg('تبلیغات فعال', sw('adOn', d.ad_enabled), 'ارسال تبلیغ همراه یا بعد از پیام پروکسی') +
    tg('دکمه تبلیغ', sw('adBtnOn', d.ad_button_enabled), 'دکمه لینک‌دار زیر/کنار تبلیغ') +
    tg('تبلیغ در صف خالی', sw('adEmpty', d.ad_when_empty), 'ارسال تبلیغ تنها وقتی صف خالی است') +
    fldSelect('حالت ارسال', 'adMode',
      '<option value="inline"' + (d.ad_mode === 'inline' ? ' selected' : '') + '>داخل پیام پروکسی</option>' +
      '<option value="separate"' + (d.ad_mode === 'separate' ? ' selected' : '') + '>پیام جدا پس از پروکسی</option>', null, 'ad_mode') +
    '</div>';
  h += '<div class="card"><div class="ch"><h3>محتوای تبلیغ</h3></div>' +
    fldArea('متن تبلیغ (HTML مجاز — حداکثر ۳۰۰۰ کاراکتر)', 'adText', d.ad_text, 'min-height:130px maxlength="3000"', null, 'ad_text') +
    fldInput('لینک تبلیغ (https یا tg)', 'adLink', d.ad_link, 'text', 'dir="ltr" maxlength="1000"', null, 'ad_link') +
    fldInput('متن دکمه تبلیغ', 'adBtnText', d.ad_button_text, 'text', 'maxlength="60"', null, 'ad_button_text') +
    '<p class="note">تبلیغ کاملاً مستقل از اطلاعات پروکسی است.</p></div>';
  h += '</div><div class="row mt">' +
    '<button class="btn pri" id="adSave">ذخیره</button>' +
    '<button class="btn" id="adPreview">پیش‌نمایش پیام</button></div>';
  c.innerHTML = h;
  qs('#adSave').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
    try {
      await api('ads', { method: 'POST', body: {
        ad_enabled: qs('#adOn').checked, ad_text: qs('#adText').value,
        ad_link: qs('#adLink').value, ad_button_enabled: qs('#adBtnOn').checked,
        ad_button_text: qs('#adBtnText').value, ad_mode: qs('#adMode').value,
        ad_when_empty: qs('#adEmpty').checked } });
      toast('تبلیغات ذخیره شد', 'ok');
      this.disabled = false; this.innerHTML = 'ذخیره';
    } catch (e) {
      this.disabled = false; this.innerHTML = 'ذخیره';
      var rest = showFieldErrors(c, e.message ? e.message.split(' | ') : []);
      toast(rest.length ? rest.join(' — ') : e.message, 'err');
    }
  };
  qs('#adPreview').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ساخت…';
    try {
      var r = await api('ads/preview', { method: 'POST' });
      modal('پیش‌نمایش پیام انتشار' + (r.sample ? ' (مقادیر نمونه — صف خالی است)' : ''),
        '<pre class="code">' + esc(r.text) + '</pre>', { wide: true });
    } catch (e) { toast(e.message, 'err'); }
    this.disabled = false; this.innerHTML = 'پیش‌نمایش پیام';
  };
};

RENDERERS.channels = async function(c){
  c.innerHTML = skelCards(4) + skelBlock();
  var d = await api('channels');
  var activeCount = d.rows.filter(function(x){ return x.is_active === 1; }).length;
  var h = '<div class="stats">';
  h += statCard('کانال‌های ثبت‌شده', nf(d.rows.length), 'از سقف ' + nf(d.max_channels));
  h += statCard('فعال', nf(activeCount));
  h += statCard('انتشار چندکاناله', d.multichannel ? pill('online', 'فعال') : pill('offline', 'غیرفعال'));
  h += statCard('کانال پیش‌فرض', d.default_channel ? '<span class="mono">' + esc(d.default_channel) + '</span>' : '—', 'از متغیر CHANNEL_ID');
  h += '</div>';
  h += '<div class="card">' + tg('انتشار چندکاناله', sw('chMc', d.multichannel), 'هر پروکسی یک‌بار در هر کانال فعال منتشر می‌شود (در حالت خاموش، فقط کانال پیش‌فرض)') + '</div>';
  h += '<div class="card"><div class="ch"><h3>افزودن کانال</h3></div>' +
    '<p class="note">• کانال عمومی: @username — کانال خصوصی: -100xxxxxxxxxx — ربات باید ادمین کانال باشد.</p>' +
    fldInput('شناسه کانال', 'cId', '', 'text', 'dir="ltr" maxlength="60" placeholder="@username"', null, 'channel_id') +
    '<div class="row"><button class="btn pri" id="cAdd">ثبت کانال</button></div></div>';
  h += '<div class="card"><div class="ch"><h3>فهرست کانال‌ها</h3></div>';
  if (d.rows.length) {
    h += '<div class="tw"><table><thead><tr><th>عنوان</th><th>شناسه</th><th>وضعیت</th><th>قالب</th><th>منتشرشده</th><th>عملیات</th></tr></thead><tbody>';
    d.rows.forEach(function(ch){
      var tplName = 'پیش‌فرض';
      if (ch.template_id) {
        for (var i = 0; i < d.templates.length; i++) if (d.templates[i].id === ch.template_id) tplName = d.templates[i].name;
      }
      h += '<tr><td><b>' + esc(ch.title || ch.channel_id) + '</b></td><td class="mono">' + esc(ch.channel_id) + '</td>' +
        '<td>' + (ch.is_active === 1 ? pill('online', 'فعال') : pill('offline', 'غیرفعال')) + '</td>' +
        '<td class="note">' + esc(tplName) + '</td><td>' + nf(ch.sent_count) + '</td>' +
        '<td><div class="acts">' +
        '<button class="btn sm" data-act="chEdit" data-id="' + ch.id + '">ویرایش</button>' +
        '<button class="btn sm" data-act="chTest" data-id="' + ch.id + '">پیام آزمایشی</button>' +
        '<button class="btn sm bad" data-act="chDel" data-id="' + ch.id + '">حذف</button></div></td></tr>';
    });
    h += '</tbody></table></div>';
  } else {
    h += emptyState('◈', 'کانالی ثبت نشده است', 'کانال پیش‌فرض از متغیر CHANNEL_ID استفاده می‌شود');
  }
  h += '</div>';
  c.innerHTML = h;
  function go(){ showSection('channels'); }
  function chById(id){
    for (var i = 0; i < d.rows.length; i++) if (String(d.rows[i].id) === String(id)) return d.rows[i];
    return null;
  }
  qs('#chMc').onchange = async function(){
    var self = this;
    try {
      await api('channels/multichannel', { method: 'POST', body: { enabled: self.checked } });
      toast('انتشار چندکاناله ' + (self.checked ? 'فعال' : 'غیرفعال') + ' شد', 'ok'); go();
    } catch (e) { self.checked = !self.checked; toast(e.message, 'err'); }
  };
  qs('#cAdd').onclick = function(){
    var m = modal('افزودن کانال',
      fldInput('شناسه کانال', 'ncId', '', 'text', 'dir="ltr" maxlength="60" placeholder="@username"',
        'کانال عمومی: @username — کانال خصوصی: -100xxxxxxxxxx — ربات باید ادمین کانال باشد.', 'channel_id'),
      { footer: '<button class="btn pri" id="ncGo">ثبت کانال</button><button class="btn" id="ncNo">انصراف</button>' });
    qs('#ncGo', m.root).onclick = async function(){
      this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال بررسی…';
      try {
        var r = await api('channels', { method: 'POST', body: { channel_id: qs('#ncId', m.root).value } });
        m.close();
        toast(r.access.ok ? 'کانال ثبت شد و دسترسی تأیید شد' : 'کانال ثبت شد ولی دسترسی ربات تأیید نشد', r.access.ok ? 'ok' : 'info');
        go();
      } catch (e) {
        this.disabled = false; this.innerHTML = 'ثبت کانال';
        var rest = showFieldErrors(m.root, e.message ? e.message.split(' | ') : []);
        if (rest.length) toast(rest.join(' — '), 'err');
      }
    };
    qs('#ncNo', m.root).onclick = m.close;
  };
  function editChannel(id, row){
    if (!row) return;
    var tplOpts = '<option value="">پیش‌فرض (قالب فعال)</option>' + d.templates.map(function(t){
      return '<option value="' + t.id + '"' + (row.template_id === t.id ? ' selected' : '') + '>' + esc(t.name) + '</option>';
    }).join('');
    var m = modal('ویرایش کانال',
      fldInput('عنوان', 'ecTitle', row.title || row.channel_id, 'text', 'maxlength="60"', null, 'title') +
      '<div class="frow field" data-key="is_active"><label>فعال</label>' + sw('ecActive', row.is_active === 1) + '</div>' +
      fldSelect('قالب اختصاصی', 'ecTpl', tplOpts, null, 'template_id'),
      { footer: '<button class="btn pri" id="ecGo">ذخیره</button><button class="btn" id="ecNo">انصراف</button>' });
    qs('#ecGo', m.root).onclick = async function(){
      this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
      try {
        await api('channels/' + id, { method: 'POST', body: {
          title: qs('#ecTitle', m.root).value, is_active: qs('#ecActive', m.root).checked,
          template_id: qs('#ecTpl', m.root).value || null } });
        m.close(); toast('کانال به‌روزرسانی شد', 'ok'); go();
      } catch (e) {
        this.disabled = false; this.innerHTML = 'ذخیره';
        var rest = showFieldErrors(m.root, e.message ? e.message.split(' | ') : []);
        if (rest.length) toast(rest.join(' — '), 'err');
      }
    };
    qs('#ecNo', m.root).onclick = m.close;
  }
  qsa('button[data-act]', c).forEach(function(b){
    b.onclick = async function(){
      var id = b.getAttribute('data-id'), act = b.getAttribute('data-act');
      try {
        if (act === 'chEdit') {
          editChannel(id, chById(id));
        } else if (act === 'chTest') {
          toast('ارسال پیام آزمایشی…', 'info');
          var r = await api('channels/' + id + '/test', { method: 'POST' });
          toast('ارسال موفق — پیام ' + nf(r.message_id), 'ok');
        } else if (act === 'chDel') {
          confirmDlg('حذف کانال', 'این کانال حذف شود؟ (تاریخچه ارسال‌ها حفظ می‌شود)', 'بله، حذف کن', async function(){
            try { await api('channels/' + id, { method: 'DELETE' }); toast('کانال حذف شد', 'ok'); go(); }
            catch (e) { toast(e.message, 'err'); }
          });
        }
      } catch (e) { toast(e.message, 'err'); }
    };
  });
};

RENDERERS.notifications = async function(c){
  c.innerHTML = skelBlock();
  var d = await api('notifications');
  var keys = Object.keys(d.labels);
  var h = '<div class="card">' +
    '<p class="note">اعلان‌ها به گفت‌وگوی خصوصی مالک در تلگرام ارسال می‌شوند — هر رویداد حداکثر یک اعلان در هر ۱۵ دقیقه و ۳ اعلان در ساعت.</p>';
  keys.forEach(function(k){
    h += tg(d.labels[k], sw('ntf_' + k, d.rows[k] !== false), 'رویداد: <span class="mono">' + esc(k) + '</span>');
  });
  h += '</div>';
  c.innerHTML = h;
  keys.forEach(function(k){
    qs('#ntf_' + k).onchange = async function(){
      var self = this;
      try {
        await api('notifications/' + k, { method: 'POST', body: { enabled: self.checked } });
        toast('اعلان «' + d.labels[k] + '» ' + (self.checked ? 'فعال' : 'غیرفعال') + ' شد', 'ok');
      } catch (e) { self.checked = !self.checked; toast(e.message, 'err'); }
    };
  });
};

RENDERERS.backup = async function(c){
  c.innerHTML = '<div class="grid2">' + skelBlock() + skelBlock() + '</div>';
  var d = await api('backups');
  var h = '<div class="grid2">';
  h += '<div class="card"><div class="ch"><h3>دریافت نسخه پشتیبان</h3></div>' +
    '<p class="note">بکاپ شامل منابع، تنظیمات، قالب‌ها، اعلان‌ها، پروکسی‌ها (تا ' + nf(d.limits.proxies) +
    ' مورد) و تاریخچه ارسال (تا ' + nf(d.limits.deliveries) + ' مورد) است.</p>' +
    '<div class="row mt"><button class="btn pri" id="bkGet">دریافت فایل JSON</button></div></div>';
  h += '<div class="card"><div class="ch"><h3>بازیابی از فایل</h3></div>' +
    '<p class="note">فایل JSON بکاپ را انتخاب کنید؛ ابتدا پیش‌نمایش محتوا نشان داده می‌شود و پس از تأیید شما اعمال می‌شود.<br>' +
    'تنظیمات/منابع/قالب‌ها/اعلان‌ها بازنویسی می‌شوند. پروکسی‌های موجود حذف نمی‌شوند و وضعیت «منتشرشده» تغییر نمی‌کند.</p>' +
    '<input type="file" id="bkFile" accept=".json,application/json">' +
    '<div class="result" id="bkRes">فایلی انتخاب نشده است.</div></div>';
  h += '</div>';
  h += '<div class="card"><div class="ch"><h3>تاریخچه بکاپ‌ها</h3></div>';
  if (d.rows.length) {
    h += '<div class="tw"><table><thead><tr><th>زمان</th><th>نوع</th><th>حجم</th><th>خلاصه</th></tr></thead><tbody>';
    d.rows.forEach(function(b){
      var kindTxt = b.kind === 'manual' ? 'دستی' : b.kind === 'restore' ? 'بازیابی' : 'خودکار';
      var sum = '';
      try { var s = JSON.parse(b.summary || '{}'); sum = (s.proxies_included != null ? nf(s.proxies_included) + ' پروکسی' : ''); } catch (e) {}
      h += '<tr><td>' + fmtTime(b.created_at) + '</td><td>' +
        pill(b.kind === 'restore' ? 'purple' : b.kind === 'manual' ? 'info' : 'online', kindTxt) + '</td>' +
        '<td>' + bytesFmt(b.size_bytes) + '</td><td class="note">' + esc(sum) + '</td></tr>';
    });
    h += '</tbody></table></div>';
  } else {
    h += emptyState('⬓', 'بکاپی ثبت نشده است', 'سوابق دریافت و بازیابی بکاپ اینجا نمایش داده می‌شوند');
  }
  h += '</div>';
  c.innerHTML = h;
  qs('#bkGet').onclick = async function(){
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ساخت…';
    try {
      if (window.__MOCK__) {
        window.MockApi.downloadBackup();
        toast('فایل بکاپ آزمایشی دانلود شد', 'ok');
        showSection('backup');
      } else {
        var res = await fetch(window.__PB + '/api/backups/download', {
          headers: { 'x-csrf-token': window.__CSRF } });
        if (!res.ok) throw new Error('ساخت بکاپ ناموفق بود');
        var blob = await res.blob();
        var a = document.createElement('a');
        a.href = URL.createObjectURL(blob);
        a.download = 'mtproto-backup-' + new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-') + '.json';
        document.body.appendChild(a); a.click(); a.remove();
        toast('فایل بکاپ دانلود شد', 'ok');
        showSection('backup');
      }
    } catch (e) { toast(e.message, 'err'); }
    this.disabled = false; this.innerHTML = 'دریافت فایل JSON';
  };
  qs('#bkFile').onchange = async function(){
    var file = this.files && this.files[0];
    if (!file) return;
    this.value = '';
    if (file.size > d.limits.max_restore_bytes) { toast('حجم فایل بیش از حد مجاز (۲ مگابایت) است', 'err'); return; }
    var text = await file.text();
    var payload;
    try { payload = JSON.parse(text); } catch (e) { qs('#bkRes').textContent = 'ساختار JSON نامعتبر است.'; return; }
    try {
      var v = await api('backups/validate', { method: 'POST', body: payload });
      var cn = v.counts || {};
      var m = modal('تأیید بازیابی',
        '<div class="kv"><span class="k">منابع در فایل</span><span class="v">' + nf(cn.sources) + '</span></div>' +
        '<div class="kv"><span class="k">قالب‌ها</span><span class="v">' + nf(cn.templates) + '</span></div>' +
        '<div class="kv"><span class="k">کانال‌ها</span><span class="v">' + nf(cn.channels) + '</span></div>' +
        '<div class="kv"><span class="k">پروکسی‌ها در فایل</span><span class="v">' + nf(cn.proxies_included) + ' (از ' + nf(cn.proxies_total) + ')</span></div>' +
        '<p class="note mt">با ادامه، تنظیمات/منابع/قالب‌ها/اعلان‌ها با محتوای فایل بازنویسی می‌شوند.<br>پروکسی‌های موجود حذف نمی‌شوند و وضعیت «منتشرشده» تغییر نمی‌کند.</p>',
        { footer: '<button class="btn bad" id="bkGo">شروع بازیابی</button><button class="btn" id="bkNo">انصراف</button>' });
      qs('#bkGo', m.root).onclick = async function(){
        this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال بازیابی…';
        try {
          var r = await api('backups/restore', { method: 'POST', body: payload });
          var rep = r.report || {};
          m.close();
          toast('بازیابی انجام شد — ' + nf(rep.proxies || 0) + ' پروکسی جدید، ' + nf(rep.settings || 0) + ' تنظیم', 'ok');
          showSection('backup');
        } catch (e) { this.disabled = false; this.innerHTML = 'شروع بازیابی'; toast(e.message, 'err'); }
      };
      qs('#bkNo', m.root).onclick = m.close;
    } catch (e) { qs('#bkRes').textContent = 'فایل نامعتبر است: ' + e.message; }
  };
};

RENDERERS.logs = async function(c){
  var state = RENDERERS.logs._s || { page: 1, level: 'all', search: '' };
  RENDERERS.logs._s = state;
  c.innerHTML = skelBlock();
  var d = await api('logs?level=' + encodeURIComponent(state.level) +
    '&search=' + encodeURIComponent(state.search) + '&page=' + state.page + '&page_size=15');
  function go(){ showSection('logs'); }
  var h = '<div class="card">';
  h += '<div class="tabs">' + [['all', 'همه (' + nf(d.counts.total) + ')'], ['error', 'خطا (' + nf(d.counts.errors) + ')'],
    ['warn', 'هشدار (' + nf(d.counts.warns) + ')'], ['info', 'اطلاع (' + nf(d.counts.infos) + ')']].map(function(t){
    return '<button class="tab' + (state.level === t[0] ? ' on' : '') + '" data-lv="' + t[0] + '">' + esc(t[1]) + '</button>';
  }).join('') + '</div>';
  h += '<div class="row"><input type="search" id="lgSearch" placeholder="جست‌وجو در رویداد و جزئیات…" value="' + esc(state.search) + '" maxlength="40"></div>';
  if (d.rows.length) {
    h += '<div class="tw"><table><thead><tr><th>زمان</th><th>سطح</th><th>رویداد</th><th>جزئیات</th><th></th></tr></thead><tbody>';
    d.rows.forEach(function(l){
      h += '<tr><td>' + fmtTime(l.created_at) + '</td>' +
        '<td>' + pill(l.level, l.level === 'error' ? 'خطا' : l.level === 'warn' ? 'هشدار' : 'اطلاع') + '</td>' +
        '<td class="mono">' + esc(l.event) + '</td>' +
        '<td class="note"><div class="td-sub">' + esc(String(l.details || '')) + '</div></td>' +
        '<td><button class="btn sm" data-act="lgView" data-id="' + l.id + '">جزئیات</button></td></tr>';
    });
    h += '</tbody></table></div>' + pagerHtml(d.page, d.page_count);
  } else {
    h += emptyState('▤', 'لاگی یافت نشد',
      (state.search || state.level !== 'all') ? 'فیلتر یا جست‌وجوی فعلی نتیجه‌ای ندارد' : 'هنوز رویدادی ثبت نشده است');
  }
  h += '</div>';
  c.innerHTML = h;
  qsa('.tab', c).forEach(function(t){
    t.onclick = function(){ state.level = t.getAttribute('data-lv'); state.page = 1; go(); };
  });
  qs('#lgSearch').addEventListener('input', debounce(function(){
    state.search = this.value.trim(); state.page = 1; go();
  }, 450));
  bindPager(c, function(p){ state.page = p; go(); });
  qsa('button[data-act]', c).forEach(function(b){
    b.onclick = function(){
      var row = null;
      for (var i = 0; i < d.rows.length; i++) if (String(d.rows[i].id) === String(b.getAttribute('data-id'))) row = d.rows[i];
      if (!row) return;
      var pretty = row.details;
      try { pretty = JSON.stringify(JSON.parse(row.details), null, 2); } catch (e) {}
      modal('رویداد: ' + row.event,
        '<div class="kv"><span class="k">سطح</span><span class="v">' + pill(row.level, row.level === 'error' ? 'خطا' : row.level === 'warn' ? 'هشدار' : 'اطلاع') + '</span></div>' +
        '<div class="kv"><span class="k">زمان</span><span class="v">' + fmtTime(row.created_at) + '</span></div>' +
        (row.operation ? '<div class="kv"><span class="k">عملیات</span><span class="v mono">' + esc(row.operation) + '</span></div>' : '') +
        (row.error_code ? '<div class="kv"><span class="k">کد خطا</span><span class="v mono">' + esc(row.error_code) + '</span></div>' : '') +
        '<pre class="code mt">' + esc(pretty) + '</pre>', { wide: true });
    };
  });
};

RENDERERS.settings = async function(c){
  c.innerHTML = '<div class="grid2">' + skelBlock() + skelBlock() + skelBlock() + skelBlock() + '</div>';
  var d = await api('settings');
  var v = d.values, spec = d.spec, env = d.env_info;
  var groups = [
    ['نمایش پیام', ['show_title', 'title_text', 'show_server', 'show_port', 'show_secret', 'connect_button_enabled', 'connect_button_text']],
    ['انتشار', ['auto_publish_enabled', 'publish_interval_minutes', 'publish_hours_start', 'publish_hours_end', 'publish_require_test']],
    ['صف', ['queue_paused', 'selection_mode', 'queue_max_capacity', 'max_proxy_age_days']],
    ['کیفیت و تست', ['auto_check_enabled']],
    ['منابع', ['source_max_consecutive_errors']],
    ['تبلیغات', ['ad_enabled', 'ad_text', 'ad_link', 'ad_button_enabled', 'ad_button_text', 'ad_mode', 'ad_when_empty']],
    ['کانال‌ها', ['multichannel_enabled']],
    ['نگهداری داده', ['log_retention_days', 'attempts_retention_days', 'proxy_retention_days', 'backups_retention_days']]
  ];
  var names = { fifo: 'ترتیبی (FIFO)', newest: 'جدیدترین', inline: 'همراه پیام پروکسی', separate: 'پیام جداگانه' };
  var h = '<div class="grid2">';
  groups.forEach(function(g){
    h += '<div class="card"><div class="ch"><h3>' + esc(g[0]) + '</h3></div>';
    g[1].forEach(function(key){
      var sp = spec[key];
      if (!sp) return;
      var id = 'st_' + key;
      if (sp.t === 'bool') {
        h += tg(sp.label, sw(id, v[key] === 'true'), key);
      } else if (sp.t === 'enum') {
        h += fldSelect(sp.label, id, sp.vals.map(function(o){
          return '<option value="' + o + '"' + (v[key] === o ? ' selected' : '') + '>' + esc(names[o] || o) + '</option>';
        }).join(''), null, key);
      } else if (sp.multiline) {
        h += fldArea(sp.label, id, v[key], 'maxlength="' + (sp.max || 3000) + '"', null, key);
      } else {
        var attrs = 'maxlength="' + (sp.max || 200) + '"';
        if (sp.t === 'int') attrs = 'type="number" min="' + sp.min + '" max="' + sp.max + '"';
        h += fldInput(sp.label, id, v[key], sp.t === 'int' ? 'number' : 'text', attrs, null, key);
      }
    });
    h += '</div>';
  });
  h += '</div>';
  h += '<div class="card"><div class="ch"><h3>محیط اجرا (فقط‌خواندنی)</h3></div>' +
    '<div class="kv"><span class="k">کانال پیش‌فرض (CHANNEL_ID)</span><span class="v mono">' + esc(env.channel_id || '— تنظیم نشده —') + '</span></div>' +
    '<div class="kv"><span class="k">شناسه مالک (OWNER_ID)</span><span class="v mono">' + esc(env.owner_id || '— تنظیم نشده —') + '</span></div>' +
    '<div class="kv"><span class="k">توکن ربات (BOT_TOKEN)</span><span class="v">' + (env.has_bot_token ? pill('online', 'تنظیم شده (پنهان)') : pill('error', 'تنظیم نشده')) + '</span></div>' +
    '<div class="kv"><span class="k">رمز وب‌هوک (WEBHOOK_SECRET)</span><span class="v">' + (env.has_webhook_secret ? pill('online', 'تنظیم شده (پنهان)') : pill('error', 'تنظیم نشده')) + '</span></div>' +
    '<div class="kv"><span class="k">ورود پنل (USPS)</span><span class="v">' + (env.has_panel_auth ? pill('online', 'تنظیم شده (پنهان)') : pill('error', 'تنظیم نشده')) + '</span></div>' +
    '<div class="kv"><span class="k">کلید نشست (PANEL_SESSION_SECRET)</span><span class="v">' + (env.has_session_secret ? pill('online', 'تنظیم شده (پنهان)') : pill('error', 'تنظیم نشده')) + '</span></div>' +
    '<div class="kv"><span class="k">نسخه سیستم</span><span class="v mono">' + esc(env.version) + '</span></div></div>';
  h += '<div class="row mt">' +
    '<button class="btn pri" id="stSave">ذخیره همه تنظیمات</button>' +
    '<button class="btn bad" id="stCleanup">اجرای پاک‌سازی دستی</button></div>';
  c.innerHTML = h;
  qs('#stSave').onclick = async function(){
    var patch = {};
    Object.keys(spec).forEach(function(key){
      var el = qs('#st_' + key);
      if (!el) return;
      patch[key] = spec[key].t === 'bool' ? el.checked : el.value;
    });
    this.disabled = true; this.innerHTML = '<span class="spin"></span>در حال ذخیره…';
    try {
      var r = await api('settings', { method: 'POST', body: { values: patch } });
      toast(nf(r.applied.length) + ' تنظیم ذخیره شد', 'ok');
    } catch (e) {
      var rest = showFieldErrors(c, e.message ? e.message.split(' | ') : []);
      toast(rest.length ? rest.join(' — ') : e.message, 'err');
    }
    this.disabled = false; this.innerHTML = 'ذخیره همه تنظیمات';
  };
  qs('#stCleanup').onclick = function(){
    confirmDlg('اجرای پاک‌سازی', 'پاک‌سازی طبق تنظیمات نگهداری اجرا شود؟\\nتنظیمات، منابع، قالب‌ها، پروکسی‌های صف و موارد نامشخص حذف نمی‌شوند.', 'بله، اجرا کن', async function(){
      try {
        var r = await api('cleanup', { method: 'POST' });
        var rep = r.report;
        toast('پاک‌سازی انجام شد — ' + nf(rep.logs) + ' لاگ، ' + nf(rep.attempts) + ' تلاش، ' + nf(rep.backups) + ' بکاپ', 'ok');
      } catch (e) { toast(e.message, 'err'); }
    });
  };
};

RENDERERS.help = async function(c){
  var h = '<div class="grid2">';
  h += '<div class="card"><h3>راهنمای پنل وب</h3><p class="note">' +
    '• پنل وب و ربات تلگرام <b>مستقل و هم‌زمان</b> کار می‌کنند و از همان دیتابیس استفاده می‌کنند.<br>' +
    '• مسیر پنل با متغیر <span class="mono">PANEL_PATH</span> قابل تغییر است (بدون تغییر کد).<br>' +
    '• نشست ورود حداکثر ۸ ساعت اعتبار دارد و در دیتابیس ثبت می‌شود؛ «خروج» آن را در سرور باطل می‌کند.<br>' +
    '• همه عملیات تغییردهنده با توکن CSRF محافظت می‌شوند و صفحه با CSP سختگیرانه (بدون unsafe-inline) سرو می‌شود.<br>' +
    '• رمز عبور هرگز در مرورگر (localStorage) ذخیره نمی‌شود.' +
    '</p></div>';
  h += '<div class="card"><h3>شخصی‌سازی ظاهر</h3><p class="note">' +
    '• از دکمه «Aa» در نوار بالای پنل، حالت نمایش (دارک/لایت)، رنگ اصلی (آبی، بنفش، سبز، صورتی، نارنجی) و فونت را انتخاب کنید.<br>' +
    '• رنگ اصلی روی منوی فعال، دکمه‌های اصلی، زبانه‌ها، سوییچ‌ها، نمودارها و حلقه فوکوس اعمال می‌شود.<br>' +
    '• این تنظیمات فقط در همین مرورگر (localStorage) ذخیره می‌شوند؛ هیچ داده حساسی ندارند و به حساب، نشست یا تنظیمات سرور ربطی ندارند.<br>' +
    '• دکمه «پیش‌فرض» هر سه تنظیم را به حالت اولیه (دارک، آبی، Vazirmatn) برمی‌گرداند.' +
    '</p></div>';
  h += '<div class="card"><h3>وضعیت‌های مانیتورینگ</h3><p class="note">' +
    '• <b>فعال</b> — سالم و فعال<br>' +
    '• <b>هشدار</b> — کار می‌کند ولی نیازمند توجه (مثل انباشت آپدیت وب‌هوک)<br>' +
    '• <b>خطا</b> — خطا یا قطعی<br>' +
    '• <b>نامشخص/غیرفعال</b> — تنظیم نشده یا داده‌ای موجود نیست' +
    '</p></div>';
  h += '<div class="card"><h3>وضعیت‌های پروکسی</h3><p class="note">' +
    '• <b>pending</b> — در صف انتشار<br>' +
    '• <b>sending</b> — در حال ارسال<br>' +
    '• <b>sent</b> — با موفقیت منتشر شده<br>' +
    '• <b>failed</b> — ناموفق قطعی (قطعاً ارسال نشده)<br>' +
    '• <b>unknown</b> — نتیجه ارسال نامشخص؛ <b>هرگز خودکار دوباره ارسال نمی‌شود</b> تا پیام تکراری منتشر نشود؛ بازگشت به صف فقط تصمیم صریح شماست.' +
    '</p></div>';
  h += '<div class="card"><h3>وضعیت‌های اعتبار</h3><p class="note">' +
    '• <b>معتبر ساختاری</b> — Server/Port/Secret شکل درست دارند (سالم بودن تضمین نمی‌شود)<br>' +
    '• <b>تست موفق</b> — اتصال TCP برقرار شد (سطح TCP، نه پروتکل MTProto)<br>' +
    '• <b>تست ناموفق</b> — اتصال TCP برقرار نشد<br>' +
    '• <b>تست ممکن نیست</b> — پورت ۲۵ یا مقصد غیرقابل تست' +
    '</p></div>';
  h += '<div class="card"><h3>Placeholderهای قالب</h3><p class="note">' +
    '<span class="mono">{title}</span> عنوان — <span class="mono">{server}</span> سرور<br>' +
    '<span class="mono">{port}</span> پورت — <span class="mono">{secret}</span> سکرت<br>' +
    'Placeholder ناشناخته پذیرفته نمی‌شود. فیلد غیرفعال → کل خط حاوی آن حذف می‌شود.' +
    '</p></div>';
  h += '<div class="card"><h3>نکته‌ها</h3><p class="note">' +
    '• انتشار خودکار و دستی از یک صف واحد استفاده می‌کنند (پیش‌فرض FIFO).<br>' +
    '• پروکسی تکراری (سرور+پورت+سکرت یکسان) فقط یک رکورد دارد.<br>' +
    '• حذف منبع، پروکسی‌ها و تاریخچه انتشار را حذف نمی‌کند.<br>' +
    '• جمع‌آوری منابع ادامه‌پذیر است؛ با اتمام بودجه، از همان‌جا ادامه می‌یابد.<br>' +
    '• نمودارها فقط از داده واقعی دیتابیس ساخته می‌شوند؛ در نبود داده، وضعیت «داده‌ای ثبت نشده» نمایش داده می‌شود.<br>' +
    '• همه زمان‌ها به وقت تهران هستند.' +
    '</p></div>';
  h += '</div>';
  c.innerHTML = h;
};

function updateHeaderStatus(){
  var d = S.monitorData;
  var chip = qs('#sysChip'), txt = qs('#sysChipTxt');
  if (!chip || !txt) return;
  var cls = 'chip', msg = 'در حال دریافت…';
  if (d) {
    var parts = [d.telegram, d.webhook, d.cron, d.d1];
    var err = false, warn = false;
    parts.forEach(function(p){
      if (!p) return;
      if (p.status === 'error') err = true;
      else if (p.status === 'warning' || p.status === 'unknown') warn = true;
    });
    if (err) { cls = 'chip bad'; msg = 'اختلال در سرویس'; }
    else if (warn) { cls = 'chip warn'; msg = 'نیاز به توجه'; }
    else { cls = 'chip'; msg = 'سرویس پایدار'; }
  }
  chip.className = cls;
  txt.textContent = msg;
}
function sessLeftText(){
  var left = S.sessExp - Date.now();
  if (left <= 0) return 'نشست منقضی شده — از پنل خارج شوید';
  var h = Math.floor(left / 3600000), m2 = Math.floor((left % 3600000) / 60000);
  if (h > 0) return 'نشست فعال — ' + nf(h) + ' ساعت و ' + nf(m2) + ' دقیقه';
  return 'نشست فعال — ' + nf(m2) + ' دقیقه';
}
function updateFoot(){
  var dot = qs('#footDot'), txt = qs('#footTxt');
  if (!dot || !txt) return;
  var d = S.monitorData;
  var bad = d && (d.d1.status === 'error' || (d.telegram && d.telegram.status === 'error') || (d.webhook && d.webhook.status === 'error'));
  var warn = d && (d.cron && d.cron.status === 'warning');
  dot.className = 'dot' + (bad ? ' bad' : warn ? ' warn' : '');
  txt.textContent = sessLeftText() + (S.monitorAt ? ' · هم‌گام ' + fmtRel(S.monitorAt) : '');
}

function toggleSide(open){
  qs('#side').classList.toggle('open', open);
  qs('#shade').classList.toggle('show', open);
  qs('#menu').setAttribute('aria-expanded', String(open));
}

(function boot(){
  applyAppearance();

  qs('#aa').onclick = function(){ qs('#ap').classList.add('show'); };
  qs('#apclose').onclick = function(){ qs('#ap').classList.remove('show'); };
  qs('#ap').onclick = function(e){ if (e.target.id === 'ap') qs('#ap').classList.remove('show'); };
  qsa('[data-theme-set]').forEach(function(b){
    b.onclick = function(){ store('mtp-theme', b.getAttribute('data-theme-set')); applyAppearance(); };
  });
  qsa('[data-accent]').forEach(function(b){
    b.onclick = function(){ store('mtp-accent', b.getAttribute('data-accent')); applyAppearance(); };
  });
  qs('#font').onchange = function(){
    var f = this.value;
    if (FONTS[f]) { store('mtp-font', f); applyAppearance(); }
  };
  qs('#apreset').onclick = function(){
    store('mtp-theme', 'dark');
    store('mtp-accent', 'blue');
    store('mtp-font', 'vazir');
    applyAppearance();
    toast('ظاهر به حالت پیش‌فرض برگشت', 'ok');
  };

  qs('#menu').onclick = function(){ toggleSide(!qs('#side').classList.contains('open')); };
  qs('#mclose').onclick = function(){ toggleSide(false); };
  qs('#shade').onclick = function(){ toggleSide(false); };

  qs('#logoutBtn').onclick = function(){
    confirmDlg('خروج از پنل', 'نشست شما در سرور باطل می‌شود و باید برای ورود مجدد، اطلاعات را دوباره وارد کنید.', 'بله، خارج شو', async function(){
      try { await api('logout', { method: 'POST' }); } catch (e) {}
      if (window.__MOCK__) { toast('در حالت آزمایشی، خروج واقعی انجام نمی‌شود', 'info'); return; }
      location.href = window.__PB;
    });
  };

  qs('#refreshBtn').onclick = function(){
    var btn = this;
    btn.disabled = true;
    fetchMonitor(true).then(function(){
      if (currentSection === 'monitor') {
        refreshMonitorDom();
        fillMonitorCharts(S.chartsCache);
      } else if (currentSection) {
        showSection(currentSection);
      }
      toast('داده‌ها بروزرسانی شد', 'ok');
    }).catch(function(e){ toast(e.message, 'err'); }).then(function(){ btn.disabled = false; });
  };

  document.addEventListener('keydown', function(e){
    if (e.key === 'Escape') {
      qs('#ap').classList.remove('show');
      var mr = qs('#modalRoot');
      if (mr && mr.classList.contains('show')) { mr.classList.remove('show'); mr.innerHTML = ''; document.onkeydown = null; }
      toggleSide(false);
    }
  });

  window.addEventListener('hashchange', function(){
    var id = (location.hash || '').replace(/^#/, '') || 'monitor';
    if (!RENDERERS[id]) id = 'monitor';
    if (currentSection !== id) showSection(id);
  });

  setInterval(function(){ updateFoot(); if (S.sessExp && Date.now() > S.sessExp) { updateFoot(); } }, 30000);

  buildNav();
  var startId = (location.hash || '').replace(/^#/, '') || 'monitor';
  if (!RENDERERS[startId]) startId = 'monitor';
  showSection(startId);
  fetchMonitor(false).then(function(){
    updateHeaderStatus();
    updateFoot();
    buildNav();
  }).catch(function(){ updateHeaderStatus(); updateFoot(); });
})();
</` + `script>
</body>
</html>`;

let _savedOrigin = false;
async function rememberWorkerOrigin(env, origin) {
  if (_savedOrigin || !env.DB) return;
  try {
    const cur = await getSetting(env, 'worker_origin', null);
    if (cur !== origin) await setSetting(env, 'worker_origin', origin);
    _savedOrigin = true;
  } catch (e) { /* نادیده */ }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, '') || '/';
    await rememberWorkerOrigin(env, url.origin);

    if (path === WEBHOOK_PATH) {
      if (request.method !== 'POST') {
        return new Response('Method Not Allowed', { status: 405 });
      }
      const expected = String(env.WEBHOOK_SECRET || '').trim();
      if (!expected) {
        return new Response('Webhook secret not configured', { status: 500 });
      }
      const provided = request.headers.get('x-telegram-bot-api-secret-token') || '';
      if (!safeEqual(expected, provided)) {
        return new Response('Forbidden', { status: 403 });
      }
      let update;
      try {
        update = await request.json();
      } catch (e) {
        return new Response('Bad Request', { status: 400 });
      }
      ctx.waitUntil(
        handleUpdate(env, update).catch((e) => {
          console.error('update handler error:', e && e.message);
        })
      );
      return new Response('OK', { status: 200 });
    }

    if (path === '/setup') {
      const expected = String(env.WEBHOOK_SECRET || '').trim();
      if (!expected) {
        return new Response('Setup key not configured', { status: 500 });
      }
      const provided = request.headers.get('x-setup-key') || '';
      if (!safeEqual(expected, provided)) {
        return new Response('Forbidden', { status: 403 });
      }
      const origin = url.origin;
      const report = {
        ok: true,
        service: 'MTProto Proxy Manager',
        version: APP_VERSION,
        time: new Date().toISOString(),
      };
      try {
        await ensureSchema(env);
        report.database = env.DB ? 'ready' : 'DB binding missing';
      } catch (e) {
        report.database = 'error: ' + String((e && e.message) || e);
      }
      const heal = await selfHealWebhook(env, origin);
      report.bot = heal.bot;
      report.webhook_url = heal.webhookUrl;
      report.webhook_action = heal.action;
      report.pending_updates = heal.pendingUpdates;
      report.webhook_last_error = heal.lastError;
      report.owner_id_valid = /^\d+$/.test(String(env.OWNER_ID || '').trim());
      report.channel_id_valid = /^(-?\d{4,}|@[A-Za-z0-9_]{4,32})$/.test(String(env.CHANNEL_ID || '').trim());
      return new Response(JSON.stringify(report, null, 2), {
        status: 200,
        headers: { 'content-type': 'application/json; charset=utf-8' },
      });
    }

    const panelCfg = getPanelPath(env);
    if (panelCfg.ok && (path === panelCfg.path || path.startsWith(panelCfg.path + '/'))) {

      const rawPath = url.pathname;
      const panelSub = path.slice(panelCfg.path.length) || '/';
      const isPanelApi = panelSub === '/api' || panelSub.startsWith('/api/');
      if (!isPanelApi && (rawPath !== path || path !== panelCfg.path)) {
        return new Response(null, {
          status: 301,
          headers: { location: panelCfg.path + (url.search || '') },
        });
      }
      return handlePanelRequest(env, request, url, path, panelCfg.path);
    }
    if (!panelCfg.ok) panelLogDisabledOnce(panelCfg.reason);

    if (path === '/') {
      return fakeBadGatewayPage();
    }

    return new Response('Not Found', { status: 404 });
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(
      runCron(env).catch((e) => {
        console.error('cron error:', e && e.message);
      })
    );
  },
};
