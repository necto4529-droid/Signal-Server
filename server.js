// ══════════════════════════════════════════════════════════════════════════════
// K-Chat signal server
// ------------------------------------------------------------------------------
// Транспорт: WebSocket (бинарный «маскированный» протокол, см. encodeMessage).
// Хранилище: SQLite (better-sqlite3), WAL.
//
// Безопасность (v2):
//  • Аутентификация по device-secret: при первом подключении клиент присылает
//    свой секрет, сервер хранит только SHA-256 от него. Повторный вход с другим
//    секретом невозможен → угнать peerId нельзя.
//  • Presence больше не рассылается всем: клиент подписывается только на свои
//    контакты (presence-subscribe), сервер отдаёт статусы лишь подписчикам.
//  • Метаданные файлов (имя, mime, подпись, превью) приходят с клиента уже
//    зашифрованными в поле name — сервер их не читает.
//  • Лимиты: размер кадра, размер очереди на получателя, TTL событий, лимит
//    соединений с IP, rate-limit, валидация id/размеров.
// ══════════════════════════════════════════════════════════════════════════════
'use strict';

const WebSocket = require('ws');
const http = require('http');
const Database = require('better-sqlite3');
const path = require('path');
const fs = require('fs');
const https = require('https');
const crypto = require('crypto');
const zlib = require('zlib');

// ─── Конфигурация ────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
const HEALTH_PORT = process.env.HEALTH_PORT || 8080;
const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'offline_queue.db');
const STATS_TOKEN = process.env.STATS_TOKEN || '';
const SELF_PING_URL = process.env.SELF_PING_URL || 'https://signal-server-aipd.onrender.com';
const SELF_PING_ENABLED = process.env.SELF_PING !== '0';

const MAX_PAYLOAD = Number(process.env.MAX_PAYLOAD || 8 * 1024 * 1024); // 8 МБ
const MAX_CONNS_PER_IP = Number(process.env.MAX_CONNS_PER_IP || 8);
const RATE_LIMIT_PER_SEC = Number(process.env.RATE_LIMIT || 30);
const EVENT_TTL_MS = Number(process.env.EVENT_TTL_DAYS || 30) * 24 * 60 * 60 * 1000;
const MAX_EVENTS_PER_USER = Number(process.env.MAX_EVENTS_PER_USER || 1000);
const FILE_TTL_MS = Number(process.env.FILE_TTL_DAYS || 7) * 24 * 60 * 60 * 1000;
const MAX_FILE_BYTES = Number(process.env.MAX_FILE_BYTES || 500 * 1024 * 1024);
const MAX_FILE_CHUNKS = Number(process.env.MAX_FILE_CHUNKS || 200000);
const MAX_CHUNKS_PER_MSG = 8;
const MAX_CHUNK_B64 = 1536 * 1024;
// Клиент передаёт сюда K1:<base64> с зашифрованными метаданными файла,
// а не только исходное имя. В метаданные может входить профиль с аватаром.
// 8 КБ было недостаточно для аватаров 480x480 и молча ломало весь upload.
const MAX_FILE_META_LEN = Number(process.env.MAX_FILE_META_LEN || 512 * 1024);
const MAX_GROUP_TITLE_LEN = Number(process.env.MAX_GROUP_TITLE_LEN || 200);
const MAX_GROUP_AVATAR_LEN = Number(process.env.MAX_GROUP_AVATAR_LEN || 512 * 1024);
const MAX_GROUP_FILE_META_LEN = Number(process.env.MAX_GROUP_FILE_META_LEN || 256 * 1024);
const MAX_GROUP_FILE_CAPTION_LEN = Number(process.env.MAX_GROUP_FILE_CAPTION_LEN || 16 * 1024);
const MAX_GROUP_MEMBERS = Number(process.env.MAX_GROUP_MEMBERS || 500);
// ─── Музыка в профиле ───────────────────────────────────────────
const MAX_PROFILE_TRACKS = Number(process.env.MAX_PROFILE_TRACKS || 10);
const MAX_PROFILE_TRACK_BYTES = Number(process.env.MAX_PROFILE_TRACK_BYTES || 15 * 1024 * 1024);
const MAX_PROFILE_MUSIC_BYTES = Number(process.env.MAX_PROFILE_MUSIC_BYTES || 60 * 1024 * 1024);
const MAX_PROFILE_MUSIC_TOTAL = Number(process.env.MAX_PROFILE_MUSIC_TOTAL || 600 * 1024 * 1024);
const PROFILE_TRACK_CHUNK_B64 = 300 * 1024;
const PROFILE_TRACK_GET_CHUNKS = 6;
const MAX_GROUP_MSG_ID_LEN = 200;
const MAX_GROUP_TOKEN_LEN = 256;
const RETRY_INTERVAL_MS = 30_000;
const PING_INTERVAL = 60_000;
const PONG_TIMEOUT = 40_000;

function cleanupProfileMusicOrphans() {
  try {
    const cutoff = Date.now() - 60 * 60 * 1000;
    db.prepare(`DELETE FROM profile_track_chunks WHERE (owner_id, track_id) IN (SELECT owner_id, track_id FROM profile_tracks WHERE ready=0 AND created_at<?)`).run(cutoff);
    db.prepare(`DELETE FROM profile_tracks WHERE ready=0 AND created_at<?`).run(cutoff);
  } catch (_e) {}
}
setInterval(cleanupProfileMusicOrphans, 15 * 60 * 1000).unref?.();

function serverAudit(event, details = {}) {
  try { console.log('[AUDIT]', JSON.stringify({ ts: new Date().toISOString(), event, ...details })); } catch (_) {}
}

const ID_RE = /^[a-z0-9][a-z0-9-]{2,39}$/;
const FILE_ID_RE = /^[A-Za-z0-9_-]{4,80}$/;
const GROUP_ID_RE = /^[a-z0-9][a-z0-9_-]{2,63}$/;
const PERMANENT_INVITE_EXPIRES = 253402300799000; // «вечная» ссылка группы
const GROUP_TOKEN_RE = /^[A-Za-z0-9_-]{32,256}$/;

// ─── SQLite ──────────────────────────────────────────────────────────────────
const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
db.pragma('synchronous = NORMAL');
db.pragma('cache_size = -16000');
db.pragma('temp_store = MEMORY');
db.pragma('mmap_size = 268435456');

db.exec(`
  CREATE TABLE IF NOT EXISTS users (
    id          TEXT PRIMARY KEY,
    secret_hash TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    last_seen   INTEGER NOT NULL,
    last_seen_visible INTEGER NOT NULL DEFAULT 0,
    public_key  TEXT DEFAULT NULL,
    key_version INTEGER NOT NULL DEFAULT 1
  );

  CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    recipient_id TEXT NOT NULL,
    type         TEXT NOT NULL,
    payload      TEXT NOT NULL,
    ref_id       TEXT,
    created_at   INTEGER NOT NULL,
    retry_count  INTEGER NOT NULL DEFAULT 0,
    last_retry   INTEGER NOT NULL DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_recipient ON events (recipient_id);
  CREATE INDEX IF NOT EXISTS idx_events_created ON events (created_at);

  CREATE TABLE IF NOT EXISTS file_headers (
    file_id      TEXT PRIMARY KEY,
    sender_id    TEXT NOT NULL,
    recipient_id TEXT NOT NULL,
    name         TEXT NOT NULL,
    size         INTEGER NOT NULL,
    mime_type    TEXT NOT NULL,
    total_chunks INTEGER NOT NULL,
    caption      TEXT DEFAULT '',
    thumb        TEXT DEFAULT '',
    ts           INTEGER NOT NULL,
    created_at   INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_file_headers_recipient ON file_headers (recipient_id);

  CREATE TABLE IF NOT EXISTS file_chunks (
    file_id     TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    data        TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    PRIMARY KEY (file_id, chunk_index)
  );
  CREATE INDEX IF NOT EXISTS idx_file_chunks_file ON file_chunks (file_id);

  CREATE TABLE IF NOT EXISTS profile_tracks (
    owner_id     TEXT NOT NULL,
    track_id     TEXT NOT NULL,
    pos          INTEGER NOT NULL DEFAULT 0,
    title        TEXT NOT NULL DEFAULT '',
    artist       TEXT NOT NULL DEFAULT '',
    duration     REAL NOT NULL DEFAULT 0,
    size         INTEGER NOT NULL,
    mime         TEXT NOT NULL,
    total_chunks INTEGER NOT NULL,
    ready        INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL,
    PRIMARY KEY (owner_id, track_id)
  );
  CREATE TABLE IF NOT EXISTS profile_track_chunks (
    owner_id    TEXT NOT NULL,
    track_id    TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    data        TEXT NOT NULL,
    PRIMARY KEY (owner_id, track_id, chunk_index)
  );

  CREATE TABLE IF NOT EXISTS push_deliveries (
    recipient_id TEXT NOT NULL,
    event_id     INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending',
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (recipient_id, event_id)
  );

  CREATE TABLE IF NOT EXISTS groups (
    group_id   TEXT PRIMARY KEY,
    owner_id   TEXT NOT NULL,
    title      TEXT NOT NULL,
    avatar     TEXT NOT NULL DEFAULT '',
    epoch      INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS group_members (
    group_id  TEXT NOT NULL,
    user_id   TEXT NOT NULL,
    role      TEXT NOT NULL,
    joined_at INTEGER NOT NULL,
    removed_at INTEGER,
    PRIMARY KEY (group_id, user_id)
  );
  CREATE INDEX IF NOT EXISTS idx_group_members_user ON group_members (user_id, removed_at);
  CREATE TABLE IF NOT EXISTS group_invites (
    token TEXT PRIMARY KEY,
    group_id TEXT NOT NULL,
    created_by TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    usage_limit INTEGER NOT NULL,
    uses INTEGER NOT NULL DEFAULT 0,
    require_approval INTEGER NOT NULL DEFAULT 0,
    revoked INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_group_invites_group ON group_invites (group_id);
  CREATE TABLE IF NOT EXISTS group_join_requests (
    token TEXT NOT NULL,
    group_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (token, user_id)
  );
  CREATE INDEX IF NOT EXISTS idx_group_join_requests_group ON group_join_requests (group_id, status);

  CREATE TABLE IF NOT EXISTS group_file_headers (
    file_id TEXT PRIMARY KEY, group_id TEXT NOT NULL, sender_id TEXT NOT NULL, msg_id TEXT NOT NULL,
    name TEXT NOT NULL, size INTEGER NOT NULL, mime_type TEXT NOT NULL, total_chunks INTEGER NOT NULL,
    caption TEXT DEFAULT '', kind TEXT DEFAULT 'file', ts INTEGER NOT NULL, created_at INTEGER NOT NULL,
    completed_at INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_group_file_headers_group ON group_file_headers (group_id, created_at);
  CREATE TABLE IF NOT EXISTS group_file_chunks (
    file_id TEXT NOT NULL, chunk_index INTEGER NOT NULL, data BLOB NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY (file_id, chunk_index)
  );
  CREATE INDEX IF NOT EXISTS idx_group_file_chunks_file ON group_file_chunks (file_id);
  CREATE TABLE IF NOT EXISTS group_file_events (
    group_id TEXT NOT NULL, file_id TEXT NOT NULL, recipient_id TEXT NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY (group_id, file_id, recipient_id)
  );
`);

// Миграции для существующих БД (колонки, добавленные после первого релиза).
for (const ddl of [
  `ALTER TABLE groups ADD COLUMN about TEXT NOT NULL DEFAULT ''`,
  `ALTER TABLE file_headers ADD COLUMN thumb TEXT DEFAULT ''`,
  `ALTER TABLE events ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE events ADD COLUMN last_retry INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE events ADD COLUMN ref_id TEXT`,
  `ALTER TABLE events ADD COLUMN delivered INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE users ADD COLUMN last_seen_visible INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE users ADD COLUMN public_key TEXT DEFAULT NULL`,
  `ALTER TABLE users ADD COLUMN key_version INTEGER NOT NULL DEFAULT 1`,
]) {
  try { db.exec(ddl); } catch (_e) { /* колонка уже есть */ }
}
// Индекс по ref_id создаётся после миграции: в старых БД колонки ещё нет.
db.exec(`CREATE INDEX IF NOT EXISTS idx_events_ref ON events (recipient_id, type, ref_id)`);

// ─── Подготовленные запросы ──────────────────────────────────────────────────
const stmtGetUser        = db.prepare(`SELECT * FROM users WHERE id=?`);
const stmtCreateUser     = db.prepare(`INSERT INTO users (id,secret_hash,created_at,last_seen,last_seen_visible) VALUES (?,?,?,?,?)`);
const stmtTouchUser      = db.prepare(`UPDATE users SET last_seen=? WHERE id=?`);
const stmtSetVisibility  = db.prepare(`UPDATE users SET last_seen_visible=? WHERE id=?`);
const stmtSetPublicKey   = db.prepare(`UPDATE users SET public_key=?, key_version=? WHERE id=?`);
const stmtGetPublicKey   = db.prepare(`SELECT id, public_key, key_version FROM users WHERE id=?`);

const stmtInsertEvent    = db.prepare(`INSERT INTO events (recipient_id,type,payload,ref_id,created_at) VALUES (?,?,?,?,?)`);
const stmtGetEvents      = db.prepare(`SELECT * FROM events WHERE recipient_id=? AND delivered=0 ORDER BY created_at ASC LIMIT 2000`);
const stmtGetEventsSince = db.prepare(`SELECT * FROM events WHERE recipient_id=? AND delivered=0 AND id>? ORDER BY id ASC LIMIT 2000`);
const stmtDeleteEvent    = db.prepare(`DELETE FROM events WHERE id=?`);
const stmtGetEventById   = db.prepare(`SELECT * FROM events WHERE id=?`);
const stmtCountEvents    = db.prepare(`SELECT COUNT(*) AS cnt FROM events WHERE recipient_id=?`);
const stmtDeleteOldest   = db.prepare(`
  DELETE FROM events WHERE id IN (
    SELECT id FROM events WHERE recipient_id=? ORDER BY id ASC LIMIT ?
  )
`);
const stmtFindDupEvent   = db.prepare(`SELECT id FROM events WHERE recipient_id=? AND type=? AND ref_id=? LIMIT 1`);
const stmtAckMsg         = db.prepare(`
  SELECT id, payload FROM events
  WHERE recipient_id=? AND type='incoming-msg' AND ref_id=? LIMIT 1
`);
const stmtGetPending     = db.prepare(`
  SELECT * FROM events WHERE recipient_id=? AND last_retry<? AND delivered=0
  ORDER BY created_at ASC LIMIT 50
`);
const stmtUpdateRetry    = db.prepare(`UPDATE events SET retry_count=retry_count+1, last_retry=? WHERE id=?`);
const stmtMarkDelivered  = db.prepare(`UPDATE events SET delivered=1 WHERE id=?`);
const stmtPendingUsers   = db.prepare(`SELECT DISTINCT recipient_id FROM events WHERE last_retry<? AND delivered=0`);
const stmtCleanupEvents  = db.prepare(`DELETE FROM events WHERE created_at<?`);
const stmtDeleteRefEvents= db.prepare(`DELETE FROM events WHERE recipient_id=? AND type='file-available' AND ref_id=?`);
const stmtClaimPush       = db.prepare(`INSERT OR IGNORE INTO push_deliveries (recipient_id,event_id,status,updated_at) VALUES (?,?,?,?)`);
const stmtMarkPushSent    = db.prepare(`UPDATE push_deliveries SET status='sent',updated_at=? WHERE recipient_id=? AND event_id=?`);
const stmtDeletePushClaim = db.prepare(`DELETE FROM push_deliveries WHERE recipient_id=? AND event_id=? AND status='pending'`);

const stmtInsertHeader   = db.prepare(`
  INSERT INTO file_headers
    (file_id, sender_id, recipient_id, name, size, mime_type, total_chunks, caption, thumb, ts, created_at)
  VALUES (?,?,?,?,?,?,?,?,?,?,?)
`);
const stmtInsertChunk    = db.prepare(`INSERT OR REPLACE INTO file_chunks (file_id,chunk_index,data,created_at) VALUES (?,?,?,?)`);
const stmtGetHeader      = db.prepare(`SELECT * FROM file_headers WHERE file_id=?`);
const stmtCountChunks    = db.prepare(`SELECT COUNT(*) AS cnt FROM file_chunks WHERE file_id=?`);
const stmtGetChunks      = db.prepare(`SELECT * FROM file_chunks WHERE file_id=? ORDER BY chunk_index ASC`);
const stmtGetReceived    = db.prepare(`SELECT chunk_index FROM file_chunks WHERE file_id=? ORDER BY chunk_index ASC`);
const stmtDeleteChunks   = db.prepare(`DELETE FROM file_chunks WHERE file_id=?`);
const stmtDeleteHeader   = db.prepare(`DELETE FROM file_headers WHERE file_id=?`);
const stmtPendingFiles   = db.prepare(`SELECT * FROM file_headers WHERE recipient_id=?`);
const stmtOldFiles       = db.prepare(`SELECT file_id FROM file_headers WHERE created_at<?`);
const stmtGroupFileHeader = db.prepare(`SELECT * FROM group_file_headers WHERE file_id=?`);
const stmtGroupFileCount = db.prepare(`SELECT COUNT(*) AS cnt FROM group_file_chunks WHERE file_id=?`);
const stmtGroupFileReceived = db.prepare(`SELECT chunk_index FROM group_file_chunks WHERE file_id=? ORDER BY chunk_index ASC`);
const stmtGroupFileDeleteChunks = db.prepare(`DELETE FROM group_file_chunks WHERE file_id=?`);
const stmtGroupFileDeleteHeader = db.prepare(`DELETE FROM group_file_headers WHERE file_id=?`);

// ─── Push (FCM + совместимость с OneSignal) ──────────────────────────────────
// Содержимое E2EE-сообщений никогда не передаётся в push. Уведомление содержит
// только общий текст «Новое сообщение в K-Chat», а само сообщение забирается
// клиентом из durable-очереди через WebSocket.
const pushFile = path.join(__dirname, 'push_subscriptions.json');
let pushSubs = {};
try { if (fs.existsSync(pushFile)) pushSubs = JSON.parse(fs.readFileSync(pushFile, 'utf8')); } catch (_e) { pushSubs = {}; }
const fcmFile = path.join(__dirname, 'fcm_subscriptions.json');
let fcmSubs = {};
try { if (fs.existsSync(fcmFile)) fcmSubs = JSON.parse(fs.readFileSync(fcmFile, 'utf8')); } catch (_e) { fcmSubs = {}; }

const ONESIGNAL_APP_ID = process.env.ONESIGNAL_APP_ID || 'c5b0ecd0-3e67-47a0-823d-771a7c4de3be';
const ONESIGNAL_KEY = process.env.ONESIGNAL_KEY || '';
const FCM_PROJECT_ID = process.env.FCM_PROJECT_ID || '';
const FCM_CLIENT_EMAIL = process.env.FCM_CLIENT_EMAIL || '';
const FCM_PRIVATE_KEY = (process.env.FCM_PRIVATE_KEY || '').replace(/\\n/g, '\n');
let fcmAccessToken = null;
let fcmAccessTokenExp = 0;

function base64url(value) {
  return Buffer.from(value).toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/g, '');
}

async function getFcmAccessToken() {
  if (!FCM_PROJECT_ID || !FCM_CLIENT_EMAIL || !FCM_PRIVATE_KEY) return null;
  if (fcmAccessToken && Date.now() < fcmAccessTokenExp - 60_000) return fcmAccessToken;
  const now = Math.floor(Date.now() / 1000);
  const header = base64url(JSON.stringify({ alg: 'RS256', typ: 'JWT' }));
  const claim = base64url(JSON.stringify({
    iss: FCM_CLIENT_EMAIL,
    scope: 'https://www.googleapis.com/auth/firebase.messaging',
    aud: 'https://oauth2.googleapis.com/token',
    iat: now,
    exp: now + 3600
  }));
  const unsigned = `${header}.${claim}`;
  const sign = crypto.createSign('RSA-SHA256');
  sign.update(unsigned);
  const assertion = `${unsigned}.${base64url(sign.sign(FCM_PRIVATE_KEY))}`;
  const response = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'urn:ietf:params:oauth:grant-type:jwt-bearer',
      assertion
    })
  });
  if (!response.ok) throw new Error(`FCM OAuth ${response.status}`);
  const data = await response.json();
  if (!data.access_token) throw new Error('FCM OAuth returned no access token');
  fcmAccessToken = data.access_token;
  fcmAccessTokenExp = Date.now() + Number(data.expires_in || 3600) * 1000;
  return fcmAccessToken;
}

function saveFcmSubscriptions() {
  try { fs.writeFileSync(fcmFile, JSON.stringify(fcmSubs)); } catch (e) { serverAudit('fcm_subscription_save_failed', { error: String(e.message || e) }); }
}

async function sendFcmPush(userId, eventId = null) {
  if (!FCM_PROJECT_ID || !FCM_CLIENT_EMAIL || !FCM_PRIVATE_KEY) return false;
  const devices = Array.isArray(fcmSubs[userId]) ? fcmSubs[userId] : [];
  if (!devices.length) return false;
  const accessToken = await getFcmAccessToken();
  const stale = new Set();
  let sentCount = 0;
  for (const device of devices) {
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        const response = await fetch(`https://fcm.googleapis.com/v1/projects/${encodeURIComponent(FCM_PROJECT_ID)}/messages:send`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${accessToken}` },
          body: JSON.stringify({ message: {
            token: device.token,
            notification: { title: 'K-Chat', body: 'Новое сообщение' },
            data: { kind: 'kchat-message', action: 'sync' },
            android: {
              priority: 'high',
              notification: {
                channel_id: 'kchat_messages_v3_sound1',
                sound: 'custom_sound_1'
              }
            }
          } })
        });
        if (response.ok) {
          serverAudit('fcm_sent', { userId, eventId: eventId || null, attempt });
          sentCount++;
          break;
        }
        const body = await response.text();
        if (/UNREGISTERED|NOT_FOUND|registration-token-not-registered/i.test(body)) {
          stale.add(device.token);
          serverAudit('fcm_send_failed', { userId, status: response.status, stale: true });
          break;
        }
        serverAudit('fcm_send_failed', { userId, status: response.status, attempt, retrying: attempt < 3 });
        if (attempt < 3) await new Promise(resolve => setTimeout(resolve, attempt * 1000));
      } catch (e) {
        serverAudit('fcm_send_error', { userId, attempt, retrying: attempt < 3, error: String(e.message || e) });
        if (attempt < 3) await new Promise(resolve => setTimeout(resolve, attempt * 1000));
      }
    }
  }
  if (stale.size) {
    fcmSubs[userId] = devices.filter(d => !stale.has(d.token));
    saveFcmSubscriptions();
  }
  return sentCount > 0;
}

const pendingCalls = new Map();
const callPairs = new Map(); // кто с кем сейчас разговаривает
function flushCalls(userId) {
  const peer = peers.get(userId);
  if (!peer) return;
  for (const call of pendingCalls.values()) if (call.to === userId) for (const m of call.msgs) send(peer, m);
}
async function sendCallPush(userId) {
  const devices = Array.isArray(fcmSubs[userId]) ? fcmSubs[userId] : [];
  if (!devices.length || !FCM_PROJECT_ID || !FCM_CLIENT_EMAIL || !FCM_PRIVATE_KEY) return;
  const accessToken = await getFcmAccessToken();
  for (const device of devices) {
    await fetch(`https://fcm.googleapis.com/v1/projects/${encodeURIComponent(FCM_PROJECT_ID)}/messages:send`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${accessToken}` },
      body: JSON.stringify({ message: { token: device.token, notification: { title: 'K-Chat', body: '📞 Входящий звонок' }, data: { kind: 'kchat-call' },
        android: { priority: 'high', ttl: '45s', notification: { channel_id: 'kchat_messages_v3_sound1', sound: 'custom_sound_1' } } } })
    });
  }
}

async function sendPush(userId, message, eventId = null) {
  const pushEventId = Number(eventId);
  if (!Number.isInteger(pushEventId) || pushEventId < 1) return;
  // Один и тот же durable event может повторно попасть в обработчик после
  // reconnect/delta-sync. SQLite-claim не даёт отправить второй push.
  const claimed = stmtClaimPush.run(userId, pushEventId, 'pending', Date.now()).changes > 0;
  if (!claimed) {
    serverAudit('push_duplicate_suppressed', { recipientId: userId, eventId: pushEventId });
    return;
  }
  // FCM является основным каналом. OneSignal используется только если FCM
  // ещё не настроен на сервере, чтобы не отправлять два уведомления подряд.
  if (FCM_PROJECT_ID && FCM_CLIENT_EMAIL && FCM_PRIVATE_KEY) {
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        const sent = await sendFcmPush(userId, pushEventId);
        if (sent) stmtMarkPushSent.run(Date.now(), userId, pushEventId);
        else stmtDeletePushClaim.run(userId, pushEventId);
        break;
      } catch (e) {
        serverAudit('fcm_push_error', { userId, attempt, retrying: attempt < 3, error: String(e.message || e) });
        if (attempt < 3) await new Promise(resolve => setTimeout(resolve, attempt * 1000));
        else stmtDeletePushClaim.run(userId, pushEventId);
      }
    }
    return;
  }
  if (!ONESIGNAL_KEY || !pushSubs[userId]) { stmtDeletePushClaim.run(userId, pushEventId); return; }
  try {
    const response = await fetch('https://api.onesignal.com/notifications', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Authorization': `Basic ${ONESIGNAL_KEY}` },
      body: JSON.stringify({
        app_id: ONESIGNAL_APP_ID,
        include_player_ids: [pushSubs[userId]],
        contents: { en: 'Новое сообщение' },
        headings: { en: 'K-Chat' }
      })
    });
    if (response.ok) stmtMarkPushSent.run(Date.now(), userId, pushEventId);
    else stmtDeletePushClaim.run(userId, pushEventId);
  } catch (_e) { stmtDeletePushClaim.run(userId, pushEventId); }
}

// Не отправляем push мгновенно при кратком переходе WebView в hidden.
// За это время приложение успевает прислать presence-show и получить durable-событие
// через WebSocket. Проверка event ещё раз исключает push для уже подтверждённого события.
function schedulePush(userId, message, eventId, delayMs = 2000) {
  const pushEventId = Number(eventId);
  if (!Number.isInteger(pushEventId) || pushEventId < 1) return;
  setTimeout(() => {
    const event = stmtGetEventById.get(pushEventId);
    if (!event || event.recipient_id !== userId) {
      serverAudit('push_suppressed_event_completed', { recipientId: userId, eventId: pushEventId });
      return;
    }
    const recipientWs = peers.get(userId);
    let senderId = '';
    try {
      const payload = JSON.parse(event.payload || '{}');
      senderId = String(payload.from || payload.senderId || '').toLowerCase();
    } catch (_e) {}
    const sameChat = recipientWs && recipientWs.readyState === WebSocket.OPEN &&
      !recipientWs._hidden && senderId && recipientWs._activePeerId === senderId;
    if (sameChat) {
      serverAudit('push_suppressed_active_chat', { recipientId: userId, eventId: pushEventId, peerId: senderId });
      return;
    }
    if (event.delivered && (!recipientWs || recipientWs.readyState !== WebSocket.OPEN || recipientWs._hidden)) {
      serverAudit('push_suppressed_event_completed', { recipientId: userId, eventId: pushEventId });
      return;
    }
    sendPush(userId, message, pushEventId);
  }, delayMs);
}

function isSilentIncomingEvent(ev) {
  if (!ev || ev.type !== 'incoming-msg') return false;
  try {
    const payload = JSON.parse(ev.payload || '{}');
    return payload.silentPush === true || String(payload.msgId || '').startsWith('profile-sync-');
  } catch (_e) { return false; }
}

// ─── Бинарный протокол (маскировка трафика) ──────────────────────────────────
const MAGIC_BYTE = 0x4B; // 'K'

function encodeMessage(obj) {
  const data = Buffer.from(JSON.stringify(obj), 'utf8');
  const keyLen = 4 + Math.floor(Math.random() * 8);
  const key = crypto.randomBytes(keyLen);
  const buffer = Buffer.alloc(2 + keyLen + data.length);
  buffer[0] = MAGIC_BYTE;
  buffer[1] = keyLen;
  key.copy(buffer, 2);
  for (let i = 0; i < data.length; i++) buffer[2 + keyLen + i] = data[i] ^ key[i % keyLen];
  return buffer;
}

function decodeMessage(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 2 || buffer[0] !== MAGIC_BYTE) return null;
  const keyLen = buffer[1];
  if (buffer.length < 2 + keyLen) return null;
  const key = buffer.subarray(2, 2 + keyLen);
  const encrypted = buffer.subarray(2 + keyLen);
  const data = Buffer.alloc(encrypted.length);
  for (let i = 0; i < encrypted.length; i++) data[i] = encrypted[i] ^ key[i % keyLen];
  try { return JSON.parse(data.toString('utf8')); } catch (_e) { return null; }
}

// ─── Состояние ───────────────────────────────────────────────────────────────
const wss = new WebSocket.Server({
  port: PORT,
  maxPayload: MAX_PAYLOAD,
  perMessageDeflate: {
    zlibDeflateOptions: { level: 3 },
    zlibInflateOptions: { chunkSize: 16 * 1024 },
    clientNoContextTakeover: true,
    serverNoContextTakeover: true,
    threshold: 128
  }
});

const peers = new Map();            // peerId -> ws
const presenceSubs = new Map();     // ws -> Set(peerId)
const activeFetchers = new Map();   // fileId -> Set(ws)
const rateLimits = new Map();       // ws -> {count,start}
const ipConnections = new Map();    // ip -> Set(ws)

function clientIp(req) {
  const fwd = req.headers['x-forwarded-for'];
  if (typeof fwd === 'string' && fwd.length) return fwd.split(',')[0].trim();
  return (req.socket && req.socket.remoteAddress) || 'unknown';
}

// ─── Отправка / presence ─────────────────────────────────────────────────────
function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(encodeMessage(obj)); } catch (_e) { /* сокет умирает */ }
  }
}

function isUserOnline(id) {
  const w = peers.get(id);
  return !!w && !w._hidden;
}

// Единый формат presence: серверное время последнего выхода + серверное «сейчас».
// Клиент считает возраст по серверным часам, поэтому расхождение часов
// телефона и сервера больше не даёт «24 минуты → 40 минут».
function presencePayload(peerId, isOnline, at) {
  const now = at || Date.now();
  const row = stmtGetUser.get(peerId);
  const lastSeen = isOnline ? now : (row ? row.last_seen : now);
  const visible = !!(row && row.last_seen_visible);
  return { type: 'presence', peerId, online: !!isOnline, lastSeen: visible ? lastSeen : null, now };
}

function presenceReply(peerId) {
  const online = isUserOnline(peerId);
  const p = presencePayload(peerId, online);
  return { type: 'presence-reply', target: peerId, online: p.online, lastSeen: p.lastSeen, now: p.now };
}

function notifyPresence(peerId, isOnline, at) {
  const payload = presencePayload(peerId, isOnline, at);
  for (const [ws, subs] of presenceSubs) {
    if (subs.has(peerId)) send(ws, payload);
  }
}

// ─── Rate limit ──────────────────────────────────────────────────────────────
function checkRateLimit(ws) {
  const now = Date.now();
  let entry = rateLimits.get(ws);
  if (!entry) { rateLimits.set(ws, { count: 1, start: now }); return true; }
  if (now - entry.start > 1000) { entry.count = 1; entry.start = now; return true; }
  if (entry.count >= RATE_LIMIT_PER_SEC) return false;
  entry.count++;
  return true;
}

setInterval(() => {
  const now = Date.now();
  for (const [ws, entry] of rateLimits) if (now - entry.start > 5000) rateLimits.delete(ws);
}, 10_000);

// ─── Очередь событий ─────────────────────────────────────────────────────────
function enqueueEvent(recipientId, type, payload, refId) {
  if (refId) {
    const dup = stmtFindDupEvent.get(recipientId, type, refId);
    if (dup) return dup.id;
  }
  const cnt = stmtCountEvents.get(recipientId).cnt;
  if (cnt >= MAX_EVENTS_PER_USER) {
    const toDrop = Math.max(1, Math.floor(MAX_EVENTS_PER_USER * 0.1));
    stmtDeleteOldest.run(recipientId, toDrop);
    console.warn(`[Queue] ${recipientId}: limit reached, dropped ${toDrop} oldest events`);
  }
  const eventId = Number(stmtInsertEvent.run(recipientId, type, JSON.stringify(payload), refId || null, Date.now()).lastInsertRowid);
  serverAudit('event_enqueued', { eventId, recipientId, type, refId: refId || null });
  return eventId;
}

function flushEventsToUser(userId, ws) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  const now = Date.now();
  const events = stmtGetEvents.all(userId);
  for (const ev of events) {
    try {
      send(ws, { type: ev.type, ...JSON.parse(ev.payload), eventId: ev.id });
      stmtUpdateRetry.run(now, ev.id);
      serverAudit('event_sent', { eventId: ev.id, recipientId: userId, type: ev.type, retryCount: ev.retry_count });
    } catch (e) {
      console.error('[Flush] event error', ev.id, e.message);
    }
  }
}

// Повторная доставка онлайн-пользователям (гарантированная доставка).
setInterval(() => {
  const now = Date.now();
  const cutoff = now - RETRY_INTERVAL_MS;
  for (const { recipient_id } of stmtPendingUsers.all(cutoff)) {
    const userWs = peers.get(recipient_id);
    if (!userWs || userWs.readyState !== WebSocket.OPEN) continue;
    const events = stmtGetPending.all(recipient_id, cutoff);
    for (const ev of events) {
      try {
        if (userWs._hidden) {
          if (ev.type === 'incoming-msg' && !isSilentIncomingEvent(ev)) schedulePush(recipient_id, '💬 K-Chat', ev.id);
          else if (ev.type === 'file-available') schedulePush(recipient_id, '📎 Файл', ev.id);
          continue;
        }
        send(userWs, { type: ev.type, ...JSON.parse(ev.payload), eventId: ev.id });
        stmtUpdateRetry.run(now, ev.id);
        serverAudit('event_sent', { eventId: ev.id, recipientId: recipient_id, type: ev.type, retryCount: ev.retry_count });
      } catch (e) {
        console.error('[Retry] event error', ev.id, e.message);
      }
    }
  }
}, RETRY_INTERVAL_MS);

// ─── Очистка ─────────────────────────────────────────────────────────────────
function cleanupOldEvents() {
  const deleted = stmtCleanupEvents.run(Date.now() - EVENT_TTL_MS).changes;
  if (deleted) console.log(`[Cleanup] removed ${deleted} expired events`);
}

function cleanupOldFiles() {
  const cutoff = Date.now() - FILE_TTL_MS;
  const old = stmtOldFiles.all(cutoff);
  const oldGroup = db.prepare(`SELECT file_id FROM group_file_headers WHERE created_at<?`).all(cutoff);
  for (const { file_id } of old) {
    stmtDeleteChunks.run(file_id);
    stmtDeleteHeader.run(file_id);
    db.prepare(`DELETE FROM events WHERE type='file-available' AND ref_id=?`).run(file_id);
  }
  for (const { file_id } of oldGroup) {
    stmtGroupFileDeleteChunks.run(file_id);
    stmtGroupFileDeleteHeader.run(file_id);
    db.prepare(`DELETE FROM group_file_events WHERE file_id=?`).run(file_id);
    db.prepare(`DELETE FROM events WHERE type IN ('group-file-available','file-available') AND ref_id LIKE ?`).run(`group-file:${file_id}:%`);
  }
  if (old.length || oldGroup.length) console.log(`[Cleanup] removed ${old.length} personal and ${oldGroup.length} group files`);
}

setInterval(cleanupOldEvents, 60 * 60 * 1000);
setInterval(cleanupOldFiles, 60 * 60 * 1000);
cleanupOldEvents();
cleanupOldFiles();

// ─── Аутентификация ──────────────────────────────────────────────────────────
const sha256 = (s) => crypto.createHash('sha256').update(s, 'utf8').digest('hex');

function safeEqualHex(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string' || a.length !== b.length) return false;
  try { return crypto.timingSafeEqual(Buffer.from(a, 'hex'), Buffer.from(b, 'hex')); }
  catch (_e) { return false; }
}

// Возвращает peerId при успехе, null при отказе.
function authenticate(data) {
  const id = String(data.peerId || data.id || '').toLowerCase().trim();
  if (!ID_RE.test(id)) return { ok: false, reason: 'bad-id' };
  const secret = typeof data.secret === 'string' ? data.secret : '';
  if (secret.length < 16 || secret.length > 256) return { ok: false, reason: 'bad-secret' };

  const hash = sha256(secret);
  const now = Date.now();
  const hasVis = typeof data.lastSeenVisible === 'boolean';
  const vis = data.lastSeenVisible === true ? 1 : 0;
  const row = stmtGetUser.get(id);
  if (!row) {
    stmtCreateUser.run(id, hash, now, now, vis);
    return { ok: true, id, isNew: true };
  }
  if (!safeEqualHex(row.secret_hash, hash)) return { ok: false, reason: 'secret-mismatch' };
  stmtTouchUser.run(now, id);
  if (hasVis) stmtSetVisibility.run(vis, id);
  return { ok: true, id, isNew: false };
}

function validGroupId(value) { return typeof value === 'string' && GROUP_ID_RE.test(value); }
function validGroupToken(value) { return typeof value === 'string' && GROUP_TOKEN_RE.test(value); }
function activeGroupMember(groupId, userId) {
  return db.prepare(`SELECT * FROM group_members WHERE group_id=? AND user_id=? AND removed_at IS NULL`).get(groupId, userId);
}
function groupAdmin(groupId, userId) {
  const member = activeGroupMember(groupId, userId);
  return member && (member.role === 'admin' || member.role === 'owner') ? member : null;
}
function groupControl(ws, userId, type, payload = {}, refId = null) {
  const eventId = enqueueEvent(userId, type, payload, refId);
  send(ws, { type, ...payload, eventId });
  stmtUpdateRetry.run(Date.now(), eventId);
  return eventId;
}
// Постоянная ссылка группы: ОДНА на всю группу, одинаковая для всех участников.
function permanentInvite(groupId, createdBy) {
  const row = db.prepare(`SELECT * FROM group_invites WHERE group_id=? AND revoked=0 AND expires_at>=? AND usage_limit=0 AND require_approval=0 ORDER BY created_at DESC LIMIT 1`)
    .get(groupId, PERMANENT_INVITE_EXPIRES);
  if (row) return row.token;
  const token = base64url(crypto.randomBytes(48));
  db.prepare(`INSERT INTO group_invites (token,group_id,created_by,expires_at,usage_limit,uses,require_approval,revoked,created_at) VALUES (?,?,?,?,0,0,0,0,?)`)
    .run(token, groupId, createdBy, PERMANENT_INVITE_EXPIRES, Date.now());
  return token;
}
function groupMemberIds(groupId) {
  return db.prepare(`SELECT user_id FROM group_members WHERE group_id=? AND removed_at IS NULL ORDER BY joined_at ASC`).all(groupId).map(r => r.user_id);
}
function groupSnapshot(groupId) {
  const g = db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(groupId);
  return g ? { group: sanitizedGroup(g), members: db.prepare(`SELECT user_id AS userId, role, joined_at AS joinedAt FROM group_members WHERE group_id=? AND removed_at IS NULL ORDER BY joined_at ASC`).all(groupId) } : null;
}
// Рассылаем актуальный список участников всем (онлайн — сразу, офлайн — durable-событием).
function broadcastGroupMembers(groupId, extraUserIds = []) {
  const snap = groupSnapshot(groupId); if (!snap) return;
  const targets = new Set([...snap.members.map(m => m.userId), ...extraUserIds]);
  for (const uid of targets) {
    groupControl(peers.get(uid), uid, 'group-members', { groupId, group: snap.group, members: snap.members }, `group-members:${groupId}:${uid}:${Date.now()}`);
  }
}
function groupError(ws, reason, requestId = null) {
  send(ws, { type: 'group-error', reason, ...(requestId ? { requestId } : {}) });
}
function sanitizedGroup(group) {
  if (!group) return null;
  return {
    groupId: group.group_id, ownerId: group.owner_id, title: group.title, about: group.about || '',
    avatar: group.avatar || '', epoch: group.epoch,
    createdAt: group.created_at, updatedAt: group.updated_at
  };
}
function groupInviteRow(token) {
  return db.prepare(`SELECT * FROM group_invites WHERE token=?`).get(token);
}
function validInvite(invite) {
  return !!invite && !invite.revoked && invite.expires_at > Date.now() &&
    (invite.usage_limit <= 0 || invite.uses < invite.usage_limit);
}

// ─── Файлы ───────────────────────────────────────────────────────────────────
const chunkQueues = new Map();
function enqueueChunkWrite(fileId, writeFn) {
  if (!chunkQueues.has(fileId)) chunkQueues.set(fileId, Promise.resolve());
  const promise = chunkQueues.get(fileId).then(writeFn);
  chunkQueues.set(fileId, promise);
  promise.finally(() => { if (chunkQueues.get(fileId) === promise) chunkQueues.delete(fileId); });
  return promise;
}

function fileAvailablePayload(header, chunksReady) {
  return {
    fileId: header.file_id,
    senderId: header.sender_id,
    name: header.name,
    size: header.size,
    mimeType: header.mime_type,
    totalChunks: header.total_chunks,
    caption: header.caption || '',
    thumb: '',
    ts: header.ts,
    chunksReady
  };
}

function notifyFileAvailable(header, receivedCount) {
  const payload = fileAvailablePayload(header, receivedCount);
  stmtDeleteRefEvents.run(header.recipient_id, header.file_id);
  const eventId = enqueueEvent(header.recipient_id, 'file-available', payload, header.file_id);
  const recipientWs = peers.get(header.recipient_id);
  if (recipientWs && recipientWs.readyState === WebSocket.OPEN && !recipientWs._hidden) {
    send(recipientWs, { type: 'file-available', ...payload, eventId });
    stmtUpdateRetry.run(Date.now(), eventId);
  } else {
    schedulePush(header.recipient_id, '📎 Файл', eventId);
  }
}

// ─── Соединения ──────────────────────────────────────────────────────────────
wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  if (!ipConnections.has(ip)) ipConnections.set(ip, new Set());
  const forIp = ipConnections.get(ip);
  if (forIp.size >= MAX_CONNS_PER_IP) {
    console.warn(`[WARN] Too many connections from ${ip}`);
    try { ws.close(4029, 'Too many connections'); } catch (_e) {}
    return;
  }
  forIp.add(ws);

  ws._socket.setTimeout(0);
  ws._socket.setNoDelay(true);
  ws._socket.setKeepAlive(true, 15_000);

  presenceSubs.set(ws, new Set());

  let myId = null;
  let authTimer = setTimeout(() => { if (!myId) { console.warn(`[Auth] timeout from ${ip}`); try { ws.close(4003, 'Authentication timeout'); } catch (_e) {} } }, 15_000);
  let _pingTimer = null;
  let _pongTimer = null;

  function schedulePing() {
    _pingTimer = setTimeout(() => {
      if (ws.readyState !== WebSocket.OPEN) return;
      try { ws.ping(); } catch (_e) {}
      _pongTimer = setTimeout(() => {
        console.log(`[Ping] no pong for ${myId || '-'}, terminating`);
        try { ws.terminate(); } catch (_e) {}
      }, PONG_TIMEOUT);
    }, PING_INTERVAL);
  }
  ws.on('pong', () => {
    if (_pongTimer) clearTimeout(_pongTimer);
    _pongTimer = null;
    schedulePing();
  });
  schedulePing();

  const processedRequests = new Set();

  ws.on('message', async (raw) => {
    // Голос звонка: пересылаем только собеседнику по принятому звонку, свой лимит, без сохранения
    let a = null;
    if (Buffer.isBuffer(raw) && raw.length < 8000) { try { a = decodeMessage(raw); } catch (_e) {} }
    if (a && a.type === 'call-audio') {
      const now = Date.now();
      if (!ws.audioAt || now - ws.audioAt > 1000) { ws.audioAt = now; ws.audioCount = 0; }
      if (++ws.audioCount > 30) return;
      try {
        const target = String(a.target || '').toLowerCase();
        const peer = callPairs.get(myId) === target && peers.get(target);
        if (peer && peer.bufferedAmount < 64000) send(peer, { type: 'call-audio', from: myId, callId: a.callId, payload: a.payload });
      } catch (_e) {}
      return;
    }
    if (!checkRateLimit(ws)) { try { ws.close(4001, 'Rate limit exceeded'); } catch (_e) {} return; }

    let data;
    if (Buffer.isBuffer(raw)) data = decodeMessage(raw);
    else { try { data = JSON.parse(raw); } catch (_e) { return; } }
    if (!data || typeof data !== 'object') return;

    if (data.requestId) {
      if (processedRequests.has(data.requestId)) return;
      processedRequests.add(data.requestId);
      if (processedRequests.size > 500) processedRequests.delete(processedRequests.values().next().value);
    }

    if (data.type === 'ping') { send(ws, { type: 'pong' }); return; }

    // ── Аутентификация ──────────────────────────────────────────────────────
    if (data.type === 'auth' || data.type === 'register') {
      if (myId) { send(ws, { type: 'auth-failed', reason: 'already-authenticated' }); return; }
      const result = authenticate(data);
      if (!result.ok) {
        console.warn(`[Auth] rejected from ${ip}: ${result.reason}`);
        send(ws, { type: 'auth-failed', reason: result.reason });
        setTimeout(() => { try { ws.close(4003, 'Authentication failed'); } catch (_e) {} }, 100);
        return;
      }
      const old = peers.get(result.id);
      if (old && old !== ws) {
        try { old.close(1000, 'New session started'); } catch (_e) {}
      }
      myId = result.id;
      clearTimeout(authTimer); authTimer = null;
      ws._hidden = false;
      ws._hiddenAt = null;
      ws._activePeerId = null;
      peers.set(myId, ws);
      send(ws, { type: 'registered', isNew: !!result.isNew });
      { const callee = myId; setTimeout(() => flushCalls(callee), 1500); }
      notifyPresence(myId, true);

      flushEventsToUser(myId, ws);

      // Файлы, которые ещё грузятся и по которым нет события в очереди.
      for (const h of stmtPendingFiles.all(myId)) {
        const cnt = stmtCountChunks.get(h.file_id);
        if (!cnt || cnt.cnt < 1) continue;
        const inQueue = stmtFindDupEvent.get(myId, 'file-available', h.file_id);
        if (inQueue) continue;
        send(ws, { type: 'file-available', ...fileAvailablePayload(h, cnt.cnt) });
      }
      return;
    }

    if (!myId) { send(ws, { type: 'error', msg: 'not-authenticated' }); return; }

    if (data.type === 'publish-public-key') {
      const publicKey = String(data.publicKey || '');
      const version = Number.isInteger(data.keyVersion) ? data.keyVersion : 1;
      // ECDH P-256 uncompressed public key is exactly 65 bytes, base64 is 88 chars.
      let valid = false;
      try { const raw = Buffer.from(publicKey, 'base64'); valid = raw.length === 65 && raw[0] === 4; } catch (_) {}
      if (!valid || version < 1 || version > 1000) { send(ws, { type: 'public-key-rejected', reason: 'invalid-public-key' }); return; }
      stmtSetPublicKey.run(publicKey, version, myId);
      send(ws, { type: 'public-key-published', keyVersion: version });
      return;
    }

    if (data.type === 'get-public-key') {
      const target = String(data.peerId || data.target || '').toLowerCase().trim();
      if (!ID_RE.test(target)) { send(ws, { type: 'public-key', requestId: data.requestId || null, peerId: target, publicKey: null, keyVersion: null, reason: 'bad-target' }); return; }
      const row = stmtGetPublicKey.get(target);
      send(ws, { type: 'public-key', requestId: data.requestId || null, peerId: target, publicKey: row?.public_key || null, keyVersion: row?.key_version || null });
      return;
    }

    // ── Push-подписка ───────────────────────────────────────────────────────
    if (data.type === 'register-push') {
      if (!data.playerId || typeof data.playerId !== 'string') return;
      pushSubs[myId] = String(data.playerId).slice(0, 200);
      try { fs.writeFileSync(pushFile, JSON.stringify(pushSubs)); } catch (_e) {}
      return;
    }

    if (data.type === 'register-fcm') {
      const token = String(data.token || '').trim();
      if (token.length < 20 || token.length > 4096) {
        serverAudit('fcm_registration_rejected', { userId: myId, reason: 'invalid-token' });
        return;
      }
      const current = Array.isArray(fcmSubs[myId]) ? fcmSubs[myId] : [];
      const deviceId = String(data.deviceId || '').trim().slice(0, 100);
      const next = current.filter(x => x && x.token !== token && (!deviceId || !x.deviceId || x.deviceId !== deviceId));
      next.unshift({ token, deviceId, platform: String(data.platform || 'android').slice(0, 20), updatedAt: Date.now() });
      fcmSubs[myId] = next.slice(0, 5);
      saveFcmSubscriptions();
      serverAudit('fcm_registered', { userId: myId, devices: fcmSubs[myId].length });
      send(ws, { type: 'fcm-registered' });
      return;
    }

    if (data.type === 'unregister-fcm') {
      const token = String(data.token || '').trim();
      const deviceId = String(data.deviceId || '').trim().slice(0, 100);
      const current = Array.isArray(fcmSubs[myId]) ? fcmSubs[myId] : [];
      const next = current.filter(x => x && (!deviceId || x.deviceId !== deviceId) && (!token || x.token !== token));
      if (next.length) fcmSubs[myId] = next;
      else delete fcmSubs[myId];
      saveFcmSubscriptions();
      serverAudit('fcm_unregistered', { userId: myId, devices: next.length });
      return;
    }

    // ── Presence ────────────────────────────────────────────────────────────
    if (data.type === 'presence-visibility') {
      // Пользователь разрешил/запретил показывать его «был в сети».
      stmtSetVisibility.run(data.visible === true ? 1 : 0, myId);
      return;
    }

    if (data.type === 'presence-hide') {
      // Приложение свёрнуто/закрыто: фиксируем точное серверное время выхода
      // сразу, не дожидаясь, пока WebView закроет сокет (это до минуты).
      if (myId) {
        const now = Date.now();
        ws._hidden = true;
        ws._hiddenAt = now;
        ws._activePeerId = null;
        stmtTouchUser.run(now, myId);
        notifyPresence(myId, false, now);
      }
      return;
    }

    if (data.type === 'presence-show') {
      if (myId) {
        const now = Date.now();
        ws._hidden = false;
        ws._hiddenAt = null;
        stmtTouchUser.run(now, myId);
        notifyPresence(myId, true, now);
      }
      return;
    }

    if (data.type === 'active-chat') {
      const peerId = data.peerId == null ? '' : String(data.peerId).toLowerCase().trim();
      ws._activePeerId = ID_RE.test(peerId) && peerId !== myId ? peerId : null;
      return;
    }

    if (data.type === 'presence-subscribe') {
      const ids = Array.isArray(data.ids) ? data.ids : [];
      const subs = new Set();
      for (const rawId of ids.slice(0, 500)) {
        const id = String(rawId || '').toLowerCase();
        if (ID_RE.test(id)) subs.add(id);
      }
      presenceSubs.set(ws, subs);
      for (const id of subs) {
        if (id === myId) continue;
        send(ws, presenceReply(id));
      }
      return;
    }

    if (data.type === 'query-presence') {
      const target = String(data.target || '').toLowerCase();
      if (!ID_RE.test(target)) return;
      send(ws, presenceReply(target));
      return;
    }

    // ── Delta-sync ──────────────────────────────────────────────────────────
    if (data.type === 'delta-sync') {
      const sinceId = Number.isInteger(data.sinceId) ? data.sinceId : 0;
      const rows = stmtGetEventsSince.all(myId, sinceId);
      for (const r of rows) {
        send(ws, { type: r.type, ...JSON.parse(r.payload), eventId: r.id });
        stmtUpdateRetry.run(Date.now(), r.id);
      }
      return;
    }

    // ── Статус файла ────────────────────────────────────────────────────────
    if (data.type === 'get-file-status') {
      const header = stmtGetHeader.get(String(data.fileId || ''));
      if (!header) { send(ws, { type: 'file-status', fileId: data.fileId, exists: false }); return; }
      if (header.recipient_id !== myId && header.sender_id !== myId) {
        send(ws, { type: 'file-status', fileId: data.fileId, exists: false });
        return;
      }
      const received = stmtGetReceived.all(data.fileId).map((r) => r.chunk_index);
      send(ws, {
        type: 'file-status', fileId: data.fileId, exists: true,
        receivedChunks: received, totalChunks: header.total_chunks
      });
      return;
    }

    // ── Файловый протокол ───────────────────────────────────────────────────
    if (data.type === 'store-file-header') {
      const fileId = String(data.fileId || '');
      const recipient = String(data.recipientId || '').toLowerCase();
      const name = String(data.name || '');
      const size = Number(data.size);
      const totalChunks = Number(data.totalChunks);
      const mimeType = String(data.mimeType || 'application/octet-stream').slice(0, 120);
      if (!FILE_ID_RE.test(fileId) || !ID_RE.test(recipient)) {
        send(ws, { type: 'file-header-rejected', fileId, reason: 'bad-file-id-or-recipient' });
        return;
      }
      if (!name || name.length > MAX_FILE_META_LEN) {
        serverAudit('file_header_rejected', { fileId, from: myId, reason: 'file-meta-too-large', length: name.length, limit: MAX_FILE_META_LEN });
        send(ws, { type: 'file-header-rejected', fileId, reason: 'file-meta-too-large' });
        return;
      }
      if (!Number.isFinite(size) || size < 0 || size > MAX_FILE_BYTES) {
        send(ws, { type: 'file-header-rejected', fileId, reason: 'file-too-large' });
        return;
      }
      if (!Number.isInteger(totalChunks) || totalChunks < 1 || totalChunks > MAX_FILE_CHUNKS) {
        send(ws, { type: 'file-header-rejected', fileId, reason: 'bad-total-chunks' });
        return;
      }

      try {
        stmtInsertHeader.run(
          fileId, myId, recipient, name, size, mimeType, totalChunks,
          '', '', Number(data.ts) || Date.now(), Date.now()
        );
      } catch (_e) {
        const existing = stmtGetHeader.get(fileId);
        if (!existing || existing.sender_id !== myId || existing.recipient_id !== recipient || existing.size !== size || existing.total_chunks !== totalChunks) {
          serverAudit('file_header_rejected', { fileId, from: myId, reason: 'file-id-conflict' });
          send(ws, { type: 'file-header-rejected', fileId, reason: 'file-id-conflict' });
          return;
        }
      }
      send(ws, { type: 'store-file-header-ack', fileId });
      return;
    }

    if (data.type === 'store-chunks') {
      const fileId = String(data.fileId || '');
      const chunks = data.chunks;
      if (!Array.isArray(chunks) || !chunks.length || chunks.length > MAX_CHUNKS_PER_MSG) return;
      const header = stmtGetHeader.get(fileId);
      if (!header || header.sender_id !== myId) return;

      const clean = [];
      for (const chunk of chunks) {
        const index = Number(chunk && chunk.index);
        const payload = chunk && chunk.data;
        if (!Number.isInteger(index) || index < 0 || index >= header.total_chunks) continue;
        if (typeof payload !== 'string' || !payload.length || payload.length > MAX_CHUNK_B64) continue;
        clean.push({ index, data: payload });
      }
      if (!clean.length) return;

      await enqueueChunkWrite(fileId, async () => {
        const tx = db.transaction((rows) => {
          // BLOB вместо base64-текста: экономит ~25% места и ускоряет чтение.
          for (const row of rows) stmtInsertChunk.run(fileId, row.index, Buffer.from(row.data, 'base64'), Date.now());
        });
        tx(clean);
      });

      const cnt = stmtCountChunks.get(fileId);
      const receivedCount = cnt ? cnt.cnt : 0;

      if (receivedCount < header.total_chunks) {
        const recipientWs = peers.get(header.recipient_id);
        if (recipientWs && recipientWs.readyState === WebSocket.OPEN) {
          send(recipientWs, {
            type: 'file-chunks-update', fileId,
            chunksReady: receivedCount, totalChunks: header.total_chunks
          });
        }
        send(ws, { type: 'store-chunks-ack', fileId, receivedCount });
      } else {
        notifyFileAvailable(header, receivedCount);
        send(ws, { type: 'file-upload-complete', fileId });
      }
      return;
    }

    if (data.type === 'fetch-file') {
      const fileId = String(data.fileId || '');
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const fromIndex = Number.isInteger(data.fromIndex) ? Math.max(0, data.fromIndex) : 0;
      const limit = Number.isInteger(data.limit) ? Math.max(1, Math.min(16, data.limit)) : 8;
      // Группы используют отдельное хранилище и отдельную проверку членства,
      // но формат выдачи оставляем тем же, что и в личном чате. Это позволяет
      // клиентскому download pipeline работать одинаково, не открывая доступ
      // к файлу пользователю вне группы.
      if (groupId) {
        const header = stmtGroupFileHeader.get(fileId);
        if (!header || header.group_id !== groupId || !header.completed_at || !activeGroupMember(groupId, myId)) {
          serverAudit('group_file_fetch_rejected', { fileId, groupId, userId: myId, reason: !header ? 'not-found' : 'access-denied' });
          send(ws, { type: 'file-fetch-error', groupId, fileId, msg: 'Access denied or file not found' });
          return;
        }
        const rows = db.prepare(
          `SELECT chunk_index, data FROM group_file_chunks WHERE file_id=? AND chunk_index>=? ORDER BY chunk_index ASC LIMIT ?`
        ).all(fileId, fromIndex, limit);
        const cnt = stmtGroupFileCount.get(fileId);
        const chunksReady = cnt ? cnt.cnt : 0;
        send(ws, {
          type: 'file-data-header', fileId, groupId,
          senderId: header.sender_id, name: header.name, size: header.size,
          mimeType: header.mime_type, totalChunks: header.total_chunks,
          caption: header.caption || '', thumb: '', ts: header.ts,
          fromIndex, chunksReady
        });
        let lastIndex = fromIndex - 1;
        for (const chunk of rows) {
          const raw = chunk.data;
          const b64 = Buffer.isBuffer(raw)
            ? raw.toString('base64')
            : (raw instanceof Uint8Array
              ? Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString('base64')
              : String(raw || ''));
          send(ws, { type: 'file-data-chunk', fileId, groupId, index: chunk.chunk_index, total: header.total_chunks, data: b64 });
          lastIndex = chunk.chunk_index;
        }
        const nextIndex = rows.length ? lastIndex + 1 : fromIndex;
        serverAudit('group_file_fetch_served', { fileId, groupId, userId: myId, fromIndex, sent: rows.length, nextIndex, totalChunks: header.total_chunks, chunksReady });
        send(ws, {
          type: 'file-data-end', fileId, groupId, nextIndex,
          totalChunks: header.total_chunks, chunksReady,
          done: nextIndex >= header.total_chunks
        });
        return;
      }
      const header = stmtGetHeader.get(fileId);
      if (!header) { send(ws, { type: 'file-fetch-error', fileId, msg: 'File not found' }); return; }
      if (header.recipient_id !== myId) { send(ws, { type: 'file-fetch-error', fileId, msg: 'Access denied' }); return; }

      // Оконная отдача: ровно limit чанков за запрос. Клиент сам просит следующее
      // окно — это даёт backpressure и не выплёвывает 200-МБ файл одним залпом.
      const rows = db.prepare(
        `SELECT chunk_index, data FROM file_chunks WHERE file_id=? AND chunk_index>=? ORDER BY chunk_index ASC LIMIT ?`
      ).all(fileId, fromIndex, limit);
      const cnt = stmtCountChunks.get(fileId);
      const chunksReady = cnt ? cnt.cnt : 0;

      send(ws, {
        type: 'file-data-header', fileId,
        senderId: header.sender_id, name: header.name, size: header.size,
        mimeType: header.mime_type, totalChunks: header.total_chunks,
        caption: header.caption || '', thumb: '', ts: header.ts,
        fromIndex, chunksReady
      });
      let lastIndex = fromIndex - 1;
      for (const chunk of rows) {
        // better-sqlite3 отдаёт Buffer, node:sqlite — Uint8Array.
        const raw = chunk.data;
        const b64 = Buffer.isBuffer(raw)
          ? raw.toString('base64')
          : (raw instanceof Uint8Array
            ? Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString('base64')
            : String(raw || ''));
        send(ws, { type: 'file-data-chunk', fileId, index: chunk.chunk_index, total: header.total_chunks, data: b64 });
        lastIndex = chunk.chunk_index;
      }
      const nextIndex = rows.length ? lastIndex + 1 : fromIndex;
      send(ws, {
        type: 'file-data-end', fileId, nextIndex,
        totalChunks: header.total_chunks, chunksReady,
        done: nextIndex >= header.total_chunks
      });
      return;
    }

    if (data.type === 'ack-file') {
      const fileId = String(data.fileId || '');
      const header = stmtGetHeader.get(fileId);
      if (!header || header.recipient_id !== myId) return;
      const cnt = stmtCountChunks.get(fileId);
      if (cnt && cnt.cnt >= header.total_chunks) {
        stmtDeleteChunks.run(fileId);
        stmtDeleteHeader.run(fileId);
        stmtDeleteRefEvents.run(myId, fileId);
        for (const [id, subs] of activeFetchers) {
          if (id === fileId) { for (const fws of subs) if (fws === ws) subs.delete(fws); }
        }
      }
      return;
    }

    if (data.type === 'file-available-ack') {
      const header = stmtGetHeader.get(String(data.fileId || ''));
      if (!header || header.recipient_id !== myId) return;
      const cnt = stmtCountChunks.get(data.fileId);
      if (cnt && cnt.cnt >= header.total_chunks) {
        const payload = { fileId: data.fileId, by: myId };
        const eventId = enqueueEvent(header.sender_id, 'file-delivered', payload, data.fileId);
        const senderWs = peers.get(header.sender_id);
        if (senderWs) send(senderWs, { type: 'file-delivered', ...payload, eventId });
      }
      return;
    }

    // ── Групповые файлы: отдельные таблицы, plaintext сервером не разбирается ─
    if (data.type === 'group-store-file-header') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const fileId = String(data.fileId || ''), msgId = String(data.msgId || '');
      const name = String(data.name || ''), caption = String(data.caption || '');
      const size = Number(data.size), totalChunks = Number(data.totalChunks);
      const mimeType = String(data.mimeType || 'application/octet-stream').slice(0, 120);
      const kind = String(data.kind || 'file').slice(0, 40);
      const valid = validGroupId(groupId) && activeGroupMember(groupId, myId) && FILE_ID_RE.test(fileId) &&
        /^[A-Za-z0-9._:-]{1,200}$/.test(msgId) && name && Buffer.byteLength(name, 'utf8') <= MAX_GROUP_FILE_META_LEN &&
        Buffer.byteLength(caption, 'utf8') <= MAX_GROUP_FILE_CAPTION_LEN && Number.isSafeInteger(size) && size >= 0 && size <= MAX_FILE_BYTES &&
        Number.isInteger(totalChunks) && totalChunks >= 1 && totalChunks <= MAX_FILE_CHUNKS;
      if (!valid) { send(ws, { type: 'group-file-header-rejected', groupId, fileId, reason: 'invalid-group-file-header' }); return; }
      const now = Date.now();
      try {
        db.prepare(`INSERT INTO group_file_headers (file_id,group_id,sender_id,msg_id,name,size,mime_type,total_chunks,caption,kind,ts,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`)
          .run(fileId, groupId, myId, msgId, name, size, mimeType, totalChunks, caption, kind, Number(data.ts) || now, now);
      } catch (_) {
        const h = stmtGroupFileHeader.get(fileId);
        if (!h || h.group_id !== groupId || h.sender_id !== myId || h.msg_id !== msgId || h.size !== size || h.total_chunks !== totalChunks) {
          send(ws, { type: 'group-file-header-rejected', groupId, fileId, reason: 'file-id-conflict' }); return;
        }
      }
      send(ws, { type: 'group-store-file-header-ack', groupId, fileId, msgId }); return;
    }

    if (data.type === 'group-store-chunks') {
      const groupId = String(data.groupId || '').toLowerCase().trim(), fileId = String(data.fileId || ''), chunks = data.chunks;
      const h = stmtGroupFileHeader.get(fileId);
      if (!h || h.group_id !== groupId || h.sender_id !== myId || !activeGroupMember(groupId, myId) || !Array.isArray(chunks) || !chunks.length || chunks.length > MAX_CHUNKS_PER_MSG) return;
      const clean = chunks.map(c => ({ index: Number(c && c.index), data: c && c.data })).filter(c => Number.isInteger(c.index) && c.index >= 0 && c.index < h.total_chunks && typeof c.data === 'string' && c.data.length > 0 && c.data.length <= MAX_CHUNK_B64);
      if (!clean.length) return;
      await enqueueChunkWrite(`group:${fileId}`, async () => {
        const tx = db.transaction(rows => { for (const r of rows) db.prepare(`INSERT OR REPLACE INTO group_file_chunks (file_id,chunk_index,data,created_at) VALUES (?,?,?,?)`).run(fileId, r.index, Buffer.from(r.data, 'base64'), Date.now()); });
        tx(clean);
      });
      send(ws, { type: 'group-store-chunks-ack', groupId, fileId, receivedCount: stmtGroupFileCount.get(fileId).cnt, totalChunks: h.total_chunks }); return;
    }

    if (data.type === 'group-file-status') {
      const groupId = String(data.groupId || '').toLowerCase().trim(), fileId = String(data.fileId || ''), h = stmtGroupFileHeader.get(fileId);
      if (!h || h.group_id !== groupId || !activeGroupMember(groupId, myId)) { send(ws, { type: 'group-file-status', groupId, fileId, exists: false }); return; }
      send(ws, { type: 'group-file-status', groupId, fileId, exists: true, completed: !!h.completed_at, receivedChunks: stmtGroupFileReceived.all(fileId).map(r => r.chunk_index), totalChunks: h.total_chunks }); return;
    }

    if (data.type === 'group-store-file-complete') {
      const groupId = String(data.groupId || '').toLowerCase().trim(), fileId = String(data.fileId || ''), h = stmtGroupFileHeader.get(fileId);
      if (!h || h.group_id !== groupId || h.sender_id !== myId || !activeGroupMember(groupId, myId)) return;
      const count = stmtGroupFileCount.get(fileId).cnt;
      if (count < h.total_chunks) { send(ws, { type: 'group-file-complete-rejected', groupId, fileId, reason: 'chunks-incomplete', receivedCount: count, totalChunks: h.total_chunks }); return; }
      if (!h.completed_at) db.prepare(`UPDATE group_file_headers SET completed_at=? WHERE file_id=?`).run(Date.now(), fileId);
      const meta = { fileId, msgId: h.msg_id, name: h.name, size: h.size, mimeType: h.mime_type, totalChunks: h.total_chunks, caption: h.caption || '', kind: h.kind || 'file', ts: h.ts };
      const recipients = db.prepare(`SELECT user_id FROM group_members WHERE group_id=? AND removed_at IS NULL AND user_id<>?`).all(groupId, myId);
      for (const { user_id: recipient } of recipients) {
        db.prepare(`INSERT OR IGNORE INTO group_file_events (group_id,file_id,recipient_id,created_at) VALUES (?,?,?,?)`).run(groupId, fileId, recipient, Date.now());
        // Уведомление о готовом файле использует общий durable-тип обычных
        // чатов. groupId остаётся областью доступа, содержимое файла по-прежнему
        // хранится зашифрованными чанками и сервером не расшифровывается.
        const payload = { groupId, senderId: myId, from: myId, ...meta }, refId = `group-file:${fileId}:${recipient}`;
        const eventId = enqueueEvent(recipient, 'file-available', payload, refId), rw = peers.get(recipient);
        if (rw && rw.readyState === WebSocket.OPEN && !rw._hidden) { send(rw, { type: 'file-available', ...payload, eventId }); stmtUpdateRetry.run(Date.now(), eventId); } else schedulePush(recipient, '📎 Файл', eventId);
      }
      send(ws, { type: 'group-file-complete', groupId, fileId, msgId: h.msg_id, totalChunks: h.total_chunks }); return;
    }

    if (data.type === 'group-fetch-file') {
      const groupId = String(data.groupId || '').toLowerCase().trim(), fileId = String(data.fileId || ''), h = stmtGroupFileHeader.get(fileId);
      const fromIndex = Number.isInteger(data.fromIndex) ? Math.max(0, data.fromIndex) : 0, limit = Number.isInteger(data.limit) ? Math.max(1, Math.min(16, data.limit)) : 8;
      if (!h || h.group_id !== groupId || !h.completed_at || !activeGroupMember(groupId, myId)) { send(ws, { type: 'group-file-fetch-error', groupId, fileId, msg: 'Access denied or file not found' }); return; }
      const rows = db.prepare(`SELECT chunk_index,data FROM group_file_chunks WHERE file_id=? AND chunk_index>=? ORDER BY chunk_index ASC LIMIT ?`).all(fileId, fromIndex, limit), chunksReady = stmtGroupFileCount.get(fileId).cnt;
      send(ws, { type: 'group-file-chunks', groupId, fileId, from: h.sender_id, msgId: h.msg_id, totalChunks: h.total_chunks, fromIndex, chunksReady });
      let last = fromIndex - 1;
      for (const r of rows) { send(ws, { type: 'group-file-chunk', groupId, fileId, index: r.chunk_index, total: h.total_chunks, data: Buffer.isBuffer(r.data) ? r.data.toString('base64') : Buffer.from(r.data).toString('base64') }); last = r.chunk_index; }
      send(ws, { type: 'group-file-end', groupId, fileId, nextIndex: rows.length ? last + 1 : fromIndex, totalChunks: h.total_chunks, chunksReady, done: (rows.length ? last + 1 : fromIndex) >= h.total_chunks }); return;
    }

    if (data.type === 'group-ack-file') {
      const groupId = String(data.groupId || '').toLowerCase().trim(), fileId = String(data.fileId || ''), h = stmtGroupFileHeader.get(fileId);
      if (!h || h.group_id !== groupId || !h.completed_at || !activeGroupMember(groupId, myId)) return;
      db.prepare(`DELETE FROM events WHERE recipient_id=? AND type IN ('group-file-available','file-available') AND ref_id=?`).run(myId, `group-file:${fileId}:${myId}`);
      db.prepare(`DELETE FROM group_file_events WHERE group_id=? AND file_id=? AND recipient_id=?`).run(groupId, fileId, myId);
      if (db.prepare(`SELECT COUNT(*) AS cnt FROM group_file_events WHERE file_id=?`).get(fileId).cnt === 0) { stmtGroupFileDeleteChunks.run(fileId); stmtGroupFileDeleteHeader.run(fileId); }
      serverAudit('group_file_ack', { fileId, groupId, userId: myId, remaining: db.prepare(`SELECT COUNT(*) AS cnt FROM group_file_events WHERE file_id=?`).get(fileId).cnt });
      send(ws, { type: 'group-file-acknowledged', groupId, fileId }); return;
    }

    // ── Группы ───────────────────────────────────────────────────────────────
    if (data.type === 'group-create') {
      const requestedId = String(data.groupId || '').toLowerCase().trim();
      const groupId = requestedId || `g-${crypto.randomBytes(16).toString('hex')}`;
      const title = typeof data.title === 'string' ? data.title.trim() : '';
      const avatar = typeof data.avatar === 'string' ? data.avatar : '';
      const members = Array.isArray(data.members) ? data.members : [];
      if (!validGroupId(groupId) || !title || title.length > MAX_GROUP_TITLE_LEN || avatar.length > MAX_GROUP_AVATAR_LEN || members.length > MAX_GROUP_MEMBERS) {
        groupError(ws, 'invalid-group-metadata', data.requestId); return;
      }
      const ids = [...new Set([myId, ...members.map(x => String(x || '').toLowerCase().trim())])];
      if (ids.length > MAX_GROUP_MEMBERS || ids.some(id => !ID_RE.test(id))) { groupError(ws, 'invalid-member-list', data.requestId); return; }
      const now = Date.now();
      const existing = db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(groupId);
      if (existing) {
        // Повторная отправка (клиент мог не получить ответ) — идемпотентно, но только для владельца.
        if (existing.owner_id !== myId) { groupError(ws, 'group-id-in-use', data.requestId); return; }
      } else {
        try {
          const tx = db.transaction(() => {
            db.prepare(`INSERT INTO groups (group_id,owner_id,title,avatar,epoch,created_at,updated_at) VALUES (?,?,?,?,?,?,?)`)
              .run(groupId, myId, title, avatar, now, now, now);
            const ins = db.prepare(`INSERT INTO group_members (group_id,user_id,role,joined_at,removed_at) VALUES (?,?,?,?,NULL)`);
            ins.run(groupId, myId, 'owner', now);
            for (const id of ids) if (id !== myId) ins.run(groupId, id, 'member', now);
          });
          tx();
        } catch (e) {
          groupError(ws, 'group-create-failed', data.requestId); return;
        }
      }
      // Repair legacy/idempotent rows: the creator must always remain an active owner.
      db.prepare(`INSERT INTO group_members (group_id,user_id,role,joined_at,removed_at) VALUES (?,?, 'owner', ?, NULL) ON CONFLICT(group_id,user_id) DO UPDATE SET role='owner',removed_at=NULL WHERE group_members.user_id=?`)
        .run(groupId, myId, now, myId);
      if (!activeGroupMember(groupId, myId)) { groupError(ws, 'not-group-member', data.requestId); return; }
      const inviteToken = permanentInvite(groupId, myId);
      const snap = groupSnapshot(groupId);
      groupControl(ws, myId, 'group-created', { group: snap.group, members: snap.members, inviteToken }, `group-create:${groupId}:${now}`);
      return;
    }

    // Постоянная ссылка: любой участник может получить её, админ — пересоздать.
    if (data.type === 'group-link-get') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      if (!validGroupId(groupId) || !activeGroupMember(groupId, myId)) { groupError(ws, 'not-group-member', data.requestId); return; }
      send(ws, { type: 'group-link', groupId, token: permanentInvite(groupId, myId) });
      return;
    }
    if (data.type === 'group-link-reset') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      if (!validGroupId(groupId) || !groupAdmin(groupId, myId)) { groupError(ws, 'not-group-admin', data.requestId); return; }
      db.prepare(`UPDATE group_invites SET revoked=1 WHERE group_id=? AND expires_at>=? AND usage_limit=0`).run(groupId, PERMANENT_INVITE_EXPIRES);
      send(ws, { type: 'group-link', groupId, token: permanentInvite(groupId, myId), reset: true });
      return;
    }
    // ── Музыка в профиле ────────────────────────────────────────────────
    // Владелец хранит оригинал у себя; сервер — публичный кэш, чтобы трек
    // можно было послушать, когда владелец не в сети. Если сервер потерял
    // данные (перезапуск бесплатного хостинга), клиент владельца догружает
    // недостающие треки при следующем подключении.
    if (typeof data.type === 'string' && data.type.startsWith('pmusic-')) {
      const t = data.type;
      const cleanStr = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, n);
      const trackId = String(data.trackId || '');
      const pmErr = (reason) => send(ws, { type: 'pmusic-error', trackId, reason });
      const publicTracks = (owner) => db.prepare(`SELECT track_id AS id, title, artist, duration, size, mime, total_chunks AS chunks, pos FROM profile_tracks WHERE owner_id=? AND ready=1 ORDER BY pos ASC, created_at ASC`).all(owner);

      if (t === 'pmusic-list') {
        const userId = String(data.userId || myId).toLowerCase();
        if (!ID_RE.test(userId)) return;
        send(ws, { type: 'pmusic-list', userId, tracks: publicTracks(userId) });
        return;
      }
      if (t === 'pmusic-put-begin') {
        if (!FILE_ID_RE.test(trackId)) { pmErr('bad-id'); return; }
        const size = Number(data.size), chunks = Number(data.chunks);
        const mime = cleanStr(data.mime, 80).toLowerCase();
        if (!Number.isFinite(size) || size <= 0 || size > MAX_PROFILE_TRACK_BYTES) { pmErr('too-large'); return; }
        if (!Number.isInteger(chunks) || chunks < 1 || chunks > 120) { pmErr('bad-chunks'); return; }
        if (!/^audio\/[a-z0-9.+-]+$/.test(mime)) { pmErr('bad-mime'); return; }
        const existing = db.prepare(`SELECT 1 FROM profile_tracks WHERE owner_id=? AND track_id=?`).get(myId, trackId);
        const mine = db.prepare(`SELECT COUNT(*) AS n, COALESCE(SUM(size),0) AS bytes FROM profile_tracks WHERE owner_id=? AND track_id<>?`).get(myId, trackId);
        if (!existing && mine.n >= MAX_PROFILE_TRACKS) { pmErr('too-many'); return; }
        if (mine.bytes + size > MAX_PROFILE_MUSIC_BYTES) { pmErr('quota'); return; }
        const all = db.prepare(`SELECT COALESCE(SUM(size),0) AS bytes FROM profile_tracks`).get();
        if (all.bytes + size > MAX_PROFILE_MUSIC_TOTAL) { pmErr('server-full'); return; }
        const pos = Number.isInteger(data.pos) ? data.pos : mine.n;
        db.prepare(`DELETE FROM profile_track_chunks WHERE owner_id=? AND track_id=?`).run(myId, trackId);
        db.prepare(`INSERT OR REPLACE INTO profile_tracks (owner_id, track_id, pos, title, artist, duration, size, mime, total_chunks, ready, created_at) VALUES (?,?,?,?,?,?,?,?,?,0,?)`)
          .run(myId, trackId, pos, cleanStr(data.title, 120), cleanStr(data.artist, 120), Math.max(0, Math.min(Number(data.duration) || 0, 86400)), Math.floor(size), mime, chunks, Date.now());
        send(ws, { type: 'pmusic-put-ready', trackId });
        return;
      }
      if (t === 'pmusic-put-chunk') {
        const row = db.prepare(`SELECT total_chunks AS total, ready FROM profile_tracks WHERE owner_id=? AND track_id=?`).get(myId, trackId);
        const idx = Number(data.idx);
        if (!row || row.ready) { pmErr('no-upload'); return; }
        if (!Number.isInteger(idx) || idx < 0 || idx >= row.total) { pmErr('bad-index'); return; }
        if (typeof data.data !== 'string' || !data.data.length || data.data.length > PROFILE_TRACK_CHUNK_B64) { pmErr('bad-chunk'); return; }
        db.prepare(`INSERT OR REPLACE INTO profile_track_chunks (owner_id, track_id, chunk_index, data) VALUES (?,?,?,?)`).run(myId, trackId, idx, data.data);
        const have = db.prepare(`SELECT COUNT(*) AS n FROM profile_track_chunks WHERE owner_id=? AND track_id=?`).get(myId, trackId).n;
        if (have >= row.total) {
          db.prepare(`UPDATE profile_tracks SET ready=1 WHERE owner_id=? AND track_id=?`).run(myId, trackId);
          send(ws, { type: 'pmusic-put-done', trackId });
        }
        return;
      }
      if (t === 'pmusic-meta') {
        db.prepare(`UPDATE profile_tracks SET title=?, artist=? WHERE owner_id=? AND track_id=?`).run(cleanStr(data.title, 120), cleanStr(data.artist, 120), myId, trackId);
        return;
      }
      if (t === 'pmusic-order') {
        const order = Array.isArray(data.order) ? data.order.slice(0, MAX_PROFILE_TRACKS * 2) : [];
        const upd = db.prepare(`UPDATE profile_tracks SET pos=? WHERE owner_id=? AND track_id=?`);
        db.exec('BEGIN');
        try { order.forEach((id, i) => { if (FILE_ID_RE.test(String(id))) upd.run(i, myId, String(id)); }); db.exec('COMMIT'); }
        catch (_e) { try { db.exec('ROLLBACK'); } catch (_e2) {} }
        return;
      }
      if (t === 'pmusic-delete') {
        if (!FILE_ID_RE.test(trackId)) return;
        db.prepare(`DELETE FROM profile_track_chunks WHERE owner_id=? AND track_id=?`).run(myId, trackId);
        db.prepare(`DELETE FROM profile_tracks WHERE owner_id=? AND track_id=?`).run(myId, trackId);
        return;
      }
      if (t === 'pmusic-get') {
        const owner = String(data.userId || '').toLowerCase();
        if (!ID_RE.test(owner) || !FILE_ID_RE.test(trackId)) { pmErr('bad-id'); return; }
        const row = db.prepare(`SELECT total_chunks AS total FROM profile_tracks WHERE owner_id=? AND track_id=? AND ready=1`).get(owner, trackId);
        if (!row) { send(ws, { type: 'pmusic-error', trackId, userId: owner, reason: 'not-found' }); return; }
        const from = Math.max(0, Math.floor(Number(data.from) || 0));
        const count = Math.max(1, Math.min(PROFILE_TRACK_GET_CHUNKS, Math.floor(Number(data.count) || 1)));
        const rows = db.prepare(`SELECT data FROM profile_track_chunks WHERE owner_id=? AND track_id=? AND chunk_index>=? AND chunk_index<? ORDER BY chunk_index ASC`).all(owner, trackId, from, from + count);
        send(ws, { type: 'pmusic-chunks', userId: owner, trackId, from, total: row.total, chunks: rows.map(r => r.data) });
        return;
      }
      return;
    }

    // Список всех моих групп (для восстановления списка чатов после переустановки/сбоя).
    if (data.type === 'group-list') {
      const rows = db.prepare(`SELECT g.* FROM groups g JOIN group_members m ON m.group_id=g.group_id WHERE m.user_id=? AND m.removed_at IS NULL`).all(myId);
      send(ws, { type: 'group-list', groups: rows.map(g => ({ group: sanitizedGroup(g), members: db.prepare(`SELECT user_id AS userId, role, joined_at AS joinedAt FROM group_members WHERE group_id=? AND removed_at IS NULL ORDER BY joined_at ASC`).all(g.group_id) })) });
      return;
    }

    if (data.type === 'group-update') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const group = validGroupId(groupId) ? db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(groupId) : null;
      if (!group || !groupAdmin(groupId, myId)) { groupError(ws, 'not-group-admin', data.requestId); return; }
      const title = data.title === undefined ? group.title : (typeof data.title === 'string' ? data.title.trim() : '');
      const avatar = data.avatar === undefined ? (group.avatar || '') : (typeof data.avatar === 'string' ? data.avatar : '');
      const avatarOk = !avatar || (/^data:[^;,]+;base64,[A-Za-z0-9+/=\s]+$/.test(avatar) && Buffer.byteLength(avatar, 'utf8') <= Math.min(MAX_GROUP_AVATAR_LEN, 256 * 1024));
      if (!title || title.length > MAX_GROUP_TITLE_LEN || !avatarOk) { groupError(ws, 'invalid-group-metadata', data.requestId); return; }
      const now = Date.now();
      if (typeof data.about === 'string') db.prepare(`UPDATE groups SET about=? WHERE group_id=?`).run(data.about.trim().slice(0, 300), groupId);
    db.prepare(`UPDATE groups SET title=?, avatar=?, updated_at=? WHERE group_id=?`).run(title, avatar, now, groupId);
      broadcastGroupMembers(groupId);
      const snap = groupSnapshot(groupId);
      for (const member of snap.members) groupControl(peers.get(member.userId), member.userId, 'group-updated', { groupId, group: snap.group }, `group-updated:${groupId}:${now}:${member.userId}`);
      return;
    }

    if (data.type === 'group-invite-create') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      if (!validGroupId(groupId) || !groupAdmin(groupId, myId)) { groupError(ws, 'not-group-admin', data.requestId); return; }
      const expiresIn = Number(data.expiresInMs || data.ttlMs || 7 * 24 * 60 * 60 * 1000);
      const usageLimit = Number(data.usageLimit == null ? 0 : data.usageLimit);
      if (!Number.isFinite(expiresIn) || expiresIn < 60 * 1000 || expiresIn > 90 * 24 * 60 * 60 * 1000 || !Number.isInteger(usageLimit) || usageLimit < 0 || usageLimit > 100000) { groupError(ws, 'invalid-invite-limits', data.requestId); return; }
      const token = base64url(crypto.randomBytes(48));
      const now = Date.now();
      db.prepare(`INSERT INTO group_invites (token,group_id,created_by,expires_at,usage_limit,uses,require_approval,revoked,created_at) VALUES (?,?,?,?,?,0,?,0,?)`)
        .run(token, groupId, myId, now + expiresIn, usageLimit, data.requireApproval === true ? 1 : 0, now);
      groupControl(ws, myId, 'group-invite-created', { groupId, token, expiresAt: now + expiresIn, usageLimit, requireApproval: data.requireApproval === true }, `group-invite:${token}`);
      return;
    }

    if (data.type === 'group-invite-preview') {
      const token = String(data.token || '');
      const invite = validGroupToken(token) ? groupInviteRow(token) : null;
      const group = invite && validInvite(invite) ? db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(invite.group_id) : null;
      if (!group) { groupError(ws, 'invalid-or-expired-invite', data.requestId); return; }
      groupControl(ws, myId, 'group-invite-preview', { token, group: sanitizedGroup(group), expiresAt: invite.expires_at, usageLimit: invite.usage_limit, uses: invite.uses, requireApproval: !!invite.require_approval }, `group-preview:${token}:${myId}`);
      return;
    }

    if (data.type === 'group-join') {
      const token = String(data.token || '');
      const invite = validGroupToken(token) ? groupInviteRow(token) : null;
      if (!validInvite(invite)) { groupError(ws, 'invalid-or-expired-invite', data.requestId); return; }
      if (activeGroupMember(invite.group_id, myId)) {
        const snap0 = groupSnapshot(invite.group_id);
        groupControl(ws, myId, 'group-joined', { groupId: invite.group_id, role: activeGroupMember(invite.group_id, myId).role, group: snap0.group, members: snap0.members, already: true }, `group-joined:${invite.group_id}:${myId}:${Date.now()}`);
        return;
      }
      const now = Date.now();
      if (invite.require_approval) {
        db.prepare(`INSERT INTO group_join_requests (token,group_id,user_id,status,created_at,updated_at) VALUES (?,?,?,'pending',?,?) ON CONFLICT(token,user_id) DO UPDATE SET status='pending',updated_at=?`)
          .run(token, invite.group_id, myId, now, now, now);
        const admins = db.prepare(`SELECT user_id FROM group_members WHERE group_id=? AND removed_at IS NULL AND role IN ('owner','admin')`).all(invite.group_id);
        const requestPayload = { groupId: invite.group_id, token, userId: myId, status: 'pending' };
        for (const admin of admins) groupControl(peers.get(admin.user_id), admin.user_id, 'group-join-requested', requestPayload, `group-request:${token}:${myId}:${admin.user_id}`);
        groupControl(ws, myId, 'group-join-requested', requestPayload, `group-requested:${token}:${myId}`);
        return;
      }
      const joined = db.transaction(() => {
        const current = groupInviteRow(token);
        if (!validInvite(current)) return false;
        db.prepare(`INSERT OR REPLACE INTO group_members (group_id,user_id,role,joined_at,removed_at) VALUES (?,?, 'member', ?, NULL)`).run(current.group_id, myId, now);
        db.prepare(`UPDATE group_invites SET uses=uses+1 WHERE token=?`).run(token);
        return true;
      })();
      if (!joined) { groupError(ws, 'invite-limit-reached', data.requestId); return; }
      const snap = groupSnapshot(invite.group_id);
      groupControl(ws, myId, 'group-joined', { groupId: invite.group_id, role: 'member', group: snap.group, members: snap.members }, `group-joined:${invite.group_id}:${myId}:${now}`);
      broadcastGroupMembers(invite.group_id);
      return;
    }

    if (data.type === 'group-join-approve' || data.type === 'group-join-reject') {
      const token = String(data.token || ''), userId = String(data.userId || '').toLowerCase().trim();
      const request = validGroupToken(token) && ID_RE.test(userId) ? db.prepare(`SELECT * FROM group_join_requests WHERE token=? AND user_id=?`).get(token, userId) : null;
      if (!request || request.status !== 'pending' || !groupAdmin(request.group_id, myId)) { groupError(ws, 'invalid-join-request', data.requestId); return; }
      const approve = data.type === 'group-join-approve';
      const now = Date.now();
      if (!approve) db.prepare(`UPDATE group_join_requests SET status='rejected',updated_at=? WHERE token=? AND user_id=?`).run(now, token, userId);
      else {
        const ok = db.transaction(() => {
          const invite = groupInviteRow(token);
          if (!validInvite(invite)) return false;
          db.prepare(`INSERT OR REPLACE INTO group_members (group_id,user_id,role,joined_at,removed_at) VALUES (?,?, 'member', ?, NULL)`).run(request.group_id, userId, now);
          db.prepare(`UPDATE group_invites SET uses=uses+1 WHERE token=?`).run(token);
          db.prepare(`UPDATE group_join_requests SET status='approved',updated_at=? WHERE token=? AND user_id=?`).run(now, token, userId);
          return true;
        })();
        if (!ok) { groupError(ws, 'invite-limit-reached', data.requestId); return; }
      }
      const resultPayload = { groupId: request.group_id, token, userId, status: approve ? 'approved' : 'rejected' };
      groupControl(ws, myId, approve ? 'group-join-approved' : 'group-join-rejected', resultPayload, `group-decision:${token}:${userId}`);
      const targetWs = peers.get(userId);
      if (targetWs) groupControl(targetWs, userId, approve ? 'group-join-approved' : 'group-join-rejected', resultPayload, `group-decision:${token}:${userId}:user`);
      return;
    }

    if (data.type === 'group-member-remove') {
      const groupId = String(data.groupId || '').toLowerCase().trim(), userId = String(data.userId || '').toLowerCase().trim();
      const group = validGroupId(groupId) ? db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(groupId) : null;
      if (!group || !groupAdmin(groupId, myId) || !ID_RE.test(userId) || userId === group.owner_id || !activeGroupMember(groupId, userId)) { groupError(ws, 'cannot-remove-member', data.requestId); return; }
      db.prepare(`UPDATE group_members SET removed_at=? WHERE group_id=? AND user_id=? AND removed_at IS NULL`).run(Date.now(), groupId, userId);
      const payload = { groupId, userId, removedBy: myId };
      groupControl(ws, myId, 'group-member-removed', payload, `group-remove:${groupId}:${userId}:${Date.now()}`);
      const targetWs = peers.get(userId);
      if (targetWs) groupControl(targetWs, userId, 'group-member-removed', payload, `group-remove:${groupId}:${userId}:user:${Date.now()}`);
      broadcastGroupMembers(groupId);
      return;
    }
    if (data.type === 'group-leave') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const group = validGroupId(groupId) ? db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(groupId) : null;
      if (!group || !activeGroupMember(groupId, myId)) { groupError(ws, 'cannot-leave-group', data.requestId); return; }
      const now = Date.now();
      if (group.owner_id === myId) {
        const successor = db.prepare(`SELECT user_id FROM group_members WHERE group_id=? AND removed_at IS NULL AND user_id<>? ORDER BY joined_at ASC LIMIT 1`).get(groupId, myId);
        if (successor) {
          db.transaction(() => {
            db.prepare(`UPDATE groups SET owner_id=?,updated_at=? WHERE group_id=?`).run(successor.user_id, now, groupId);
            db.prepare(`UPDATE group_members SET role='owner',removed_at=NULL WHERE group_id=? AND user_id=?`).run(groupId, successor.user_id);
            db.prepare(`UPDATE group_members SET removed_at=? WHERE group_id=? AND user_id=? AND removed_at IS NULL`).run(now, groupId, myId);
          })();
        } else {
          // У единственного владельца нет оставшихся участников: удаляем пустую группу.
          db.transaction(() => {
            db.prepare(`DELETE FROM group_invites WHERE group_id=?`).run(groupId);
            db.prepare(`DELETE FROM group_join_requests WHERE group_id=?`).run(groupId);
            db.prepare(`DELETE FROM group_file_chunks WHERE file_id IN (SELECT file_id FROM group_file_headers WHERE group_id=?)`).run(groupId);
            db.prepare(`DELETE FROM group_file_events WHERE group_id=?`).run(groupId);
            db.prepare(`DELETE FROM group_file_headers WHERE group_id=?`).run(groupId);
            db.prepare(`DELETE FROM group_members WHERE group_id=?`).run(groupId);
            db.prepare(`DELETE FROM groups WHERE group_id=?`).run(groupId);
          })();
        }
      } else {
        db.prepare(`UPDATE group_members SET removed_at=? WHERE group_id=? AND user_id=? AND removed_at IS NULL`).run(now, groupId, myId);
      }
      send(ws, { type: 'group-left', groupId });
      broadcastGroupMembers(groupId);
      return;
    }

    if (data.type === 'group-delete-for-all') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const group = validGroupId(groupId) ? db.prepare(`SELECT * FROM groups WHERE group_id=?`).get(groupId) : null;
      if (!group || !groupAdmin(groupId, myId)) { groupError(ws, 'not-group-admin', data.requestId); return; }
      const members = groupMemberIds(groupId);
      const notifyIds = [];
      const now = Date.now();
      db.transaction(() => {
        for (const uid of members) {
          const ref = `group-deleted:${groupId}:${uid}:${now}`;
          const eventId = enqueueEvent(uid, 'group-deleted', { groupId, deletedBy: myId, reason: 'admin-delete' }, ref);
          notifyIds.push(eventId);
          const target = peers.get(uid);
          if (target) send(target, { type: 'group-deleted', groupId, deletedBy: myId, reason: 'admin-delete', eventId });
          stmtUpdateRetry.run(now, eventId);
        }
        const rows = db.prepare(`SELECT event_id,ref_id,payload FROM events WHERE recipient_id IN (${members.map(() => '?').join(',') || "''"})`).all(...members);
        for (const row of rows) {
          if (notifyIds.includes(row.event_id)) continue;
          let payloadGroup=false;
          try { payloadGroup=JSON.parse(row.payload||'{}').groupId===groupId; } catch (_e) {}
          if (payloadGroup || String(row.ref_id||'').includes(groupId)) {
            db.prepare(`DELETE FROM push_deliveries WHERE event_id=?`).run(row.event_id);
            db.prepare(`DELETE FROM events WHERE event_id=?`).run(row.event_id);
          }
        }
        db.prepare(`DELETE FROM group_invites WHERE group_id=?`).run(groupId);
        db.prepare(`DELETE FROM group_join_requests WHERE group_id=?`).run(groupId);
        db.prepare(`DELETE FROM group_file_chunks WHERE file_id IN (SELECT file_id FROM group_file_headers WHERE group_id=?)`).run(groupId);
        db.prepare(`DELETE FROM group_file_events WHERE group_id=?`).run(groupId);
        db.prepare(`DELETE FROM group_file_headers WHERE group_id=?`).run(groupId);
        db.prepare(`DELETE FROM group_members WHERE group_id=?`).run(groupId);
        db.prepare(`DELETE FROM groups WHERE group_id=?`).run(groupId);
      })();
      serverAudit('group_deleted_for_all', { groupId, deletedBy: myId, members: members.length });
      return;
    }

    if (data.type === 'group-members') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      if (!validGroupId(groupId) || !activeGroupMember(groupId, myId)) { groupError(ws, 'not-group-member', data.requestId); return; }
      const members = db.prepare(`SELECT user_id AS userId, role, joined_at AS joinedAt FROM group_members WHERE group_id=? AND removed_at IS NULL ORDER BY joined_at ASC`).all(groupId);
      groupControl(ws, myId, 'group-members', { groupId, members }, `group-members:${groupId}:${myId}`);
      return;
    }

    // Сам ключ группы сервер не получает. Участник только просит владельца
    // передать текущий epoch-ключ через обычный E2EE send-msg.
    if (data.type === 'group-key-request') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      if (!validGroupId(groupId) || !activeGroupMember(groupId, myId)) {
        groupError(ws, 'not-group-member', data.requestId); return;
      }
      const group = db.prepare(`SELECT owner_id, epoch FROM groups WHERE group_id=?`).get(groupId);
      if (!group) { groupError(ws, 'group-not-found', data.requestId); return; }
      groupControl(peers.get(group.owner_id), group.owner_id, 'group-key-request',
        { groupId, userId: myId, epoch: group.epoch },
        `group-key-request:${groupId}:${myId}:${group.epoch}`);
      return;
    }

    // Квитанция доставки: получатель сообщает отправителю, что сообщение группы получено.
    if (data.type === 'group-delivered') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const to = String(data.to || '').toLowerCase().trim();
      const msgId = String(data.msgId || '');
      if (!validGroupId(groupId) || !ID_RE.test(to) || to === myId || !msgId || msgId.length > MAX_GROUP_MSG_ID_LEN) return;
      if (!activeGroupMember(groupId, myId) || !activeGroupMember(groupId, to)) return;
      groupControl(peers.get(to), to, 'group-msg-delivered', { groupId, msgId, from: myId }, `gdel:${groupId}:${msgId}:${myId}`);
      return;
    }

    // Эфемерные статусы («печатает»): только тем, кто онлайн, без сохранения и push
    if (data.type === 'call-config') {
      const iceServers = [{ urls: 'stun:stun.l.google.com:19302' }];
      if (process.env.TURN_URLS) iceServers.push({ urls: process.env.TURN_URLS.split(','), username: process.env.TURN_USER, credential: process.env.TURN_PASS });
      send(ws, { type: 'call-config', iceServers });
      return;
    }
    if (data.type === 'call-signal') {
      const target = String(data.target || '').toLowerCase();
      const callId = String(data.callId || '').slice(0, 64);
      if (!target || target === myId || !callId || typeof data.payload !== 'string' || data.payload.length > 64000) return;
      const out = { type: 'call-signal', from: myId, callId, kind: String(data.kind), payload: data.payload };
      let call = pendingCalls.get(callId);
      if (!call && data.kind === 'offer') {
        call = { from: myId, to: target, msgs: [] };
        pendingCalls.set(callId, call);
        setTimeout(() => pendingCalls.delete(callId), 45000);
        sendCallPush(target).catch(() => {});
      }
      // пока не ответили — копим offer/ICE для того, кто откроет приложение по push
      if (call && call.from === myId && call.to === target && call.msgs.length < 60) call.msgs.push(out);
      if (call && (data.kind === 'answer' || data.kind === 'end')) pendingCalls.delete(callId);
      if (data.kind === 'answer') { callPairs.set(myId, target); callPairs.set(target, myId); }
      if (data.kind === 'end' && callPairs.get(myId) === target) { callPairs.delete(myId); callPairs.delete(target); }
      const peer = peers.get(target);
      if (peer) send(peer, out);
      return;
    }

    if (data.type === 'group-activity') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      if (!validGroupId(groupId) || !activeGroupMember(groupId, myId)) return;
      if (typeof data.payload !== 'string' || data.payload.length > 2048) return;
      for (const uid of groupMemberIds(groupId)) {
        const target = uid !== myId && peers.get(uid);
        if (target) send(target, { type: 'group-activity', groupId, from: myId, payload: data.payload });
      }
      return;
    }

    if (data.type === 'group-send-msg') {
      const groupId = String(data.groupId || '').toLowerCase().trim();
      const msgId = String(data.msgId || '');
      const payload = data.payload;
      if (!validGroupId(groupId) || !activeGroupMember(groupId, myId)) { send(ws, { type: 'group-msg-rejected', groupId, msgId, reason: 'not-group-member' }); return; }
      if (!msgId || msgId.length > MAX_GROUP_MSG_ID_LEN || !/^[A-Za-z0-9._:-]+$/.test(msgId)) { send(ws, { type: 'group-msg-rejected', groupId, msgId, reason: 'bad-msg-id' }); return; }
      if (typeof payload !== 'string' || !payload.length || payload.length > MAX_PAYLOAD - 2048) { send(ws, { type: 'group-msg-rejected', groupId, msgId, reason: 'payload-too-large' }); return; }
      const members = db.prepare(`SELECT user_id FROM group_members WHERE group_id=? AND removed_at IS NULL AND user_id<>?`).all(groupId, myId);
      const allMembers = groupMemberIds(groupId);
      // Offline участник всё равно должен попасть в этот SQL-список: для него
      // создаётся durable incoming-msg. Поэтому recipients=0 при группе,
      // которая должна содержать несколько человек, означает рассинхрон
      // состава на сервере, а не обычный offline-режим.
      if (!members.length && allMembers.length <= 1) {
        serverAudit('group_msg_no_recipients', { groupId, msgId, from: myId, members: allMembers });
        const snap = groupSnapshot(groupId);
        if (snap) send(ws, { type: 'group-members', groupId, group: snap.group, members: snap.members });
        send(ws, { type: 'group-msg-rejected', groupId, msgId, reason: 'no-active-recipients' });
        return;
      }
      const accepted = [];
      for (const { user_id: recipient } of members) {
        const refId = `${groupId}:${msgId}:${recipient}`;
        // Используем тот же durable event type, что и в личном чате. groupId
        // служит только маршрутизацией; opaque E2EE payload сервер не читает.
        const eventId = enqueueEvent(recipient, 'incoming-msg', { groupId, groupScope: 'group', from: myId, msgId, payload }, refId);
        accepted.push({ recipient, eventId });
        const recipientWs = peers.get(recipient);
        if (recipientWs && recipientWs.readyState === WebSocket.OPEN && !recipientWs._hidden) {
          send(recipientWs, { type: 'incoming-msg', groupId, groupScope: 'group', from: myId, msgId, payload, eventId });
          stmtUpdateRetry.run(Date.now(), eventId);
        } else schedulePush(recipient, `💬 ${myId}`, eventId);
      }
      const eventId = groupControl(ws, myId, 'msg-accepted-group', { groupId, msgId, ts: Date.now(), recipients: accepted.map(x => x.recipient) }, `group-accepted:${groupId}:${myId}:${msgId}`);
      serverAudit('group_msg_accepted', { groupId, msgId, from: myId, recipients: accepted.length, eventId });
      return;
    }

    // ── Сообщения ───────────────────────────────────────────────────────────
    if (data.type === 'send-msg') {
      const target = String(data.target || '').toLowerCase();
      const msgId = String(data.msgId || '');
      const payload = data.payload;
      const silentPush = data.silentPush === true || msgId.startsWith('profile-sync-');
      if (!msgId || typeof payload !== 'string') return;
      if (!ID_RE.test(target)) {
        send(ws, { type: 'msg-rejected', msgId, reason: 'bad-target' });
        return;
      }
      if (payload.length > MAX_PAYLOAD - 1024) {
        serverAudit('msg_rejected', { msgId, from: myId, to: target, reason: 'payload-too-large' });
        send(ws, { type: 'msg-rejected', msgId, reason: 'payload-too-large' });
        return;
      }

      if (data.ephemeral) {
        const targetWs = peers.get(target);
        if (targetWs && targetWs.readyState === WebSocket.OPEN) {
          send(targetWs, { type: 'incoming-msg', from: myId, msgId, payload });
        }
        return;
      }

      // Событие сначала durable-записывается в SQLite, и только потом
      // подтверждаем отправителю. Клиент убирает сообщение из outbox ТОЛЬКО
      // после msg-accepted — это и есть гарантия, что оно не потеряется.
      const eventId = enqueueEvent(target, 'incoming-msg', { from: myId, msgId, payload, silentPush }, msgId);
      const targetWs = peers.get(target);
      if (targetWs && targetWs.readyState === WebSocket.OPEN && !targetWs._hidden) {
        send(targetWs, { type: 'incoming-msg', from: myId, msgId, payload, eventId });
        stmtUpdateRetry.run(Date.now(), eventId);
      } else {
        if (silentPush) {
          serverAudit('push_suppressed_silent_event', { recipientId: target, eventId, msgId });
        } else {
          schedulePush(target, `💬 ${myId}`, eventId);
        }
      }
      if (!silentPush && targetWs && targetWs.readyState === WebSocket.OPEN && !targetWs._hidden) {
        schedulePush(target, `💬 ${myId}`, eventId);
      }
      serverAudit('msg_accepted', { msgId, eventId, from: myId, to: target });
      send(ws, { type: 'msg-accepted', msgId, eventId, ts: Date.now() });
      return;
    }

    if (data.type === 'ack-msg') {
      const msgId = String(data.msgId || '');
      if (!msgId) return;
      const row = stmtAckMsg.get(myId, msgId);
      if (!row) return;
      stmtDeleteEvent.run(row.id);
      let sender = null;
      try { sender = JSON.parse(row.payload).from || null; } catch (_e) {}
      if (!sender) return;
      const payload = { msgId, by: myId };
      const eventId = enqueueEvent(sender, 'msg-delivered', payload, msgId);
      const senderWs = peers.get(sender);
      if (senderWs && senderWs.readyState === WebSocket.OPEN) {
        send(senderWs, { type: 'msg-delivered', ...payload, eventId });
        stmtUpdateRetry.run(Date.now(), eventId);
      }
      return;
    }

    if (data.type === 'ack-event') {
      const id = Number(data.eventId);
      if (!Number.isInteger(id) || id <= 0) return;
      const ev = stmtGetEventById.get(id);
      if (!ev || ev.recipient_id !== myId) {
        serverAudit('ack_event_rejected', { eventId: id, from: myId, reason: 'not-recipient' });
        console.warn(`[Security] rejected ack-event ${id} from ${myId}`);
        return;
      }
      // ack-event подтверждает только приём durable-события устройством.
      // Две галочки для обычного сообщения ставятся отдельно через
      // зашифрованный chat-read после открытия пользователем чата.
      if (ev && ev.type === 'incoming-msg' && ev.recipient_id === myId) {
        // Событие не удаляем до ack-msg: это позволяет отдельно подтвердить
        // прочтение, когда пользователь действительно открыл чат.
        stmtMarkDelivered.run(id);
        return;
      }
      stmtDeleteEvent.run(id);
      return;
    }

    if (data.type === 'voice-listened' || data.type === 'vn-watched') {
      const target = String(data.target || '').toLowerCase();
      if (!ID_RE.test(target)) return;
      const isVoice = data.type === 'voice-listened';
      const ref = String((isVoice ? data.voiceMsgId : data.vnMsgId) || '');
      if (!ref) return;
      const payload = isVoice ? { from: myId, voiceMsgId: ref } : { from: myId, vnMsgId: ref };
      const eventId = enqueueEvent(target, data.type, payload, ref);
      const tw = peers.get(target);
      if (tw) send(tw, { type: data.type, ...payload, eventId });
      return;
    }

    if (data.type === 'signal' && data.target) {
      const tw = peers.get(String(data.target).toLowerCase());
      if (tw) send(tw, { type: 'signal', from: myId, payload: data.payload });
      return;
    }

    // Неизвестный тип — молча игнорируем (старые клиенты могут слать лишнее).
  });

  ws.on('close', (code, reason) => {
    console.log(`[WS] close ${myId || '-'} code=${code} reason=${String(reason || '')}`);
    if (_pingTimer) clearTimeout(_pingTimer);
    if (_pongTimer) clearTimeout(_pongTimer);
    if (authTimer) clearTimeout(authTimer);
    _pingTimer = null;
    _pongTimer = null;

    forIp.delete(ws);
    if (forIp.size === 0) ipConnections.delete(ip);
    presenceSubs.delete(ws);
    rateLimits.delete(ws);

    activeFetchers.forEach((subs, fileId) => {
      subs.delete(ws);
      if (subs.size === 0) activeFetchers.delete(fileId);
    });

    if (myId) {
      if (peers.get(myId) === ws) {
        const now = Date.now();
        // Если приложение уже скрылось — сохраняем ИМЕННО время скрытия,
        // а не время, когда WebView наконец закрыл сокет (оно может быть позже).
        const at = (ws._hidden && ws._hiddenAt) ? ws._hiddenAt : now;
        peers.delete(myId);
        try { stmtTouchUser.run(at, myId); } catch (_e) {}
        notifyPresence(myId, false, at);
      }
    }
  });

  ws.on('error', (err) => console.error('WS error:', err.message));
});

wss.on('error', (err) => console.error('[WS] server error:', err.message));

// ─── Health-check / stats ────────────────────────────────────────────────────
function _sendGzip(req, res, statusCode, headers, body) {
  const acceptEncoding = req.headers['accept-encoding'] || '';
  if (acceptEncoding.includes('gzip')) {
    zlib.gzip(Buffer.isBuffer(body) ? body : Buffer.from(body), (err, compressed) => {
      if (err) { res.writeHead(statusCode, headers); res.end(body); return; }
      res.writeHead(statusCode, { ...headers, 'Content-Encoding': 'gzip', 'Content-Length': compressed.length });
      res.end(compressed);
    });
  } else {
    res.writeHead(statusCode, headers);
    res.end(body);
  }
}

const healthServer = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('OK');
    return;
  }
  if (req.url === '/stats' && STATS_TOKEN) {
    if ((req.headers['authorization'] || '') !== `Bearer ${STATS_TOKEN}`) {
      res.writeHead(403);
      res.end('Forbidden');
      return;
    }
    const body = JSON.stringify({
      activeConnections: peers.size,
      queuedEvents: db.prepare('SELECT COUNT(*) AS cnt FROM events').get().cnt,
      users: db.prepare('SELECT COUNT(*) AS cnt FROM users').get().cnt,
      files: db.prepare('SELECT COUNT(*) AS cnt FROM file_headers').get().cnt
    });
    _sendGzip(req, res, 200, { 'Content-Type': 'application/json' }, body);
    return;
  }
  res.writeHead(404);
  res.end();
});
healthServer.listen(HEALTH_PORT, () => console.log(`[Health] listening on port ${HEALTH_PORT}`));

setInterval(() => console.log(`[Stats] active=${peers.size}`), 5 * 60 * 1000);

// ─── Graceful shutdown ───────────────────────────────────────────────────────
function gracefulShutdown() {
  console.log('\n[Shutdown] closing connections…');
  for (const [, ws] of peers) { try { ws.close(1001, 'Server restarting'); } catch (_e) {} }
  try { fs.writeFileSync(pushFile, JSON.stringify(pushSubs)); } catch (_e) {}
  try { db.close(); } catch (_e) {}
  console.log('[Shutdown] done');
  process.exit(0);
}
process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// ─── Самопинг (для Render free tier) ─────────────────────────────────────────
if (SELF_PING_ENABLED) {
  setInterval(() => {
    https.get(SELF_PING_URL, (res) => console.log(`[Self-Ping] ${res.statusCode}`))
      .on('error', (err) => console.error(`[Self-Ping] ${err.message}`));
  }, 4 * 60 * 1000);
}

console.log(`[K-Chat server] ready on port ${PORT}`);
