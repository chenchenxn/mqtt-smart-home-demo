const path = require('path');
const sqlite3 = require('sqlite3').verbose();

const DB_PATH = path.join(__dirname, 'home.db');
const db = new sqlite3.Database(DB_PATH);

// ========== PRAGMA ==========
db.serialize(() => {
  db.run('PRAGMA journal_mode=WAL;');
  db.run('PRAGMA synchronous=NORMAL;');

  db.run(`CREATE TABLE IF NOT EXISTS env_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT,
    ts INTEGER,
    temp REAL,
    humi REAL,
    lux INTEGER,
    pir INTEGER,
    seq INTEGER
  )`);

  db.run(`CREATE TABLE IF NOT EXISTS device_state (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT,
    action TEXT,
    source TEXT,
    result TEXT,
    ts INTEGER
  )`);

  db.run(`CREATE TABLE IF NOT EXISTS alarm_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT,
    alarm_type TEXT,
    value REAL,
    threshold REAL,
    ts INTEGER,
    acked INTEGER DEFAULT 0
  )`);

  db.run(`CREATE UNIQUE INDEX IF NOT EXISTS ux_env ON env_history(device_id, seq)`);
  db.run(`CREATE INDEX IF NOT EXISTS ix_env_time ON env_history(device_id, ts)`);
});

// ========== 批量缓冲 ==========
const BATCH_SIZE = 20;
const FLUSH_MS = 1000;
const buffer = [];
let flushTimer = null;

let flushing = false;
function flush() {
  if (buffer.length === 0 || flushing) return;
  flushing = true;
  const rows = buffer.splice(0);
  db.serialize(() => {
    db.run('BEGIN TRANSACTION;');
    const stmt = db.prepare(
      `INSERT OR IGNORE INTO env_history (device_id, ts, temp, humi, lux, pir, seq)
       VALUES (?, ?, ?, ?, ?, ?, ?)`
    );
    for (const r of rows) {
      stmt.run(r.device, r.ts, r.temp, r.humi, r.lux, r.pir, r.seq);
    }
    stmt.finalize((err) => {
      if (err) console.error('[db] flush finalize:', err.message);
      db.run('COMMIT;', (cerr) => {
        if (cerr) console.error('[db] flush commit:', cerr.message);
        flushing = false;
        // 还有新积压？再 flush 一次
        if (buffer.length > 0) flush();
      });
    });
  });
}

function enqueue(rec) {
  buffer.push(rec);
  if (buffer.length >= BATCH_SIZE) {
    flush();
  } else if (!flushTimer) {
    flushTimer = setTimeout(() => { flushTimer = null; flush(); }, FLUSH_MS);
  }
}

// ========== device_state ==========
function saveState(d) {
  const device_id = d.id || 'unknown';
  const ts = d.ts || Date.now();
  const states = ['light', 'fan', 'humidifier'];
  const st = { light: d.light, fan: d.fan, humidifier: d.humidifier, ...(d.st || {}) };
  states.forEach((k) => {
    if (st[k] !== undefined) {
      db.run(
        `INSERT INTO device_state (device_id, action, source, result, ts)
         VALUES (?, ?, ?, ?, ?)`,
        [device_id, `${k}=${st[k]}`, 'dev_status', d.online ? 'ok' : 'offline', ts]
      );
    }
  });
}

function saveCommand({ device, action, source }) {
  db.run(
    `INSERT INTO device_state (device_id, action, source, result, ts)
     VALUES (?, ?, ?, ?, ?)`,
    [device, `action=${action}`, source || 'web', 'sent', Date.now()]
  );
}

// ========== alarm_log ==========
function saveAlarm({ device, type, value, threshold }) {
  db.run(
    `INSERT INTO alarm_log (device_id, alarm_type, value, threshold, ts, acked)
     VALUES (?, ?, ?, ?, ?, 0)`,
    [device, type, value, threshold, Date.now()]
  );
}

// ========== 查询 ==========
function latest() {
  return new Promise((resolve, reject) => {
    db.get(
      `SELECT * FROM env_history ORDER BY ts DESC, id DESC LIMIT 1`,
      (err, row) => {
        if (err) reject(err); else resolve(row);
      }
    );
  });
}

function listRange({ device, hours }) {
  return new Promise((resolve, reject) => {
    const since = Date.now() - (Number(hours) || 24) * 3600 * 1000;
    let sql = `SELECT * FROM env_history WHERE ts >= ?`;
    const args = [since];
    if (device) {
      sql += ` AND device_id = ?`;
      args.push(device);
    }
    sql += ` ORDER BY ts ASC`;
    db.all(sql, args, (err, rows) => {
      if (err) reject(err); else resolve(rows);
    });
  });
}

module.exports = {
  enqueue,
  saveState,
  saveCommand,
  saveAlarm,
  latest,
  listRange,
  _flush: flush,
};
