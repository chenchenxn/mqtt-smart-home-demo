const http = require('http');
const express = require('express');
const mqtt = require('mqtt');
const { WebSocketServer } = require('ws');
const db = require('./db');

const app = express();
app.use(express.json());
app.use(express.static('public'));

// ========== HTTP + WebSocket 同端口 ==========
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const WS_CLIENTS = new Set();
function push(type, data) {
  const msg = JSON.stringify({ type, data });
  for (const ws of WS_CLIENTS) {
    if (ws.readyState === 1) ws.send(msg);
  }
}

wss.on('connection', (ws) => {
  WS_CLIENTS.add(ws);
  ws.on('close', () => WS_CLIENTS.delete(ws));
});

// ========== MQTT ==========
const mqttClient = mqtt.connect('mqtt://127.0.0.1:1883', {
  clientId: 'home-server',
  clean: false,
});

mqttClient.on('connect', () => {
  mqttClient.subscribe('smart/home/env', { qos: 1 });
  mqttClient.subscribe('smart/home/dev_status', { qos: 1 });
  console.log('[server] mqtt connected & subscribed');
});

mqttClient.on('error', (err) => console.error('[server] mqtt error:', err.message));

// ========== 连续超阈值计数 ==========
const alarmStreak = { temp: 0, humi: 0, lux: 0 };
const ALARM_THRESHOLDS = {
  temp: { upper: 30 },
  humi: { upper: 70 },
  lux:  { lower: 200 },
};

function checkAlarm(d) {
  // 每条 env 只关心当前数据自身的三个维度
  // 以 living-01 为例：temp>30 / humi>70 / lux<200 连续 3 次才报警
  const checks = [
    { key: 'temp',  hit: d.temp > ALARM_THRESHOLDS.temp.upper,  value: d.temp,  threshold: ALARM_THRESHOLDS.temp.upper,  type: 'temp_high' },
    { key: 'humi',  hit: d.humi > ALARM_THRESHOLDS.humi.upper,  value: d.humi,  threshold: ALARM_THRESHOLDS.humi.upper,  type: 'humi_high' },
    { key: 'lux',   hit: d.lux  < ALARM_THRESHOLDS.lux.lower,   value: d.lux,   threshold: ALARM_THRESHOLDS.lux.lower,   type: 'lux_low'   },
  ];
  for (const c of checks) {
    if (c.hit) {
      alarmStreak[c.key] = (alarmStreak[c.key] || 0) + 1;
      if (alarmStreak[c.key] === 3) {
        const alarm = { device: d.id, type: c.type, value: c.value, threshold: c.threshold };
        db.saveAlarm(alarm);
        mqttClient.publish('smart/home/alarm', JSON.stringify({
          id: d.id, alarm_type: c.type, value: c.value, threshold: c.threshold, ts: Date.now(),
        }), { qos: 1, retain: false });
        console.log(`[server] ALARM ${alarm.device} ${alarm.type} value=${alarm.value} threshold=${alarm.threshold}`);
      }
    } else {
      alarmStreak[c.key] = 0;
    }
  }
}

mqttClient.on('message', (topic, raw) => {
  let d;
  try { d = JSON.parse(raw.toString()); } catch { return; }

  if (topic === 'smart/home/dev_status') {
    db.saveState(d);
    push('status', d);
  } else if (topic === 'smart/home/env') {
    // 合法性校验
    if (d.temp == null || d.humi == null) return;
    if (d.temp < -10 || d.temp > 60 || d.humi < 0 || d.humi > 100) {
      console.warn('[server] env out of range, drop:', d);
      return;
    }
    db.enqueue({
      device: d.id, ts: d.ts || Date.now(),
      temp: d.temp, humi: d.humi, lux: d.lux, pir: d.pir, seq: d.seq,
    });
    push('env', d);
    checkAlarm(d);
  }
});

// ========== HTTP API ==========
const DEVICE_SET = new Set(['light', 'fan', 'humidifier']);
const ACTION_SET = new Set(['on', 'off']);

app.post('/api/device/ctrl', (req, res) => {
  const { device, action } = req.body || {};
  if (!DEVICE_SET.has(device) || !ACTION_SET.has(action)) {
    return res.status(400).json({ ok: false, error: 'invalid device or action' });
  }
  const msg = JSON.stringify({ device, action });
  mqttClient.publish('smart/home/cmd', msg, { qos: 1, retain: false });
  db.saveCommand({ device, action, source: 'web' });
  push('ctrl', { device, action });
  res.json({ ok: true });
});

app.get('/api/env/realtime', async (_req, res) => {
  try {
    const row = await db.latest();
    res.json(row || null);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/env/history', async (req, res) => {
  try {
    const rows = await db.listRange({ device: req.query.device, hours: req.query.hours });
    res.json(rows);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ========== 启动 ==========
server.listen(3000, () => {
  console.log('智能家居后端服务启动，端口 3000');
});
