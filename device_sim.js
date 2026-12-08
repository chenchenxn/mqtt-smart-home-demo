const mqtt = require('mqtt');

// ========== 配置 ==========
const BROKER = 'mqtt://127.0.0.1:1883';
const CLIENT_ID = 'living-01';
const WILL_TOPIC = 'smart/home/dev_status';
const DATA_TOPIC = 'smart/home/env';
const CMD_TOPIC = 'smart/home/cmd';
const OFFLINE_PAYLOAD = JSON.stringify({ id: CLIENT_ID, online: false });

// ========== 内部状态 ==========
const state = {
  temp: 26,
  humi: 55,
  lux: 300,
  pir: 0,
  pirTimer: 0,
  st: { light: 0, fan: 0, humidifier: 0 },
  seq: 0,
};

// ========== 连接 MQTT ==========
const client = mqtt.connect(BROKER, {
  clientId: CLIENT_ID,
  clean: false,
  reconnectPeriod: 3000,
  will: {
    topic: WILL_TOPIC,
    payload: OFFLINE_PAYLOAD,
    qos: 1,
    retain: true,
  },
});

// ========== 工具函数 ==========
function clamp(v, min, max) {
  return Math.max(min, Math.min(max, v));
}

function rand(min, max) {
  return Math.random() * (max - min) + min;
}

function randInt(min, max) {
  return Math.floor(rand(min, max + 1));
}

function isDaytime() {
  const h = new Date().getHours();
  return h >= 7 && h < 19;
}

function publishDevStatus() {
  const payload = JSON.stringify({
    id: CLIENT_ID,
    online: true,
    light: state.st.light,
    fan: state.st.fan,
    humidifier: state.st.humidifier,
  });
  client.publish(WILL_TOPIC, payload, { qos: 1, retain: true });
}

// ========== 事件绑定 ==========
client.on('connect', () => {
  console.log(`[${CLIENT_ID}] connected`);
  publishDevStatus();

  client.subscribe(CMD_TOPIC, { qos: 1 }, (err) => {
    if (err) console.error('[ERR] subscribe failed:', err.message);
    else console.log(`[${CLIENT_ID}] subscribed ${CMD_TOPIC}`);
  });
});

client.on('reconnect', () => {
  console.log(`[${CLIENT_ID}] reconnecting...`);
});

client.on('close', () => {
  console.log(`[${CLIENT_ID}] connection closed`);
});

client.on('error', (err) => {
  console.error(`[${CLIENT_ID}] error:`, err.message);
});

client.on('message', (topic, raw) => {
  if (topic !== CMD_TOPIC) return;
  let msg;
  try {
    msg = JSON.parse(raw.toString());
  } catch (e) {
    console.warn('[WARN] invalid cmd payload:', raw.toString());
    return;
  }
  const { device, action } = msg;
  if (device && Object.prototype.hasOwnProperty.call(state.st, device)) {
    state.st[device] = (action === 'on' ? 1 : 0);
    console.log(`[${CLIENT_ID}] cmd ${device} action=${action} st=${state.st[device]}`);
    publishDevStatus();
  } else {
    console.warn('[WARN] unknown device:', device);
  }
});

// ========== 定时发布 ==========
setInterval(() => {
  // 温度随机游走
  state.temp = clamp(state.temp + rand(-0.6, 0.6), 18, 35);
  // 湿度与温度反向关联
  state.humi = clamp(55 - (state.temp - 26) * 3 + rand(-2, 2), 30, 85);
  // 光照
  state.lux = isDaytime() ? randInt(200, 700) : randInt(40, 100);
  // PIR 停留切换（约 5~30 s 切换一次）
  state.pirTimer -= 1;
  if (state.pirTimer <= 0) {
    state.pir = state.pir ? 0 : 1;
    state.pirTimer = randInt(5, 30);
  }

  const payload = JSON.stringify({
    id: CLIENT_ID,
    temp: +state.temp.toFixed(1),
    humi: +state.humi.toFixed(1),
    lux: state.lux,
    pir: state.pir,
    st: { ...state.st },
    seq: ++state.seq,
    ts: Date.now(),
  });

  client.publish(DATA_TOPIC, payload, { qos: 0 }, (err) => {
    if (err) console.error('[ERR] publish:', err.message);
  });
}, 1000);
