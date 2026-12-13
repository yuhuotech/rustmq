import { setTimeout as delay } from "node:timers/promises";

export const HOST = process.env.RUSTMQ_HOST || "127.0.0.1";
export const AMQP_PORT = Number(process.env.RUSTMQ_AMQP_PORT || 25672);
export const STREAM_PORT = Number(process.env.RUSTMQ_STREAM_PORT || 25552);
export const MQTT_PORT = Number(process.env.RUSTMQ_MQTT_PORT || 21883);
export const STOMP_PORT = Number(process.env.RUSTMQ_STOMP_PORT || 26161);

const rawMgmtAddr =
  process.env.RUSTMQ_MGMT_ADDR ||
  (process.env.RUSTMQ_MGMT_PORT
    ? `${HOST}:${process.env.RUSTMQ_MGMT_PORT}`
    : `${HOST}:25673`);

export const MGMT_ADDR = rawMgmtAddr.replace(/^https?:\/\//, "").replace(/\/+$/, "");
export const MGMT_BASE_URL = /^https?:\/\//.test(rawMgmtAddr)
  ? rawMgmtAddr.replace(/\/+$/, "")
  : `http://${MGMT_ADDR}`;

export const AMQP_USER = process.env.RUSTMQ_USER || "guest";
export const AMQP_PASS = process.env.RUSTMQ_PASS || "guest";

export function amqpUrl(user = AMQP_USER, pass = AMQP_PASS, vhost = "/") {
  const encodedVhost = vhost === "/" ? "" : encodeURIComponent(vhost);
  return `amqp://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${HOST}:${AMQP_PORT}/${encodedVhost}`;
}

export function basicAuthHeader(user = AMQP_USER, pass = AMQP_PASS) {
  return `Basic ${Buffer.from(`${user}:${pass}`).toString("base64")}`;
}

let seq = 0;
const runId = `${process.pid.toString(36)}-${Date.now().toString(36)}`;

export function uid(prefix) {
  seq += 1;
  return `${prefix}.${runId}.${seq}`;
}

export function sleep(ms) {
  return delay(ms);
}

export async function withTimeout(promise, ms, label = "operation") {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`${label} timed out after ${ms}ms`));
        }, ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export async function waitUntil(fn, timeoutMs = 4000, intervalMs = 40, label = "condition") {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      const val = await fn();
      if (val) return val;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  if (lastErr) {
    throw new Error(`${label} timed out after ${timeoutMs}ms (last error: ${lastErr.message})`);
  }
  throw new Error(`${label} timed out after ${timeoutMs}ms`);
}
