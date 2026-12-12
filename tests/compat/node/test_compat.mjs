import assert from "node:assert/strict";
import amqp from "amqplib";
import mqtt from "mqtt";

const host = process.env.RUSTMQ_HOST || "127.0.0.1";
const amqpPort = Number(process.env.RUSTMQ_AMQP_PORT || 25672);
const mqttPort = Number(process.env.RUSTMQ_MQTT_PORT || 21883);

async function testAmqplibOfficialSdk() {
  console.log(`[Node 1/2] Official amqplib (${host}:${amqpPort})...`);
  const conn = await amqp.connect(`amqp://guest:guest@${host}:${amqpPort}/`);
  try {
    const ch = await conn.createConfirmChannel();
    await ch.prefetch(5);

    // 1. Standard Topic + Publisher Confirm + Ack round-trip.
    await ch.assertExchange("node.topic", "topic", { durable: true });
    await ch.assertQueue("node.events.q", { durable: true });
    await ch.bindQueue("node.events.q", "node.topic", "app.#");

    ch.publish("node.topic", "app.user.signup", Buffer.from("node-payload-1"), {
      persistent: true,
      headers: { runtime: "nodejs", version: 26 },
    });
    await ch.waitForConfirms();

    const msg = await ch.get("node.events.q", { noAck: false });
    assert.ok(msg, "expected message in node.events.q");
    assert.equal(msg.content.toString("utf8"), "node-payload-1");
    assert.equal(msg.properties.headers.runtime, "nodejs");
    ch.ack(msg);

    // 2. Non-destructive RabbitMQ Stream Queue via AMQP 0-9-1 (`x-queue-type: "stream"` + `x-stream-offset: "first"`).
    await ch.assertQueue("node.stream.q", {
      durable: true,
      arguments: { "x-queue-type": "stream" },
    });
    for (const item of ["stream-a", "stream-b"]) {
      ch.sendToQueue("node.stream.q", Buffer.from(item), { persistent: true });
    }
    await ch.waitForConfirms();

    const readStream = async (tag) => {
      const chSub = await conn.createChannel();
      await chSub.prefetch(10);
      try {
        return await new Promise((resolve, reject) => {
          const got = [];
          const timer = setTimeout(() => reject(new Error(`${tag} timed out, got=${got}`)), 5000);
          chSub.consume(
            "node.stream.q",
            (m) => {
              if (!m) return;
              got.push(m.content.toString("utf8"));
              chSub.ack(m);
              if (got.length === 2) {
                clearTimeout(timer);
                resolve(got);
              }
            },
            { consumerTag: tag, arguments: { "x-stream-offset": "first" } }
          );
        });
      } finally {
        await chSub.close();
      }
    };

    const c1 = await readStream("node-stream-c1");
    const c2 = await readStream("node-stream-c2");
    assert.deepEqual(c1, ["stream-a", "stream-b"]);
    assert.deepEqual(c2, ["stream-a", "stream-b"]);

    await ch.close();
  } finally {
    await conn.close();
  }
  console.log("[Node 1/2] PASS: amqplib (Confirms, Topic, Headers, Non-Destructive Stream Queue replay)");
}

async function testMqttJsOfficialSdk() {
  console.log(`[Node 2/2] Official mqtt.js v5 (${host}:${mqttPort})...`);
  await new Promise((resolve, reject) => {
    const client = mqtt.connect(`mqtt://${host}:${mqttPort}`, {
      clientId: "node-mqttjs-compat",
      username: "guest",
      password: "guest",
      protocolVersion: 5,
      reconnectPeriod: 0,
    });
    const timer = setTimeout(() => {
      client.end(true);
      reject(new Error("mqtt.js timed out"));
    }, 5000);

    client.on("error", (err) => {
      clearTimeout(timer);
      client.end(true);
      reject(err);
    });
    client.on("connect", () => {
      client.subscribe("node/+/ping", { qos: 1 }, (err) => {
        if (err) {
          clearTimeout(timer);
          client.end(true);
          return reject(err);
        }
        client.publish("node/edge1/ping", "pong-from-mqttjs", { qos: 1 });
      });
    });
    client.on("message", (topic, payload) => {
      clearTimeout(timer);
      try {
        assert.equal(topic, "node/edge1/ping");
        assert.equal(payload.toString("utf8"), "pong-from-mqttjs");
        client.end(false, () => resolve());
      } catch (e) {
        client.end(true);
        reject(e);
      }
    });
  });
  console.log("[Node 2/2] PASS: mqtt.js v5");
}

async function main() {
  const suites = [
    ["Node amqplib", testAmqplibOfficialSdk],
    ["Node mqtt.js v5", testMqttJsOfficialSdk],
  ];
  let failed = 0;
  for (const [name, fn] of suites) {
    try {
      await fn();
    } catch (err) {
      console.error(`FAIL [${name}]:`, err);
      failed++;
    }
  }
  if (failed > 0) {
    console.error(`${failed}/${suites.length} Node.js official SDK suites failed!`);
    process.exit(1);
  }
  console.log("ALL 2/2 NODE.JS OFFICIAL SDK SUITES PASSED!");
}

main();
