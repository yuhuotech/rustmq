import { describe, test } from "node:test";
import assert from "node:assert/strict";
import amqp from "amqplib";
import mqtt from "mqtt";
import { AMQP_PASS, AMQP_USER, HOST, MQTT_PORT, amqpUrl, sleep, uid, withTimeout } from "./helpers.mjs";

function connectMqtt(opts = {}) {
  return withTimeout(
    new Promise((resolve, reject) => {
      const client = mqtt.connect(`mqtt://${HOST}:${MQTT_PORT}`, {
        clientId: uid("node-mqtt"),
        username: AMQP_USER,
        password: AMQP_PASS,
        protocolVersion: 5,
        reconnectPeriod: 0,
        connectTimeout: 4000,
        ...opts,
      });
      const onConnect = () => {
        client.removeListener("error", onError);
        resolve(client);
      };
      const onError = (err) => {
        client.removeListener("connect", onConnect);
        client.end(true);
        reject(err);
      };
      client.once("connect", onConnect);
      client.once("error", onError);
    }),
    5000,
    "mqtt connect"
  );
}

function closeMqtt(client, force = false) {
  return new Promise((resolve) => {
    if (!client) return resolve();
    if (force) {
      client.end(true, () => resolve());
      return;
    }
    const timer = setTimeout(() => {
      client.end(true);
      resolve();
    }, 1000);
    client.end(false, () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

function subscribeAsync(client, topic, opts = {}) {
  return new Promise((resolve, reject) => {
    client.subscribe(topic, opts, (err, granted) => {
      if (err) reject(err);
      else resolve(granted);
    });
  });
}

function publishAsync(client, topic, payload, opts = {}) {
  return new Promise((resolve, reject) => {
    client.publish(topic, payload, opts, (err) => {
      if (err) reject(err);
      else resolve();
    });
  });
}

function nextMessages(client, count, timeoutMs = 4000) {
  return withTimeout(
    new Promise((resolve) => {
      const list = [];
      const handler = (topic, payload, packet) => {
        list.push({ topic, payload: payload.toString("utf8"), raw: payload, packet });
        if (list.length >= count) {
          client.removeListener("message", handler);
          resolve(list);
        }
      };
      client.on("message", handler);
    }),
    timeoutMs,
    `mqtt receive ${count} message(s)`
  );
}

describe("MQTT 3.1.1 & 5.0 (mqtt.js)", () => {
  test("MQTT 3.1.1 QoS 0/1/2 and +/# wildcards", async () => {
    const prefix = uid("m311").replace(/\./g, "_");
    const sub = await connectMqtt({ protocolVersion: 4 });
    const pub = await connectMqtt({ protocolVersion: 4 });
    try {
      await subscribeAsync(sub, `${prefix}/+/temp`, { qos: 2 });
      await subscribeAsync(sub, `${prefix}/alerts/#`, { qos: 1 });

      const recvPromise = nextMessages(sub, 4, 4000);
      await publishAsync(pub, `${prefix}/room1/temp`, "t-qos0", { qos: 0 });
      await publishAsync(pub, `${prefix}/room2/temp`, "t-qos1", { qos: 1 });
      await publishAsync(pub, `${prefix}/room3/temp`, "t-qos2", { qos: 2 });
      await publishAsync(pub, `${prefix}/alerts/fire/floor2`, "alert-hash", { qos: 1 });

      const msgs = await recvPromise;
      const byTopic = new Map(msgs.map((m) => [m.topic, m.payload]));
      assert.equal(byTopic.get(`${prefix}/room1/temp`), "t-qos0");
      assert.equal(byTopic.get(`${prefix}/room2/temp`), "t-qos1");
      assert.equal(byTopic.get(`${prefix}/room3/temp`), "t-qos2");
      assert.equal(byTopic.get(`${prefix}/alerts/fire/floor2`), "alert-hash");
    } finally {
      await closeMqtt(pub);
      await closeMqtt(sub);
    }
  });

  test("MQTT 5.0 QoS 0/1/2, wildcards (+, #), and User Properties", async () => {
    const prefix = uid("m50").replace(/\./g, "_");
    const sub = await connectMqtt({ protocolVersion: 5 });
    const pub = await connectMqtt({ protocolVersion: 5 });
    try {
      await subscribeAsync(sub, `${prefix}/+/metrics`, { qos: 2 });
      await subscribeAsync(sub, `${prefix}/events/#`, { qos: 2 });

      const recvPromise = nextMessages(sub, 3, 4000);
      await publishAsync(pub, `${prefix}/edgeA/metrics`, "q0-val", {
        qos: 0,
        properties: { userProperties: { env: "test", qosTag: "zero" } },
      });
      await publishAsync(pub, `${prefix}/edgeB/metrics`, "q1-val", {
        qos: 1,
        properties: { userProperties: { env: "test", qosTag: "one" } },
      });
      await publishAsync(pub, `${prefix}/events/sys/boot`, "q2-val", {
        qos: 2,
        properties: { userProperties: { env: "prod", sdk: "mqtt.js" } },
      });

      const msgs = await recvPromise;
      const m0 = msgs.find((m) => m.topic === `${prefix}/edgeA/metrics`);
      const m1 = msgs.find((m) => m.topic === `${prefix}/edgeB/metrics`);
      const m2 = msgs.find((m) => m.topic === `${prefix}/events/sys/boot`);

      assert.ok(m0 && m1 && m2, "expected all 3 MQTT v5 messages");
      assert.equal(m0.payload, "q0-val");
      assert.equal(m0.packet.properties?.userProperties?.qosTag, "zero");
      assert.equal(m1.payload, "q1-val");
      assert.equal(m1.packet.properties?.userProperties?.qosTag, "one");
      assert.equal(m2.payload, "q2-val");
      assert.equal(m2.packet.properties?.userProperties?.env, "prod");
      assert.equal(m2.packet.properties?.userProperties?.sdk, "mqtt.js");
    } finally {
      await closeMqtt(pub);
      await closeMqtt(sub);
    }
  });

  test("retained message set, overwrite, and empty-payload clear", async () => {
    const topic = `${uid("ret").replace(/\./g, "_")}/status`;
    const pub = await connectMqtt({ protocolVersion: 5 });
    try {
      // 1. Set retained message
      await publishAsync(pub, topic, "v1-initial", { qos: 1, retain: true });

      const sub1 = await connectMqtt({ protocolVersion: 5 });
      try {
        const p1 = nextMessages(sub1, 1, 3000);
        await subscribeAsync(sub1, topic, { qos: 1 });
        const [m1] = await p1;
        assert.equal(m1.payload, "v1-initial");
        assert.equal(m1.packet.retain, true);
      } finally {
        await closeMqtt(sub1);
      }

      // 2. Overwrite retained message
      await publishAsync(pub, topic, "v2-updated", { qos: 1, retain: true });

      const sub2 = await connectMqtt({ protocolVersion: 5 });
      try {
        const p2 = nextMessages(sub2, 1, 3000);
        await subscribeAsync(sub2, topic, { qos: 1 });
        const [m2] = await p2;
        assert.equal(m2.payload, "v2-updated");
        assert.equal(m2.packet.retain, true);
      } finally {
        await closeMqtt(sub2);
      }

      // 3. Clear retained message with empty payload + retain: true
      await publishAsync(pub, topic, Buffer.alloc(0), { qos: 1, retain: true });

      const sub3 = await connectMqtt({ protocolVersion: 5 });
      try {
        const received = [];
        sub3.on("message", (t, p) => received.push({ t, p: p.toString("utf8") }));
        await subscribeAsync(sub3, topic, { qos: 1 });
        await sleep(250);
        assert.equal(received.length, 0, "cleared retained message must not be delivered to new subscribers");
      } finally {
        await closeMqtt(sub3);
      }
    } finally {
      await closeMqtt(pub);
    }
  });

  test("LWT fires on abrupt socket destroy and does NOT fire on clean end()", async () => {
    const prefix = uid("lwt").replace(/\./g, "_");
    const abruptTopic = `${prefix}/abrupt`;
    const cleanTopic = `${prefix}/clean`;

    const watcher = await connectMqtt({ protocolVersion: 4 });
    try {
      await subscribeAsync(watcher, `${prefix}/+`, { qos: 1 });

      // 1. Abrupt socket destroy -> LWT must fire
      const lwtPromise = nextMessages(watcher, 1, 4000);
      const abruptClient = await connectMqtt({
        protocolVersion: 4,
        will: {
          topic: abruptTopic,
          payload: Buffer.from("device-crashed"),
          qos: 1,
          retain: false,
        },
      });
      // Destroy raw TCP socket without sending MQTT DISCONNECT
      abruptClient.stream.destroy();

      const [lwtMsg] = await lwtPromise;
      assert.equal(lwtMsg.topic, abruptTopic);
      assert.equal(lwtMsg.payload, "device-crashed");

      // 2. Clean end() -> LWT must NOT fire
      const cleanGot = [];
      const cleanHandler = (t, p) => {
        if (t === cleanTopic) cleanGot.push(p.toString("utf8"));
      };
      watcher.on("message", cleanHandler);

      const cleanClient = await connectMqtt({
        protocolVersion: 4,
        will: {
          topic: cleanTopic,
          payload: Buffer.from("should-not-fire"),
          qos: 1,
          retain: false,
        },
      });
      await closeMqtt(cleanClient, false);
      await sleep(300);
      watcher.removeListener("message", cleanHandler);
      assert.equal(cleanGot.length, 0, "clean DISCONNECT must suppress LWT");
    } finally {
      await closeMqtt(watcher);
    }
  });

  test("persistent session (clean: false) buffers offline QoS 1 messages and delivers on reconnect", async () => {
    const topic = `${uid("persist").replace(/\./g, "_")}/inbox`;
    const persistentId = uid("node-persist-cid");

    // 1. Connect with clean: false, subscribe QoS 1, then disconnect cleanly
    const sub1 = await connectMqtt({
      protocolVersion: 4,
      clientId: persistentId,
      clean: false,
    });
    await subscribeAsync(sub1, topic, { qos: 1 });
    await closeMqtt(sub1, false);

    // 2. While subscriber is offline, publish QoS 1 messages
    const pub = await connectMqtt({ protocolVersion: 4 });
    try {
      await publishAsync(pub, topic, "offline-msg-1", { qos: 1 });
      await publishAsync(pub, topic, "offline-msg-2", { qos: 1 });
    } finally {
      await closeMqtt(pub);
    }

    // 3. Reconnect with same clientId and clean: false -> buffered messages must be delivered
    const delivered = [];
    const sub2 = await withTimeout(
      new Promise((resolve, reject) => {
        const c = mqtt.connect(`mqtt://${HOST}:${MQTT_PORT}`, {
          clientId: persistentId,
          username: AMQP_USER,
          password: AMQP_PASS,
          protocolVersion: 4,
          clean: false,
          reconnectPeriod: 0,
        });
        c.on("message", (t, p) => {
          delivered.push({ topic: t, payload: p.toString("utf8") });
        });
        c.once("connect", () => resolve(c));
        c.once("error", (e) => {
          c.end(true);
          reject(e);
        });
      }),
      4000,
      "persistent reconnect"
    );

    try {
      await withTimeout(
        new Promise((resolve) => {
          if (delivered.length >= 2) return resolve();
          const onMsg = () => {
            if (delivered.length >= 2) {
              sub2.removeListener("message", onMsg);
              resolve();
            }
          };
          sub2.on("message", onMsg);
        }),
        4000,
        "offline buffered QoS 1 delivery"
      );

      assert.deepEqual(
        delivered.map((d) => d.payload),
        ["offline-msg-1", "offline-msg-2"]
      );
    } finally {
      await closeMqtt(sub2, false);
    }
  });

  test("bidirectional MQTT <-> AMQP 0-9-1 (amq.topic) bridge", async () => {
    const tag = uid("bridge").replace(/\./g, "_");
    const amqpConn = await amqp.connect(amqpUrl());
    const mqttClient = await connectMqtt({ protocolVersion: 5 });
    try {
      const ch = await amqpConn.createConfirmChannel();
      const qFromMqtt = uid("node.bridge.from.mqtt");
      await ch.assertQueue(qFromMqtt, { durable: false });
      await ch.bindQueue(qFromMqtt, "amq.topic", `${tag}.telemetry.*`);

      // Direction 1: MQTT publish -> AMQP 0-9-1 queue via amq.topic
      await publishAsync(mqttClient, `${tag}/telemetry/cpu`, "cpu=42%", { qos: 1 });

      const fromMqtt = await withTimeout(
        new Promise((resolve, reject) => {
          ch.consume(
            qFromMqtt,
            (m) => {
              if (!m) return;
              ch.ack(m);
              resolve(m);
            },
            {}
          ).catch(reject);
        }),
        4000,
        "MQTT -> AMQP delivery"
      );
      assert.equal(fromMqtt.fields.routingKey, `${tag}.telemetry.cpu`);
      assert.equal(fromMqtt.content.toString("utf8"), "cpu=42%");

      // Direction 2: AMQP 0-9-1 publish to amq.topic -> MQTT subscriber
      const mqttRecvPromise = nextMessages(mqttClient, 1, 4000);
      await subscribeAsync(mqttClient, `${tag}/cmd/+`, { qos: 1 });

      ch.publish("amq.topic", `${tag}.cmd.restart`, Buffer.from("do-restart"));
      await ch.waitForConfirms();

      const [fromAmqp] = await mqttRecvPromise;
      assert.equal(fromAmqp.topic, `${tag}/cmd/restart`);
      assert.equal(fromAmqp.payload, "do-restart");

      await ch.close();
    } finally {
      await closeMqtt(mqttClient);
      await amqpConn.close();
    }
  });

  test("invalid credentials rejected (v3.1.1 and v5.0)", async () => {
    for (const protocolVersion of [4, 5]) {
      await assert.rejects(
        () =>
          connectMqtt({
            protocolVersion,
            username: AMQP_USER,
            password: "invalid-mqtt-password",
          }),
        /Not authorized|Bad username|Connection refused|Authentication|closed/i,
        `MQTT v${protocolVersion === 4 ? "3.1.1" : "5.0"} must reject invalid credentials`
      );
    }
  });
});
