import { describe, test } from "node:test";
import assert from "node:assert/strict";
import amqp from "amqplib";
import { amqpUrl, sleep, uid, waitUntil, withTimeout } from "./helpers.mjs";

async function withAmqp(fn) {
  const conn = await amqp.connect(amqpUrl());
  conn.on("error", () => {});
  try {
    return await fn(conn);
  } finally {
    try {
      await conn.close();
    } catch (_) {}
  }
}

async function consumeN(ch, queue, count, opts = {}) {
  const { timeoutMs = 4000, autoAck = true, consumeOpts = {} } = opts;
  const items = [];
  let consumerTag = null;
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`consumeN(${queue}) timed out: got ${items.length}/${count}`)),
        timeoutMs
      );
      ch.consume(
        queue,
        (msg) => {
          if (!msg) return;
          items.push(msg);
          if (autoAck && !consumeOpts.noAck) {
            ch.ack(msg);
          }
          if (items.length >= count) {
            clearTimeout(timer);
            resolve();
          }
        },
        consumeOpts
      )
        .then((res) => {
          consumerTag = res.consumerTag;
        })
        .catch((err) => {
          clearTimeout(timer);
          reject(err);
        });
    });
  } finally {
    if (consumerTag) {
      try {
        await ch.cancel(consumerTag);
      } catch (_) {}
    }
  }
  return items;
}

describe("AMQP 0-9-1 (amqplib)", () => {
  test("direct and fanout exchange routing", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const exDirect = uid("node.ex.direct");
      const qDirectA = uid("node.q.direct.a");
      const qDirectB = uid("node.q.direct.b");

      await ch.assertExchange(exDirect, "direct", { durable: false });
      await ch.assertQueue(qDirectA, { durable: false });
      await ch.assertQueue(qDirectB, { durable: false });
      await ch.bindQueue(qDirectA, exDirect, "alpha");
      await ch.bindQueue(qDirectB, exDirect, "beta");

      ch.publish(exDirect, "alpha", Buffer.from("for-alpha"));
      ch.publish(exDirect, "beta", Buffer.from("for-beta"));
      ch.publish(exDirect, "gamma", Buffer.from("dropped"));
      await ch.waitForConfirms();

      const mA = await ch.get(qDirectA, { noAck: true });
      const mB = await ch.get(qDirectB, { noAck: true });
      assert.ok(mA, "expected message in direct queue A");
      assert.ok(mB, "expected message in direct queue B");
      assert.equal(mA.content.toString("utf8"), "for-alpha");
      assert.equal(mB.content.toString("utf8"), "for-beta");
      assert.equal(await ch.get(qDirectA, { noAck: true }), false);
      assert.equal(await ch.get(qDirectB, { noAck: true }), false);

      // Fanout broadcasts to every bound queue ignoring routing key
      const exFanout = uid("node.ex.fanout");
      const qFan1 = uid("node.q.fan.1");
      const qFan2 = uid("node.q.fan.2");
      await ch.assertExchange(exFanout, "fanout", { durable: false });
      await ch.assertQueue(qFan1, { durable: false });
      await ch.assertQueue(qFan2, { durable: false });
      await ch.bindQueue(qFan1, exFanout, "");
      await ch.bindQueue(qFan2, exFanout, "ignored-key");

      ch.publish(exFanout, "any.routing.key", Buffer.from("broadcast-1"));
      await ch.waitForConfirms();

      const f1 = await ch.get(qFan1, { noAck: true });
      const f2 = await ch.get(qFan2, { noAck: true });
      assert.equal(f1?.content.toString("utf8"), "broadcast-1");
      assert.equal(f2?.content.toString("utf8"), "broadcast-1");
      await ch.close();
    });
  });

  test("topic exchange wildcards (* and #) routing", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const ex = uid("node.ex.topic");
      const qStar = uid("node.q.topic.star");
      const qHash = uid("node.q.topic.hash");

      await ch.assertExchange(ex, "topic", { durable: false });
      await ch.assertQueue(qStar, { durable: false });
      await ch.assertQueue(qHash, { durable: false });
      await ch.bindQueue(qStar, ex, "orders.*.created");
      await ch.bindQueue(qHash, ex, "orders.#");

      ch.publish(ex, "orders.us.created", Buffer.from("m1"));
      ch.publish(ex, "orders.eu.west.created", Buffer.from("m2"));
      ch.publish(ex, "orders", Buffer.from("m3"));
      ch.publish(ex, "billing.us.created", Buffer.from("m4"));
      await ch.waitForConfirms();

      const starMsgs = [];
      for (;;) {
        const m = await ch.get(qStar, { noAck: true });
        if (!m) break;
        starMsgs.push(m.content.toString("utf8"));
      }
      const hashMsgs = [];
      for (;;) {
        const m = await ch.get(qHash, { noAck: true });
        if (!m) break;
        hashMsgs.push(m.content.toString("utf8"));
      }

      assert.deepEqual(starMsgs, ["m1"]);
      assert.deepEqual(hashMsgs, ["m1", "m2", "m3"]);
      await ch.close();
    });
  });

  test("headers exchange routing (x-match=all and x-match=any)", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const ex = uid("node.ex.headers");
      const qAll = uid("node.q.hdr.all");
      const qAny = uid("node.q.hdr.any");

      await ch.assertExchange(ex, "headers", { durable: false });
      await ch.assertQueue(qAll, { durable: false });
      await ch.assertQueue(qAny, { durable: false });
      await ch.bindQueue(qAll, ex, "", { "x-match": "all", env: "prod", tier: "gold" });
      await ch.bindQueue(qAny, ex, "", { "x-match": "any", env: "prod", tier: "gold" });

      ch.publish(ex, "", Buffer.from("both"), { headers: { env: "prod", tier: "gold" } });
      ch.publish(ex, "", Buffer.from("only-env"), { headers: { env: "prod", tier: "silver" } });
      ch.publish(ex, "", Buffer.from("none"), { headers: { env: "dev", tier: "bronze" } });
      await ch.waitForConfirms();

      const allGot = [];
      for (;;) {
        const m = await ch.get(qAll, { noAck: true });
        if (!m) break;
        allGot.push(m.content.toString("utf8"));
      }
      const anyGot = [];
      for (;;) {
        const m = await ch.get(qAny, { noAck: true });
        if (!m) break;
        anyGot.push(m.content.toString("utf8"));
      }

      assert.deepEqual(allGot, ["both"]);
      assert.deepEqual(anyGot, ["both", "only-env"]);
      await ch.close();
    });
  });

  test("publisher confirms and mandatory return for unroutable messages", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const ex = uid("node.ex.mandatory");
      const q = uid("node.q.mandatory");

      await ch.assertExchange(ex, "direct", { durable: false });
      await ch.assertQueue(q, { durable: false });
      await ch.bindQueue(q, ex, "bound.key");

      const returnedPromise = withTimeout(
        new Promise((resolve) => {
          ch.once("return", (msg) => resolve(msg));
        }),
        4000,
        "basic.return"
      );

      ch.publish(ex, "unroutable.key", Buffer.from("bounce-back"), {
        mandatory: true,
        headers: { trace: "ret-1" },
      });
      ch.publish(ex, "bound.key", Buffer.from("routed-ok"), { mandatory: true });
      await ch.waitForConfirms();

      const ret = await returnedPromise;
      assert.equal(ret.fields.replyCode, 312);
      assert.equal(ret.fields.exchange, ex);
      assert.equal(ret.fields.routingKey, "unroutable.key");
      assert.equal(ret.content.toString("utf8"), "bounce-back");
      assert.equal(ret.properties.headers.trace, "ret-1");

      const delivered = await ch.get(q, { noAck: true });
      assert.equal(delivered?.content.toString("utf8"), "routed-ok");
      await ch.close();
    });
  });

  test("large 200 KiB multi-frame body with rich headers and properties", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const q = uid("node.q.large");
      await ch.assertQueue(q, { durable: false });

      const size = 200 * 1024;
      const payload = Buffer.alloc(size);
      for (let i = 0; i < size; i += 1) {
        payload[i] = (i * 31 + 17) & 0xff;
      }

      const ts = Math.floor(Date.now() / 1000);
      ch.sendToQueue(q, payload, {
        contentType: "application/octet-stream",
        contentEncoding: "identity",
        deliveryMode: 2,
        priority: 5,
        correlationId: "corr-200k",
        replyTo: "reply.target",
        messageId: "msg-200k-id",
        timestamp: ts,
        type: "binary.blob",
        userId: "guest",
        appId: "rustmq-node-compat",
        headers: {
          strVal: "hello-utf8-你好",
          intVal: 42,
          boolVal: true,
          nested: { k: "v", n: 7 },
          list: ["a", 2, false],
        },
      });
      await ch.waitForConfirms();

      const [msg] = await consumeN(ch, q, 1);
      assert.equal(msg.content.length, size);
      assert.equal(Buffer.compare(msg.content, payload), 0);
      assert.equal(msg.properties.contentType, "application/octet-stream");
      assert.equal(msg.properties.contentEncoding, "identity");
      assert.equal(msg.properties.deliveryMode, 2);
      assert.equal(msg.properties.priority, 5);
      assert.equal(msg.properties.correlationId, "corr-200k");
      assert.equal(msg.properties.replyTo, "reply.target");
      assert.equal(msg.properties.messageId, "msg-200k-id");
      assert.equal(msg.properties.timestamp, ts);
      assert.equal(msg.properties.type, "binary.blob");
      assert.equal(msg.properties.userId, "guest");
      assert.equal(msg.properties.appId, "rustmq-node-compat");
      assert.equal(msg.properties.headers.strVal, "hello-utf8-你好");
      assert.equal(msg.properties.headers.intVal, 42);
      assert.equal(msg.properties.headers.boolVal, true);
      assert.deepEqual(msg.properties.headers.nested, { k: "v", n: 7 });
      assert.deepEqual(msg.properties.headers.list, ["a", 2, false]);
      await ch.close();
    });
  });

  test("priority queue (x-max-priority) delivers higher priority messages first", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const q = uid("node.q.priority");
      await ch.assertQueue(q, {
        durable: false,
        arguments: { "x-max-priority": 10 },
      });

      ch.sendToQueue(q, Buffer.from("p1"), { priority: 1 });
      ch.sendToQueue(q, Buffer.from("p9"), { priority: 9 });
      ch.sendToQueue(q, Buffer.from("p5"), { priority: 5 });
      ch.sendToQueue(q, Buffer.from("p10"), { priority: 10 });
      ch.sendToQueue(q, Buffer.from("p0"), { priority: 0 });
      await ch.waitForConfirms();

      const order = [];
      for (let i = 0; i < 5; i += 1) {
        const m = await ch.get(q, { noAck: true });
        assert.ok(m, `expected message #${i + 1}`);
        order.push(m.content.toString("utf8"));
      }
      assert.deepEqual(order, ["p10", "p9", "p5", "p1", "p0"]);
      await ch.close();
    });
  });

  test("nack/reject without requeue routes to DLX with x-death and nack requeue sets redelivered=true", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const dlx = uid("node.dlx");
      const dlq = uid("node.dlq");
      const srcEx = uid("node.src.ex");
      const srcQ = uid("node.src.q");

      await ch.assertExchange(dlx, "direct", { durable: false });
      await ch.assertQueue(dlq, { durable: false });
      await ch.bindQueue(dlq, dlx, "dead.rk");

      await ch.assertExchange(srcEx, "direct", { durable: false });
      await ch.assertQueue(srcQ, {
        durable: false,
        arguments: {
          "x-dead-letter-exchange": dlx,
          "x-dead-letter-routing-key": "dead.rk",
        },
      });
      await ch.bindQueue(srcQ, srcEx, "work.rk");

      ch.publish(srcEx, "work.rk", Buffer.from("requeue-then-dead"));
      ch.publish(srcEx, "work.rk", Buffer.from("direct-reject"));
      await ch.waitForConfirms();

      // 1. Nack with requeue=true -> redelivered=true
      const m1First = await ch.get(srcQ, { noAck: false });
      assert.ok(m1First);
      assert.equal(m1First.content.toString("utf8"), "requeue-then-dead");
      assert.equal(m1First.fields.redelivered, false);
      ch.nack(m1First, false, true);

      const m1Redeliv = await waitUntil(() => ch.get(srcQ, { noAck: false }), 2000, 30, "redelivery");
      assert.equal(m1Redeliv.content.toString("utf8"), "requeue-then-dead");
      assert.equal(m1Redeliv.fields.redelivered, true);
      // Now nack without requeue -> should go to DLX
      ch.nack(m1Redeliv, false, false);

      // 2. Reject without requeue -> should also go to DLX
      const m2 = await waitUntil(() => ch.get(srcQ, { noAck: false }), 2000, 30, "second msg");
      assert.equal(m2.content.toString("utf8"), "direct-reject");
      ch.reject(m2, false);

      const dlqMsgs = await consumeN(ch, dlq, 2, { timeoutMs: 3000 });
      const bodies = dlqMsgs.map((m) => m.content.toString("utf8"));
      assert.deepEqual(bodies, ["requeue-then-dead", "direct-reject"]);

      for (const dead of dlqMsgs) {
        const xDeath = dead.properties.headers?.["x-death"];
        assert.ok(Array.isArray(xDeath) && xDeath.length >= 1, "expected x-death header array");
        assert.equal(xDeath[0].reason, "rejected");
        assert.equal(xDeath[0].queue, srcQ);
        assert.equal(xDeath[0].exchange, srcEx);
        assert.ok(xDeath[0].count >= 1);
      }
      await ch.close();
    });
  });

  test("queue x-message-ttl and per-message expiration route expired messages to DLX", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const dlx = uid("node.ttl.dlx");
      const dlqQueueTtl = uid("node.ttl.dlq.q");
      const dlqMsgTtl = uid("node.ttl.dlq.m");

      await ch.assertExchange(dlx, "direct", { durable: false });
      await ch.assertQueue(dlqQueueTtl, { durable: false });
      await ch.assertQueue(dlqMsgTtl, { durable: false });
      await ch.bindQueue(dlqQueueTtl, dlx, "q-expired");
      await ch.bindQueue(dlqMsgTtl, dlx, "m-expired");

      const qWithTtl = uid("node.q.ttl");
      await ch.assertQueue(qWithTtl, {
        durable: false,
        arguments: {
          "x-message-ttl": 200,
          "x-dead-letter-exchange": dlx,
          "x-dead-letter-routing-key": "q-expired",
        },
      });

      const qForPerMsg = uid("node.q.permsg.ttl");
      await ch.assertQueue(qForPerMsg, {
        durable: false,
        arguments: {
          "x-dead-letter-exchange": dlx,
          "x-dead-letter-routing-key": "m-expired",
        },
      });

      ch.sendToQueue(qWithTtl, Buffer.from("expired-by-queue-ttl"));
      ch.sendToQueue(qForPerMsg, Buffer.from("expired-by-msg-ttl"), { expiration: "200" });
      await ch.waitForConfirms();

      const [d1] = await consumeN(ch, dlqQueueTtl, 1, { timeoutMs: 3000 });
      assert.equal(d1.content.toString("utf8"), "expired-by-queue-ttl");
      const xd1 = d1.properties.headers?.["x-death"];
      assert.ok(Array.isArray(xd1) && xd1.length >= 1, "expected x-death on queue-TTL expired message");
      assert.equal(xd1[0].reason, "expired");
      assert.equal(xd1[0].queue, qWithTtl);

      const [d2] = await consumeN(ch, dlqMsgTtl, 1, { timeoutMs: 3000 });
      assert.equal(d2.content.toString("utf8"), "expired-by-msg-ttl");
      const xd2 = d2.properties.headers?.["x-death"];
      assert.ok(Array.isArray(xd2) && xd2.length >= 1, "expected x-death on per-msg-TTL expired message");
      assert.equal(xd2[0].reason, "expired");
      assert.equal(xd2[0].queue, qForPerMsg);
      await ch.close();
    });
  });

  test("exchange-to-exchange (E2E) binding and alternate-exchange routing", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();

      // E2E: exSrc (topic) -> exDst (direct) -> qE2E
      const exSrc = uid("node.e2e.src");
      const exDst = uid("node.e2e.dst");
      const qE2E = uid("node.e2e.q");

      await ch.assertExchange(exSrc, "topic", { durable: false });
      await ch.assertExchange(exDst, "direct", { durable: false });
      await ch.assertQueue(qE2E, { durable: false });
      await ch.bindExchange(exDst, exSrc, "e2e.*");
      await ch.bindQueue(qE2E, exDst, "e2e.hit");

      ch.publish(exSrc, "e2e.hit", Buffer.from("via-e2e"));
      await ch.waitForConfirms();

      const e2eMsg = await ch.get(qE2E, { noAck: true });
      assert.equal(e2eMsg?.content.toString("utf8"), "via-e2e");

      // Alternate Exchange: primary (direct, alternate-exchange=ae) -> unroutable goes to ae (fanout) -> qAlt
      const exAlt = uid("node.ae.fallback");
      const exPrimary = uid("node.ae.primary");
      const qMain = uid("node.ae.main.q");
      const qAlt = uid("node.ae.alt.q");

      await ch.assertExchange(exAlt, "fanout", { durable: false });
      await ch.assertExchange(exPrimary, "direct", {
        durable: false,
        arguments: { "alternate-exchange": exAlt },
      });
      await ch.assertQueue(qMain, { durable: false });
      await ch.assertQueue(qAlt, { durable: false });
      await ch.bindQueue(qMain, exPrimary, "known");
      await ch.bindQueue(qAlt, exAlt, "");

      ch.publish(exPrimary, "known", Buffer.from("matched"));
      ch.publish(exPrimary, "unknown.key", Buffer.from("fallback-payload"));
      await ch.waitForConfirms();

      const mainMsg = await ch.get(qMain, { noAck: true });
      const altMsg = await ch.get(qAlt, { noAck: true });
      assert.equal(mainMsg?.content.toString("utf8"), "matched");
      assert.equal(altMsg?.content.toString("utf8"), "fallback-payload");
      assert.equal(await ch.get(qAlt, { noAck: true }), false);
      await ch.close();
    });
  });

  test("x-delayed-message exchange and x-consistent-hash exchange", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();

      // 1. x-delayed-message
      const exDelay = uid("node.ex.delayed");
      const qDelay = uid("node.q.delayed");
      await ch.assertExchange(exDelay, "x-delayed-message", {
        durable: false,
        arguments: { "x-delayed-type": "direct" },
      });
      await ch.assertQueue(qDelay, { durable: false });
      await ch.bindQueue(qDelay, exDelay, "delay.rk");

      const t0 = Date.now();
      ch.publish(exDelay, "delay.rk", Buffer.from("delayed-hello"), {
        headers: { "x-delay": 300 },
      });
      await ch.waitForConfirms();

      // Should not be immediately available
      const immediate = await ch.get(qDelay, { noAck: true });
      assert.equal(immediate, false, "delayed message must not be delivered immediately");

      const [delayedMsg] = await consumeN(ch, qDelay, 1, { timeoutMs: 3000 });
      const elapsed = Date.now() - t0;
      assert.equal(delayedMsg.content.toString("utf8"), "delayed-hello");
      assert.ok(elapsed >= 200, `expected delay >= 200ms, got ${elapsed}ms`);

      // 2. x-consistent-hash
      const exHash = uid("node.ex.chash");
      const qH1 = uid("node.q.chash.1");
      const qH2 = uid("node.q.chash.2");
      await ch.assertExchange(exHash, "x-consistent-hash", { durable: false });
      await ch.assertQueue(qH1, { durable: false });
      await ch.assertQueue(qH2, { durable: false });
      await ch.bindQueue(qH1, exHash, "10");
      await ch.bindQueue(qH2, exHash, "10");

      // Same routing key must stick to the same queue
      for (let i = 0; i < 10; i += 1) {
        ch.publish(exHash, "same-partition-key", Buffer.from(`sticky-${i}`));
      }
      await ch.waitForConfirms();

      let sticky1 = 0;
      let sticky2 = 0;
      while (await ch.get(qH1, { noAck: true })) sticky1 += 1;
      while (await ch.get(qH2, { noAck: true })) sticky2 += 1;
      assert.equal(sticky1 + sticky2, 10);
      assert.ok(sticky1 === 10 || sticky2 === 10, `same key should route deterministically, got ${sticky1}/${sticky2}`);

      // Many distinct keys should distribute across both queues
      for (let i = 0; i < 40; i += 1) {
        ch.publish(exHash, `user-key-${i}`, Buffer.from(`spread-${i}`));
      }
      await ch.waitForConfirms();

      let spread1 = 0;
      let spread2 = 0;
      while (await ch.get(qH1, { noAck: true })) spread1 += 1;
      while (await ch.get(qH2, { noAck: true })) spread2 += 1;
      assert.equal(spread1 + spread2, 40);
      assert.ok(spread1 > 0 && spread2 > 0, `expected distribution across both queues, got ${spread1}/${spread2}`);
      await ch.close();
    });
  });

  test("quorum queue (x-delivery-limit -> DLX)", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const dlx = uid("node.quorum.dlx");
      const dlq = uid("node.quorum.dlq");
      const qq = uid("node.q.quorum");

      await ch.assertExchange(dlx, "direct", { durable: true });
      await ch.assertQueue(dlq, { durable: true });
      await ch.bindQueue(dlq, dlx, "poison");

      await ch.assertQueue(qq, {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-delivery-limit": 2,
          "x-dead-letter-exchange": dlx,
          "x-dead-letter-routing-key": "poison",
        },
      });

      ch.sendToQueue(qq, Buffer.from("poison-pill"), { persistent: true });
      await ch.waitForConfirms();

      // Requeue each delivery; after exceeding x-delivery-limit=2, broker dead-letters it
      let deliveries = 0;
      for (let attempt = 0; attempt < 2; attempt += 1) {
        const m = await waitUntil(() => ch.get(qq, { noAck: false }), 2000, 30, `quorum delivery #${attempt + 1}`);
        assert.equal(m.content.toString("utf8"), "poison-pill");
        deliveries += 1;
        ch.nack(m, false, true);
      }

      // Should now be dead-lettered into DLQ and absent from quorum queue
      const [dead] = await consumeN(ch, dlq, 1, { timeoutMs: 3000 });
      assert.equal(deliveries, 2);
      assert.equal(dead.content.toString("utf8"), "poison-pill");
      assert.equal(await ch.get(qq, { noAck: true }), false);
      await ch.close();
    });
  });

  test("non-destructive stream queue (x-stream-offset=first) dual consumers", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const sq = uid("node.q.stream");
      await ch.assertQueue(sq, {
        durable: true,
        arguments: { "x-queue-type": "stream" },
      });

      const expected = ["s-0", "s-1", "s-2"];
      for (const item of expected) {
        ch.sendToQueue(sq, Buffer.from(item), { persistent: true });
      }
      await ch.waitForConfirms();

      const readAll = async (tag) => {
        const sub = await conn.createChannel();
        await sub.prefetch(10);
        try {
          const msgs = await consumeN(sub, sq, expected.length, {
            timeoutMs: 4000,
            consumeOpts: {
              consumerTag: tag,
              arguments: { "x-stream-offset": "first" },
            },
          });
          return msgs.map((m) => m.content.toString("utf8"));
        } finally {
          await sub.close();
        }
      };

      const r1 = await readAll(uid("stream-c1"));
      const r2 = await readAll(uid("stream-c2"));
      assert.deepEqual(r1, expected);
      assert.deepEqual(r2, expected);
      await ch.close();
    });
  });

  test("single active consumer (x-single-active-consumer) failover and QoS prefetch=1 backpressure", async () => {
    await withAmqp(async (conn) => {
      // Part A: Single Active Consumer failover
      const pubCh = await conn.createConfirmChannel();
      const qSac = uid("node.q.sac");
      await pubCh.assertQueue(qSac, {
        durable: false,
        arguments: { "x-single-active-consumer": true },
      });

      const ch1 = await conn.createChannel();
      const ch2 = await conn.createChannel();
      const c1Got = [];
      const c2Got = [];

      const { consumerTag: tag1 } = await ch1.consume(qSac, (m) => {
        if (!m) return;
        c1Got.push(m.content.toString("utf8"));
        ch1.ack(m);
      });
      const { consumerTag: tag2 } = await ch2.consume(qSac, (m) => {
        if (!m) return;
        c2Got.push(m.content.toString("utf8"));
        ch2.ack(m);
      });

      for (let i = 0; i < 4; i += 1) {
        pubCh.sendToQueue(qSac, Buffer.from(`batch1-${i}`));
      }
      await pubCh.waitForConfirms();
      await waitUntil(() => c1Got.length === 4, 3000, 30, "SAC consumer 1 receives batch1");
      await sleep(150);
      assert.deepEqual(c1Got, ["batch1-0", "batch1-1", "batch1-2", "batch1-3"]);
      assert.equal(c2Got.length, 0, "standby SAC consumer must not receive messages while active consumer is alive");

      // Cancel active consumer 1 -> consumer 2 must take over
      await ch1.cancel(tag1);
      for (let i = 0; i < 3; i += 1) {
        pubCh.sendToQueue(qSac, Buffer.from(`batch2-${i}`));
      }
      await pubCh.waitForConfirms();
      await waitUntil(() => c2Got.length === 3, 3000, 30, "SAC consumer 2 takes over batch2");
      assert.deepEqual(c2Got, ["batch2-0", "batch2-1", "batch2-2"]);
      await ch2.cancel(tag2);
      await ch1.close();
      await ch2.close();

      // Part B: QoS prefetch=1 backpressure
      const qQos = uid("node.q.qos");
      await pubCh.assertQueue(qQos, { durable: false });
      for (let i = 1; i <= 3; i += 1) {
        pubCh.sendToQueue(qQos, Buffer.from(`qos-${i}`));
      }
      await pubCh.waitForConfirms();

      const qosCh = await conn.createChannel();
      await qosCh.prefetch(1);
      const unacked = [];
      const { consumerTag: qosTag } = await qosCh.consume(qQos, (m) => {
        if (m) unacked.push(m);
      });

      await waitUntil(() => unacked.length >= 1, 2000, 20, "prefetch msg 1");
      await sleep(200);
      assert.equal(unacked.length, 1, "prefetch=1 must hold back further messages until ACK");
      assert.equal(unacked[0].content.toString("utf8"), "qos-1");

      qosCh.ack(unacked[0]);
      await waitUntil(() => unacked.length >= 2, 2000, 20, "prefetch msg 2");
      await sleep(150);
      assert.equal(unacked.length, 2, "prefetch=1 must deliver only 1 more message after 1 ACK");
      assert.equal(unacked[1].content.toString("utf8"), "qos-2");

      qosCh.ack(unacked[1]);
      await waitUntil(() => unacked.length === 3, 2000, 20, "prefetch msg 3");
      assert.equal(unacked[2].content.toString("utf8"), "qos-3");
      qosCh.ack(unacked[2]);

      await qosCh.cancel(qosTag);
      await qosCh.close();
      await pubCh.close();
    });
  });

  test("x-max-length overflow policies (drop-head and reject-publish)", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();

      // 1. drop-head
      const qDrop = uid("node.q.maxlen.drop");
      await ch.assertQueue(qDrop, {
        durable: false,
        arguments: { "x-max-length": 2, "x-overflow": "drop-head" },
      });
      ch.sendToQueue(qDrop, Buffer.from("m1"));
      ch.sendToQueue(qDrop, Buffer.from("m2"));
      ch.sendToQueue(qDrop, Buffer.from("m3"));
      await ch.waitForConfirms();

      const kept = [];
      for (;;) {
        const m = await ch.get(qDrop, { noAck: true });
        if (!m) break;
        kept.push(m.content.toString("utf8"));
      }
      assert.deepEqual(kept, ["m2", "m3"]);

      // 2. reject-publish (publisher confirm NACK + existing messages preserved)
      const qRej = uid("node.q.maxlen.reject");
      await ch.assertQueue(qRej, {
        durable: false,
        arguments: { "x-max-length": 2, "x-overflow": "reject-publish" },
      });
      ch.sendToQueue(qRej, Buffer.from("keep-1"));
      ch.sendToQueue(qRej, Buffer.from("keep-2"));
      await ch.waitForConfirms();

      ch.sendToQueue(qRej, Buffer.from("overflow-rejected"));
      await assert.rejects(
        () => ch.waitForConfirms(),
        /nack/i,
        "reject-publish overflow must NACK publisher confirm"
      );

      const retained = [];
      for (;;) {
        const m = await ch.get(qRej, { noAck: true });
        if (!m) break;
        retained.push(m.content.toString("utf8"));
      }
      assert.deepEqual(retained, ["keep-1", "keep-2"]);
      await ch.close();
    });
  });

  test("direct reply-to RPC (amq.rabbitmq.reply-to)", async () => {
    await withAmqp(async (conn) => {
      const serverCh = await conn.createChannel();
      const clientCh = await conn.createConfirmChannel();
      const rpcQueue = uid("node.q.rpc");
      await serverCh.assertQueue(rpcQueue, { durable: false });

      const { consumerTag: srvTag } = await serverCh.consume(rpcQueue, (req) => {
        if (!req) return;
        const input = req.content.toString("utf8");
        assert.ok(
          req.properties.replyTo && req.properties.replyTo.startsWith("amq.rabbitmq.reply-to"),
          `expected rewritten replyTo, got ${req.properties.replyTo}`
        );
        serverCh.sendToQueue(req.properties.replyTo, Buffer.from(`echo:${input}`), {
          correlationId: req.properties.correlationId,
        });
        serverCh.ack(req);
      });

      const replyPromise = withTimeout(
        new Promise((resolve, reject) => {
          clientCh
            .consume(
              "amq.rabbitmq.reply-to",
              (rep) => {
                if (rep) resolve(rep);
              },
              { noAck: true }
            )
            .catch(reject);
        }),
        4000,
        "direct reply-to response"
      );

      // Give reply-to consumer registration a beat before publishing
      await sleep(50);
      clientCh.sendToQueue(rpcQueue, Buffer.from("ping-rpc"), {
        replyTo: "amq.rabbitmq.reply-to",
        correlationId: "rpc-corr-42",
      });
      await clientCh.waitForConfirms();

      const reply = await replyPromise;
      assert.equal(reply.properties.correlationId, "rpc-corr-42");
      assert.equal(reply.content.toString("utf8"), "echo:ping-rpc");

      await serverCh.cancel(srvTag);
      await serverCh.close();
      await clientCh.close();
    });
  });

  test("queue purge/delete, passive 404, redeclare mismatch 406, exclusive 405, and bad credentials", async () => {
    await withAmqp(async (conn) => {
      // 1. Purge & Delete
      const ch = await conn.createConfirmChannel();
      const q = uid("node.q.lifecycle");
      await ch.assertQueue(q, { durable: false });
      ch.sendToQueue(q, Buffer.from("p1"));
      ch.sendToQueue(q, Buffer.from("p2"));
      await ch.waitForConfirms();

      const purged = await ch.purgeQueue(q);
      assert.equal(purged.messageCount, 2);
      assert.equal(await ch.get(q, { noAck: true }), false);

      await ch.deleteQueue(q);
      await ch.close();

      // 2. Passive declare non-existent queue -> 404 NOT_FOUND
      const ch404 = await conn.createChannel();
      ch404.on("error", () => {});
      await assert.rejects(
        () => ch404.checkQueue(uid("node.q.missing")),
        (err) => err.code === 404,
        "passive checkQueue on missing queue must fail with 404"
      );

      // 3. Redeclare mismatch -> 406 PRECONDITION_FAILED
      const q406 = uid("node.q.mismatch");
      const chSetup = await conn.createChannel();
      await chSetup.assertQueue(q406, { durable: true });
      await chSetup.close();

      const ch406 = await conn.createChannel();
      ch406.on("error", () => {});
      await assert.rejects(
        () => ch406.assertQueue(q406, { durable: false }),
        (err) => err.code === 406,
        "redeclaring durable queue as non-durable must fail with 406"
      );

      // 4. Exclusive queue accessed from another connection -> 405 RESOURCE_LOCKED
      const qExcl = uid("node.q.excl");
      const chExcl = await conn.createChannel();
      await chExcl.assertQueue(qExcl, { exclusive: true, durable: false });

      const conn2 = await amqp.connect(amqpUrl());
      conn2.on("error", () => {});
      try {
        const ch405 = await conn2.createChannel();
        ch405.on("error", () => {});
        await assert.rejects(
          () => ch405.get(qExcl, { noAck: true }),
          (err) => (err.code ?? err.fields?.replyCode) === 405,
          "accessing exclusive queue from another connection must fail with 405"
        );
      } finally {
        await conn2.close();
      }
      await chExcl.close();
    });

    // 5. Bad credentials rejected
    await assert.rejects(
      () => amqp.connect(amqpUrl("guest", "wrong-password-xyz")),
      /ACCESS_REFUSED|403|Authentication|closed|ECONNRESET/i,
      "invalid AMQP 0-9-1 credentials must be rejected"
    );
  });

  test("CC and BCC header routing with BCC stripped from delivered messages", async () => {
    await withAmqp(async (conn) => {
      const ch = await conn.createConfirmChannel();
      const ex = uid("node.ex.ccbcc");
      const qMain = uid("node.q.ccbcc.main");
      const qCc = uid("node.q.ccbcc.cc");
      const qBcc = uid("node.q.ccbcc.bcc");

      await ch.assertExchange(ex, "direct", { durable: false });
      await ch.assertQueue(qMain, { durable: false });
      await ch.assertQueue(qCc, { durable: false });
      await ch.assertQueue(qBcc, { durable: false });
      await ch.bindQueue(qMain, ex, "rk.main");
      await ch.bindQueue(qCc, ex, "rk.cc");
      await ch.bindQueue(qBcc, ex, "rk.bcc");

      ch.publish(ex, "rk.main", Buffer.from("secret-copy"), {
        headers: {
          CC: ["rk.cc"],
          BCC: ["rk.bcc"],
          visible: "ok",
        },
      });
      await ch.waitForConfirms();

      for (const [label, q] of [
        ["main", qMain],
        ["cc", qCc],
        ["bcc", qBcc],
      ]) {
        const msg = await ch.get(q, { noAck: true });
        assert.ok(msg, `expected message in ${label} queue`);
        assert.equal(msg.content.toString("utf8"), "secret-copy");
        assert.equal(msg.properties.headers?.visible, "ok");
        assert.deepEqual(msg.properties.headers?.CC, ["rk.cc"]);
        assert.equal(
          msg.properties.headers?.BCC,
          undefined,
          `BCC header must be stripped on ${label} delivery`
        );
      }
      await ch.close();
    });
  });

  test("multiple channels and round-robin concurrent consumers", async () => {
    await withAmqp(async (conn) => {
      const q = uid("node.q.roundrobin");
      const pubCh = await conn.createConfirmChannel();
      await pubCh.assertQueue(q, { durable: false });

      const chA = await conn.createChannel();
      const chB = await conn.createChannel();
      await chA.prefetch(1);
      await chB.prefetch(1);

      const gotA = [];
      const gotB = [];
      const total = 12;

      const { consumerTag: tagA } = await chA.consume(q, async (m) => {
        if (!m) return;
        await sleep(10);
        chA.ack(m);
        gotA.push(m.content.toString("utf8"));
      });
      const { consumerTag: tagB } = await chB.consume(q, async (m) => {
        if (!m) return;
        await sleep(10);
        chB.ack(m);
        gotB.push(m.content.toString("utf8"));
      });

      for (let i = 0; i < total; i += 1) {
        pubCh.sendToQueue(q, Buffer.from(`rr-${i}`));
      }
      await pubCh.waitForConfirms();

      await waitUntil(() => gotA.length + gotB.length === total, 4000, 30, "all round-robin messages consumed");
      const combined = new Set([...gotA, ...gotB]);
      assert.equal(combined.size, total, "every message must be delivered exactly once");
      assert.ok(gotA.length > 0 && gotB.length > 0, `both consumers should receive work, got A=${gotA.length} B=${gotB.length}`);

      await chA.cancel(tagA);
      await chB.cancel(tagB);
      await chA.close();
      await chB.close();
      await pubCh.close();
    });
  });
});
