import { describe, test } from "node:test";
import assert from "node:assert/strict";
import amqp from "amqplib";
import rhea from "rhea";
import { AMQP_PASS, AMQP_PORT, AMQP_USER, HOST, amqpUrl, sleep, uid, withTimeout } from "./helpers.mjs";

function connectRhea({ username = AMQP_USER, password = AMQP_PASS, id = uid("rhea") } = {}) {
  const container = rhea.create_container({ id });
  const conn = container.connect({
    host: HOST,
    port: AMQP_PORT,
    username,
    password,
    reconnect: false,
  });
  return { container, conn };
}

function closeRhea(conn) {
  return new Promise((resolve) => {
    if (!conn || conn.is_closed()) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      try {
        conn.socket?.destroy();
      } catch (_) {}
      resolve();
    }, 800);
    const done = () => {
      clearTimeout(timer);
      resolve();
    };
    conn.once("connection_close", done);
    conn.once("disconnected", done);
    try {
      conn.close();
    } catch (_) {
      done();
    }
  });
}

function sendOne(targetAddress, message, opts = {}) {
  return withTimeout(
    new Promise((resolve, reject) => {
      const { container, conn } = connectRhea(opts);
      let sent = false;
      let finished = false;
      const finish = (err, result) => {
        if (finished) return;
        finished = true;
        closeRhea(conn).finally(() => {
          if (err) reject(err);
          else resolve(result);
        });
      };

      container.on("connection_error", (ctx) =>
        finish(new Error(`rhea connection_error: ${JSON.stringify(ctx.connection.error)}`))
      );
      container.on("sender_error", (ctx) =>
        finish(new Error(`rhea sender_error: ${JSON.stringify(ctx.sender.error)}`))
      );
      container.on("error", (err) => finish(err));

      container.on("sendable", (ctx) => {
        if (!sent) {
          sent = true;
          ctx.sender.send(message);
        }
      });

      container.on("accepted", (ctx) => {
        finish(null, ctx.delivery);
      });

      container.on("rejected", (ctx) => {
        finish(new Error(`message rejected: ${JSON.stringify(ctx.delivery.remote_state)}`));
      });

      conn.open_sender(targetAddress);
    }),
    6000,
    `rhea sendOne(${targetAddress})`
  );
}

function receiveOne(sourceAddress, { settle = "accept", timeoutMs = 5000 } = {}) {
  return withTimeout(
    new Promise((resolve, reject) => {
      const { container, conn } = connectRhea();
      let finished = false;
      const finish = (err, msg) => {
        if (finished) return;
        finished = true;
        closeRhea(conn).finally(() => {
          if (err) reject(err);
          else resolve(msg);
        });
      };

      container.on("connection_error", (ctx) =>
        finish(new Error(`rhea connection_error: ${JSON.stringify(ctx.connection.error)}`))
      );
      container.on("receiver_error", (ctx) =>
        finish(new Error(`rhea receiver_error: ${JSON.stringify(ctx.receiver.error)}`))
      );
      container.on("error", (err) => finish(err));

      container.on("message", (ctx) => {
        const msg = ctx.message;
        if (settle === "accept") {
          ctx.delivery.accept();
        } else if (settle === "reject") {
          ctx.delivery.reject();
        } else if (settle === "release") {
          ctx.delivery.release();
        }
        // Flush disposition frame before closing link/connection
        setTimeout(() => finish(null, msg), 80);
      });

      conn.open_receiver({
        source: { address: sourceAddress },
        autoaccept: false,
        credit_window: 1,
      });
    }),
    timeoutMs,
    `rhea receiveOne(${sourceAddress})`
  );
}

function extractBodyBuffer(body) {
  if (Buffer.isBuffer(body)) return body;
  if (body instanceof Uint8Array) return Buffer.from(body);
  if (body && typeof body === "object" && body.content !== undefined) {
    return Buffer.from(body.content);
  }
  return Buffer.from(String(body), "utf8");
}

describe("AMQP 1.0 (rhea)", () => {
  test("AmqpValue(String) send/receive round-trip with application_properties", async () => {
    const q = uid("node.amqp10.str");
    const addr = `/queues/${q}`;

    await sendOne(addr, {
      body: "hello-amqp10-string-你好",
      message_id: "id-str-1",
      correlation_id: "corr-str-1",
      subject: "greeting",
      application_properties: {
        sdk: "rhea",
        version: 3,
        active: true,
      },
    });

    const msg = await receiveOne(addr);
    assert.equal(msg.body, "hello-amqp10-string-你好");
    assert.equal(msg.application_properties?.sdk, "rhea");
    assert.equal(msg.application_properties?.version, 3);
    assert.equal(msg.application_properties?.active, true);
  });

  test("Data(Binary) section (rhea.message.data_section) send/receive round-trip", async () => {
    const q = uid("node.amqp10.bin");
    const addr = `/queues/${q}`;
    const payload = Buffer.from([0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff, 0x00, 0x42]);

    await sendOne(addr, {
      body: rhea.message.data_section(payload),
      content_type: "application/octet-stream",
    });

    const msg = await receiveOne(addr);
    assert.equal(msg.body?.typecode, 0x75, "expected AMQP 1.0 Data section (0x75)");
    const receivedBuf = extractBodyBuffer(msg.body);
    assert.equal(Buffer.compare(receivedBuf, payload), 0);
  });

  test("exchange target /exchanges/<ex>/<rk> routes to bound queue", async () => {
    const ex = uid("node.amqp10.ex");
    const q = uid("node.amqp10.bound.q");

    const conn091 = await amqp.connect(amqpUrl());
    try {
      const ch = await conn091.createChannel();
      await ch.assertExchange(ex, "topic", { durable: false });
      await ch.assertQueue(q, { durable: false });
      await ch.bindQueue(q, ex, "events.order.*");
      await ch.close();
    } finally {
      await conn091.close();
    }

    await sendOne(`/exchanges/${ex}/events.order.paid`, {
      body: "order-paid-via-amqp10-exchange",
      application_properties: { channel: "amqp10" },
    });

    const msg = await receiveOne(`/queues/${q}`);
    assert.equal(extractBodyBuffer(msg.body).toString("utf8"), "order-paid-via-amqp10-exchange");
    assert.equal(msg.application_properties?.channel, "amqp10");
  });

  test("settlement outcomes: accept(), reject() -> DLX, and release() -> redelivered", async () => {
    const dlx = uid("node.amqp10.dlx");
    const dlq = uid("node.amqp10.dlq");
    const qAccept = uid("node.amqp10.accept.q");
    const qReject = uid("node.amqp10.reject.q");
    const qRelease = uid("node.amqp10.release.q");

    const conn091 = await amqp.connect(amqpUrl());
    try {
      const ch = await conn091.createChannel();
      await ch.assertExchange(dlx, "direct", { durable: false });
      await ch.assertQueue(dlq, { durable: false });
      await ch.bindQueue(dlq, dlx, "amqp10.dead");

      await ch.assertQueue(qAccept, { durable: false });
      await ch.assertQueue(qReject, {
        durable: false,
        arguments: {
          "x-dead-letter-exchange": dlx,
          "x-dead-letter-routing-key": "amqp10.dead",
        },
      });
      await ch.assertQueue(qRelease, { durable: false });
      await ch.close();

      // 1. accept() removes message from queue
      await sendOne(`/queues/${qAccept}`, { body: "to-accept" });
      const acceptedMsg = await receiveOne(`/queues/${qAccept}`, { settle: "accept" });
      assert.equal(extractBodyBuffer(acceptedMsg.body).toString("utf8"), "to-accept");

      const verifyCh = await conn091.createChannel();
      await sleep(80);
      assert.equal(await verifyCh.get(qAccept, { noAck: true }), false, "accepted message must be removed");

      // 2. reject() routes message to DLX
      await sendOne(`/queues/${qReject}`, { body: "to-reject-dlx" });
      const rejectedMsg = await receiveOne(`/queues/${qReject}`, { settle: "reject" });
      assert.equal(extractBodyBuffer(rejectedMsg.body).toString("utf8"), "to-reject-dlx");

      const deadMsg = await receiveOne(`/queues/${dlq}`, { settle: "accept", timeoutMs: 4000 });
      assert.equal(extractBodyBuffer(deadMsg.body).toString("utf8"), "to-reject-dlx");

      // 3. release() requeues message so another consumer receives it
      await sendOne(`/queues/${qRelease}`, { body: "to-release-requeue" });
      const firstDelivery = await receiveOne(`/queues/${qRelease}`, { settle: "release" });
      assert.equal(extractBodyBuffer(firstDelivery.body).toString("utf8"), "to-release-requeue");

      const secondDelivery = await receiveOne(`/queues/${qRelease}`, { settle: "accept", timeoutMs: 4000 });
      assert.equal(extractBodyBuffer(secondDelivery.body).toString("utf8"), "to-release-requeue");

      await verifyCh.close();
    } finally {
      await conn091.close();
    }
  });

  test("large multi-frame Transfer (> 150 KiB)", async () => {
    const q = uid("node.amqp10.large");
    const addr = `/queues/${q}`;
    const size = 180 * 1024;
    const payload = Buffer.alloc(size);
    for (let i = 0; i < size; i += 1) {
      payload[i] = (i * 19 + 7) & 0xff;
    }

    await sendOne(addr, {
      body: rhea.message.data_section(payload),
    });

    const msg = await receiveOne(addr, { timeoutMs: 6000 });
    const received = extractBodyBuffer(msg.body);
    assert.equal(received.length, size);
    assert.equal(Buffer.compare(received, payload), 0);
  });

  test("cross-protocol AMQP 1.0 <-> AMQP 0-9-1 bidirectional interop", async () => {
    const q10To091 = uid("node.interop.10to091");
    const q091To10 = uid("node.interop.091to10");

    const conn091 = await amqp.connect(amqpUrl());
    try {
      const ch = await conn091.createConfirmChannel();
      await ch.assertQueue(q10To091, { durable: false });
      await ch.assertQueue(q091To10, { durable: false });

      // Direction 1: AMQP 1.0 (rhea) -> AMQP 0-9-1 (amqplib)
      await sendOne(`/queues/${q10To091}`, {
        body: "from-amqp10-to-091",
        application_properties: { origin: "amqp10" },
      });
      const got091 = await ch.get(q10To091, { noAck: true });
      assert.ok(got091, "expected AMQP 0-9-1 to receive message sent via AMQP 1.0");
      assert.equal(got091.content.toString("utf8"), "from-amqp10-to-091");
      assert.equal(got091.properties.headers?.origin, "amqp10");

      // Direction 2: AMQP 0-9-1 (amqplib) -> AMQP 1.0 (rhea)
      ch.sendToQueue(q091To10, Buffer.from("from-091-to-amqp10"), {
        headers: { origin: "amqp091" },
      });
      await ch.waitForConfirms();

      const got10 = await receiveOne(`/queues/${q091To10}`);
      assert.equal(extractBodyBuffer(got10.body).toString("utf8"), "from-091-to-amqp10");
      assert.equal(got10.application_properties?.origin, "amqp091");

      await ch.close();
    } finally {
      await conn091.close();
    }
  });

  test("invalid SASL PLAIN credentials rejected", async () => {
    const failed = await withTimeout(
      new Promise((resolve) => {
        const { container, conn } = connectRhea({
          username: AMQP_USER,
          password: "wrong-amqp10-password",
        });
        let settled = false;
        const done = (ok, reason) => {
          if (settled) return;
          settled = true;
          closeRhea(conn).finally(() => resolve({ ok, reason }));
        };
        container.on("connection_open", () => done(false, "unexpected connection_open"));
        container.on("connection_error", (ctx) => done(true, ctx.connection.error));
        container.on("disconnected", (ctx) => done(true, ctx.error || "disconnected"));
        container.on("error", (err) => done(true, err));
      }),
      4000,
      "AMQP 1.0 auth rejection"
    );
    assert.equal(failed.ok, true, `expected invalid SASL credentials to be rejected, got: ${failed.reason}`);
  });
});
