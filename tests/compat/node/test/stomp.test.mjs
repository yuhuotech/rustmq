import { describe, test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import amqp from "amqplib";
import stompit from "stompit";
import { AMQP_PASS, AMQP_USER, HOST, STOMP_PORT, amqpUrl, sleep, uid, withTimeout } from "./helpers.mjs";

function connectStomp({ login = AMQP_USER, passcode = AMQP_PASS, hostHeader = "/" } = {}) {
  return withTimeout(
    new Promise((resolve, reject) => {
      stompit.connect(
        {
          host: HOST,
          port: STOMP_PORT,
          connectHeaders: {
            host: hostHeader,
            login,
            passcode,
            "accept-version": "1.2",
          },
        },
        (err, client) => {
          if (err) reject(err);
          else resolve(client);
        }
      );
    }),
    5000,
    "stomp connect"
  );
}

function disconnectStomp(client) {
  return new Promise((resolve) => {
    if (!client) return resolve();
    const timer = setTimeout(() => {
      try {
        client.destroy();
      } catch (_) {}
      resolve();
    }, 1000);
    client.disconnect(() => {
      clearTimeout(timer);
      resolve();
    });
  });
}

function readMessageBuffer(message) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    message.on("data", (chunk) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    message.on("end", () => resolve(Buffer.concat(chunks)));
    message.on("error", reject);
  });
}

function sendFrame(client, headers, body) {
  return new Promise((resolve, reject) => {
    const frame = client.send(headers);
    frame.on("error", reject);
    frame.end(body, () => resolve());
  });
}

function subscribeCollect(client, headers, count, { onEach, timeoutMs = 4000 } = {}) {
  return withTimeout(
    new Promise((resolve, reject) => {
      const items = [];
      const sub = client.subscribe(headers, async (err, message) => {
        if (err) {
          reject(err);
          return;
        }
        try {
          const buf = await readMessageBuffer(message);
          const item = { headers: message.headers, body: buf, text: buf.toString("utf8"), message };
          items.push(item);
          if (onEach) await onEach(item, items.length);
          if (items.length >= count) {
            sub.unsubscribe();
            resolve(items);
          }
        } catch (readErr) {
          reject(readErr);
        }
      });
    }),
    timeoutMs,
    `stomp subscribe(${headers.destination})`
  );
}

describe("STOMP 1.2 (stompit)", () => {
  test("/queue/ with auto, client (cumulative), and client-individual ACK modes", async () => {
    // 1. ack: auto
    const qAuto = uid("node.stomp.auto");
    const cAuto = await connectStomp();
    try {
      const recvP = subscribeCollect(cAuto, { destination: `/queue/${qAuto}`, ack: "auto" }, 2);
      await sleep(80);
      await sendFrame(cAuto, { destination: `/queue/${qAuto}` }, "auto-1");
      await sendFrame(cAuto, { destination: `/queue/${qAuto}` }, "auto-2");
      const msgs = await recvP;
      assert.deepEqual(
        msgs.map((m) => m.text),
        ["auto-1", "auto-2"]
      );
    } finally {
      await disconnectStomp(cAuto);
    }

    // 2. ack: client (cumulative ACK on 2nd message acknowledges both 1st and 2nd)
    const qClient = uid("node.stomp.client");
    const cClient = await connectStomp();
    try {
      const recvP = subscribeCollect(
        cClient,
        { destination: `/queue/${qClient}`, ack: "client" },
        2,
        {
          onEach: (item, idx) => {
            if (idx === 2) {
              cClient.ack(item.message);
            }
          },
        }
      );
      await sleep(80);
      await sendFrame(cClient, { destination: `/queue/${qClient}` }, "cum-1");
      await sendFrame(cClient, { destination: `/queue/${qClient}` }, "cum-2");
      const msgs = await recvP;
      assert.deepEqual(
        msgs.map((m) => m.text),
        ["cum-1", "cum-2"]
      );
      await sleep(80);
    } finally {
      await disconnectStomp(cClient);
    }

    // Verify queue is now empty via AMQP
    const checkConn = await amqp.connect(amqpUrl());
    try {
      const ch = await checkConn.createChannel();
      assert.equal(await ch.get(qClient, { noAck: true }), false, "cumulative client ACK must acknowledge earlier messages");

      // 3. ack: client-individual (ACKing only 2nd leaves 1st unacked for redelivery)
      const qIndiv = uid("node.stomp.indiv");
      await ch.assertQueue(qIndiv, { durable: true });
      const cIndiv = await connectStomp();
      try {
        const recvP = subscribeCollect(
          cIndiv,
          { destination: `/queue/${qIndiv}`, ack: "client-individual" },
          2,
          {
            onEach: (item, idx) => {
              if (idx === 2) {
                cIndiv.ack(item.message);
              }
            },
          }
        );
        await sleep(80);
        await sendFrame(cIndiv, { destination: `/queue/${qIndiv}` }, "indiv-1-unacked");
        await sendFrame(cIndiv, { destination: `/queue/${qIndiv}` }, "indiv-2-acked");
        const msgs = await recvP;
        assert.deepEqual(
          msgs.map((m) => m.text),
          ["indiv-1-unacked", "indiv-2-acked"]
        );
        await sleep(80);
      } finally {
        await disconnectStomp(cIndiv);
      }

      // After disconnecting without acking indiv-1, indiv-1 must be redelivered and indiv-2 must NOT
      await sleep(120);
      const redelivered = await ch.get(qIndiv, { noAck: true });
      assert.ok(redelivered, "unacked message under client-individual must be requeued on disconnect");
      assert.equal(redelivered.content.toString("utf8"), "indiv-1-unacked");
      assert.equal(await ch.get(qIndiv, { noAck: true }), false, "acked message must not reappear");
      await ch.close();
    } finally {
      await checkConn.close();
    }
  });

  test("/topic/ fanout and /exchange/<ex>/<rk> routing", async () => {
    const topicName = uid("node.stomp.topic");
    const sub1 = await connectStomp();
    const sub2 = await connectStomp();
    const pub = await connectStomp();
    try {
      const p1 = subscribeCollect(sub1, { destination: `/topic/${topicName}`, ack: "auto" }, 1);
      const p2 = subscribeCollect(sub2, { destination: `/topic/${topicName}`, ack: "auto" }, 1);
      await sleep(120);

      await sendFrame(pub, { destination: `/topic/${topicName}` }, "topic-broadcast");
      const [m1] = await p1;
      const [m2] = await p2;
      assert.equal(m1.text, "topic-broadcast");
      assert.equal(m2.text, "topic-broadcast");

      // /exchange/<ex>/<rk> routing
      const ex = uid("node.stomp.ex");
      const q = uid("node.stomp.ex.q");
      const conn091 = await amqp.connect(amqpUrl());
      try {
        const ch = await conn091.createChannel();
        await ch.assertExchange(ex, "topic", { durable: false });
        await ch.assertQueue(q, { durable: false });
        await ch.bindQueue(q, ex, "stomp.route.*");
        await ch.close();
      } finally {
        await conn091.close();
      }

      const exRecvP = subscribeCollect(sub1, { destination: `/queue/${q}`, ack: "auto" }, 1);
      await sleep(80);
      await sendFrame(pub, { destination: `/exchange/${ex}/stomp.route.hit` }, "via-stomp-exchange");
      const [exMsg] = await exRecvP;
      assert.equal(exMsg.text, "via-stomp-exchange");
    } finally {
      await disconnectStomp(pub);
      await disconnectStomp(sub1);
      await disconnectStomp(sub2);
    }
  });

  test("TX begin/send/commit vs begin/send/abort", async () => {
    const q = uid("node.stomp.tx");
    const client = await connectStomp();
    try {
      const recvP = subscribeCollect(client, { destination: `/queue/${q}`, ack: "client-individual" }, 1, {
        onEach: (item) => client.ack(item.message),
      });
      await sleep(80);

      // Aborted transaction must NOT deliver
      const txAbort = client.begin();
      const f1 = txAbort.send({ destination: `/queue/${q}` });
      f1.end("aborted-tx-msg");
      txAbort.abort();

      // Committed transaction MUST deliver
      const txCommit = client.begin();
      const f2 = txCommit.send({ destination: `/queue/${q}` });
      f2.end("committed-tx-msg");
      txCommit.commit();

      const [msg] = await recvP;
      assert.equal(msg.text, "committed-tx-msg");
      await sleep(150);
    } finally {
      await disconnectStomp(client);
    }
  });

  test("NACK handling and binary payload with NUL bytes (content-length)", async () => {
    const qBin = uid("node.stomp.bin");
    const dlx = uid("node.stomp.dlx");
    const dlq = uid("node.stomp.dlq");
    const qNack = uid("node.stomp.nack");

    const conn091 = await amqp.connect(amqpUrl());
    try {
      const ch = await conn091.createChannel();
      await ch.assertExchange(dlx, "direct", { durable: false });
      await ch.assertQueue(dlq, { durable: false });
      await ch.bindQueue(dlq, dlx, "stomp.dead");
      await ch.assertQueue(qNack, {
        durable: false,
        arguments: {
          "x-dead-letter-exchange": dlx,
          "x-dead-letter-routing-key": "stomp.dead",
        },
      });
      await ch.close();

      // 1. Binary payload containing embedded NUL bytes (0x00)
      const binPayload = Buffer.from([0xde, 0xad, 0x00, 0xbe, 0xef, 0x00, 0x00, 0x42, 0xff]);
      const client = await connectStomp();
      try {
        const binP = subscribeCollect(client, { destination: `/queue/${qBin}`, ack: "auto" }, 1);
        await sleep(80);
        await sendFrame(
          client,
          {
            destination: `/queue/${qBin}`,
            "content-type": "application/octet-stream",
            "content-length": String(binPayload.length),
          },
          binPayload
        );
        const [binMsg] = await binP;
        assert.equal(binMsg.body.length, binPayload.length);
        assert.equal(Buffer.compare(binMsg.body, binPayload), 0);

        // 2. NACK with requeue=true -> redelivered on same subscription, then NACK with requeue=false -> DLX
        await sendFrame(client, { destination: `/queue/${qNack}` }, "nack-me");
        await sleep(80);

        const deliveries = await subscribeCollect(
          client,
          { destination: `/queue/${qNack}`, ack: "client-individual" },
          2,
          {
            onEach: async (item, idx) => {
              if (idx === 1) {
                client.nack(item.message, { requeue: "true" });
              } else {
                client.nack(item.message, { requeue: "false" });
                await sleep(80);
              }
            },
          }
        );
        assert.deepEqual(
          deliveries.map((d) => d.text),
          ["nack-me", "nack-me"]
        );
        await sleep(100);
      } finally {
        await disconnectStomp(client);
      }

      // Verify dead-lettered message arrived in DLQ
      const ch2 = await conn091.createChannel();
      const dead = await ch2.get(dlq, { noAck: true });
      assert.ok(dead, "NACK with requeue=false must route message to DLX");
      assert.equal(dead.content.toString("utf8"), "nack-me");
      await ch2.close();
    } finally {
      await conn091.close();
    }
  });

  test("cross-protocol STOMP <-> AMQP 0-9-1 bidirectional interop", async () => {
    const qStompToAmqp = uid("node.interop.s2a");
    const qAmqpToStomp = uid("node.interop.a2s");

    const conn091 = await amqp.connect(amqpUrl());
    const stompClient = await connectStomp();
    try {
      const ch = await conn091.createConfirmChannel();
      await ch.assertQueue(qStompToAmqp, { durable: false });
      await ch.assertQueue(qAmqpToStomp, { durable: false });

      // Direction 1: STOMP -> AMQP 0-9-1
      await sendFrame(
        stompClient,
        { destination: `/queue/${qStompToAmqp}`, "x-origin": "stomp12" },
        "from-stomp-to-amqp"
      );
      await sleep(100);
      const gotAmqp = await ch.get(qStompToAmqp, { noAck: true });
      assert.ok(gotAmqp, "AMQP 0-9-1 must receive message sent via STOMP");
      assert.equal(gotAmqp.content.toString("utf8"), "from-stomp-to-amqp");

      // Direction 2: AMQP 0-9-1 -> STOMP
      const stompRecvP = subscribeCollect(
        stompClient,
        { destination: `/queue/${qAmqpToStomp}`, ack: "auto" },
        1
      );
      await sleep(80);
      ch.sendToQueue(qAmqpToStomp, Buffer.from("from-amqp-to-stomp"), {
        headers: { origin: "amqp091" },
      });
      await ch.waitForConfirms();

      const [gotStomp] = await stompRecvP;
      assert.equal(gotStomp.text, "from-amqp-to-stomp");
      await ch.close();
    } finally {
      await disconnectStomp(stompClient);
      await conn091.close();
    }
  });

  test("invalid credentials rejected with ERROR frame", async () => {
    // Use stompit.Client frame layer directly to inspect the STOMP ERROR frame
    // without triggering stompit@1.0.0's Client.js:435 `this.destroy(error)` bug
    // inside `frame.on('end', function() { ... })` on text/plain ERROR bodies.
    const errFrame = await withTimeout(
      new Promise((resolve, reject) => {
        const socket = net.connect({ host: HOST, port: STOMP_PORT });
        const client = new stompit.Client(socket);
        let done = false;
        const finish = (err, result) => {
          if (done) return;
          done = true;
          try {
            socket.destroy();
          } catch (_) {}
          if (err) reject(err);
          else resolve(result);
        };

        client.setCommandHandlers({
          CONNECTED: () => finish(new Error("expected ERROR frame, got CONNECTED")),
          ERROR: async (frame) => {
            try {
              const body = (await readMessageBuffer(frame)).toString("utf8");
              finish(null, { command: frame.command, headers: frame.headers, body });
            } catch (e) {
              finish(e);
            }
          },
        });
        client.on("error", (err) => finish(err));

        socket.once("connect", () => {
          client
            .sendFrame("CONNECT", {
              host: "/",
              login: AMQP_USER,
              passcode: "wrong-stomp-passcode",
              "accept-version": "1.2",
            })
            .end();
        });
      }),
      4000,
      "STOMP ERROR frame for invalid credentials"
    );

    assert.equal(errFrame.command, "ERROR");
    assert.match(
      `${errFrame.headers.message || ""} ${errFrame.body}`,
      /Access refused|Bad login|passcode|Authentication/i
    );
  });
});
