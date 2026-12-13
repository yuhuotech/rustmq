import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { connect as connectStream, Offset } from "rabbitmq-stream-js-client";
import { AMQP_PASS, AMQP_USER, HOST, STREAM_PORT, sleep, uid, withTimeout } from "./helpers.mjs";

async function openClient() {
  return connectStream({
    hostname: HOST,
    port: STREAM_PORT,
    username: AMQP_USER,
    password: AMQP_PASS,
    vhost: "/",
  });
}

async function publishAndConfirm(publisher, items) {
  const confirmed = new Set();
  const expectedIds = [];
  const confirmPromise = new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`publish confirm timed out: ${confirmed.size}/${expectedIds.length}`)),
      5000
    );
    publisher.on("publish_confirm", (err, ids) => {
      if (err) {
        clearTimeout(timer);
        reject(new Error(`publish error code=${err} ids=${ids}`));
        return;
      }
      for (const id of ids) {
        confirmed.add(id);
      }
      if (expectedIds.length > 0 && expectedIds.every((id) => confirmed.has(id))) {
        clearTimeout(timer);
        resolve();
      }
    });
  });

  for (const item of items) {
    if (typeof item === "object" && !Buffer.isBuffer(item) && item.publishingId !== undefined) {
      const res = await publisher.basicSend(item.publishingId, Buffer.from(item.body));
      expectedIds.push(res.publishingId);
    } else {
      const res = await publisher.send(Buffer.isBuffer(item) ? item : Buffer.from(item));
      expectedIds.push(res.publishingId);
    }
  }
  await publisher.flush();
  await confirmPromise;
}

async function readMessages(client, stream, offset, count, { consumerRef, timeoutMs = 5000 } = {}) {
  const received = [];
  let consumer = null;
  try {
    await withTimeout(
      new Promise(async (resolve, reject) => {
        try {
          consumer = await client.declareConsumer(
            { stream, offset, ...(consumerRef ? { consumerRef } : {}) },
            (msg) => {
              received.push({
                body: Buffer.from(msg.content).toString("utf8"),
                offset: msg.offset,
              });
              if (received.length >= count) {
                resolve();
              }
            }
          );
        } catch (err) {
          reject(err);
        }
      }),
      timeoutMs,
      `stream consume(${stream}, ${count})`
    );
  } finally {
    if (consumer) {
      await consumer.close();
    }
  }
  return received;
}

describe("RabbitMQ Stream Protocol (rabbitmq-stream-js-client)", () => {
  test("create stream, publish batch, consume from Offset.first(), graceful client.close()", async () => {
    const client = await openClient();
    const stream = uid("node-stream-basic");
    try {
      await client.createStream({ stream });
      const publisher = await client.declarePublisher({ stream });
      const batch = ["batch-0", "batch-1", "batch-2", "batch-3", "batch-4"];
      await publishAndConfirm(publisher, batch);
      await publisher.close();

      const msgs = await readMessages(client, stream, Offset.first(), batch.length);
      assert.deepEqual(
        msgs.map((m) => m.body),
        batch
      );
      assert.equal(msgs[0].offset, 0n);
      assert.equal(msgs[4].offset, 4n);
    } finally {
      await client.close();
    }
  });

  test("Offset.offset(N), Offset.last(), and Offset.next() live tailing", async () => {
    const client = await openClient();
    const stream = uid("node-stream-offsets");
    try {
      await client.createStream({ stream });
      const publisher = await client.declarePublisher({ stream });
      await publishAndConfirm(publisher, ["m0", "m1", "m2", "m3", "m4"]);

      // 1. Offset.offset(2n) starts at exact offset 2
      const fromOffset2 = await readMessages(client, stream, Offset.offset(2n), 3);
      assert.deepEqual(
        fromOffset2.map((m) => m.body),
        ["m2", "m3", "m4"]
      );
      assert.equal(fromOffset2[0].offset, 2n);

      // 2. Offset.last() starts at last chunk (must include the latest message m4)
      const fromLast = await readMessages(client, stream, Offset.last(), 1);
      assert.ok(fromLast.length >= 1);
      // Verify all messages from last chunk up to m4 are valid
      const lastAll = [];
      let lastConsumer = null;
      try {
        lastConsumer = await client.declareConsumer({ stream, offset: Offset.last() }, (msg) => {
          lastAll.push(Buffer.from(msg.content).toString("utf8"));
        });
        await sleep(150);
      } finally {
        if (lastConsumer) await lastConsumer.close();
      }
      assert.ok(lastAll.includes("m4"), `Offset.last() must include latest message m4, got ${JSON.stringify(lastAll)}`);

      // 3. Offset.next() ignores historical messages and tails live publishes
      const liveGot = [];
      let liveConsumer = null;
      try {
        const liveReady = new Promise((resolve) => {
          client
            .declareConsumer({ stream, offset: Offset.next() }, (msg) => {
              liveGot.push(Buffer.from(msg.content).toString("utf8"));
              if (liveGot.length === 2) resolve();
            })
            .then((c) => {
              liveConsumer = c;
            });
        });

        // Wait until consumer is subscribed, confirm no historical messages arrive
        await sleep(150);
        assert.equal(liveGot.length, 0, "Offset.next() must not deliver pre-existing messages");

        await publishAndConfirm(publisher, ["live-5", "live-6"]);
        await withTimeout(liveReady, 4000, "Offset.next() live tailing");
        assert.deepEqual(liveGot, ["live-5", "live-6"]);
      } finally {
        if (liveConsumer) await liveConsumer.close();
        await publisher.close();
      }
    } finally {
      await client.close();
    }
  });

  test("storeOffset and queryOffset persistence", async () => {
    const stream = uid("node-stream-store-offset");
    const consumerRef = uid("node-ref");

    const client1 = await openClient();
    try {
      await client1.createStream({ stream });
      const publisher = await client1.declarePublisher({ stream });
      await publishAndConfirm(publisher, ["o0", "o1", "o2", "o3", "o4"]);
      await publisher.close();

      let consumer = null;
      try {
        let count = 0;
        await withTimeout(
          new Promise(async (resolve, reject) => {
            try {
              consumer = await client1.declareConsumer(
                { stream, offset: Offset.first(), consumerRef },
                async (msg) => {
                  count += 1;
                  if (msg.offset === 3n) {
                    await consumer.storeOffset(3n);
                    resolve();
                  }
                }
              );
            } catch (err) {
              reject(err);
            }
          }),
          4000,
          "consume and storeOffset"
        );
        assert.ok(count >= 4);

        const storedSameConn = await consumer.queryOffset();
        assert.equal(storedSameConn, 3n);
      } finally {
        if (consumer) await consumer.close();
      }
    } finally {
      await client1.close();
    }

    // Reconnect on a brand-new client connection and verify persisted offset
    const client2 = await openClient();
    try {
      const persisted = await client2.queryOffset({ stream, reference: consumerRef });
      assert.equal(persisted, 3n);

      const resumed = await readMessages(client2, stream, Offset.offset(persisted + 1n), 1);
      assert.deepEqual(
        resumed.map((m) => m.body),
        ["o4"]
      );
      assert.equal(resumed[0].offset, 4n);
    } finally {
      await client2.close();
    }
  });

  test("queryPublisherSequence and named publisher deduplication", async () => {
    const client = await openClient();
    const stream = uid("node-stream-dedup");
    const pubRef = uid("node-pub-ref");
    try {
      await client.createStream({ stream });
      const publisher = await client.declarePublisher({ stream, publisherRef: pubRef });

      // Initial batch with explicit monotonically increasing publishingIds 1, 2, 3
      await publishAndConfirm(publisher, [
        { publishingId: 1n, body: "unique-1" },
        { publishingId: 2n, body: "unique-2" },
        { publishingId: 3n, body: "unique-3" },
      ]);

      const seq1 = await publisher.getLastPublishingId();
      assert.equal(seq1, 3n, "queryPublisherSequence must return last committed publishingId");

      // Send duplicate IDs (2n, 3n) alongside new ID (4n)
      await publishAndConfirm(publisher, [
        { publishingId: 2n, body: "duplicate-2-ignored" },
        { publishingId: 3n, body: "duplicate-3-ignored" },
        { publishingId: 4n, body: "unique-4" },
      ]);

      const seq2 = await publisher.getLastPublishingId();
      assert.equal(seq2, 4n);
      await publisher.close();

      // Verify stream only contains the 4 unique messages (no duplicates)
      const received = [];
      let consumer = null;
      try {
        consumer = await client.declareConsumer({ stream, offset: Offset.first() }, (msg) => {
          received.push(Buffer.from(msg.content).toString("utf8"));
        });
        await sleep(250);
      } finally {
        if (consumer) await consumer.close();
      }
      assert.deepEqual(received, ["unique-1", "unique-2", "unique-3", "unique-4"]);
    } finally {
      await client.close();
    }
  });

  test("deleteStream and stream metadata query", async () => {
    const client = await openClient();
    const stream = uid("node-stream-meta");
    try {
      await client.createStream({ stream });

      const metaBefore = await client.queryMetadata({ streams: [stream] });
      assert.equal(metaBefore.length, 1);
      assert.equal(metaBefore[0].streamName, stream);
      assert.equal(metaBefore[0].responseCode, 1, "existing stream metadata responseCode must be 1 (OK)");
      assert.ok(metaBefore[0].leader, "existing stream metadata must include leader broker info");
      assert.ok(metaBefore[0].leader.port > 0);

      await client.deleteStream({ stream });

      const metaAfter = await client.queryMetadata({ streams: [stream] });
      assert.equal(metaAfter.length, 1);
      assert.equal(metaAfter[0].streamName, stream);
      assert.equal(
        metaAfter[0].responseCode,
        2,
        "deleted stream metadata responseCode must be 2 (StreamDoesNotExist)"
      );
    } finally {
      await client.close();
    }
  });
});
