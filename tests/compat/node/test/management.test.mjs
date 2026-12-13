import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { AMQP_PASS, AMQP_USER, MGMT_BASE_URL, basicAuthHeader, uid } from "./helpers.mjs";

async function mgmtRequest(path, { method = "GET", body, auth = basicAuthHeader(AMQP_USER, AMQP_PASS) } = {}) {
  const headers = {};
  if (auth !== null) {
    headers.authorization = auth;
  }
  if (body !== undefined) {
    headers["content-type"] = "application/json";
  }
  const res = await fetch(`${MGMT_BASE_URL}${path}`, {
    method,
    headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let json = null;
  if (text.length > 0) {
    try {
      json = JSON.parse(text);
    } catch (_) {
      json = null;
    }
  }
  return { status: res.status, headers: res.headers, text, json };
}

describe("RabbitMQ Management HTTP API (fetch)", () => {
  test("/api/overview, /api/whoami, and 401 unauthorized rejection", async () => {
    // 1. Missing Authorization header -> 401
    const noAuth = await mgmtRequest("/api/overview", { auth: null });
    assert.equal(noAuth.status, 401, "missing credentials must return 401");

    // 2. Invalid credentials -> 401
    const badAuth = await mgmtRequest("/api/overview", {
      auth: basicAuthHeader(AMQP_USER, "wrong-mgmt-pass"),
    });
    assert.equal(badAuth.status, 401, "invalid credentials must return 401");

    // 3. /api/overview with valid credentials
    const overview = await mgmtRequest("/api/overview");
    assert.equal(overview.status, 200);
    assert.ok(overview.json && typeof overview.json === "object");
    assert.ok(overview.json.management_version || overview.json.rabbitmq_version, "overview must include version info");
    assert.ok(overview.json.object_totals && typeof overview.json.object_totals === "object");

    // 4. /api/whoami
    const whoami = await mgmtRequest("/api/whoami");
    assert.equal(whoami.status, 200);
    assert.equal(whoami.json?.name, AMQP_USER);
  });

  test("vhost, exchange, queue, and binding CRUD lifecycle", async () => {
    const vhost = uid("node-vh");
    const encVh = encodeURIComponent(vhost);
    const ex = uid("node.mgmt.ex");
    const q = uid("node.mgmt.q");

    try {
      // Vhost create & get
      const createVh = await mgmtRequest(`/api/vhosts/${encVh}`, { method: "PUT", body: {} });
      assert.ok([201, 204].includes(createVh.status), `expected 201/204 creating vhost, got ${createVh.status}`);

      const getVh = await mgmtRequest(`/api/vhosts/${encVh}`);
      assert.equal(getVh.status, 200);
      assert.equal(getVh.json?.name, vhost);

      // Grant guest permissions on new vhost
      const setPerm = await mgmtRequest(`/api/permissions/${encVh}/${encodeURIComponent(AMQP_USER)}`, {
        method: "PUT",
        body: { configure: ".*", write: ".*", read: ".*" },
      });
      assert.ok([201, 204].includes(setPerm.status), `expected 201/204 setting permissions, got ${setPerm.status}`);

      // Exchange create & get
      const createEx = await mgmtRequest(`/api/exchanges/${encVh}/${encodeURIComponent(ex)}`, {
        method: "PUT",
        body: { type: "direct", durable: true, auto_delete: false, internal: false, arguments: {} },
      });
      assert.ok([201, 204].includes(createEx.status));

      const getEx = await mgmtRequest(`/api/exchanges/${encVh}/${encodeURIComponent(ex)}`);
      assert.equal(getEx.status, 200);
      assert.equal(getEx.json?.name, ex);
      assert.equal(getEx.json?.type, "direct");

      // Queue create & get
      const createQ = await mgmtRequest(`/api/queues/${encVh}/${encodeURIComponent(q)}`, {
        method: "PUT",
        body: { durable: true, auto_delete: false, arguments: {} },
      });
      assert.ok([201, 204].includes(createQ.status));

      const getQ = await mgmtRequest(`/api/queues/${encVh}/${encodeURIComponent(q)}`);
      assert.equal(getQ.status, 200);
      assert.equal(getQ.json?.name, q);

      // Binding create, list, delete
      const createBind = await mgmtRequest(
        `/api/bindings/${encVh}/e/${encodeURIComponent(ex)}/q/${encodeURIComponent(q)}`,
        {
          method: "POST",
          body: { routing_key: "rk.crud", arguments: {} },
        }
      );
      assert.ok([201, 204].includes(createBind.status));

      const listBind = await mgmtRequest(
        `/api/bindings/${encVh}/e/${encodeURIComponent(ex)}/q/${encodeURIComponent(q)}`
      );
      assert.equal(
        listBind.status,
        200,
        `GET /api/bindings/{vhost}/e/{source}/q/{destination} must return 200 per RabbitMQ Management API spec, got ${listBind.status}`
      );
      assert.ok(Array.isArray(listBind.json));
      const found = listBind.json.find((b) => b.routing_key === "rk.crud");
      assert.ok(found, "created binding must appear in GET bindings list");

      const propsKey = encodeURIComponent(found.properties_key || "rk.crud");
      const delBind = await mgmtRequest(
        `/api/bindings/${encVh}/e/${encodeURIComponent(ex)}/q/${encodeURIComponent(q)}/${propsKey}`,
        { method: "DELETE" }
      );
      assert.equal(delBind.status, 204);

      // Delete queue & exchange
      const delQ = await mgmtRequest(`/api/queues/${encVh}/${encodeURIComponent(q)}`, { method: "DELETE" });
      assert.equal(delQ.status, 204);
      const getQAfter = await mgmtRequest(`/api/queues/${encVh}/${encodeURIComponent(q)}`);
      assert.equal(getQAfter.status, 404);

      const delEx = await mgmtRequest(`/api/exchanges/${encVh}/${encodeURIComponent(ex)}`, { method: "DELETE" });
      assert.equal(delEx.status, 204);
      const getExAfter = await mgmtRequest(`/api/exchanges/${encVh}/${encodeURIComponent(ex)}`);
      assert.equal(getExAfter.status, 404);
    } finally {
      const delVh = await mgmtRequest(`/api/vhosts/${encVh}`, { method: "DELETE" });
      assert.equal(delVh.status, 204);
      const getVhAfter = await mgmtRequest(`/api/vhosts/${encVh}`);
      assert.equal(getVhAfter.status, 404);
    }
  });

  test("HTTP publish (string & base64), HTTP get, and queue purge", async () => {
    const ex = uid("node.mgmt.pub.ex");
    const q = uid("node.mgmt.pub.q");
    const encEx = encodeURIComponent(ex);
    const encQ = encodeURIComponent(q);

    try {
      await mgmtRequest(`/api/exchanges/%2F/${encEx}`, {
        method: "PUT",
        body: { type: "direct", durable: false, auto_delete: false, arguments: {} },
      });
      await mgmtRequest(`/api/queues/%2F/${encQ}`, {
        method: "PUT",
        body: { durable: false, auto_delete: false, arguments: {} },
      });
      await mgmtRequest(`/api/bindings/%2F/e/${encEx}/q/${encQ}`, {
        method: "POST",
        body: { routing_key: "http.rk", arguments: {} },
      });

      // 1. Publish string payload
      const pubStr = await mgmtRequest(`/api/exchanges/%2F/${encEx}/publish`, {
        method: "POST",
        body: {
          properties: { headers: { via: "http-str" } },
          routing_key: "http.rk",
          payload: "hello-mgmt-string",
          payload_encoding: "string",
        },
      });
      assert.equal(pubStr.status, 200);
      assert.equal(pubStr.json?.routed, true);

      // 2. Publish base64 binary payload
      const rawBin = Buffer.from([0x00, 0x10, 0xfe, 0xff, 0x42]);
      const pubBin = await mgmtRequest(`/api/exchanges/%2F/${encEx}/publish`, {
        method: "POST",
        body: {
          properties: { content_type: "application/octet-stream" },
          routing_key: "http.rk",
          payload: rawBin.toString("base64"),
          payload_encoding: "base64",
        },
      });
      assert.equal(pubBin.status, 200);
      assert.equal(pubBin.json?.routed, true);

      // 3. HTTP get with base64 encoding to inspect both messages losslessly
      const got = await mgmtRequest(`/api/queues/%2F/${encQ}/get`, {
        method: "POST",
        body: { count: 2, ackmode: "ack_requeue_false", encoding: "base64" },
      });
      assert.equal(got.status, 200);
      assert.ok(Array.isArray(got.json) && got.json.length === 2, `expected 2 messages, got ${got.text}`);
      assert.equal(Buffer.from(got.json[0].payload, "base64").toString("utf8"), "hello-mgmt-string");
      assert.equal(Buffer.compare(Buffer.from(got.json[1].payload, "base64"), rawBin), 0);

      // 4. Publish 3 messages and purge via DELETE /contents
      for (let i = 0; i < 3; i += 1) {
        const r = await mgmtRequest(`/api/exchanges/%2F/${encEx}/publish`, {
          method: "POST",
          body: {
            properties: {},
            routing_key: "http.rk",
            payload: `purge-${i}`,
            payload_encoding: "string",
          },
        });
        assert.equal(r.status, 200);
      }

      const purge = await mgmtRequest(`/api/queues/%2F/${encQ}/contents`, { method: "DELETE" });
      assert.equal(purge.status, 204);

      const afterPurge = await mgmtRequest(`/api/queues/%2F/${encQ}/get`, {
        method: "POST",
        body: { count: 10, ackmode: "ack_requeue_false", encoding: "auto" },
      });
      assert.equal(afterPurge.status, 200);
      assert.deepEqual(afterPurge.json, []);
    } finally {
      await mgmtRequest(`/api/queues/%2F/${encQ}`, { method: "DELETE" });
      await mgmtRequest(`/api/exchanges/%2F/${encEx}`, { method: "DELETE" });
    }
  });

  test("policies CRUD (PUT, GET single, GET vhost list, DELETE)", async () => {
    const polName = uid("node-pol");

    try {
      // Policy PUT / GET / list / DELETE
      const putPol = await mgmtRequest(`/api/policies/%2F/${encodeURIComponent(polName)}`, {
        method: "PUT",
        body: {
          pattern: "^node\\.pol\\.target\\.",
          definition: { "max-length": 500, "message-ttl": 60000 },
          priority: 5,
          "apply-to": "queues",
        },
      });
      assert.ok([201, 204].includes(putPol.status), `expected 201/204 creating policy, got ${putPol.status}`);

      const getPol = await mgmtRequest(`/api/policies/%2F/${encodeURIComponent(polName)}`);
      assert.equal(getPol.status, 200);
      assert.equal(getPol.json?.name, polName);
      assert.equal(getPol.json?.definition?.["max-length"], 500);

      const listPol = await mgmtRequest(`/api/policies/%2F`);
      assert.equal(listPol.status, 200, `GET /api/policies/%2F must return 200 per RabbitMQ Management API spec, got ${listPol.status}`);
      assert.ok(Array.isArray(listPol.json) && listPol.json.some((p) => p.name === polName));

      const delPol = await mgmtRequest(`/api/policies/%2F/${encodeURIComponent(polName)}`, {
        method: "DELETE",
      });
      assert.equal(delPol.status, 204);

      const getPolAfter = await mgmtRequest(`/api/policies/%2F/${encodeURIComponent(polName)}`);
      assert.equal(getPolAfter.status, 404);
    } finally {
      await mgmtRequest(`/api/policies/%2F/${encodeURIComponent(polName)}`, { method: "DELETE" });
    }
  });

  test("runtime parameters CRUD (PUT, GET single, GET component/vhost list, DELETE)", async () => {
    const paramComp = "federation-upstream";
    const paramName = uid("node-param");

    try {
      const putParam = await mgmtRequest(
        `/api/parameters/${encodeURIComponent(paramComp)}/%2F/${encodeURIComponent(paramName)}`,
        {
          method: "PUT",
          body: { value: { uri: "amqp://127.0.0.1:5672", expires: 3600000 } },
        }
      );
      assert.ok(
        [201, 204].includes(putParam.status),
        `expected 201/204 creating parameter, got ${putParam.status} (${putParam.text})`
      );

      const getParam = await mgmtRequest(
        `/api/parameters/${encodeURIComponent(paramComp)}/%2F/${encodeURIComponent(paramName)}`
      );
      assert.equal(getParam.status, 200);
      assert.equal(getParam.json?.name, paramName);
      assert.equal(getParam.json?.value?.uri, "amqp://127.0.0.1:5672");

      const listParam = await mgmtRequest(`/api/parameters/${encodeURIComponent(paramComp)}/%2F`);
      assert.equal(listParam.status, 200);
      assert.ok(Array.isArray(listParam.json) && listParam.json.some((p) => p.name === paramName));

      const delParam = await mgmtRequest(
        `/api/parameters/${encodeURIComponent(paramComp)}/%2F/${encodeURIComponent(paramName)}`,
        { method: "DELETE" }
      );
      assert.equal(delParam.status, 204);

      const getParamAfter = await mgmtRequest(
        `/api/parameters/${encodeURIComponent(paramComp)}/%2F/${encodeURIComponent(paramName)}`
      );
      assert.equal(getParamAfter.status, 404);
    } finally {
      await mgmtRequest(
        `/api/parameters/${encodeURIComponent(paramComp)}/%2F/${encodeURIComponent(paramName)}`,
        { method: "DELETE" }
      );
    }
  });

  test("/api/definitions export and import", async () => {
    const expQ = uid("node.def.exported.q");
    const impEx = uid("node.def.imported.ex");
    const impQ = uid("node.def.imported.q");

    try {
      // Create a queue and verify it appears in GET /api/definitions export
      const mkQ = await mgmtRequest(`/api/queues/%2F/${encodeURIComponent(expQ)}`, {
        method: "PUT",
        body: { durable: true, auto_delete: false, arguments: {} },
      });
      assert.ok([201, 204].includes(mkQ.status));

      const exported = await mgmtRequest("/api/definitions");
      assert.equal(exported.status, 200);
      assert.ok(Array.isArray(exported.json?.vhosts), "definitions must contain vhosts array");
      assert.ok(Array.isArray(exported.json?.exchanges), "definitions must contain exchanges array");
      assert.ok(Array.isArray(exported.json?.queues), "definitions must contain queues array");
      assert.ok(Array.isArray(exported.json?.bindings), "definitions must contain bindings array");
      assert.ok(
        exported.json.queues.some((q) => q.name === expQ),
        "exported definitions must contain newly created queue"
      );

      // POST /api/definitions to import new exchange, queue, and binding
      const imported = await mgmtRequest("/api/definitions", {
        method: "POST",
        body: {
          vhosts: [{ name: "/" }],
          exchanges: [
            {
              name: impEx,
              vhost: "/",
              type: "direct",
              durable: true,
              auto_delete: false,
              internal: false,
              arguments: {},
            },
          ],
          queues: [
            {
              name: impQ,
              vhost: "/",
              durable: true,
              auto_delete: false,
              arguments: {},
            },
          ],
          bindings: [
            {
              source: impEx,
              vhost: "/",
              destination: impQ,
              destination_type: "queue",
              routing_key: "imported.rk",
              arguments: {},
            },
          ],
        },
      });
      assert.ok(
        [200, 201, 204].includes(imported.status),
        `expected 200/201/204 importing definitions, got ${imported.status} (${imported.text})`
      );

      const verifyEx = await mgmtRequest(`/api/exchanges/%2F/${encodeURIComponent(impEx)}`);
      assert.equal(verifyEx.status, 200);
      assert.equal(verifyEx.json?.name, impEx);

      const verifyQ = await mgmtRequest(`/api/queues/%2F/${encodeURIComponent(impQ)}`);
      assert.equal(verifyQ.status, 200);
      assert.equal(verifyQ.json?.name, impQ);

      const verifyBind = await mgmtRequest(
        `/api/queues/%2F/${encodeURIComponent(impQ)}/bindings`
      );
      assert.equal(verifyBind.status, 200);
      assert.ok(
        Array.isArray(verifyBind.json) &&
          verifyBind.json.some((b) => b.source === impEx && b.routing_key === "imported.rk"),
        "imported binding must exist"
      );
    } finally {
      await mgmtRequest(`/api/queues/%2F/${encodeURIComponent(expQ)}`, { method: "DELETE" });
      await mgmtRequest(`/api/queues/%2F/${encodeURIComponent(impQ)}`, { method: "DELETE" });
      await mgmtRequest(`/api/exchanges/%2F/${encodeURIComponent(impEx)}`, { method: "DELETE" });
    }
  });
});
