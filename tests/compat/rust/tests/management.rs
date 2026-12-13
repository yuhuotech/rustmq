use std::time::Duration;

use reqwest::Client;
use rustmq_compat_rust::{base64_decode, base64_encode, mgmt_base_url, unique_rmq_name};
use serde_json::{json, Value};

fn http_client() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build reqwest client")
}

#[tokio::test]
async fn test_mgmt_overview_whoami_aliveness_and_401() {
    let http = http_client();
    let base = mgmt_base_url();

    // 1. Wrong password -> 401
    let bad_auth = http
        .get(format!("{base}/api/overview"))
        .basic_auth("guest", Some("wrong-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_auth.status().as_u16(), 401, "invalid credentials must return 401");

    // 2. Missing Authorization header -> 401
    let no_auth = http.get(format!("{base}/api/overview")).send().await.unwrap();
    assert_eq!(no_auth.status().as_u16(), 401, "missing credentials must return 401");

    // 3. GET /api/overview
    let overview: Value = http
        .get(format!("{base}/api/overview"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        overview.get("rabbitmq_version").and_then(Value::as_str).is_some(),
        "overview must include rabbitmq_version: {overview}"
    );
    assert!(
        overview.get("management_version").and_then(Value::as_str).is_some(),
        "overview must include management_version: {overview}"
    );
    assert!(
        overview.get("node").and_then(Value::as_str).is_some(),
        "overview must include node: {overview}"
    );

    // 4. GET /api/whoami
    let whoami: Value = http
        .get(format!("{base}/api/whoami"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(whoami["name"], "guest");

    // 5. GET /api/aliveness-test/%2F
    let alive: Value = http
        .get(format!("{base}/api/aliveness-test/%2F"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(alive["status"], "ok");
}

#[tokio::test]
async fn test_mgmt_vhost_user_permission_topology_publish_get_purge() {
    let http = http_client();
    let base = mgmt_base_url();

    let vh = unique_rmq_name("vh");
    let user = unique_rmq_name("usr");
    let pass = "secret-rust-pass-123";
    let ex = unique_rmq_name("http_ex");
    let q = unique_rmq_name("http_q");

    // 1. Vhost CRUD
    let resp = http
        .put(format!("{base}/api/vhosts/{vh}"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "PUT vhost failed: {}", resp.status());

    let vh_info: Value = http
        .get(format!("{base}/api/vhosts/{vh}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(vh_info["name"], vh);

    // 2. User CRUD
    let resp = http
        .put(format!("{base}/api/users/{user}"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({ "password": pass, "tags": "administrator" }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "PUT user failed: {}", resp.status());

    let user_info: Value = http
        .get(format!("{base}/api/users/{user}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(user_info["name"], user);

    // 3. Permission CRUD
    let resp = http
        .put(format!("{base}/api/permissions/{vh}/{user}"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({ "configure": ".*", "write": ".*", "read": ".*" }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "PUT permission failed: {}", resp.status());

    let perm_info: Value = http
        .get(format!("{base}/api/permissions/{vh}/{user}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(perm_info["configure"], ".*");
    assert_eq!(perm_info["write"], ".*");
    assert_eq!(perm_info["read"], ".*");

    // 4. Exchange, Queue, Binding CRUD using the newly created user & vhost
    let resp = http
        .put(format!("{base}/api/exchanges/{vh}/{ex}"))
        .basic_auth(&user, Some(pass))
        .json(&json!({ "type": "direct", "durable": true, "auto_delete": false, "internal": false, "arguments": {} }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "PUT exchange failed: {}", resp.status());

    let resp = http
        .put(format!("{base}/api/queues/{vh}/{q}"))
        .basic_auth(&user, Some(pass))
        .json(&json!({ "durable": true, "auto_delete": false, "arguments": {} }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "PUT queue failed: {}", resp.status());

    let resp = http
        .post(format!("{base}/api/bindings/{vh}/e/{ex}/q/{q}"))
        .basic_auth(&user, Some(pass))
        .json(&json!({ "routing_key": "rk.http", "arguments": {} }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "POST binding failed: {}", resp.status());

    let bindings: Value = http
        .get(format!("{base}/api/queues/{vh}/{q}/bindings"))
        .basic_auth(&user, Some(pass))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        bindings
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["source"] == ex && b["routing_key"] == "rk.http"),
        "expected binding from {ex} to {q} in {bindings}"
    );

    // 5. HTTP publish (string & base64) + HTTP get
    let pub_str: Value = http
        .post(format!("{base}/api/exchanges/{vh}/{ex}/publish"))
        .basic_auth(&user, Some(pass))
        .json(&json!({
            "properties": { "content_type": "text/plain" },
            "routing_key": "rk.http",
            "payload": "hello-http-string",
            "payload_encoding": "string"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pub_str["routed"], true);

    let bin_bytes: Vec<u8> = vec![0x00, 0x01, 0x80, 0xfe, 0xff, 0x42];
    let pub_b64: Value = http
        .post(format!("{base}/api/exchanges/{vh}/{ex}/publish"))
        .basic_auth(&user, Some(pass))
        .json(&json!({
            "properties": {},
            "routing_key": "rk.http",
            "payload": base64_encode(&bin_bytes),
            "payload_encoding": "base64"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pub_b64["routed"], true);

    let msgs: Value = http
        .post(format!("{base}/api/queues/{vh}/{q}/get"))
        .basic_auth(&user, Some(pass))
        .json(&json!({ "count": 2, "ackmode": "ack_requeue_false", "encoding": "auto" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = msgs.as_array().expect("GET messages must return JSON array");
    assert_eq!(arr.len(), 2, "expected 2 messages from HTTP get, got {arr:?}");
    assert_eq!(arr[0]["payload"], "hello-http-string");
    assert_eq!(arr[0]["payload_encoding"], "string");
    assert_eq!(arr[1]["payload_encoding"], "base64");
    let decoded = base64_decode(arr[1]["payload"].as_str().unwrap()).unwrap();
    assert_eq!(decoded, bin_bytes);

    // 6. HTTP purge
    for i in 0..2 {
        let r: Value = http
            .post(format!("{base}/api/exchanges/{vh}/{ex}/publish"))
            .basic_auth(&user, Some(pass))
            .json(&json!({
                "properties": {},
                "routing_key": "rk.http",
                "payload": format!("purge-{i}"),
                "payload_encoding": "string"
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r["routed"], true);
    }

    let purge_resp = http
        .delete(format!("{base}/api/queues/{vh}/{q}/contents"))
        .basic_auth(&user, Some(pass))
        .send()
        .await
        .unwrap();
    assert!(purge_resp.status().is_success(), "DELETE queue contents failed: {}", purge_resp.status());

    let after_purge: Value = http
        .post(format!("{base}/api/queues/{vh}/{q}/get"))
        .basic_auth(&user, Some(pass))
        .json(&json!({ "count": 5, "ackmode": "ack_requeue_false", "encoding": "auto" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_purge.as_array().unwrap().len(), 0, "queue must be empty after HTTP purge");

    // 7. Teardown CRUD (delete queue, exchange, permission, user, vhost)
    assert!(http.delete(format!("{base}/api/queues/{vh}/{q}")).basic_auth(&user, Some(pass)).send().await.unwrap().status().is_success());
    assert!(http.delete(format!("{base}/api/exchanges/{vh}/{ex}")).basic_auth(&user, Some(pass)).send().await.unwrap().status().is_success());
    assert!(http.delete(format!("{base}/api/permissions/{vh}/{user}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().is_success());
    assert!(http.delete(format!("{base}/api/users/{user}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().is_success());
    assert!(http.delete(format!("{base}/api/vhosts/{vh}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().is_success());

    assert_eq!(
        http.get(format!("{base}/api/users/{user}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().as_u16(),
        404
    );
    assert_eq!(
        http.get(format!("{base}/api/vhosts/{vh}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().as_u16(),
        404
    );
}

#[tokio::test]
async fn test_mgmt_policies_crud() {
    let http = http_client();
    let base = mgmt_base_url();

    let pol = unique_rmq_name("pol");
    let put_pol = http
        .put(format!("{base}/api/policies/%2F/{pol}"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({
            "pattern": "^rust\\.pol\\.",
            "definition": { "max-length": 50, "message-ttl": 60000 },
            "priority": 5,
            "apply-to": "queues"
        }))
        .send()
        .await
        .unwrap();
    assert!(put_pol.status().is_success(), "PUT policy failed: {}", put_pol.status());

    let got_pol: Value = http
        .get(format!("{base}/api/policies/%2F/{pol}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got_pol["name"], pol);
    assert_eq!(got_pol["pattern"], "^rust\\.pol\\.");
    assert_eq!(got_pol["priority"], 5);
    assert_eq!(got_pol["definition"]["max-length"], 50);

    // Official RabbitMQ Management HTTP API: GET /api/policies/{vhost}
    let list_pol: Value = http
        .get(format!("{base}/api/policies/%2F"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(list_pol.as_array().unwrap().iter().any(|p| p["name"] == pol));

    let del_pol = http
        .delete(format!("{base}/api/policies/%2F/{pol}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap();
    assert!(del_pol.status().is_success(), "DELETE policy failed: {}", del_pol.status());

    let gone_pol = http
        .get(format!("{base}/api/policies/%2F/{pol}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap();
    assert_eq!(gone_pol.status().as_u16(), 404);
}

#[tokio::test]
async fn test_mgmt_parameters_crud() {
    let http = http_client();
    let base = mgmt_base_url();

    let component = "federation-upstream";
    let param = unique_rmq_name("param");
    let put_param = http
        .put(format!("{base}/api/parameters/{component}/%2F/{param}"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({
            "value": {
                "uri": "amqp://127.0.0.1:5672",
                "ack-mode": "on-confirm"
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(put_param.status().is_success(), "PUT parameter failed: {}", put_param.status());

    let got_param: Value = http
        .get(format!("{base}/api/parameters/{component}/%2F/{param}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got_param["name"], param);
    assert_eq!(got_param["component"], component);
    assert_eq!(got_param["value"]["uri"], "amqp://127.0.0.1:5672");

    let list_params: Value = http
        .get(format!("{base}/api/parameters"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        list_params
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == param && p["component"] == component),
        "expected parameter {param} in GET /api/parameters"
    );

    let list_vhost_params: Value = http
        .get(format!("{base}/api/parameters/{component}/%2F"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        list_vhost_params
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == param),
        "expected parameter {param} in GET /api/parameters/{component}/%2F"
    );

    let del_param = http
        .delete(format!("{base}/api/parameters/{component}/%2F/{param}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap();
    assert!(del_param.status().is_success(), "DELETE parameter failed: {}", del_param.status());

    let gone_param = http
        .get(format!("{base}/api/parameters/{component}/%2F/{param}"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap();
    assert_eq!(gone_param.status().as_u16(), 404);
}

#[tokio::test]
async fn test_mgmt_definitions_export_and_import() {
    let http = http_client();
    let base = mgmt_base_url();

    let ex = unique_rmq_name("def_ex");
    let q = unique_rmq_name("def_q");

    // 1. Import topology via POST /api/definitions
    let import_doc = json!({
        "exchanges": [
            {
                "name": ex,
                "vhost": "/",
                "type": "direct",
                "durable": true,
                "auto_delete": false,
                "internal": false,
                "arguments": {}
            }
        ],
        "queues": [
            {
                "name": q,
                "vhost": "/",
                "durable": true,
                "auto_delete": false,
                "arguments": {}
            }
        ],
        "bindings": [
            {
                "source": ex,
                "vhost": "/",
                "destination": q,
                "destination_type": "queue",
                "routing_key": "def.rk",
                "arguments": {}
            }
        ]
    });

    let imp_resp = http
        .post(format!("{base}/api/definitions"))
        .basic_auth("guest", Some("guest"))
        .json(&import_doc)
        .send()
        .await
        .unwrap();
    assert!(imp_resp.status().is_success(), "POST /api/definitions failed: {}", imp_resp.status());

    // 2. Export via GET /api/definitions and verify imported objects exist
    let defs: Value = http
        .get(format!("{base}/api/definitions"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    assert!(
        defs["exchanges"].as_array().unwrap().iter().any(|e| e["name"] == ex),
        "exported definitions missing imported exchange {ex}"
    );
    assert!(
        defs["queues"].as_array().unwrap().iter().any(|item| item["name"] == q),
        "exported definitions missing imported queue {q}"
    );
    assert!(
        defs["bindings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["source"] == ex && b["destination"] == q && b["routing_key"] == "def.rk"),
        "exported definitions missing imported binding {ex} -> {q}"
    );

    // 3. Verify imported topology is live by publishing & getting
    let pub_r: Value = http
        .post(format!("{base}/api/exchanges/%2F/{ex}/publish"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({
            "properties": {},
            "routing_key": "def.rk",
            "payload": "definitions-live-check",
            "payload_encoding": "string"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pub_r["routed"], true);

    let got: Value = http
        .post(format!("{base}/api/queues/%2F/{q}/get"))
        .basic_auth("guest", Some("guest"))
        .json(&json!({ "count": 1, "ackmode": "ack_requeue_false", "encoding": "auto" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got.as_array().unwrap().len(), 1);
    assert_eq!(got[0]["payload"], "definitions-live-check");

    // Cleanup
    assert!(http.delete(format!("{base}/api/queues/%2F/{q}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().is_success());
    assert!(http.delete(format!("{base}/api/exchanges/%2F/{ex}")).basic_auth("guest", Some("guest")).send().await.unwrap().status().is_success());
}
