package compat

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"
)

var mgmtHTTPClient = &http.Client{Timeout: 5 * time.Second}

func mgmtRequest(t *testing.T, method, path string, user, pass string, body any) (int, []byte) {
	t.Helper()
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	fullURL := fmt.Sprintf("http://%s%s", rustmqMgmtAddr(), path)
	req, err := http.NewRequest(method, fullURL, bodyReader)
	if err != nil {
		t.Fatalf("new http request %s %s: %v", method, fullURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	resp, err := mgmtHTTPClient.Do(req)
	if err != nil {
		t.Fatalf("http %s %s failed: %v", method, fullURL, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, fullURL, err)
	}
	return resp.StatusCode, respBody
}

func assertStatusIn(t *testing.T, got int, body []byte, allowed ...int) {
	t.Helper()
	for _, want := range allowed {
		if got == want {
			return
		}
	}
	t.Fatalf("unexpected HTTP status %d (want one of %v), body=%s", got, allowed, string(body))
}

func TestManagement_OverviewWhoamiAlivenessAndAuth401(t *testing.T) {
	// 1. Unauthorized without credentials -> 401
	code, body := mgmtRequest(t, http.MethodGet, "/api/overview", "", "", nil)
	assertStatusIn(t, code, body, http.StatusUnauthorized)

	// 2. Unauthorized with bad password -> 401
	code, body = mgmtRequest(t, http.MethodGet, "/api/overview", "guest", "wrongpass", nil)
	assertStatusIn(t, code, body, http.StatusUnauthorized)

	// 3. /api/overview
	code, body = mgmtRequest(t, http.MethodGet, "/api/overview", "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var overview map[string]any
	if err := json.Unmarshal(body, &overview); err != nil {
		t.Fatalf("unmarshal /api/overview: %v (body=%s)", err, string(body))
	}
	if _, ok := overview["rabbitmq_version"]; !ok {
		t.Fatalf("/api/overview missing rabbitmq_version field: %s", string(body))
	}

	// 4. /api/whoami
	code, body = mgmtRequest(t, http.MethodGet, "/api/whoami", "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var whoami map[string]any
	if err := json.Unmarshal(body, &whoami); err != nil {
		t.Fatalf("unmarshal /api/whoami: %v", err)
	}
	if whoami["name"] != "guest" {
		t.Fatalf("/api/whoami name=%v, want guest", whoami["name"])
	}

	// 5. /api/aliveness-test/%2F
	code, body = mgmtRequest(t, http.MethodGet, "/api/aliveness-test/%2F", "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var alive map[string]any
	if err := json.Unmarshal(body, &alive); err != nil {
		t.Fatalf("unmarshal /api/aliveness-test: %v", err)
	}
	if alive["status"] != "ok" {
		t.Fatalf("/api/aliveness-test status=%v, want ok", alive["status"])
	}
}

func TestManagement_VhostUserPermissionsCRUD(t *testing.T) {
	vh := uniqueName("vh")
	user := uniqueName("usr")
	pass := "secret-pass-42"

	// Create vhost
	code, body := mgmtRequest(t, http.MethodPut, "/api/vhosts/"+url.PathEscape(vh), "guest", "guest", map[string]any{})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, "/api/vhosts/"+url.PathEscape(vh), "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodGet, "/api/vhosts/"+url.PathEscape(vh), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var vhDoc map[string]any
	if err := json.Unmarshal(body, &vhDoc); err != nil || vhDoc["name"] != vh {
		t.Fatalf("GET vhost mismatch: err=%v body=%s", err, string(body))
	}

	// Create user
	code, body = mgmtRequest(t, http.MethodPut, "/api/users/"+url.PathEscape(user), "guest", "guest", map[string]any{
		"password": pass,
		"tags":     "management",
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, "/api/users/"+url.PathEscape(user), "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodGet, "/api/users/"+url.PathEscape(user), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var usrDoc map[string]any
	if err := json.Unmarshal(body, &usrDoc); err != nil || usrDoc["name"] != user {
		t.Fatalf("GET user mismatch: err=%v body=%s", err, string(body))
	}

	// Verify newly created user can authenticate against /api/whoami.
	code, body = mgmtRequest(t, http.MethodGet, "/api/whoami", user, pass, nil)
	assertStatusIn(t, code, body, http.StatusOK)

	// Set permissions for user on vhost
	permPath := fmt.Sprintf("/api/permissions/%s/%s", url.PathEscape(vh), url.PathEscape(user))
	code, body = mgmtRequest(t, http.MethodPut, permPath, "guest", "guest", map[string]any{
		"configure": "^app\\.",
		"write":     ".*",
		"read":      ".*",
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)

	code, body = mgmtRequest(t, http.MethodGet, permPath, "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var permDoc map[string]any
	if err := json.Unmarshal(body, &permDoc); err != nil {
		t.Fatalf("unmarshal permissions: %v", err)
	}
	if permDoc["configure"] != "^app\\." || permDoc["write"] != ".*" || permDoc["read"] != ".*" {
		t.Fatalf("permissions mismatch: %s", string(body))
	}

	// Delete permission, user, and vhost; verify 404 afterwards.
	code, body = mgmtRequest(t, http.MethodDelete, permPath, "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)
	code, body = mgmtRequest(t, http.MethodDelete, "/api/users/"+url.PathEscape(user), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)
	code, body = mgmtRequest(t, http.MethodDelete, "/api/vhosts/"+url.PathEscape(vh), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)

	code, _ = mgmtRequest(t, http.MethodGet, "/api/vhosts/"+url.PathEscape(vh), "guest", "guest", nil)
	assertStatusIn(t, code, nil, http.StatusNotFound)
}

func TestManagement_ExchangeQueueBindingPublishGetPurge(t *testing.T) {
	ex := uniqueName("mgmt.ex")
	q := uniqueName("mgmt.q")

	// Create exchange & queue & binding
	code, body := mgmtRequest(t, http.MethodPut, "/api/exchanges/%2F/"+url.PathEscape(ex), "guest", "guest", map[string]any{
		"type":        "direct",
		"durable":     false,
		"auto_delete": false,
		"arguments":   map[string]any{},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, "/api/exchanges/%2F/"+url.PathEscape(ex), "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodPut, "/api/queues/%2F/"+url.PathEscape(q), "guest", "guest", map[string]any{
		"durable":     false,
		"auto_delete": false,
		"arguments":   map[string]any{},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, "/api/queues/%2F/"+url.PathEscape(q), "guest", "guest", nil)
	})

	bindPath := fmt.Sprintf("/api/bindings/%%2F/e/%s/q/%s", url.PathEscape(ex), url.PathEscape(q))
	code, body = mgmtRequest(t, http.MethodPost, bindPath, "guest", "guest", map[string]any{
		"routing_key": "rk.mgmt",
		"arguments":   map[string]any{},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)

	// Publish string payload
	pubPath := fmt.Sprintf("/api/exchanges/%%2F/%s/publish", url.PathEscape(ex))
	code, body = mgmtRequest(t, http.MethodPost, pubPath, "guest", "guest", map[string]any{
		"properties":       map[string]any{},
		"routing_key":      "rk.mgmt",
		"payload":          "hello-mgmt-string",
		"payload_encoding": "string",
	})
	assertStatusIn(t, code, body, http.StatusOK)
	var pubRes map[string]any
	if err := json.Unmarshal(body, &pubRes); err != nil || pubRes["routed"] != true {
		t.Fatalf("HTTP string publish not routed: %s", string(body))
	}

	// Publish base64 binary payload
	rawBin := []byte{0x00, 0xFF, 0x10, 0x20, 0x7F}
	code, body = mgmtRequest(t, http.MethodPost, pubPath, "guest", "guest", map[string]any{
		"properties":       map[string]any{},
		"routing_key":      "rk.mgmt",
		"payload":          base64.StdEncoding.EncodeToString(rawBin),
		"payload_encoding": "base64",
	})
	assertStatusIn(t, code, body, http.StatusOK)
	if err := json.Unmarshal(body, &pubRes); err != nil || pubRes["routed"] != true {
		t.Fatalf("HTTP base64 publish not routed: %s", string(body))
	}

	// HTTP Get with ack_requeue_true -> peeks both messages without removing them.
	getPath := fmt.Sprintf("/api/queues/%%2F/%s/get", url.PathEscape(q))
	code, body = mgmtRequest(t, http.MethodPost, getPath, "guest", "guest", map[string]any{
		"count":    5,
		"ackmode":  "ack_requeue_true",
		"encoding": "auto",
	})
	assertStatusIn(t, code, body, http.StatusOK)
	var peeked []map[string]any
	if err := json.Unmarshal(body, &peeked); err != nil || len(peeked) != 2 {
		t.Fatalf("ack_requeue_true expected 2 messages, got %d (err=%v body=%s)", len(peeked), err, string(body))
	}

	// HTTP Get with ack_requeue_false -> consumes both messages and validates payloads.
	code, body = mgmtRequest(t, http.MethodPost, getPath, "guest", "guest", map[string]any{
		"count":    5,
		"ackmode":  "ack_requeue_false",
		"encoding": "auto",
	})
	assertStatusIn(t, code, body, http.StatusOK)
	var consumed []map[string]any
	if err := json.Unmarshal(body, &consumed); err != nil || len(consumed) != 2 {
		t.Fatalf("ack_requeue_false expected 2 messages, got %d (err=%v body=%s)", len(consumed), err, string(body))
	}
	if consumed[0]["payload"] != "hello-mgmt-string" {
		t.Fatalf("1st message payload mismatch: %#v", consumed[0])
	}
	if consumed[1]["payload_encoding"] != "base64" {
		t.Fatalf("2nd binary message should have payload_encoding=base64, got %#v", consumed[1])
	}
	decoded, err := base64.StdEncoding.DecodeString(consumed[1]["payload"].(string))
	if err != nil || !bytes.Equal(decoded, rawBin) {
		t.Fatalf("2nd base64 payload mismatch: decoded=%x want=%x err=%v", decoded, rawBin, err)
	}

	// Verify queue is now empty, then publish 2 more and test DELETE /contents (purge).
	code, body = mgmtRequest(t, http.MethodPost, pubPath, "guest", "guest", map[string]any{
		"properties":       map[string]any{},
		"routing_key":      "rk.mgmt",
		"payload":          "to-be-purged",
		"payload_encoding": "string",
	})
	assertStatusIn(t, code, body, http.StatusOK)

	code, body = mgmtRequest(t, http.MethodDelete, fmt.Sprintf("/api/queues/%%2F/%s/contents", url.PathEscape(q)), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)

	code, body = mgmtRequest(t, http.MethodPost, getPath, "guest", "guest", map[string]any{
		"count":    5,
		"ackmode":  "ack_requeue_false",
		"encoding": "auto",
	})
	assertStatusIn(t, code, body, http.StatusOK)
	var afterPurge []map[string]any
	if err := json.Unmarshal(body, &afterPurge); err != nil || len(afterPurge) != 0 {
		t.Fatalf("expected empty queue after HTTP purge, got %d messages: %s", len(afterPurge), string(body))
	}
}

func TestManagement_PoliciesAndParametersCRUD(t *testing.T) {
	// 1. Policies CRUD
	polName := uniqueName("pol")
	polPath := "/api/policies/%2F/" + url.PathEscape(polName)
	code, body := mgmtRequest(t, http.MethodPut, polPath, "guest", "guest", map[string]any{
		"pattern":    "^test\\.policy\\.",
		"definition": map[string]any{"max-length": 50},
		"priority":   5,
		"apply-to":   "queues",
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, polPath, "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodGet, polPath, "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var polDoc map[string]any
	if err := json.Unmarshal(body, &polDoc); err != nil || polDoc["pattern"] != "^test\\.policy\\." {
		t.Fatalf("GET policy mismatch: err=%v body=%s", err, string(body))
	}

	code, body = mgmtRequest(t, http.MethodDelete, polPath, "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)
	code, _ = mgmtRequest(t, http.MethodGet, polPath, "guest", "guest", nil)
	assertStatusIn(t, code, nil, http.StatusNotFound)

	// 2. Parameters CRUD
	paramName := uniqueName("param")
	paramPath := "/api/parameters/federation-upstream/%2F/" + url.PathEscape(paramName)
	code, body = mgmtRequest(t, http.MethodPut, paramPath, "guest", "guest", map[string]any{
		"value": map[string]any{
			"uri": "amqp://127.0.0.1",
		},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, paramPath, "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodGet, paramPath, "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var paramDoc map[string]any
	if err := json.Unmarshal(body, &paramDoc); err != nil || paramDoc["name"] != paramName {
		t.Fatalf("GET parameter mismatch: err=%v body=%s", err, string(body))
	}

	code, body = mgmtRequest(t, http.MethodDelete, paramPath, "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)
	code, _ = mgmtRequest(t, http.MethodGet, paramPath, "guest", "guest", nil)
	assertStatusIn(t, code, nil, http.StatusNotFound)
}

func TestManagement_DefinitionsExportAndImport(t *testing.T) {
	ex := uniqueName("def.ex")
	q := uniqueName("def.q")

	// Create topology via API
	code, body := mgmtRequest(t, http.MethodPut, "/api/exchanges/%2F/"+url.PathEscape(ex), "guest", "guest", map[string]any{
		"type":        "direct",
		"durable":     true,
		"auto_delete": false,
		"arguments":   map[string]any{},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, "/api/exchanges/%2F/"+url.PathEscape(ex), "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodPut, "/api/queues/%2F/"+url.PathEscape(q), "guest", "guest", map[string]any{
		"durable":     true,
		"auto_delete": false,
		"arguments":   map[string]any{},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		mgmtRequest(t, http.MethodDelete, "/api/queues/%2F/"+url.PathEscape(q), "guest", "guest", nil)
	})

	code, body = mgmtRequest(t, http.MethodPost, fmt.Sprintf("/api/bindings/%%2F/e/%s/q/%s", url.PathEscape(ex), url.PathEscape(q)), "guest", "guest", map[string]any{
		"routing_key": "def.rk",
		"arguments":   map[string]any{},
	})
	assertStatusIn(t, code, body, http.StatusCreated, http.StatusNoContent)

	// Export /api/definitions and verify our exchange, queue, and binding are present.
	code, body = mgmtRequest(t, http.MethodGet, "/api/definitions", "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusOK)
	var defs struct {
		Exchanges []map[string]any `json:"exchanges"`
		Queues    []map[string]any `json:"queues"`
		Bindings  []map[string]any `json:"bindings"`
	}
	if err := json.Unmarshal(body, &defs); err != nil {
		t.Fatalf("unmarshal /api/definitions: %v", err)
	}
	foundEx, foundQ, foundBind := false, false, false
	var exportedEx, exportedQ, exportedBind map[string]any
	for _, item := range defs.Exchanges {
		if item["name"] == ex {
			foundEx = true
			exportedEx = item
		}
	}
	for _, item := range defs.Queues {
		if item["name"] == q {
			foundQ = true
			exportedQ = item
		}
	}
	for _, item := range defs.Bindings {
		if item["source"] == ex && item["destination"] == q && item["routing_key"] == "def.rk" {
			foundBind = true
			exportedBind = item
		}
	}
	if !foundEx || !foundQ || !foundBind {
		t.Fatalf("/api/definitions export missing topology: ex=%v q=%v bind=%v", foundEx, foundQ, foundBind)
	}

	// Delete the exchange and queue, verify 404.
	code, body = mgmtRequest(t, http.MethodDelete, "/api/queues/%2F/"+url.PathEscape(q), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)
	code, body = mgmtRequest(t, http.MethodDelete, "/api/exchanges/%2F/"+url.PathEscape(ex), "guest", "guest", nil)
	assertStatusIn(t, code, body, http.StatusNoContent)

	code, _ = mgmtRequest(t, http.MethodGet, "/api/queues/%2F/"+url.PathEscape(q), "guest", "guest", nil)
	assertStatusIn(t, code, nil, http.StatusNotFound)

	// Re-import exported topology via POST /api/definitions.
	importDoc := map[string]any{
		"exchanges": []any{exportedEx},
		"queues":    []any{exportedQ},
		"bindings":  []any{exportedBind},
	}
	code, body = mgmtRequest(t, http.MethodPost, "/api/definitions", "guest", "guest", importDoc)
	assertStatusIn(t, code, body, http.StatusOK, http.StatusCreated, http.StatusNoContent)

	// Verify topology restored and routing works!
	code, body = mgmtRequest(t, http.MethodPost, fmt.Sprintf("/api/exchanges/%%2F/%s/publish", url.PathEscape(ex)), "guest", "guest", map[string]any{
		"properties":       map[string]any{},
		"routing_key":      "def.rk",
		"payload":          "after-import-ok",
		"payload_encoding": "string",
	})
	assertStatusIn(t, code, body, http.StatusOK)
	var pubRes map[string]any
	if err := json.Unmarshal(body, &pubRes); err != nil || pubRes["routed"] != true {
		t.Fatalf("imported topology failed to route message: %s", string(body))
	}
}
