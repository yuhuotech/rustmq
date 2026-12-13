#include "test_common.hpp"

#include <curl/curl.h>

#include <algorithm>
#include <cctype>
#include <string>
#include <vector>

namespace compat {
namespace {

size_t curl_write_cb(void* ptr, size_t size, size_t nmemb, void* userdata) {
    auto* out = static_cast<std::string*>(userdata);
    out->append(static_cast<const char*>(ptr), size * nmemb);
    return size * nmemb;
}

struct HttpResp {
    long status = 0;
    std::string body;
};

HttpResp http_request(const std::string& method,
                      const std::string& path,
                      const std::string& json_body = "",
                      const std::string& userpwd = "guest:guest") {
    CURL* curl = curl_easy_init();
    require(curl != nullptr, "curl_easy_init failed");
    struct CurlGuard {
        CURL* c;
        curl_slist* hdrs = nullptr;
        ~CurlGuard() {
            if (hdrs) curl_slist_free_all(hdrs);
            curl_easy_cleanup(c);
        }
    } g{curl, nullptr};

    std::string url = "http://" + rustmq_mgmt_addr() + path;
    std::string resp_body;

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 5L);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &resp_body);

    if (!userpwd.empty()) {
        curl_easy_setopt(curl, CURLOPT_USERPWD, userpwd.c_str());
    }

    if (method == "PUT" || method == "POST" || method == "DELETE") {
        curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, method.c_str());
    }

    if (!json_body.empty() || method == "PUT" || method == "POST") {
        g.hdrs = curl_slist_append(g.hdrs, "Content-Type: application/json");
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, g.hdrs);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, json_body.c_str());
        curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, static_cast<long>(json_body.size()));
    }

    CURLcode res = curl_easy_perform(curl);
    require(res == CURLE_OK, method + " " + path + " curl failed: " + curl_easy_strerror(res));

    long code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &code);
    return {code, resp_body};
}

bool is_2xx_created_or_no_content(long code) {
    return code == 200 || code == 201 || code == 204;
}

std::string strip_ws(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (unsigned char c : s) {
        if (!std::isspace(c)) out.push_back(static_cast<char>(c));
    }
    return out;
}

std::string safe_id(const std::string& prefix) {
    std::string s = unique_name(prefix);
    std::replace(s.begin(), s.end(), '.', '-');
    return s;
}

void test_overview_whoami_aliveness_and_401() {
    auto unauth1 = http_request("GET", "/api/overview", "", "");
    require(unauth1.status == 401,
            "missing auth expected 401, got " + std::to_string(unauth1.status));

    auto unauth2 = http_request("GET", "/api/overview", "", "guest:wrongpass");
    require(unauth2.status == 401,
            "bad creds expected 401, got " + std::to_string(unauth2.status));

    auto ov = http_request("GET", "/api/overview");
    require(ov.status == 200, "GET /api/overview expected 200, got " + std::to_string(ov.status));
    require(ov.body.find("management_version") != std::string::npos,
            "/api/overview missing management_version: " + ov.body);

    auto who = http_request("GET", "/api/whoami");
    require(who.status == 200, "GET /api/whoami expected 200, got " + std::to_string(who.status));
    require(who.body.find("\"guest\"") != std::string::npos,
            "/api/whoami missing guest: " + who.body);

    auto alive = http_request("GET", "/api/aliveness-test/%2F");
    require(alive.status == 200,
            "GET /api/aliveness-test/%2F expected 200, got " + std::to_string(alive.status));
    require(alive.body.find("\"ok\"") != std::string::npos,
            "/api/aliveness-test/%2F missing ok: " + alive.body);
}

void test_vhost_user_and_permissions_crud() {
    const std::string vh = safe_id("cpp-vh");
    const std::string usr = safe_id("cpp-usr");

    // Vhost CRUD
    auto put_vh = http_request("PUT", "/api/vhosts/" + vh, "{}");
    require(is_2xx_created_or_no_content(put_vh.status),
            "PUT vhost failed: " + std::to_string(put_vh.status) + " " + put_vh.body);
    auto get_vh = http_request("GET", "/api/vhosts/" + vh);
    require(get_vh.status == 200 && get_vh.body.find(vh) != std::string::npos,
            "GET vhost failed: " + std::to_string(get_vh.status));
    auto list_vh = http_request("GET", "/api/vhosts");
    require(list_vh.status == 200 && list_vh.body.find(vh) != std::string::npos,
            "GET /api/vhosts missing created vhost");

    // User CRUD
    auto put_usr = http_request("PUT", "/api/users/" + usr,
                                R"({"password":"cpp-secret-pw","tags":"administrator"})");
    require(is_2xx_created_or_no_content(put_usr.status),
            "PUT user failed: " + std::to_string(put_usr.status) + " " + put_usr.body);
    auto get_usr = http_request("GET", "/api/users/" + usr);
    require(get_usr.status == 200 && get_usr.body.find(usr) != std::string::npos,
            "GET user failed: " + std::to_string(get_usr.status));

    // Verify created user can authenticate
    auto who_new = http_request("GET", "/api/whoami", "", usr + ":cpp-secret-pw");
    require(who_new.status == 200 && who_new.body.find(usr) != std::string::npos,
            "newly created user auth failed: " + std::to_string(who_new.status));

    // Permissions CRUD
    auto put_perm = http_request("PUT", "/api/permissions/" + vh + "/" + usr,
                                 R"({"configure":".*","write":".*","read":".*"})");
    require(is_2xx_created_or_no_content(put_perm.status),
            "PUT permissions failed: " + std::to_string(put_perm.status) + " " + put_perm.body);
    auto get_perm = http_request("GET", "/api/permissions/" + vh + "/" + usr);
    require(get_perm.status == 200 && get_perm.body.find(usr) != std::string::npos,
            "GET permissions failed: " + std::to_string(get_perm.status));

    // Delete Permissions, User, Vhost
    auto del_perm = http_request("DELETE", "/api/permissions/" + vh + "/" + usr);
    require(del_perm.status == 204, "DELETE permissions expected 204, got " + std::to_string(del_perm.status));

    auto del_usr = http_request("DELETE", "/api/users/" + usr);
    require(del_usr.status == 204, "DELETE user expected 204, got " + std::to_string(del_usr.status));
    require(http_request("GET", "/api/users/" + usr).status == 404, "deleted user still returned non-404");

    auto del_vh = http_request("DELETE", "/api/vhosts/" + vh);
    require(del_vh.status == 204, "DELETE vhost expected 204, got " + std::to_string(del_vh.status));
    require(http_request("GET", "/api/vhosts/" + vh).status == 404, "deleted vhost still returned non-404");
}

void test_exchange_crud_and_http_publish() {
    const std::string ex = safe_id("cpp-ex");
    const std::string q = safe_id("cpp-exq");

    auto put_ex = http_request("PUT", "/api/exchanges/%2F/" + ex,
                               R"({"type":"direct","auto_delete":false,"durable":true,"internal":false,"arguments":{}})");
    require(is_2xx_created_or_no_content(put_ex.status),
            "PUT exchange failed: " + std::to_string(put_ex.status));
    auto get_ex = http_request("GET", "/api/exchanges/%2F/" + ex);
    require(get_ex.status == 200 && get_ex.body.find(ex) != std::string::npos,
            "GET exchange failed: " + std::to_string(get_ex.status));

    require(is_2xx_created_or_no_content(
                http_request("PUT", "/api/queues/%2F/" + q, R"({"durable":true,"auto_delete":false,"arguments":{}})").status),
            "PUT queue failed");
    require(is_2xx_created_or_no_content(
                http_request("POST", "/api/bindings/%2F/e/" + ex + "/q/" + q,
                             R"({"routing_key":"rk1","arguments":{}})").status),
            "POST binding failed");

    // Publish string payload
    auto pub_str = http_request(
        "POST", "/api/exchanges/%2F/" + ex + "/publish",
        R"({"properties":{},"routing_key":"rk1","payload":"hello-http-string","payload_encoding":"string"})");
    require(pub_str.status == 200 && strip_ws(pub_str.body).find("\"routed\":true") != std::string::npos,
            "HTTP string publish failed: " + std::to_string(pub_str.status) + " " + pub_str.body);

    // Publish base64 payload ("hello-http-base64" -> "aGVsbG8taHR0cC1iYXNlNjQ=")
    auto pub_b64 = http_request(
        "POST", "/api/exchanges/%2F/" + ex + "/publish",
        R"({"properties":{},"routing_key":"rk1","payload":"aGVsbG8taHR0cC1iYXNlNjQ=","payload_encoding":"base64"})");
    require(pub_b64.status == 200 && strip_ws(pub_b64.body).find("\"routed\":true") != std::string::npos,
            "HTTP base64 publish failed: " + std::to_string(pub_b64.status) + " " + pub_b64.body);

    // Retrieve both messages via HTTP get
    auto got = http_request(
        "POST", "/api/queues/%2F/" + q + "/get",
        R"({"count":2,"ackmode":"ack_requeue_false","encoding":"auto"})");
    require(got.status == 200, "HTTP queue get failed: " + std::to_string(got.status));
    require(got.body.find("hello-http-string") != std::string::npos,
            "HTTP get missing string payload: " + got.body);
    require(got.body.find("hello-http-base64") != std::string::npos,
            "HTTP get missing decoded base64 payload: " + got.body);

    require(http_request("DELETE", "/api/queues/%2F/" + q).status == 204, "DELETE queue failed");
    require(http_request("DELETE", "/api/exchanges/%2F/" + ex).status == 204, "DELETE exchange failed");
    require(http_request("GET", "/api/exchanges/%2F/" + ex).status == 404, "deleted exchange still found");
}

void test_queue_crud_http_get_and_purge() {
    const std::string q = safe_id("cpp-qops");

    auto put_q = http_request("PUT", "/api/queues/%2F/" + q,
                              R"({"durable":true,"auto_delete":false,"arguments":{}})");
    require(is_2xx_created_or_no_content(put_q.status),
            "PUT queue failed: " + std::to_string(put_q.status));
    auto get_q = http_request("GET", "/api/queues/%2F/" + q);
    require(get_q.status == 200 && get_q.body.find(q) != std::string::npos,
            "GET queue failed: " + std::to_string(get_q.status));

    // Publish 3 messages via default exchange
    for (int i = 1; i <= 3; ++i) {
        std::string payload = R"({"properties":{},"routing_key":")" + q +
                              R"(","payload":"qmsg-)" + std::to_string(i) +
                              R"(","payload_encoding":"string"})";
        auto pub = http_request("POST", "/api/exchanges/%2F/amq.default/publish", payload);
        require(pub.status == 200 && strip_ws(pub.body).find("\"routed\":true") != std::string::npos,
                "default exchange publish #" + std::to_string(i) + " failed: " + pub.body);
    }

    // 1. ack_requeue_true -> peeks qmsg-1 and leaves it in queue
    auto g_req = http_request("POST", "/api/queues/%2F/" + q + "/get",
                              R"({"count":1,"ackmode":"ack_requeue_true","encoding":"auto"})");
    require(g_req.status == 200 && g_req.body.find("qmsg-1") != std::string::npos,
            "ack_requeue_true expected qmsg-1, got: " + g_req.body);

    // 2. ack_requeue_false -> receives qmsg-1 again (confirming requeue) and removes it
    auto g_ack = http_request("POST", "/api/queues/%2F/" + q + "/get",
                              R"({"count":1,"ackmode":"ack_requeue_false","encoding":"auto"})");
    require(g_ack.status == 200 && g_ack.body.find("qmsg-1") != std::string::npos,
            "ack_requeue_false expected requeued qmsg-1, got: " + g_ack.body);

    // 3. Queue purge removes remaining qmsg-2 and qmsg-3
    auto purge = http_request("DELETE", "/api/queues/%2F/" + q + "/contents");
    require(purge.status == 204, "DELETE queue contents (purge) expected 204, got " + std::to_string(purge.status));

    auto g_empty = http_request("POST", "/api/queues/%2F/" + q + "/get",
                                R"({"count":5,"ackmode":"ack_requeue_false","encoding":"auto"})");
    require(g_empty.status == 200 && strip_ws(g_empty.body) == "[]",
            "expected empty queue after purge, got: " + g_empty.body);

    // 4. Delete queue
    require(http_request("DELETE", "/api/queues/%2F/" + q).status == 204, "DELETE queue failed");
    require(http_request("GET", "/api/queues/%2F/" + q).status == 404, "deleted queue still exists");
}

void test_bindings_crud() {
    const std::string ex = safe_id("cpp-bex");
    const std::string q = safe_id("cpp-bq");
    require(is_2xx_created_or_no_content(
                http_request("PUT", "/api/exchanges/%2F/" + ex, R"({"type":"direct","durable":true})").status),
            "PUT bind exchange failed");
    require(is_2xx_created_or_no_content(
                http_request("PUT", "/api/queues/%2F/" + q, R"({"durable":true})").status),
            "PUT bind queue failed");

    auto post_b = http_request("POST", "/api/bindings/%2F/e/" + ex + "/q/" + q,
                               R"({"routing_key":"bindrk","arguments":{}})");
    require(is_2xx_created_or_no_content(post_b.status),
            "POST binding failed: " + std::to_string(post_b.status));
    auto get_b = http_request("GET", "/api/bindings/%2F/e/" + ex + "/q/" + q);
    require(get_b.status == 200 && get_b.body.find("bindrk") != std::string::npos,
            "GET /api/bindings/%2F/e/" + ex + "/q/" + q + " expected 200 with bindrk, got status=" +
                std::to_string(get_b.status) + " body=" + get_b.body);
    auto del_b = http_request("DELETE", "/api/bindings/%2F/e/" + ex + "/q/" + q + "/bindrk");
    require(del_b.status == 204, "DELETE binding expected 204, got " + std::to_string(del_b.status));

    http_request("DELETE", "/api/queues/%2F/" + q);
    http_request("DELETE", "/api/exchanges/%2F/" + ex);
}

void test_policies_and_parameters_crud() {
    // 1. Policies CRUD
    const std::string pol = safe_id("cpp-pol");
    auto put_p = http_request(
        "PUT", "/api/policies/%2F/" + pol,
        R"({"pattern":"^cpp\\.pol\\..*","definition":{"max-length":50},"priority":1,"apply-to":"queues"})");
    require(is_2xx_created_or_no_content(put_p.status),
            "PUT policy failed: " + std::to_string(put_p.status) + " " + put_p.body);
    auto get_p = http_request("GET", "/api/policies/%2F/" + pol);
    require(get_p.status == 200 && get_p.body.find(pol) != std::string::npos &&
                get_p.body.find("max-length") != std::string::npos,
            "GET policy failed: " + std::to_string(get_p.status) + " " + get_p.body);
    auto del_p = http_request("DELETE", "/api/policies/%2F/" + pol);
    require(del_p.status == 204, "DELETE policy expected 204, got " + std::to_string(del_p.status));
    require(http_request("GET", "/api/policies/%2F/" + pol).status == 404, "deleted policy still exists");

    // 2. Parameters CRUD
    const std::string param = safe_id("cpp-param");
    auto put_pm = http_request(
        "PUT", "/api/parameters/federation-upstream/%2F/" + param,
        R"({"value":{"uri":"amqp://127.0.0.1"}})");
    require(is_2xx_created_or_no_content(put_pm.status),
            "PUT parameter failed: " + std::to_string(put_pm.status) + " " + put_pm.body);
    auto get_pm = http_request("GET", "/api/parameters/federation-upstream/%2F/" + param);
    require(get_pm.status == 200 && get_pm.body.find(param) != std::string::npos,
            "GET parameter failed: " + std::to_string(get_pm.status) + " " + get_pm.body);
    auto del_pm = http_request("DELETE", "/api/parameters/federation-upstream/%2F/" + param);
    require(del_pm.status == 204, "DELETE parameter expected 204, got " + std::to_string(del_pm.status));
    require(http_request("GET", "/api/parameters/federation-upstream/%2F/" + param).status == 404,
            "deleted parameter still exists");
}

void test_definitions_export_and_import() {
    auto exp = http_request("GET", "/api/definitions");
    require(exp.status == 200, "GET /api/definitions expected 200, got " + std::to_string(exp.status));
    require(exp.body.find("\"vhosts\"") != std::string::npos &&
                exp.body.find("\"exchanges\"") != std::string::npos &&
                exp.body.find("\"queues\"") != std::string::npos &&
                exp.body.find("\"bindings\"") != std::string::npos,
            "/api/definitions export missing expected sections");

    const std::string def_ex = safe_id("cpp-def-ex");
    const std::string def_q = safe_id("cpp-def-q");
    const std::string def_json =
        std::string(R"({"exchanges":[{"name":")") + def_ex +
        R"(","vhost":"/","type":"direct","durable":true,"auto_delete":false,"internal":false,"arguments":{}}],)" +
        R"("queues":[{"name":")" + def_q +
        R"(","vhost":"/","durable":true,"auto_delete":false,"arguments":{}}],)" +
        R"("bindings":[{"source":")" + def_ex +
        R"(","vhost":"/","destination":")" + def_q +
        R"(","destination_type":"queue","routing_key":"def.rk","arguments":{}}]})";

    auto imp = http_request("POST", "/api/definitions", def_json);
    require(is_2xx_created_or_no_content(imp.status),
            "POST /api/definitions failed: " + std::to_string(imp.status) + " " + imp.body);

    auto get_ex = http_request("GET", "/api/exchanges/%2F/" + def_ex);
    require(get_ex.status == 200 && get_ex.body.find(def_ex) != std::string::npos,
            "imported exchange not found via GET");
    auto get_q = http_request("GET", "/api/queues/%2F/" + def_q);
    require(get_q.status == 200 && get_q.body.find(def_q) != std::string::npos,
            "imported queue not found via GET");
    auto get_b = http_request("GET", "/api/queues/%2F/" + def_q + "/bindings");
    require(get_b.status == 200 && get_b.body.find("def.rk") != std::string::npos &&
                get_b.body.find(def_ex) != std::string::npos,
            "imported binding not found via GET /api/queues/%2F/" + def_q + "/bindings: status=" +
                std::to_string(get_b.status) + " body=" + get_b.body);

    http_request("DELETE", "/api/queues/%2F/" + def_q);
    http_request("DELETE", "/api/exchanges/%2F/" + def_ex);
}

}  // namespace

void register_management_tests(std::vector<TestCase>& out) {
    out.push_back({"Management HTTP", "mgmt_overview_whoami_aliveness_and_401", test_overview_whoami_aliveness_and_401});
    out.push_back({"Management HTTP", "mgmt_vhost_user_and_permissions_crud", test_vhost_user_and_permissions_crud});
    out.push_back({"Management HTTP", "mgmt_exchange_crud_and_http_publish_string_base64", test_exchange_crud_and_http_publish});
    out.push_back({"Management HTTP", "mgmt_queue_crud_http_get_ackmodes_and_purge", test_queue_crud_http_get_and_purge});
    out.push_back({"Management HTTP", "mgmt_bindings_crud", test_bindings_crud});
    out.push_back({"Management HTTP", "mgmt_policies_and_parameters_crud", test_policies_and_parameters_crud});
    out.push_back({"Management HTTP", "mgmt_definitions_export_and_import", test_definitions_export_and_import});
}

}  // namespace compat
