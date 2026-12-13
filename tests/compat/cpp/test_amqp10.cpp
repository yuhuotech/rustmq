#include "amqp_helpers.hpp"
#include "test_common.hpp"

#include <proton/condition.h>
#include <proton/connection.h>
#include <proton/delivery.h>
#include <proton/disposition.h>
#include <proton/event.h>
#include <proton/link.h>
#include <proton/message.h>
#include <proton/proactor.h>
#include <proton/sasl.h>
#include <proton/session.h>
#include <proton/terminus.h>
#include <proton/transport.h>

#include <cstdlib>
#include <cstring>
#include <functional>
#include <map>
#include <string>
#include <vector>

namespace compat {
namespace {

struct ProtonMessageView {
    std::string body;
    pn_type_t body_type = PN_INVALID;
    bool inferred = false;
    uint32_t delivery_count = 0;
    std::string subject;
    std::string reply_to;
    std::string content_type;
    std::string correlation_id;
    std::map<std::string, std::string> app_props;
};

ProtonMessageView decode_proton_message(const std::vector<char>& buf) {
    pn_message_t* msg = pn_message();
    require(msg != nullptr, "pn_message alloc failed");
    struct Guard {
        pn_message_t* m;
        ~Guard() { pn_message_free(m); }
    } g{msg};

    int rc = pn_message_decode(msg, buf.data(), buf.size());
    require(rc == 0, "pn_message_decode failed: rc=" + std::to_string(rc));

    ProtonMessageView out{};
    out.inferred = pn_message_is_inferred(msg);
    out.delivery_count = pn_message_get_delivery_count(msg);
    if (const char* s = pn_message_get_subject(msg)) out.subject = s;
    if (const char* r = pn_message_get_reply_to(msg)) out.reply_to = r;
    if (const char* ct = pn_message_get_content_type(msg)) out.content_type = ct;

    pn_data_t* corr = pn_message_correlation_id(msg);
    pn_data_rewind(corr);
    if (pn_data_next(corr)) {
        if (pn_data_type(corr) == PN_STRING) {
            pn_bytes_t b = pn_data_get_string(corr);
            out.correlation_id.assign(b.start, b.size);
        } else if (pn_data_type(corr) == PN_BINARY) {
            pn_bytes_t b = pn_data_get_binary(corr);
            out.correlation_id.assign(b.start, b.size);
        }
    }

    pn_data_t* props = pn_message_properties(msg);
    pn_data_rewind(props);
    if (pn_data_next(props) && pn_data_type(props) == PN_MAP) {
        size_t count = pn_data_get_map(props);
        if (pn_data_enter(props)) {
            for (size_t i = 0; i + 1 < count; i += 2) {
                std::string k;
                std::string v;
                if (pn_data_next(props)) {
                    if (pn_data_type(props) == PN_STRING) {
                        pn_bytes_t b = pn_data_get_string(props);
                        k.assign(b.start, b.size);
                    } else if (pn_data_type(props) == PN_SYMBOL) {
                        pn_bytes_t b = pn_data_get_symbol(props);
                        k.assign(b.start, b.size);
                    }
                }
                if (pn_data_next(props)) {
                    if (pn_data_type(props) == PN_STRING) {
                        pn_bytes_t b = pn_data_get_string(props);
                        v.assign(b.start, b.size);
                    } else if (pn_data_type(props) == PN_INT) {
                        v = std::to_string(pn_data_get_int(props));
                    } else if (pn_data_type(props) == PN_LONG) {
                        v = std::to_string(pn_data_get_long(props));
                    }
                }
                if (!k.empty()) {
                    out.app_props[k] = v;
                }
            }
            pn_data_exit(props);
        }
    }

    pn_data_t* body = pn_message_body(msg);
    pn_data_rewind(body);
    if (pn_data_next(body)) {
        out.body_type = pn_data_type(body);
        if (out.body_type == PN_BINARY) {
            pn_bytes_t b = pn_data_get_binary(body);
            out.body.assign(b.start, b.size);
        } else if (out.body_type == PN_STRING) {
            pn_bytes_t b = pn_data_get_string(body);
            out.body.assign(b.start, b.size);
        }
    }
    return out;
}

// Helper: drain chunks from a Proton delivery (supports multi-frame Transfer).
bool drain_delivery_into(pn_delivery_t* d, pn_link_t* l, std::vector<char>& buf) {
    while (pn_delivery_readable(d)) {
        size_t pending = pn_delivery_pending(d);
        if (pending == 0) {
            char tmp[1];
            ssize_t r = pn_link_recv(l, tmp, sizeof(tmp));
            if (r <= 0) break;
        } else {
            size_t old_sz = buf.size();
            buf.resize(old_sz + pending);
            ssize_t n = pn_link_recv(l, buf.data() + old_sz, pending);
            if (n <= 0) {
                buf.resize(old_sz);
                break;
            }
            buf.resize(old_sz + static_cast<size_t>(n));
        }
    }
    return !pn_delivery_partial(d);
}

// Helper: connect with SASL PLAIN, send one encoded pn_message_t to target_addr, wait for PN_ACCEPTED.
void proton_send_one(const std::string& target_addr, pn_message_t* msg,
                     const std::string& container_id = "cpp-proton-sender") {
    pn_rwbytes_t encoded{0, nullptr};
    ssize_t sz = pn_message_encode2(msg, &encoded);
    require(sz > 0, "pn_message_encode2 failed");
    struct BufGuard {
        char* p;
        ~BufGuard() { std::free(p); }
    } bg{encoded.start};

    pn_proactor_t* proactor = pn_proactor();
    require(proactor != nullptr, "pn_proactor failed");
    struct ProactorGuard {
        pn_proactor_t* p;
        ~ProactorGuard() { pn_proactor_free(p); }
    } pg{proactor};

    char addr[256];
    pn_proactor_addr(addr, sizeof(addr), rustmq_host().c_str(),
                     std::to_string(rustmq_amqp_port()).c_str());

    pn_connection_t* conn = pn_connection();
    pn_connection_set_container(conn, container_id.c_str());
    pn_connection_set_hostname(conn, "/");
    pn_connection_set_user(conn, "guest");
    pn_connection_set_password(conn, "guest");
    pn_transport_t* transport = pn_transport();
    pn_sasl_t* sasl = pn_sasl(transport);
    pn_sasl_set_allow_insecure_mechs(sasl, true);
    pn_sasl_allowed_mechs(sasl, "PLAIN");

    pn_proactor_connect2(proactor, conn, transport, addr);
    pn_proactor_set_timeout(proactor, 8000);

    pn_session_t* session = nullptr;
    pn_link_t* sender = nullptr;
    bool sent = false;
    bool accepted = false;
    uint64_t remote_state = 0;
    std::string err;
    bool finished = false;

    while (!finished) {
        pn_event_batch_t* events = pn_proactor_wait(proactor);
        pn_event_t* e = nullptr;
        while ((e = pn_event_batch_next(events)) != nullptr) {
            switch (pn_event_type(e)) {
                case PN_CONNECTION_INIT: {
                    pn_connection_t* c = pn_event_connection(e);
                    pn_connection_open(c);
                    session = pn_session(c);
                    pn_session_open(session);
                    sender = pn_sender(session, "cpp-sender");
                    pn_terminus_set_address(pn_link_target(sender), target_addr.c_str());
                    pn_link_open(sender);
                    break;
                }
                case PN_LINK_FLOW: {
                    pn_link_t* l = pn_event_link(e);
                    if (l == sender && !sent && pn_link_credit(l) > 0) {
                        pn_delivery(l, pn_dtag("d1", 2));
                        size_t offset = 0;
                        while (offset < static_cast<size_t>(sz)) {
                            ssize_t n = pn_link_send(l, encoded.start + offset,
                                                     static_cast<size_t>(sz) - offset);
                            require(n > 0, "pn_link_send failed: " + std::to_string(n));
                            offset += static_cast<size_t>(n);
                        }
                        pn_link_advance(l);
                        sent = true;
                    }
                    break;
                }
                case PN_DELIVERY: {
                    pn_delivery_t* d = pn_event_delivery(e);
                    if (pn_delivery_link(d) == sender && pn_delivery_remote_state(d) != 0) {
                        remote_state = pn_delivery_remote_state(d);
                        accepted = (remote_state == PN_ACCEPTED);
                        pn_delivery_settle(d);
                        pn_link_close(sender);
                        pn_session_close(session);
                        pn_connection_close(pn_event_connection(e));
                        pn_proactor_cancel_timeout(proactor);
                    }
                    break;
                }
                case PN_TRANSPORT_ERROR: {
                    pn_condition_t* cond = pn_transport_condition(pn_event_transport(e));
                    const char* desc = pn_condition_get_description(cond);
                    err = desc ? desc : "transport error";
                    break;
                }
                case PN_PROACTOR_TIMEOUT:
                    err = "proton_send_one timed out for " + target_addr;
                    finished = true;
                    break;
                case PN_PROACTOR_INACTIVE:
                    finished = true;
                    break;
                default:
                    break;
            }
        }
        pn_proactor_done(proactor, events);
    }

    require(err.empty(), "proton_send_one error: " + err);
    require(accepted, "proton_send_one expected PN_ACCEPTED, got state=" + std::to_string(remote_state));
}

// Helper: receive N messages from source_addr, invoking disposition_fn(index, view) -> disposition (PN_ACCEPTED / PN_RELEASED / PN_REJECTED).
std::vector<ProtonMessageView> proton_receive_n(
    const std::string& source_addr,
    size_t count,
    const std::function<uint64_t(size_t, const ProtonMessageView&)>& disposition_fn,
    int timeout_ms = 8000) {
    pn_proactor_t* proactor = pn_proactor();
    require(proactor != nullptr, "pn_proactor failed");
    struct ProactorGuard {
        pn_proactor_t* p;
        ~ProactorGuard() { pn_proactor_free(p); }
    } pg{proactor};

    char addr[256];
    pn_proactor_addr(addr, sizeof(addr), rustmq_host().c_str(),
                     std::to_string(rustmq_amqp_port()).c_str());

    pn_connection_t* conn = pn_connection();
    pn_connection_set_container(conn, "cpp-proton-receiver");
    pn_connection_set_hostname(conn, "/");
    pn_connection_set_user(conn, "guest");
    pn_connection_set_password(conn, "guest");
    pn_transport_t* transport = pn_transport();
    pn_sasl_t* sasl = pn_sasl(transport);
    pn_sasl_set_allow_insecure_mechs(sasl, true);
    pn_sasl_allowed_mechs(sasl, "PLAIN");

    pn_proactor_connect2(proactor, conn, transport, addr);
    pn_proactor_set_timeout(proactor, static_cast<pn_millis_t>(timeout_ms));

    pn_session_t* session = nullptr;
    pn_link_t* receiver = nullptr;
    std::vector<char> rx_buf;
    std::vector<ProtonMessageView> results;
    std::string err;
    bool finished = false;

    while (!finished) {
        pn_event_batch_t* events = pn_proactor_wait(proactor);
        pn_event_t* e = nullptr;
        while ((e = pn_event_batch_next(events)) != nullptr) {
            switch (pn_event_type(e)) {
                case PN_CONNECTION_INIT: {
                    pn_connection_t* c = pn_event_connection(e);
                    pn_connection_open(c);
                    session = pn_session(c);
                    pn_session_open(session);
                    receiver = pn_receiver(session, "cpp-receiver");
                    pn_terminus_set_address(pn_link_source(receiver), source_addr.c_str());
                    pn_link_open(receiver);
                    pn_link_flow(receiver, static_cast<int>(count));
                    break;
                }
                case PN_DELIVERY: {
                    pn_delivery_t* d = pn_event_delivery(e);
                    pn_link_t* l = pn_delivery_link(d);
                    if (l == receiver && pn_delivery_readable(d)) {
                        if (drain_delivery_into(d, l, rx_buf)) {
                            ProtonMessageView view = decode_proton_message(rx_buf);
                            rx_buf.clear();
                            uint64_t disp = disposition_fn(results.size(), view);
                            pn_delivery_update(d, disp);
                            pn_delivery_settle(d);
                            results.push_back(std::move(view));
                            if (results.size() >= count) {
                                pn_link_close(receiver);
                                pn_session_close(session);
                                pn_connection_close(pn_event_connection(e));
                                pn_proactor_cancel_timeout(proactor);
                            }
                        }
                    }
                    break;
                }
                case PN_TRANSPORT_ERROR: {
                    pn_condition_t* cond = pn_transport_condition(pn_event_transport(e));
                    const char* desc = pn_condition_get_description(cond);
                    err = desc ? desc : "transport error";
                    break;
                }
                case PN_PROACTOR_TIMEOUT:
                    err = "proton_receive_n timed out waiting for " + std::to_string(count) +
                          " msgs (got " + std::to_string(results.size()) + ") on " + source_addr;
                    finished = true;
                    break;
                case PN_PROACTOR_INACTIVE:
                    finished = true;
                    break;
                default:
                    break;
            }
        }
        pn_proactor_done(proactor, events);
    }

    require(err.empty(), "proton_receive_n error: " + err);
    require(results.size() == count, "proton_receive_n count mismatch");
    return results;
}

void test_binary_data_section_roundtrip() {
    const std::string q = unique_name("cpp.amqp10.data");
    const std::string addr = "/queues/" + q;

    const std::string binary_payload = std::string("bin\0data\x01\xff-proton-1.0", 20);
    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, true);  // Encode binary as AMQP 1.0 Data section (0x75)
    pn_data_put_binary(pn_message_body(msg), pn_bytes(binary_payload.size(), binary_payload.data()));
    proton_send_one(addr, msg);
    pn_message_free(msg);

    auto msgs = proton_receive_n(addr, 1, [](size_t, const ProtonMessageView&) {
        return PN_ACCEPTED;
    });
    require(msgs[0].body_type == PN_BINARY,
            "expected PN_BINARY Data section, got type=" + std::to_string(msgs[0].body_type));
    require(msgs[0].body == binary_payload, "binary Data section payload mismatch");
}

void test_amqp_value_string_and_properties() {
    const std::string q = unique_name("cpp.amqp10.val");
    const std::string addr = "/queues/" + q;

    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, false);  // Encode string as AMQP 1.0 AmqpValue section (0x77)
    pn_message_set_subject(msg, "order.placed");
    pn_message_set_reply_to(msg, "/queues/cpp.reply.10");
    pn_message_set_content_type(msg, "text/plain");
    pn_data_put_string(pn_message_correlation_id(msg), pn_bytes(12, "corr-10-9876"));

    pn_data_t* props = pn_message_properties(msg);
    pn_data_put_map(props);
    pn_data_enter(props);
    pn_data_put_string(props, pn_bytes(3, "env"));
    pn_data_put_string(props, pn_bytes(4, "prod"));
    pn_data_put_string(props, pn_bytes(4, "tier"));
    pn_data_put_string(props, pn_bytes(4, "gold"));
    pn_data_exit(props);

    const std::string text = "hello-amqp10-string-value";
    pn_data_put_string(pn_message_body(msg), pn_bytes(text.size(), text.data()));

    proton_send_one(addr, msg);
    pn_message_free(msg);

    auto msgs = proton_receive_n(addr, 1, [](size_t, const ProtonMessageView&) {
        return PN_ACCEPTED;
    });
    const auto& got = msgs[0];
    require(got.body_type == PN_STRING,
            "expected AmqpValue PN_STRING section, got type=" + std::to_string(got.body_type));
    require(got.body == text, "AmqpValue string mismatch: " + got.body);
    require(got.reply_to == "/queues/cpp.reply.10", "reply_to mismatch: " + got.reply_to);
    require(got.correlation_id == "corr-10-9876", "correlation_id mismatch: " + got.correlation_id);
    require(got.app_props.count("env") && got.app_props.at("env") == "prod",
            "ApplicationProperties env=prod missing");
    require(got.app_props.count("tier") && got.app_props.at("tier") == "gold",
            "ApplicationProperties tier=gold missing");
    require(got.subject == "order.placed",
            "subject mismatch: expected 'order.placed', got '" + got.subject + "'");
}

void test_exchange_target_routing() {
    const std::string ex = unique_name("cpp.amqp10.ex");
    const std::string q = unique_name("cpp.amqp10.exq");
    {
        AmqpConn setup;
        setup.open_channel(1);
        setup.declare_exchange(1, ex, "topic");
        setup.declare_queue(1, q);
        setup.bind_queue(1, q, ex, "events.*");
        setup.close_channel(1);
    }

    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, true);
    const char* payload = "routed-via-amqp10-exchange";
    pn_data_put_binary(pn_message_body(msg), pn_bytes(std::strlen(payload), payload));
    proton_send_one("/exchanges/" + ex + "/events.signup", msg);
    pn_message_free(msg);

    auto msgs = proton_receive_n("/queues/" + q, 1, [](size_t, const ProtonMessageView&) {
        return PN_ACCEPTED;
    });
    require(msgs[0].body == payload, "exchange target routed payload mismatch: " + msgs[0].body);
}

void test_released_redelivery_delivery_count() {
    const std::string q = unique_name("cpp.amqp10.rel");
    const std::string addr = "/queues/" + q;

    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, true);
    const char* payload = "release-and-redeliver";
    pn_data_put_binary(pn_message_body(msg), pn_bytes(std::strlen(payload), payload));
    proton_send_one(addr, msg);
    pn_message_free(msg);

    auto msgs = proton_receive_n(addr, 2, [](size_t idx, const ProtonMessageView&) -> uint64_t {
        return (idx == 0) ? PN_RELEASED : PN_ACCEPTED;
    });

    require(msgs[0].body == payload, "initial delivery payload mismatch");
    require(msgs[0].delivery_count == 0,
            "initial delivery_count expected 0, got " + std::to_string(msgs[0].delivery_count));
    require(msgs[1].body == payload, "redelivered payload mismatch");
    require(msgs[1].delivery_count >= 1,
            "expected delivery_count >= 1 after PN_RELEASED redelivery, got " +
                std::to_string(msgs[1].delivery_count));
}

void test_rejected_dead_letter_exchange() {
    const std::string dlx = unique_name("cpp.amqp10.dlx");
    const std::string dlq = unique_name("cpp.amqp10.dlq");
    const std::string main_q = unique_name("cpp.amqp10.rej");

    {
        AmqpConn setup;
        setup.open_channel(1);
        setup.declare_exchange(1, dlx, "direct");
        setup.declare_queue(1, dlq);
        setup.bind_queue(1, dlq, dlx, "rejected10");

        AmqpTableBuilder args;
        args.add_string("x-dead-letter-exchange", dlx);
        args.add_string("x-dead-letter-routing-key", "rejected10");
        setup.declare_queue(1, main_q, true, args.build());
        setup.close_channel(1);
    }

    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, true);
    const char* payload = "amqp10-rejected-to-dlx";
    pn_data_put_binary(pn_message_body(msg), pn_bytes(std::strlen(payload), payload));
    proton_send_one("/queues/" + main_q, msg);
    pn_message_free(msg);

    // Reject delivery on main_q
    auto first = proton_receive_n("/queues/" + main_q, 1, [](size_t, const ProtonMessageView&) {
        return PN_REJECTED;
    });
    require(first[0].body == payload, "main_q payload mismatch before reject");

    // Verify message lands in DLQ
    auto dead = proton_receive_n("/queues/" + dlq, 1, [](size_t, const ProtonMessageView&) {
        return PN_ACCEPTED;
    });
    require(dead[0].body == payload, "DLQ did not receive PN_REJECTED message");
}

void test_large_multiframe_transfer() {
    const std::string q = unique_name("cpp.amqp10.big");
    const std::string addr = "/queues/" + q;

    const size_t big_len = 172 * 1024 + 53;  // > 150 KiB multi-frame AMQP 1.0 Transfer
    std::string big_payload(big_len, '\0');
    for (size_t i = 0; i < big_len; ++i) {
        big_payload[i] = static_cast<char>((i * 17 + 13) & 0xFF);
    }

    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, true);
    pn_data_put_binary(pn_message_body(msg), pn_bytes(big_payload.size(), big_payload.data()));
    proton_send_one(addr, msg);
    pn_message_free(msg);

    auto msgs = proton_receive_n(addr, 1, [](size_t, const ProtonMessageView&) {
        return PN_ACCEPTED;
    }, 10000);
    require(msgs[0].body.size() == big_payload.size(),
            "large AMQP 1.0 size mismatch: got " + std::to_string(msgs[0].body.size()));
    require(msgs[0].body == big_payload, "large AMQP 1.0 multi-frame payload corrupted");
}

void test_cross_protocol_to_amqp091_and_bad_sasl() {
    // 1. Cross-protocol: AMQP 1.0 (Proton) -> AMQP 0-9-1 (librabbitmq)
    const std::string q = unique_name("cpp.xproto.10to091");
    {
        AmqpConn setup;
        setup.open_channel(1);
        setup.declare_queue(1, q);
        setup.close_channel(1);
    }

    pn_message_t* msg = pn_message();
    pn_message_set_inferred(msg, true);
    pn_data_put_string(pn_message_correlation_id(msg), pn_bytes(11, "xproto-1009"));
    const char* payload = "from-proton-to-librabbitmq";
    pn_data_put_binary(pn_message_body(msg), pn_bytes(std::strlen(payload), payload));
    proton_send_one("/queues/" + q, msg);
    pn_message_free(msg);

    {
        AmqpConn rx;
        rx.open_channel(1);
        auto got = rx.basic_get(1, q, true);
        require(got.has_value(), "librabbitmq did not receive AMQP 1.0 message");
        require(got->body == payload, "cross-protocol payload mismatch: " + got->body);
        require(got->correlation_id == "xproto-1009",
                "cross-protocol correlation_id mismatch: " + got->correlation_id);
        rx.close_channel(1);
    }

    // 2. Bad SASL PLAIN credentials must be rejected
    pn_proactor_t* proactor = pn_proactor();
    require(proactor != nullptr, "pn_proactor failed");
    struct ProactorGuard {
        pn_proactor_t* p;
        ~ProactorGuard() { pn_proactor_free(p); }
    } pg{proactor};

    char addr[256];
    pn_proactor_addr(addr, sizeof(addr), rustmq_host().c_str(),
                     std::to_string(rustmq_amqp_port()).c_str());

    pn_connection_t* conn = pn_connection();
    pn_connection_set_container(conn, "cpp-proton-bad-auth");
    pn_connection_set_hostname(conn, "/");
    pn_connection_set_user(conn, "guest");
    pn_connection_set_password(conn, "wrong-proton-password");
    pn_transport_t* transport = pn_transport();
    pn_sasl_t* sasl = pn_sasl(transport);
    pn_sasl_set_allow_insecure_mechs(sasl, true);
    pn_sasl_allowed_mechs(sasl, "PLAIN");

    pn_proactor_connect2(proactor, conn, transport, addr);
    pn_proactor_set_timeout(proactor, 5000);

    bool remote_opened = false;
    bool rejected = false;
    bool finished = false;

    while (!finished) {
        pn_event_batch_t* events = pn_proactor_wait(proactor);
        pn_event_t* e = nullptr;
        while ((e = pn_event_batch_next(events)) != nullptr) {
            switch (pn_event_type(e)) {
                case PN_CONNECTION_INIT:
                    pn_connection_open(pn_event_connection(e));
                    break;
                case PN_CONNECTION_REMOTE_OPEN:
                    remote_opened = true;
                    pn_connection_close(pn_event_connection(e));
                    pn_proactor_cancel_timeout(proactor);
                    break;
                case PN_TRANSPORT_ERROR:
                case PN_TRANSPORT_CLOSED:
                case PN_CONNECTION_REMOTE_CLOSE: {
                    pn_transport_t* t = pn_event_transport(e);
                    if (t && pn_sasl_outcome(pn_sasl(t)) != PN_SASL_OK) {
                        rejected = true;
                    } else if (!remote_opened) {
                        rejected = true;
                    }
                    pn_proactor_cancel_timeout(proactor);
                    break;
                }
                case PN_PROACTOR_TIMEOUT:
                    finished = true;
                    break;
                case PN_PROACTOR_INACTIVE:
                    finished = true;
                    break;
                default:
                    break;
            }
        }
        pn_proactor_done(proactor, events);
    }

    require(!remote_opened, "bad SASL PLAIN credentials unexpectedly opened connection");
    require(rejected, "bad SASL PLAIN credentials did not trigger auth rejection");
}

}  // namespace

void register_amqp10_tests(std::vector<TestCase>& out) {
    out.push_back({"AMQP 1.0", "amqp10_binary_data_section_roundtrip", test_binary_data_section_roundtrip});
    out.push_back({"AMQP 1.0", "amqp10_amqp_value_string_and_properties", test_amqp_value_string_and_properties});
    out.push_back({"AMQP 1.0", "amqp10_exchange_target_routing", test_exchange_target_routing});
    out.push_back({"AMQP 1.0", "amqp10_released_redelivery_delivery_count", test_released_redelivery_delivery_count});
    out.push_back({"AMQP 1.0", "amqp10_rejected_dead_letter_exchange", test_rejected_dead_letter_exchange});
    out.push_back({"AMQP 1.0", "amqp10_large_multiframe_transfer", test_large_multiframe_transfer});
    out.push_back({"AMQP 1.0", "amqp10_cross_protocol_to_amqp091_and_bad_sasl", test_cross_protocol_to_amqp091_and_bad_sasl});
}

}  // namespace compat
