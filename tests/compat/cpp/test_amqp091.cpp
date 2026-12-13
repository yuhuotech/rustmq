#include "amqp_helpers.hpp"
#include "test_common.hpp"

#include <chrono>
#include <cstring>
#include <thread>

namespace compat {
namespace {

void test_direct_and_fanout_exchanges() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    // Direct exchange
    const std::string direct_ex = unique_name("cpp.direct");
    const std::string q_a = unique_name("cpp.direct.qa");
    const std::string q_b = unique_name("cpp.direct.qb");
    conn.declare_exchange(ch, direct_ex, "direct");
    conn.declare_queue(ch, q_a);
    conn.declare_queue(ch, q_b);
    conn.bind_queue(ch, q_a, direct_ex, "key.a");
    conn.bind_queue(ch, q_b, direct_ex, "key.b");

    conn.publish(ch, direct_ex, "key.a", "msg-for-a");
    conn.publish(ch, direct_ex, "key.none", "msg-dropped");

    auto got_a = conn.basic_get(ch, q_a, true);
    require(got_a.has_value() && got_a->body == "msg-for-a", "direct q_a missing msg-for-a");
    require(!conn.basic_get(ch, q_b, true).has_value(), "direct q_b should be empty");

    // Fanout exchange
    const std::string fanout_ex = unique_name("cpp.fanout");
    const std::string fq1 = unique_name("cpp.fanout.q1");
    const std::string fq2 = unique_name("cpp.fanout.q2");
    conn.declare_exchange(ch, fanout_ex, "fanout");
    conn.declare_queue(ch, fq1);
    conn.declare_queue(ch, fq2);
    conn.bind_queue(ch, fq1, fanout_ex, "");
    conn.bind_queue(ch, fq2, fanout_ex, "");

    conn.publish(ch, fanout_ex, "ignored.rk", "broadcast-payload");

    auto g1 = conn.basic_get(ch, fq1, true);
    auto g2 = conn.basic_get(ch, fq2, true);
    require(g1.has_value() && g1->body == "broadcast-payload", "fanout q1 missed broadcast");
    require(g2.has_value() && g2->body == "broadcast-payload", "fanout q2 missed broadcast");

    conn.close_channel(ch);
}

void test_topic_exchange_wildcards() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string ex = unique_name("cpp.topic");
    const std::string q_star = unique_name("cpp.topic.star");
    const std::string q_hash = unique_name("cpp.topic.hash");
    conn.declare_exchange(ch, ex, "topic");
    conn.declare_queue(ch, q_star);
    conn.declare_queue(ch, q_hash);
    conn.bind_queue(ch, q_star, ex, "orders.*.created");
    conn.bind_queue(ch, q_hash, ex, "orders.#");

    conn.publish(ch, ex, "orders.us.created", "m1");
    conn.publish(ch, ex, "orders.eu.v2.created", "m2");
    conn.publish(ch, ex, "orders", "m3");
    conn.publish(ch, ex, "billing.us.created", "m4");

    auto s1 = conn.basic_get(ch, q_star, true);
    require(s1.has_value() && s1->body == "m1", "topic * should match orders.us.created");
    require(!conn.basic_get(ch, q_star, true).has_value(), "topic * should only match 1 msg");

    auto h1 = conn.basic_get(ch, q_hash, true);
    auto h2 = conn.basic_get(ch, q_hash, true);
    auto h3 = conn.basic_get(ch, q_hash, true);
    require(h1.has_value() && h1->body == "m1", "topic # missed m1");
    require(h2.has_value() && h2->body == "m2", "topic # missed m2");
    require(h3.has_value() && h3->body == "m3", "topic # missed m3 (zero-word #)");
    require(!conn.basic_get(ch, q_hash, true).has_value(), "topic # should not match billing.*");

    conn.close_channel(ch);
}

void test_headers_exchange_all_and_any() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string ex = unique_name("cpp.headers");
    const std::string q_all = unique_name("cpp.headers.all");
    const std::string q_any = unique_name("cpp.headers.any");
    conn.declare_exchange(ch, ex, "headers");
    conn.declare_queue(ch, q_all);
    conn.declare_queue(ch, q_any);

    AmqpTableBuilder bind_all;
    bind_all.add_string("x-match", "all");
    bind_all.add_string("region", "us");
    bind_all.add_string("tier", "gold");
    conn.bind_queue(ch, q_all, ex, "", bind_all.build());

    AmqpTableBuilder bind_any;
    bind_any.add_string("x-match", "any");
    bind_any.add_string("region", "eu");
    bind_any.add_string("tier", "gold");
    conn.bind_queue(ch, q_any, ex, "", bind_any.build());

    // Msg 1: region=us, tier=gold -> matches BOTH all and any
    {
        AmqpTableBuilder hdrs;
        hdrs.add_string("region", "us");
        hdrs.add_string("tier", "gold");
        amqp_basic_properties_t props{};
        props._flags = AMQP_BASIC_HEADERS_FLAG;
        props.headers = hdrs.build();
        conn.publish(ch, ex, "", "both-match", &props);
    }

    // Msg 2: region=eu, tier=silver -> matches ONLY any
    {
        AmqpTableBuilder hdrs;
        hdrs.add_string("region", "eu");
        hdrs.add_string("tier", "silver");
        amqp_basic_properties_t props{};
        props._flags = AMQP_BASIC_HEADERS_FLAG;
        props.headers = hdrs.build();
        conn.publish(ch, ex, "", "any-only", &props);
    }

    // Msg 3: region=ap, tier=bronze -> matches NEITHER
    {
        AmqpTableBuilder hdrs;
        hdrs.add_string("region", "ap");
        hdrs.add_string("tier", "bronze");
        amqp_basic_properties_t props{};
        props._flags = AMQP_BASIC_HEADERS_FLAG;
        props.headers = hdrs.build();
        conn.publish(ch, ex, "", "no-match", &props);
    }

    auto a1 = conn.basic_get(ch, q_all, true);
    require(a1.has_value() && a1->body == "both-match", "x-match=all missed both-match");
    require(!conn.basic_get(ch, q_all, true).has_value(), "x-match=all unexpectedly received extra msg");

    auto n1 = conn.basic_get(ch, q_any, true);
    auto n2 = conn.basic_get(ch, q_any, true);
    require(n1.has_value() && n1->body == "both-match", "x-match=any missed both-match");
    require(n2.has_value() && n2->body == "any-only", "x-match=any missed any-only");
    require(!conn.basic_get(ch, q_any, true).has_value(), "x-match=any unexpectedly received no-match");

    conn.close_channel(ch);
}

void test_publisher_confirms_and_mandatory_return() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    amqp_confirm_select(conn.raw(), ch);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "confirm_select");

    const std::string ex = unique_name("cpp.confirm.ex");
    const std::string q = unique_name("cpp.confirm.q");
    conn.declare_exchange(ch, ex, "direct");
    conn.declare_queue(ch, q);
    conn.bind_queue(ch, q, ex, "routable");

    // 1. Routable publish -> expect BASIC.ACK confirm (delivery_tag == 1)
    conn.publish(ch, ex, "routable", "confirmed-msg", nullptr, true);
    {
        amqp_frame_t frame{};
        timeval tv{5, 0};
        require(amqp_simple_wait_frame_noblock(conn.raw(), &frame, &tv) == AMQP_STATUS_OK,
                "wait confirm #1 failed");
        require(frame.frame_type == AMQP_FRAME_METHOD &&
                frame.payload.method.id == AMQP_BASIC_ACK_METHOD,
                "expected BASIC.ACK confirm #1");
        auto* ack = static_cast<amqp_basic_ack_t*>(frame.payload.method.decoded);
        require(ack->delivery_tag == 1, "expected confirm delivery_tag=1");
    }

    // 2. Unroutable publish with mandatory=true -> expect BASIC.RETURN (312 NO_ROUTE) + BASIC.ACK (tag 2)
    conn.publish(ch, ex, "no.such.binding", "returned-payload", nullptr, true);
    bool got_return = false;
    bool got_ack = false;
    for (int step = 0; step < 2; ++step) {
        amqp_frame_t frame{};
        timeval tv{5, 0};
        require(amqp_simple_wait_frame_noblock(conn.raw(), &frame, &tv) == AMQP_STATUS_OK,
                "wait return/ack frame failed");
        require(frame.frame_type == AMQP_FRAME_METHOD, "expected method frame for return/ack");
        if (frame.payload.method.id == AMQP_BASIC_RETURN_METHOD) {
            auto* ret = static_cast<amqp_basic_return_t*>(frame.payload.method.decoded);
            require(ret->reply_code == 312,
                    "expected reply_code 312 NO_ROUTE, got " + std::to_string(ret->reply_code));
            require(amqp_bytes_to_string(ret->routing_key) == "no.such.binding",
                    "BASIC.RETURN routing_key mismatch");
            amqp_message_t ret_msg{};
            check_amqp_reply(amqp_read_message(conn.raw(), ch, &ret_msg, 0), "read BASIC.RETURN body");
            std::string ret_body = amqp_bytes_to_string(ret_msg.body);
            amqp_destroy_message(&ret_msg);
            require(ret_body == "returned-payload", "BASIC.RETURN body mismatch: " + ret_body);
            got_return = true;
        } else if (frame.payload.method.id == AMQP_BASIC_ACK_METHOD) {
            auto* ack = static_cast<amqp_basic_ack_t*>(frame.payload.method.decoded);
            require(ack->delivery_tag == 2, "expected confirm delivery_tag=2");
            got_ack = true;
        } else {
            throw std::runtime_error("unexpected method frame id while waiting for RETURN+ACK");
        }
    }
    require(got_return && got_ack, "expected both BASIC.RETURN and BASIC.ACK for mandatory unroutable msg");

    auto delivered = conn.basic_get(ch, q, true);
    require(delivered.has_value() && delivered->body == "confirmed-msg", "routed msg missing");
    conn.close_channel(ch);
}

void test_basic_get_nack_requeue_redelivered_and_ack() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string q = unique_name("cpp.nack.q");
    conn.declare_queue(ch, q);

    amqp_basic_properties_t props{};
    props._flags = AMQP_BASIC_CORRELATION_ID_FLAG | AMQP_BASIC_DELIVERY_MODE_FLAG;
    props.correlation_id = amqp_cstring_bytes("nack-corr-99");
    props.delivery_mode = 2;
    conn.publish(ch, "", q, "nack-requeue-body", &props);

    auto g1 = conn.basic_get(ch, q, false);
    require(g1.has_value(), "basic_get #1 empty");
    require(!g1->redelivered, "first delivery should have redelivered=false");
    require(g1->body == "nack-requeue-body", "body1 mismatch");
    require(g1->correlation_id == "nack-corr-99", "correlation_id mismatch");

    require(amqp_basic_nack(conn.raw(), ch, g1->delivery_tag, 0, 1) == AMQP_STATUS_OK,
            "amqp_basic_nack(requeue=1) failed");

    auto g2 = conn.basic_get(ch, q, false);
    require(g2.has_value(), "basic_get #2 empty after nack requeue");
    require(g2->redelivered, "second delivery must have redelivered=true");
    require(g2->body == "nack-requeue-body", "body2 mismatch");

    require(amqp_basic_ack(conn.raw(), ch, g2->delivery_tag, 0) == AMQP_STATUS_OK,
            "amqp_basic_ack failed");
    require(!conn.basic_get(ch, q, false).has_value(), "queue should be empty after ack");

    conn.close_channel(ch);
}

void test_reject_dead_letter_exchange_with_x_death() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string dlx = unique_name("cpp.dlx");
    const std::string dlq = unique_name("cpp.dlq");
    const std::string main_q = unique_name("cpp.main.dlx.q");

    conn.declare_exchange(ch, dlx, "direct");
    conn.declare_queue(ch, dlq);
    conn.bind_queue(ch, dlq, dlx, "dead.key");

    AmqpTableBuilder q_args;
    q_args.add_string("x-dead-letter-exchange", dlx);
    q_args.add_string("x-dead-letter-routing-key", "dead.key");
    conn.declare_queue(ch, main_q, true, q_args.build());

    conn.publish(ch, "", main_q, "poison-message");

    auto g = conn.basic_get(ch, main_q, false);
    require(g.has_value() && g->body == "poison-message", "main_q get failed");

    require(amqp_basic_reject(conn.raw(), ch, g->delivery_tag, 0) == AMQP_STATUS_OK,
            "amqp_basic_reject(requeue=0) failed");

    std::optional<AmqpGotMessage> dead;
    for (int i = 0; i < 20; ++i) {
        dead = conn.basic_get(ch, dlq, true);
        if (dead.has_value()) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    require(dead.has_value(), "rejected message did not arrive in DLQ");
    require(dead->body == "poison-message", "DLQ payload mismatch");
    require(dead->has_x_death, "DLQ message missing x-death header array");
    require(dead->x_death_reason == "rejected",
            "expected x-death reason='rejected', got '" + dead->x_death_reason + "'");
    require(dead->x_death_queue == main_q,
            "expected x-death queue='" + main_q + "', got '" + dead->x_death_queue + "'");
    require(dead->x_death_count >= 1, "expected x-death count >= 1");

    conn.close_channel(ch);
}

void test_priority_queue_ordering() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string q = unique_name("cpp.priority.q");
    AmqpTableBuilder q_args;
    q_args.add_i32("x-max-priority", 10);
    conn.declare_queue(ch, q, true, q_args.build());

    auto pub_prio = [&](uint8_t prio, const std::string& body) {
        amqp_basic_properties_t props{};
        props._flags = AMQP_BASIC_PRIORITY_FLAG;
        props.priority = prio;
        conn.publish(ch, "", q, body, &props);
    };

    pub_prio(1, "low-1");
    pub_prio(9, "high-9");
    pub_prio(5, "mid-5");

    auto m1 = conn.basic_get(ch, q, true);
    auto m2 = conn.basic_get(ch, q, true);
    auto m3 = conn.basic_get(ch, q, true);
    require(m1.has_value() && m1->body == "high-9" && m1->priority == 9,
            "priority #1 mismatch: " + (m1 ? m1->body : "<empty>"));
    require(m2.has_value() && m2->body == "mid-5" && m2->priority == 5,
            "priority #2 mismatch: " + (m2 ? m2->body : "<empty>"));
    require(m3.has_value() && m3->body == "low-1" && m3->priority == 1,
            "priority #3 mismatch: " + (m3 ? m3->body : "<empty>"));

    conn.close_channel(ch);
}

void test_queue_message_ttl_to_dlx() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string dlx = unique_name("cpp.ttl.dlx");
    const std::string dlq = unique_name("cpp.ttl.dlq");
    const std::string ttl_q = unique_name("cpp.ttl.q");

    conn.declare_exchange(ch, dlx, "direct");
    conn.declare_queue(ch, dlq);
    conn.bind_queue(ch, dlq, dlx, "expired.key");

    AmqpTableBuilder q_args;
    q_args.add_i32("x-message-ttl", 200);
    q_args.add_string("x-dead-letter-exchange", dlx);
    q_args.add_string("x-dead-letter-routing-key", "expired.key");
    conn.declare_queue(ch, ttl_q, true, q_args.build());

    conn.publish(ch, "", ttl_q, "ephemeral-ttl-msg");

    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // Trigger/verify expiration: main queue must be empty and DLQ must contain the expired message.
    require(!conn.basic_get(ch, ttl_q, true).has_value(), "TTL queue should be empty after 300ms");

    std::optional<AmqpGotMessage> dead;
    for (int i = 0; i < 30; ++i) {
        dead = conn.basic_get(ch, dlq, true);
        if (dead.has_value()) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    require(dead.has_value(), "expired TTL message did not arrive in DLQ");
    require(dead->body == "ephemeral-ttl-msg", "TTL DLQ body mismatch");
    require(dead->has_x_death && dead->x_death_reason == "expired",
            "expected x-death reason='expired', got '" + dead->x_death_reason + "'");

    conn.close_channel(ch);
}

void test_local_tx_rollback_and_commit() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string q = unique_name("cpp.tx.q");
    conn.declare_queue(ch, q);

    amqp_tx_select(conn.raw(), ch);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "tx_select");

    conn.publish(ch, "", q, "rolled-back-msg");
    amqp_tx_rollback(conn.raw(), ch);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "tx_rollback");
    require(!conn.basic_get(ch, q, true).has_value(), "rolled-back message must not be visible");

    conn.publish(ch, "", q, "committed-msg");
    amqp_tx_commit(conn.raw(), ch);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "tx_commit");

    auto g = conn.basic_get(ch, q, true);
    require(g.has_value() && g->body == "committed-msg", "committed message missing");
    require(!conn.basic_get(ch, q, true).has_value(), "unexpected extra message after tx commit");

    conn.close_channel(ch);
}

void test_consume_qos_prefetch_cancel_and_recover() {
    AmqpConn conn;
    const amqp_channel_t pub_ch = 1;
    const amqp_channel_t sub_ch = 2;
    conn.open_channel(pub_ch);
    conn.open_channel(sub_ch);

    const std::string q = unique_name("cpp.qos.q");
    conn.declare_queue(pub_ch, q);
    conn.publish(pub_ch, "", q, "m1");
    conn.publish(pub_ch, "", q, "m2");
    conn.publish(pub_ch, "", q, "m3");

    amqp_basic_qos(conn.raw(), sub_ch, 0, 1, 0);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "basic_qos(prefetch=1)");

    auto* c_ok = amqp_basic_consume(conn.raw(), sub_ch, amqp_cstring_bytes(q.c_str()),
                                    amqp_empty_bytes, 0, 0, 0, amqp_empty_table);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "basic_consume");
    std::string ctag = amqp_bytes_to_string(c_ok->consumer_tag);
    require(!ctag.empty(), "empty consumer_tag");

    // 1. Receive m1 without ack
    amqp_envelope_t env1{};
    timeval tv_wait{3, 0};
    check_amqp_reply(amqp_consume_message(conn.raw(), &env1, &tv_wait, 0), "consume m1");
    require(amqp_bytes_to_string(env1.message.body) == "m1", "expected m1");
    require(env1.redelivered == 0, "m1 should not be redelivered initially");
    amqp_destroy_envelope(&env1);

    // 2. Prefetch=1 enforces no second delivery while m1 is unacked
    amqp_envelope_t env_blocked{};
    timeval tv_short{0, 250000};
    amqp_rpc_reply_t blocked = amqp_consume_message(conn.raw(), &env_blocked, &tv_short, 0);
    require(blocked.reply_type == AMQP_RESPONSE_LIBRARY_EXCEPTION &&
            blocked.library_error == AMQP_STATUS_TIMEOUT,
            "prefetch=1 violated: received 2nd message while 1st unacked");

    // 3. Basic.Recover(requeue=true) redelivers m1 with redelivered=true
    amqp_basic_recover(conn.raw(), sub_ch, 1);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "basic_recover(requeue=1)");

    amqp_envelope_t env1_redeliv{};
    check_amqp_reply(amqp_consume_message(conn.raw(), &env1_redeliv, &tv_wait, 0), "consume recovered m1");
    require(amqp_bytes_to_string(env1_redeliv.message.body) == "m1", "recovered body mismatch");
    require(env1_redeliv.redelivered != 0, "recovered message must have redelivered=true");
    uint64_t tag_m1 = env1_redeliv.delivery_tag;
    amqp_destroy_envelope(&env1_redeliv);

    require(amqp_basic_ack(conn.raw(), sub_ch, tag_m1, 0) == AMQP_STATUS_OK, "ack m1 failed");

    // 4. Receive m2, cancel BEFORE acking m2 so m3 stays queued (zero race)
    amqp_envelope_t env2{};
    check_amqp_reply(amqp_consume_message(conn.raw(), &env2, &tv_wait, 0), "consume m2");
    require(amqp_bytes_to_string(env2.message.body) == "m2", "expected m2");
    uint64_t tag_m2 = env2.delivery_tag;
    amqp_destroy_envelope(&env2);

    amqp_basic_cancel(conn.raw(), sub_ch, amqp_cstring_bytes(ctag.c_str()));
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "basic_cancel");

    require(amqp_basic_ack(conn.raw(), sub_ch, tag_m2, 0) == AMQP_STATUS_OK, "ack m2 failed");

    // 5. After cancel, m3 must NOT be pushed to consumer, and must remain retrievable via Basic.Get
    amqp_envelope_t env_after{};
    timeval tv_after{0, 200000};
    amqp_rpc_reply_t after = amqp_consume_message(conn.raw(), &env_after, &tv_after, 0);
    require(after.reply_type == AMQP_RESPONSE_LIBRARY_EXCEPTION &&
            after.library_error == AMQP_STATUS_TIMEOUT,
            "received unexpected delivery after Basic.Cancel");

    auto g3 = conn.basic_get(pub_ch, q, true);
    require(g3.has_value() && g3->body == "m3", "m3 should still be in queue after cancel");

    conn.close_channel(sub_ch);
    conn.close_channel(pub_ch);
}

void test_large_multiframe_message_and_full_properties() {
    AmqpConn conn("guest", "guest", "/", 131072, 30);
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    const std::string q = unique_name("cpp.large.q");
    conn.declare_queue(ch, q);

    // 192 KiB > 128 KiB frame_max -> forces multi-frame Content Body splitting
    const size_t payload_len = 192 * 1024 + 37;
    std::string big_payload(payload_len, '\0');
    for (size_t i = 0; i < payload_len; ++i) {
        big_payload[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }

    AmqpTableBuilder hdrs;
    hdrs.add_string("x-trace-id", "trace-cpp-big");
    hdrs.add_i32("x-seq", 4242);

    amqp_basic_properties_t props{};
    props._flags = AMQP_BASIC_CONTENT_TYPE_FLAG | AMQP_BASIC_CONTENT_ENCODING_FLAG |
                   AMQP_BASIC_HEADERS_FLAG | AMQP_BASIC_DELIVERY_MODE_FLAG |
                   AMQP_BASIC_PRIORITY_FLAG | AMQP_BASIC_CORRELATION_ID_FLAG |
                   AMQP_BASIC_REPLY_TO_FLAG | AMQP_BASIC_EXPIRATION_FLAG |
                   AMQP_BASIC_MESSAGE_ID_FLAG | AMQP_BASIC_TIMESTAMP_FLAG |
                   AMQP_BASIC_TYPE_FLAG | AMQP_BASIC_USER_ID_FLAG |
                   AMQP_BASIC_APP_ID_FLAG;
    props.content_type = amqp_cstring_bytes("application/octet-stream");
    props.content_encoding = amqp_cstring_bytes("identity");
    props.headers = hdrs.build();
    props.delivery_mode = 2;
    props.priority = 7;
    props.correlation_id = amqp_cstring_bytes("corr-large-01");
    props.reply_to = amqp_cstring_bytes("reply.large.q");
    props.expiration = amqp_cstring_bytes("60000");
    props.message_id = amqp_cstring_bytes("msg-id-large-01");
    props.timestamp = 1700000123ULL;
    props.type = amqp_cstring_bytes("bulk.blob");
    props.user_id = amqp_cstring_bytes("guest");
    props.app_id = amqp_cstring_bytes("cpp-compat-suite");

    conn.publish(ch, "", q, big_payload, &props);

    auto got = conn.basic_get(ch, q, true);
    require(got.has_value(), "large message not received");
    require(got->body.size() == big_payload.size(),
            "large payload size mismatch: got " + std::to_string(got->body.size()));
    require(got->body == big_payload, "large payload byte content corrupted");

    require(got->content_type == "application/octet-stream", "content_type mismatch");
    require(got->content_encoding == "identity", "content_encoding mismatch");
    require(got->delivery_mode == 2, "delivery_mode mismatch");
    require(got->priority == 7, "priority mismatch");
    require(got->correlation_id == "corr-large-01", "correlation_id mismatch");
    require(got->reply_to == "reply.large.q", "reply_to mismatch");
    require(got->expiration == "60000", "expiration mismatch");
    require(got->message_id == "msg-id-large-01", "message_id mismatch");
    require(got->timestamp == 1700000123ULL, "timestamp mismatch");
    require(got->type == "bulk.blob", "type mismatch");
    require(got->user_id == "guest", "user_id mismatch");
    require(got->app_id == "cpp-compat-suite", "app_id mismatch");

    bool found_str_hdr = false;
    for (const auto& [k, v] : got->string_headers) {
        if (k == "x-trace-id" && v == "trace-cpp-big") found_str_hdr = true;
    }
    bool found_int_hdr = false;
    for (const auto& [k, v] : got->int_headers) {
        if (k == "x-seq" && v == 4242) found_int_hdr = true;
    }
    require(found_str_hdr, "custom string header x-trace-id lost");
    require(found_int_hdr, "custom int header x-seq lost");

    conn.close_channel(ch);
}

void test_e2e_binding_alternate_exchange_and_max_length() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    // 1. Exchange-to-Exchange (E2E) binding
    const std::string src_ex = unique_name("cpp.e2e.src");
    const std::string dst_ex = unique_name("cpp.e2e.dst");
    const std::string e2e_q = unique_name("cpp.e2e.q");
    conn.declare_exchange(ch, src_ex, "topic");
    conn.declare_exchange(ch, dst_ex, "direct");
    conn.declare_queue(ch, e2e_q);
    amqp_exchange_bind(conn.raw(), ch,
                       amqp_cstring_bytes(dst_ex.c_str()),
                       amqp_cstring_bytes(src_ex.c_str()),
                       amqp_cstring_bytes("e2e.*"), amqp_empty_table);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "exchange_bind");
    conn.bind_queue(ch, e2e_q, dst_ex, "e2e.go");

    conn.publish(ch, src_ex, "e2e.go", "via-e2e");
    auto e2e_got = conn.basic_get(ch, e2e_q, true);
    require(e2e_got.has_value() && e2e_got->body == "via-e2e", "E2E bound queue missed message");

    // 2. Alternate Exchange
    const std::string alt_ex = unique_name("cpp.ae.alt");
    const std::string main_ex = unique_name("cpp.ae.main");
    const std::string alt_q = unique_name("cpp.ae.q");
    conn.declare_exchange(ch, alt_ex, "fanout");
    conn.declare_queue(ch, alt_q);
    conn.bind_queue(ch, alt_q, alt_ex, "");

    AmqpTableBuilder ae_args;
    ae_args.add_string("alternate-exchange", alt_ex);
    conn.declare_exchange(ch, main_ex, "direct", true, ae_args.build());

    conn.publish(ch, main_ex, "unroutable.rk", "caught-by-ae");
    auto ae_got = conn.basic_get(ch, alt_q, true);
    require(ae_got.has_value() && ae_got->body == "caught-by-ae", "Alternate Exchange did not catch unroutable msg");

    // 3. x-max-length drop-head
    const std::string cap_q = unique_name("cpp.maxlen.q");
    AmqpTableBuilder cap_args;
    cap_args.add_i32("x-max-length", 2);
    cap_args.add_string("x-overflow", "drop-head");
    conn.declare_queue(ch, cap_q, true, cap_args.build());

    conn.publish(ch, "", cap_q, "item-1");
    conn.publish(ch, "", cap_q, "item-2");
    conn.publish(ch, "", cap_q, "item-3");
    conn.publish(ch, "", cap_q, "item-4");

    auto c1 = conn.basic_get(ch, cap_q, true);
    auto c2 = conn.basic_get(ch, cap_q, true);
    require(c1.has_value() && c1->body == "item-3", "x-max-length drop-head expected item-3 first");
    require(c2.has_value() && c2->body == "item-4", "x-max-length drop-head expected item-4 second");
    require(!conn.basic_get(ch, cap_q, true).has_value(), "x-max-length should have only 2 messages");

    conn.close_channel(ch);
}

void test_queue_ops_and_protocol_errors() {
    AmqpConn conn;
    const amqp_channel_t ch = 1;
    conn.open_channel(ch);

    // 1. Queue.Purge
    const std::string q = unique_name("cpp.ops.q");
    conn.declare_queue(ch, q, true);
    conn.publish(ch, "", q, "p1");
    conn.publish(ch, "", q, "p2");
    conn.publish(ch, "", q, "p3");

    auto* purge_ok = amqp_queue_purge(conn.raw(), ch, amqp_cstring_bytes(q.c_str()));
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "queue_purge");
    require(purge_ok != nullptr && purge_ok->message_count == 3,
            "queue_purge expected 3 purged messages");
    require(!conn.basic_get(ch, q, true).has_value(), "queue should be empty after purge");

    // 2. Queue.Delete + passive declare 404 NOT_FOUND
    amqp_queue_delete(conn.raw(), ch, amqp_cstring_bytes(q.c_str()), 0, 0);
    check_amqp_reply(amqp_get_rpc_reply(conn.raw()), "queue_delete");

    amqp_queue_declare(conn.raw(), ch, amqp_cstring_bytes(q.c_str()), 1, 0, 0, 0, amqp_empty_table);
    amqp_rpc_reply_t r404 = amqp_get_rpc_reply(conn.raw());
    require(r404.reply_type == AMQP_RESPONSE_SERVER_EXCEPTION &&
            r404.reply.id == AMQP_CHANNEL_CLOSE_METHOD,
            "passive declare on deleted queue must raise CHANNEL_CLOSE: " + describe_amqp_reply(r404));
    auto* cc404 = static_cast<amqp_channel_close_t*>(r404.reply.decoded);
    require(cc404->reply_code == 404,
            "expected 404 NOT_FOUND on passive declare, got " + std::to_string(cc404->reply_code));

    // 3. Redeclare conflict -> 406 PRECONDITION_FAILED (on fresh channel 2)
    const amqp_channel_t ch2 = 2;
    conn.open_channel(ch2);
    const std::string q_conf = unique_name("cpp.conflict.q");
    conn.declare_queue(ch2, q_conf, true);  // durable=true
    amqp_queue_declare(conn.raw(), ch2, amqp_cstring_bytes(q_conf.c_str()),
                       0, 0, 0, 0, amqp_empty_table);  // durable=false conflict
    amqp_rpc_reply_t r406 = amqp_get_rpc_reply(conn.raw());
    require(r406.reply_type == AMQP_RESPONSE_SERVER_EXCEPTION &&
            r406.reply.id == AMQP_CHANNEL_CLOSE_METHOD,
            "redeclare conflict must raise CHANNEL_CLOSE: " + describe_amqp_reply(r406));
    auto* cc406 = static_cast<amqp_channel_close_t*>(r406.reply.decoded);
    require(cc406->reply_code == 406,
            "expected 406 PRECONDITION_FAILED on redeclare conflict, got " + std::to_string(cc406->reply_code));

    // 4. Wrong password login failure
    amqp_connection_state_t bad_conn = amqp_new_connection();
    require(bad_conn != nullptr, "amqp_new_connection failed");
    amqp_socket_t* bad_sock = amqp_tcp_socket_new(bad_conn);
    require(bad_sock != nullptr, "amqp_tcp_socket_new failed");
    require(amqp_socket_open(bad_sock, rustmq_host().c_str(), rustmq_amqp_port()) == AMQP_STATUS_OK,
            "bad_conn tcp open failed");
    amqp_rpc_reply_t bad_login = amqp_login(
        bad_conn, "/", 0, 131072, 30, AMQP_SASL_METHOD_PLAIN, "guest", "wrong-pass-cpp");
    amqp_destroy_connection(bad_conn);
    require(bad_login.reply_type != AMQP_RESPONSE_NORMAL,
            "amqp_login with wrong password must fail");
}

}  // namespace

void register_amqp091_tests(std::vector<TestCase>& out) {
    out.push_back({"AMQP 0-9-1", "amqp091_direct_and_fanout_exchanges", test_direct_and_fanout_exchanges});
    out.push_back({"AMQP 0-9-1", "amqp091_topic_exchange_wildcards", test_topic_exchange_wildcards});
    out.push_back({"AMQP 0-9-1", "amqp091_headers_exchange_all_and_any", test_headers_exchange_all_and_any});
    out.push_back({"AMQP 0-9-1", "amqp091_publisher_confirms_and_mandatory_return", test_publisher_confirms_and_mandatory_return});
    out.push_back({"AMQP 0-9-1", "amqp091_basic_get_nack_requeue_redelivered_and_ack", test_basic_get_nack_requeue_redelivered_and_ack});
    out.push_back({"AMQP 0-9-1", "amqp091_reject_dead_letter_exchange_with_x_death", test_reject_dead_letter_exchange_with_x_death});
    out.push_back({"AMQP 0-9-1", "amqp091_priority_queue_ordering", test_priority_queue_ordering});
    out.push_back({"AMQP 0-9-1", "amqp091_queue_message_ttl_to_dlx", test_queue_message_ttl_to_dlx});
    out.push_back({"AMQP 0-9-1", "amqp091_local_tx_rollback_and_commit", test_local_tx_rollback_and_commit});
    out.push_back({"AMQP 0-9-1", "amqp091_consume_qos_prefetch_cancel_and_recover", test_consume_qos_prefetch_cancel_and_recover});
    out.push_back({"AMQP 0-9-1", "amqp091_large_multiframe_message_and_full_properties", test_large_multiframe_message_and_full_properties});
    out.push_back({"AMQP 0-9-1", "amqp091_e2e_binding_alternate_exchange_and_max_length", test_e2e_binding_alternate_exchange_and_max_length});
    out.push_back({"AMQP 0-9-1", "amqp091_queue_ops_and_protocol_errors", test_queue_ops_and_protocol_errors});
}

}  // namespace compat
