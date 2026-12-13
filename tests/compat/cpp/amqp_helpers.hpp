#pragma once

#include "test_common.hpp"

#include <rabbitmq-c/amqp.h>
#include <rabbitmq-c/framing.h>
#include <rabbitmq-c/tcp_socket.h>

#include <cstring>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace compat {

inline std::string amqp_bytes_to_string(amqp_bytes_t b) {
    if (!b.bytes || b.len == 0) {
        return {};
    }
    return std::string(static_cast<const char*>(b.bytes), b.len);
}

inline std::string describe_amqp_reply(amqp_rpc_reply_t r) {
    std::ostringstream oss;
    switch (r.reply_type) {
        case AMQP_RESPONSE_NORMAL:
            oss << "NORMAL";
            break;
        case AMQP_RESPONSE_NONE:
            oss << "NONE";
            break;
        case AMQP_RESPONSE_LIBRARY_EXCEPTION:
            oss << "LIBRARY_EXCEPTION(" << r.library_error << ": "
                << amqp_error_string2(r.library_error) << ")";
            break;
        case AMQP_RESPONSE_SERVER_EXCEPTION:
            if (r.reply.id == AMQP_CONNECTION_CLOSE_METHOD) {
                auto* m = static_cast<amqp_connection_close_t*>(r.reply.decoded);
                oss << "CONNECTION_CLOSE(" << m->reply_code << ": "
                    << amqp_bytes_to_string(m->reply_text) << ")";
            } else if (r.reply.id == AMQP_CHANNEL_CLOSE_METHOD) {
                auto* m = static_cast<amqp_channel_close_t*>(r.reply.decoded);
                oss << "CHANNEL_CLOSE(" << m->reply_code << ": "
                    << amqp_bytes_to_string(m->reply_text) << ")";
            } else {
                oss << "SERVER_EXCEPTION(method_id=0x" << std::hex << r.reply.id << ")";
            }
            break;
    }
    return oss.str();
}

inline void check_amqp_reply(amqp_rpc_reply_t r, const std::string& ctx) {
    if (r.reply_type != AMQP_RESPONSE_NORMAL) {
        throw std::runtime_error(ctx + " failed: " + describe_amqp_reply(r));
    }
}

class AmqpTableBuilder {
public:
    void add_string(const std::string& k, const std::string& v) {
        strings_.push_back(k);
        strings_.push_back(v);
        Item it{};
        it.key_idx = strings_.size() - 2;
        it.kind = AMQP_FIELD_KIND_UTF8;
        it.val_str_idx = strings_.size() - 1;
        items_.push_back(it);
    }

    void add_i32(const std::string& k, int32_t v) {
        strings_.push_back(k);
        Item it{};
        it.key_idx = strings_.size() - 1;
        it.kind = AMQP_FIELD_KIND_I32;
        it.val_i32 = v;
        items_.push_back(it);
    }

    void add_bool(const std::string& k, bool v) {
        strings_.push_back(k);
        Item it{};
        it.key_idx = strings_.size() - 1;
        it.kind = AMQP_FIELD_KIND_BOOLEAN;
        it.val_bool = v ? 1 : 0;
        items_.push_back(it);
    }

    amqp_table_t build() {
        entries_.clear();
        entries_.reserve(items_.size());
        for (const auto& it : items_) {
            amqp_table_entry_t e{};
            e.key = amqp_cstring_bytes(strings_[it.key_idx].c_str());
            e.value.kind = it.kind;
            if (it.kind == AMQP_FIELD_KIND_UTF8) {
                e.value.value.bytes = amqp_cstring_bytes(strings_[it.val_str_idx].c_str());
            } else if (it.kind == AMQP_FIELD_KIND_I32) {
                e.value.value.i32 = it.val_i32;
            } else if (it.kind == AMQP_FIELD_KIND_BOOLEAN) {
                e.value.value.boolean = it.val_bool;
            }
            entries_.push_back(e);
        }
        amqp_table_t t{};
        t.num_entries = static_cast<int>(entries_.size());
        t.entries = entries_.empty() ? nullptr : entries_.data();
        return t;
    }

private:
    struct Item {
        size_t key_idx = 0;
        uint8_t kind = 0;
        size_t val_str_idx = 0;
        int32_t val_i32 = 0;
        amqp_boolean_t val_bool = 0;
    };
    std::vector<std::string> strings_;
    std::vector<Item> items_;
    std::vector<amqp_table_entry_t> entries_;
};

struct AmqpGotMessage {
    uint64_t delivery_tag = 0;
    bool redelivered = false;
    std::string exchange;
    std::string routing_key;
    uint32_t message_count = 0;
    std::string body;
    std::string content_type;
    std::string content_encoding;
    uint8_t delivery_mode = 0;
    uint8_t priority = 0;
    std::string correlation_id;
    std::string reply_to;
    std::string expiration;
    std::string message_id;
    uint64_t timestamp = 0;
    std::string type;
    std::string user_id;
    std::string app_id;
    bool has_x_death = false;
    std::string x_death_reason;
    std::string x_death_queue;
    std::string x_death_exchange;
    int64_t x_death_count = 0;
    std::vector<std::pair<std::string, std::string>> string_headers;
    std::vector<std::pair<std::string, int64_t>> int_headers;
};

inline void extract_message_fields(const amqp_message_t& msg, AmqpGotMessage& out) {
    out.body = amqp_bytes_to_string(msg.body);
    const auto& p = msg.properties;
    if (p._flags & AMQP_BASIC_CONTENT_TYPE_FLAG) out.content_type = amqp_bytes_to_string(p.content_type);
    if (p._flags & AMQP_BASIC_CONTENT_ENCODING_FLAG) out.content_encoding = amqp_bytes_to_string(p.content_encoding);
    if (p._flags & AMQP_BASIC_DELIVERY_MODE_FLAG) out.delivery_mode = p.delivery_mode;
    if (p._flags & AMQP_BASIC_PRIORITY_FLAG) out.priority = p.priority;
    if (p._flags & AMQP_BASIC_CORRELATION_ID_FLAG) out.correlation_id = amqp_bytes_to_string(p.correlation_id);
    if (p._flags & AMQP_BASIC_REPLY_TO_FLAG) out.reply_to = amqp_bytes_to_string(p.reply_to);
    if (p._flags & AMQP_BASIC_EXPIRATION_FLAG) out.expiration = amqp_bytes_to_string(p.expiration);
    if (p._flags & AMQP_BASIC_MESSAGE_ID_FLAG) out.message_id = amqp_bytes_to_string(p.message_id);
    if (p._flags & AMQP_BASIC_TIMESTAMP_FLAG) out.timestamp = p.timestamp;
    if (p._flags & AMQP_BASIC_TYPE_FLAG) out.type = amqp_bytes_to_string(p.type);
    if (p._flags & AMQP_BASIC_USER_ID_FLAG) out.user_id = amqp_bytes_to_string(p.user_id);
    if (p._flags & AMQP_BASIC_APP_ID_FLAG) out.app_id = amqp_bytes_to_string(p.app_id);

    if (p._flags & AMQP_BASIC_HEADERS_FLAG) {
        for (int i = 0; i < p.headers.num_entries; ++i) {
            const auto& e = p.headers.entries[i];
            std::string k = amqp_bytes_to_string(e.key);
            if (e.value.kind == AMQP_FIELD_KIND_UTF8 || e.value.kind == AMQP_FIELD_KIND_BYTES) {
                out.string_headers.emplace_back(k, amqp_bytes_to_string(e.value.value.bytes));
            } else if (e.value.kind == AMQP_FIELD_KIND_I32) {
                out.int_headers.emplace_back(k, e.value.value.i32);
            } else if (e.value.kind == AMQP_FIELD_KIND_I64) {
                out.int_headers.emplace_back(k, e.value.value.i64);
            } else if (e.value.kind == AMQP_FIELD_KIND_U32) {
                out.int_headers.emplace_back(k, static_cast<int64_t>(e.value.value.u32));
            } else if (k == "x-death" && e.value.kind == AMQP_FIELD_KIND_ARRAY && e.value.value.array.num_entries > 0) {
                out.has_x_death = true;
                const auto& first = e.value.value.array.entries[0];
                if (first.kind == AMQP_FIELD_KIND_TABLE) {
                    const auto& tbl = first.value.table;
                    for (int j = 0; j < tbl.num_entries; ++j) {
                        std::string dk = amqp_bytes_to_string(tbl.entries[j].key);
                        const auto& dv = tbl.entries[j].value;
                        if (dk == "reason" && dv.kind == AMQP_FIELD_KIND_UTF8) {
                            out.x_death_reason = amqp_bytes_to_string(dv.value.bytes);
                        } else if (dk == "queue" && dv.kind == AMQP_FIELD_KIND_UTF8) {
                            out.x_death_queue = amqp_bytes_to_string(dv.value.bytes);
                        } else if (dk == "exchange" && dv.kind == AMQP_FIELD_KIND_UTF8) {
                            out.x_death_exchange = amqp_bytes_to_string(dv.value.bytes);
                        } else if (dk == "count") {
                            if (dv.kind == AMQP_FIELD_KIND_I64) out.x_death_count = dv.value.i64;
                            else if (dv.kind == AMQP_FIELD_KIND_I32) out.x_death_count = dv.value.i32;
                            else if (dv.kind == AMQP_FIELD_KIND_U64) out.x_death_count = static_cast<int64_t>(dv.value.u64);
                            else if (dv.kind == AMQP_FIELD_KIND_U32) out.x_death_count = dv.value.u32;
                        }
                    }
                }
            }
        }
    }
}

class AmqpConn {
public:
    explicit AmqpConn(const std::string& user = "guest",
                      const std::string& pass = "guest",
                      const std::string& vhost = "/",
                      int frame_max = 131072,
                      int heartbeat = 30) {
        conn_ = amqp_new_connection();
        require(conn_ != nullptr, "amqp_new_connection failed");
        amqp_socket_t* sock = amqp_tcp_socket_new(conn_);
        require(sock != nullptr, "amqp_tcp_socket_new failed");
        int rc = amqp_socket_open(sock, rustmq_host().c_str(), rustmq_amqp_port());
        require(rc == AMQP_STATUS_OK, "amqp_socket_open failed: " + std::string(amqp_error_string2(rc)));
        amqp_rpc_reply_t login_r = amqp_login(
            conn_, vhost.c_str(), 0, frame_max, heartbeat,
            AMQP_SASL_METHOD_PLAIN, user.c_str(), pass.c_str());
        check_amqp_reply(login_r, "amqp_login");
        logged_in_ = true;
    }

    ~AmqpConn() {
        if (conn_) {
            if (logged_in_) {
                amqp_connection_close(conn_, AMQP_REPLY_SUCCESS);
            }
            amqp_destroy_connection(conn_);
        }
    }

    AmqpConn(const AmqpConn&) = delete;
    AmqpConn& operator=(const AmqpConn&) = delete;

    amqp_connection_state_t raw() const { return conn_; }

    void open_channel(amqp_channel_t ch) {
        amqp_channel_open(conn_, ch);
        check_amqp_reply(amqp_get_rpc_reply(conn_), "channel_open");
    }

    void close_channel(amqp_channel_t ch) {
        amqp_channel_close(conn_, ch, AMQP_REPLY_SUCCESS);
    }

    void declare_exchange(amqp_channel_t ch, const std::string& name, const std::string& type,
                          bool durable = true, amqp_table_t args = amqp_empty_table) {
        amqp_exchange_declare(conn_, ch, amqp_cstring_bytes(name.c_str()),
                              amqp_cstring_bytes(type.c_str()),
                              0, durable ? 1 : 0, 0, 0, args);
        check_amqp_reply(amqp_get_rpc_reply(conn_), "exchange_declare(" + name + ")");
    }

    void declare_queue(amqp_channel_t ch, const std::string& name,
                       bool durable = true, amqp_table_t args = amqp_empty_table) {
        amqp_queue_declare(conn_, ch, amqp_cstring_bytes(name.c_str()),
                           0, durable ? 1 : 0, 0, 0, args);
        check_amqp_reply(amqp_get_rpc_reply(conn_), "queue_declare(" + name + ")");
    }

    void bind_queue(amqp_channel_t ch, const std::string& queue, const std::string& exchange,
                    const std::string& rk, amqp_table_t args = amqp_empty_table) {
        amqp_queue_bind(conn_, ch, amqp_cstring_bytes(queue.c_str()),
                        amqp_cstring_bytes(exchange.c_str()),
                        amqp_cstring_bytes(rk.c_str()), args);
        check_amqp_reply(amqp_get_rpc_reply(conn_), "queue_bind(" + queue + "->" + exchange + ")");
    }

    void publish(amqp_channel_t ch, const std::string& exchange, const std::string& rk,
                 const std::string& body, const amqp_basic_properties_t* props = nullptr,
                 bool mandatory = false) {
        amqp_bytes_t payload{};
        payload.len = body.size();
        payload.bytes = body.empty() ? nullptr : const_cast<char*>(body.data());
        int rc = amqp_basic_publish(
            conn_, ch,
            exchange.empty() ? amqp_empty_bytes : amqp_cstring_bytes(exchange.c_str()),
            rk.empty() ? amqp_empty_bytes : amqp_cstring_bytes(rk.c_str()),
            mandatory ? 1 : 0, 0, props, payload);
        require(rc == AMQP_STATUS_OK, "amqp_basic_publish failed: " + std::string(amqp_error_string2(rc)));
    }

    std::optional<AmqpGotMessage> basic_get(amqp_channel_t ch, const std::string& queue, bool no_ack = true) {
        amqp_rpc_reply_t r = amqp_basic_get(conn_, ch, amqp_cstring_bytes(queue.c_str()), no_ack ? 1 : 0);
        check_amqp_reply(r, "basic_get(" + queue + ")");
        if (r.reply.id == AMQP_BASIC_GET_EMPTY_METHOD) {
            return std::nullopt;
        }
        require(r.reply.id == AMQP_BASIC_GET_OK_METHOD, "unexpected basic_get reply id");
        auto* ok = static_cast<amqp_basic_get_ok_t*>(r.reply.decoded);
        AmqpGotMessage out{};
        out.delivery_tag = ok->delivery_tag;
        out.redelivered = (ok->redelivered != 0);
        out.exchange = amqp_bytes_to_string(ok->exchange);
        out.routing_key = amqp_bytes_to_string(ok->routing_key);
        out.message_count = ok->message_count;

        amqp_message_t msg{};
        check_amqp_reply(amqp_read_message(conn_, ch, &msg, 0), "amqp_read_message");
        extract_message_fields(msg, out);
        amqp_destroy_message(&msg);
        amqp_maybe_release_buffers_on_channel(conn_, ch);
        return out;
    }

private:
    amqp_connection_state_t conn_ = nullptr;
    bool logged_in_ = false;
};

}  // namespace compat
