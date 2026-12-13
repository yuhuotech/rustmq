#include "amqp_helpers.hpp"
#include "test_common.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace compat {
namespace {

struct StompFrame {
    std::string command;
    std::map<std::string, std::string> headers;
    std::string body;

    std::string header(const std::string& k) const {
        auto it = headers.find(k);
        return (it == headers.end()) ? std::string{} : it->second;
    }

    bool has_header(const std::string& k) const {
        return headers.find(k) != headers.end();
    }
};

class StompClient {
public:
    StompClient() {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        require(fd_ >= 0, "stomp socket() failed");
        set_timeout_ms(5000);

        sockaddr_in sa{};
        sa.sin_family = AF_INET;
        sa.sin_port = htons(static_cast<uint16_t>(rustmq_stomp_port()));
        require(::inet_pton(AF_INET, rustmq_host().c_str(), &sa.sin_addr) == 1, "stomp inet_pton failed");
        require(::connect(fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0, "stomp connect failed");
    }

    ~StompClient() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    StompClient(const StompClient&) = delete;
    StompClient& operator=(const StompClient&) = delete;

    void set_timeout_ms(int ms) {
        timeval tv{};
        tv.tv_sec = ms / 1000;
        tv.tv_usec = (ms % 1000) * 1000;
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }

    void send_frame(const std::string& command,
                    const std::vector<std::pair<std::string, std::string>>& headers,
                    const std::string& body = "") {
        std::string wire = command + "\n";
        for (const auto& [k, v] : headers) {
            wire += k + ":" + v + "\n";
        }
        wire += "\n";
        wire.append(body.data(), body.size());
        wire.push_back('\0');

        const char* p = wire.data();
        size_t left = wire.size();
        while (left > 0) {
            ssize_t n = ::send(fd_, p, left, 0);
            require(n > 0, "stomp send failed");
            p += n;
            left -= static_cast<size_t>(n);
        }
    }

    // Returns std::nullopt on recv timeout or clean EOF if allow_timeout=true.
    std::optional<StompFrame> recv_frame(int timeout_ms = 5000, bool allow_timeout = false) {
        set_timeout_ms(timeout_ms);

        auto read_byte = [&](char& out) -> bool {
            ssize_t n = ::recv(fd_, &out, 1, 0);
            if (n == 1) return true;
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                if (allow_timeout) return false;
                throw std::runtime_error("stomp recv_frame timed out");
            }
            if (allow_timeout && n == 0) return false;
            throw std::runtime_error("stomp recv failed / connection closed");
        };

        auto read_line = [&](std::string& line) -> bool {
            line.clear();
            char c = 0;
            while (true) {
                if (!read_byte(c)) return false;
                if (c == '\n') {
                    if (!line.empty() && line.back() == '\r') {
                        line.pop_back();
                    }
                    return true;
                }
                line.push_back(c);
            }
        };

        // Skip leading heartbeat newlines
        std::string cmd;
        while (true) {
            if (!read_line(cmd)) return std::nullopt;
            if (!cmd.empty()) break;
        }

        StompFrame f{};
        f.command = cmd;

        // Read headers until empty line
        std::string line;
        while (true) {
            require(read_line(line), "EOF while reading STOMP headers");
            if (line.empty()) break;
            auto colon = line.find(':');
            if (colon != std::string::npos) {
                std::string k = line.substr(0, colon);
                std::string v = line.substr(colon + 1);
                // Per STOMP 1.2 spec, first occurrence of a repeated header wins.
                f.headers.emplace(std::move(k), std::move(v));
            }
        }

        // Read body respecting content-length (critical for binary NUL bytes)
        if (f.has_header("content-length")) {
            size_t len = static_cast<size_t>(std::stoull(f.header("content-length")));
            f.body.resize(len);
            size_t got = 0;
            while (got < len) {
                ssize_t n = ::recv(fd_, f.body.data() + got, len - got, 0);
                require(n > 0, "stomp recv body (content-length) failed");
                got += static_cast<size_t>(n);
            }
            char nul = 1;
            require(read_byte(nul), "missing trailing NUL after content-length body");
            require(nul == '\0', "expected NUL terminator after content-length body");
        } else {
            char c = 0;
            while (true) {
                require(read_byte(c), "EOF while reading STOMP NUL-terminated body");
                if (c == '\0') break;
                f.body.push_back(c);
            }
        }

        return f;
    }

    StompFrame connect_v12(const std::string& user = "guest",
                           const std::string& pass = "guest",
                           const std::string& heartbeat = "0,0") {
        send_frame("STOMP", {
            {"accept-version", "1.2"},
            {"host", "/"},
            {"login", user},
            {"passcode", pass},
            {"heart-beat", heartbeat},
        });
        auto f = recv_frame();
        require(f.has_value(), "no response to STOMP connect");
        return *f;
    }

    void disconnect_clean(const std::string& receipt_id = "r-disc") {
        send_frame("DISCONNECT", {{"receipt", receipt_id}});
        auto r = recv_frame();
        require(r.has_value() && r->command == "RECEIPT" && r->header("receipt-id") == receipt_id,
                "expected DISCONNECT RECEIPT " + receipt_id);
    }

private:
    int fd_ = -1;
};

void test_stomp_version_negotiation_and_heartbeat() {
    // 1. STOMP 1.0 (CONNECT without accept-version)
    {
        StompClient c;
        c.send_frame("CONNECT", {{"login", "guest"}, {"passcode", "guest"}});
        auto f = c.recv_frame();
        require(f.has_value() && f->command == "CONNECTED", "STOMP 1.0 expected CONNECTED");
        require(!f->has_header("version") || f->header("version") == "1.0",
                "STOMP 1.0 unexpected version: " + f->header("version"));
        c.disconnect_clean("r10");
    }

    // 2. STOMP 1.1 with heart-beat negotiation
    {
        StompClient c;
        c.send_frame("CONNECT", {
            {"accept-version", "1.1"},
            {"host", "/"},
            {"login", "guest"},
            {"passcode", "guest"},
            {"heart-beat", "1000,1000"},
        });
        auto f = c.recv_frame();
        require(f.has_value() && f->command == "CONNECTED", "STOMP 1.1 expected CONNECTED");
        require(f->header("version") == "1.1",
                "STOMP 1.1 expected version:1.1, got '" + f->header("version") + "'");
        require(f->has_header("heart-beat") && f->header("heart-beat").find(',') != std::string::npos,
                "STOMP 1.1 CONNECTED missing heart-beat header");
        c.disconnect_clean("r11");
    }

    // 3. STOMP 1.2 (highest negotiated from 1.0,1.1,1.2) + heart-beat
    {
        StompClient c;
        c.send_frame("STOMP", {
            {"accept-version", "1.0,1.1,1.2"},
            {"host", "/"},
            {"login", "guest"},
            {"passcode", "guest"},
            {"heart-beat", "2000,2000"},
        });
        auto f = c.recv_frame();
        require(f.has_value() && f->command == "CONNECTED", "STOMP 1.2 expected CONNECTED");
        require(f->header("version") == "1.2",
                "STOMP 1.2 expected version:1.2, got '" + f->header("version") + "'");
        require(f->has_header("heart-beat") && f->header("heart-beat").find(',') != std::string::npos,
                "STOMP 1.2 CONNECTED missing heart-beat header");
        c.disconnect_clean("r12");
    }
}

void test_stomp_queue_ack_modes_and_receipts() {
    // 1. ack:auto + RECEIPT
    {
        const std::string dest = "/queue/" + unique_name("cpp.stomp.auto");
        StompClient c;
        require(c.connect_v12().command == "CONNECTED", "auto connect failed");
        c.send_frame("SUBSCRIBE", {{"id", "s-auto"}, {"destination", dest}, {"ack", "auto"}, {"receipt", "r-sub-a"}});
        auto r1 = c.recv_frame();
        require(r1.has_value() && r1->command == "RECEIPT" && r1->header("receipt-id") == "r-sub-a",
                "missing auto SUBSCRIBE receipt");

        c.send_frame("SEND", {{"destination", dest}, {"receipt", "r-send-a"}}, "auto-msg-1");
        bool got_receipt = false, got_msg = false;
        for (int i = 0; i < 2; ++i) {
            auto f = c.recv_frame();
            require(f.has_value(), "missing auto msg/receipt");
            if (f->command == "RECEIPT" && f->header("receipt-id") == "r-send-a") got_receipt = true;
            else if (f->command == "MESSAGE" && f->body == "auto-msg-1") got_msg = true;
        }
        require(got_receipt && got_msg, "ack:auto did not receive both RECEIPT and MESSAGE");
        c.disconnect_clean("r-disc-a");

        // Reconnect: queue must be empty
        StompClient c2;
        require(c2.connect_v12().command == "CONNECTED", "auto check connect failed");
        c2.send_frame("SUBSCRIBE", {{"id", "s-auto2"}, {"destination", dest}, {"ack", "auto"}, {"receipt", "r-sub-a2"}});
        auto r2 = c2.recv_frame();
        require(r2.has_value() && r2->command == "RECEIPT", "missing receipt");
        require(!c2.recv_frame(250, true).has_value(), "ack:auto message was unexpectedly redelivered");
        c2.disconnect_clean("r-disc-a2");
    }

    // 2. ack:client (cumulative ACK)
    {
        const std::string dest = "/queue/" + unique_name("cpp.stomp.client");
        {
            StompClient pub;
            require(pub.connect_v12().command == "CONNECTED", "client pub connect failed");
            pub.send_frame("SEND", {{"destination", dest}, {"receipt", "rc1"}}, "cum-1");
            require(pub.recv_frame()->command == "RECEIPT", "rc1 receipt missing");
            pub.send_frame("SEND", {{"destination", dest}, {"receipt", "rc2"}}, "cum-2");
            require(pub.recv_frame()->command == "RECEIPT", "rc2 receipt missing");
            pub.disconnect_clean("rc-disc");
        }
        {
            StompClient sub;
            require(sub.connect_v12().command == "CONNECTED", "client sub connect failed");
            sub.send_frame("SUBSCRIBE", {{"id", "s-cli"}, {"destination", dest}, {"ack", "client"}, {"receipt", "rs-cli"}});
            require(sub.recv_frame()->command == "RECEIPT", "rs-cli receipt missing");

            auto m1 = sub.recv_frame();
            auto m2 = sub.recv_frame();
            require(m1.has_value() && m1->command == "MESSAGE" && m1->body == "cum-1", "cum-1 missing");
            require(m2.has_value() && m2->command == "MESSAGE" && m2->body == "cum-2", "cum-2 missing");
            std::string ack2 = m2->header("ack");
            require(!ack2.empty(), "missing ack header in STOMP 1.2 MESSAGE");

            // Cumulative ACK on m2 must acknowledge BOTH m1 and m2
            sub.send_frame("ACK", {{"id", ack2}, {"receipt", "r-ack-cum"}});
            auto ra = sub.recv_frame();
            require(ra.has_value() && ra->command == "RECEIPT" && ra->header("receipt-id") == "r-ack-cum",
                    "missing cumulative ACK receipt");
            sub.disconnect_clean("r-disc-cli");
        }
        {
            StompClient check;
            require(check.connect_v12().command == "CONNECTED", "client verify connect failed");
            check.send_frame("SUBSCRIBE", {{"id", "s-cli2"}, {"destination", dest}, {"ack", "auto"}, {"receipt", "rs-cli2"}});
            require(check.recv_frame()->command == "RECEIPT", "rs-cli2 receipt missing");
            require(!check.recv_frame(250, true).has_value(),
                    "cumulative ACK failed: unacked earlier message redelivered");
            check.disconnect_clean("r-disc-cli2");
        }
    }

    // 3. ack:client-individual (acking m2 leaves m1 unacked -> m1 redelivered on reconnect)
    {
        const std::string dest = "/queue/" + unique_name("cpp.stomp.indiv");
        {
            StompClient pub;
            require(pub.connect_v12().command == "CONNECTED", "indiv pub connect failed");
            pub.send_frame("SEND", {{"destination", dest}, {"receipt", "ri1"}}, "ind-1");
            require(pub.recv_frame()->command == "RECEIPT", "ri1 missing");
            pub.send_frame("SEND", {{"destination", dest}, {"receipt", "ri2"}}, "ind-2");
            require(pub.recv_frame()->command == "RECEIPT", "ri2 missing");
            pub.disconnect_clean("ri-disc");
        }
        {
            StompClient sub;
            require(sub.connect_v12().command == "CONNECTED", "indiv sub connect failed");
            sub.send_frame("SUBSCRIBE", {
                {"id", "s-ind"}, {"destination", dest}, {"ack", "client-individual"}, {"receipt", "rs-ind"}
            });
            require(sub.recv_frame()->command == "RECEIPT", "rs-ind missing");

            auto m1 = sub.recv_frame();
            auto m2 = sub.recv_frame();
            require(m1.has_value() && m1->body == "ind-1", "ind-1 missing");
            require(m2.has_value() && m2->body == "ind-2", "ind-2 missing");
            std::string ack2 = m2->header("ack");
            require(!ack2.empty(), "missing ack header on ind-2");

            // ACK ONLY m2 (not m1!)
            sub.send_frame("ACK", {{"id", ack2}, {"receipt", "r-ack-ind2"}});
            auto ra = sub.recv_frame();
            require(ra.has_value() && ra->command == "RECEIPT" && ra->header("receipt-id") == "r-ack-ind2",
                    "missing individual ACK receipt");
            sub.disconnect_clean("r-disc-ind");
        }
        {
            StompClient sub2;
            require(sub2.connect_v12().command == "CONNECTED", "indiv sub2 connect failed");
            sub2.send_frame("SUBSCRIBE", {
                {"id", "s-ind2"}, {"destination", dest}, {"ack", "client-individual"}, {"receipt", "rs-ind2"}
            });
            require(sub2.recv_frame()->command == "RECEIPT", "rs-ind2 missing");
            auto redeliv = sub2.recv_frame(3000);
            require(redeliv.has_value() && redeliv->command == "MESSAGE" && redeliv->body == "ind-1",
                    "client-individual expected ind-1 to be redelivered");
            sub2.send_frame("ACK", {{"id", redeliv->header("ack")}, {"receipt", "r-ack-ind1"}});
            require(sub2.recv_frame()->command == "RECEIPT", "r-ack-ind1 missing");
            require(!sub2.recv_frame(250, true).has_value(), "ind-2 was unexpectedly redelivered");
            sub2.disconnect_clean("r-disc-ind2");
        }
    }
}

void test_stomp_topic_fanout_and_exchange_routing() {
    // 1. /topic/ pub/sub fanout to 2 subscribers
    {
        const std::string topic = "/topic/" + unique_name("cpp.stomp.fan");
        StompClient s1, s2, pub;
        require(s1.connect_v12().command == "CONNECTED", "s1 connect");
        require(s2.connect_v12().command == "CONNECTED", "s2 connect");
        require(pub.connect_v12().command == "CONNECTED", "pub connect");

        s1.send_frame("SUBSCRIBE", {{"id", "t1"}, {"destination", topic}, {"receipt", "rt1"}});
        require(s1.recv_frame()->command == "RECEIPT", "rt1 missing");
        s2.send_frame("SUBSCRIBE", {{"id", "t2"}, {"destination", topic}, {"receipt", "rt2"}});
        require(s2.recv_frame()->command == "RECEIPT", "rt2 missing");

        pub.send_frame("SEND", {{"destination", topic}, {"receipt", "rpub"}}, "topic-broadcast");
        require(pub.recv_frame()->command == "RECEIPT", "rpub missing");

        auto m1 = s1.recv_frame(3000);
        auto m2 = s2.recv_frame(3000);
        require(m1.has_value() && m1->command == "MESSAGE" && m1->body == "topic-broadcast",
                "topic fanout sub1 missed message");
        require(m2.has_value() && m2->command == "MESSAGE" && m2->body == "topic-broadcast",
                "topic fanout sub2 missed message");

        s1.disconnect_clean("rd1");
        s2.disconnect_clean("rd2");
        pub.disconnect_clean("rdp");
    }

    // 2. /exchange/<ex>/<rk> routing to AMQP-bound queue
    {
        const std::string ex = unique_name("cpp.stomp.ex");
        const std::string q = unique_name("cpp.stomp.exq");
        {
            AmqpConn setup;
            setup.open_channel(1);
            setup.declare_exchange(1, ex, "topic");
            setup.declare_queue(1, q);
            setup.bind_queue(1, q, ex, "alerts.*");
            setup.close_channel(1);
        }

        StompClient c;
        require(c.connect_v12().command == "CONNECTED", "ex connect");
        c.send_frame("SUBSCRIBE", {{"id", "se"}, {"destination", "/amq/queue/" + q}, {"receipt", "rse"}});
        require(c.recv_frame()->command == "RECEIPT", "rse missing");

        c.send_frame("SEND", {{"destination", "/exchange/" + ex + "/alerts.cpu"}, {"receipt", "rpub"}},
                     "high-cpu-alert");
        bool got_rcpt = false, got_msg = false;
        for (int i = 0; i < 2; ++i) {
            auto f = c.recv_frame(3000);
            require(f.has_value(), "missing exchange routed frame");
            if (f->command == "RECEIPT" && f->header("receipt-id") == "rpub") got_rcpt = true;
            else if (f->command == "MESSAGE" && f->body == "high-cpu-alert") got_msg = true;
        }
        require(got_rcpt && got_msg, "/exchange/<ex>/<rk> routing failed");
        c.disconnect_clean("rde");
    }
}

void test_stomp_amq_queue_and_temp_queue() {
    // 1. /amq/queue/<q> direct round-trip on pre-declared queue
    {
        const std::string q = unique_name("cpp.stomp.amqq");
        {
            AmqpConn setup;
            setup.open_channel(1);
            setup.declare_queue(1, q);
            setup.close_channel(1);
        }
        StompClient c;
        require(c.connect_v12().command == "CONNECTED", "amq/queue connect");
        c.send_frame("SUBSCRIBE", {{"id", "sa"}, {"destination", "/amq/queue/" + q}, {"receipt", "rsa"}});
        require(c.recv_frame()->command == "RECEIPT", "rsa missing");
        c.send_frame("SEND", {{"destination", "/amq/queue/" + q}}, "amq-queue-hello");
        auto m = c.recv_frame(3000);
        require(m.has_value() && m->command == "MESSAGE" && m->body == "amq-queue-hello",
                "/amq/queue/ delivery failed");
        c.disconnect_clean("rda");
    }

    // 2. /temp-queue/ request-reply pattern
    {
        const std::string req_dest = "/queue/" + unique_name("cpp.stomp.req");
        const std::string temp_name = unique_name("cpp.reply");

        StompClient responder;
        require(responder.connect_v12().command == "CONNECTED", "responder connect");
        responder.send_frame("SUBSCRIBE", {{"id", "s-resp"}, {"destination", req_dest}, {"receipt", "r-resp"}});
        require(responder.recv_frame()->command == "RECEIPT", "r-resp missing");

        StompClient requester;
        require(requester.connect_v12().command == "CONNECTED", "requester connect");
        requester.send_frame("SEND", {
            {"destination", req_dest},
            {"reply-to", "/temp-queue/" + temp_name},
            {"receipt", "r-req"},
        }, "ping-request");
        require(requester.recv_frame()->command == "RECEIPT", "r-req missing");

        auto req_msg = responder.recv_frame(3000);
        require(req_msg.has_value() && req_msg->command == "MESSAGE" && req_msg->body == "ping-request",
                "responder missed request");
        std::string reply_to = req_msg->header("reply-to");
        require(!reply_to.empty(), "request MESSAGE missing reply-to header for /temp-queue/");

        responder.send_frame("SEND", {{"destination", reply_to}, {"receipt", "r-rep"}}, "pong-reply");
        require(responder.recv_frame()->command == "RECEIPT", "r-rep missing");

        auto rep_msg = requester.recv_frame(3000);
        require(rep_msg.has_value() && rep_msg->command == "MESSAGE" && rep_msg->body == "pong-reply",
                "requester did not receive /temp-queue/ reply");

        responder.disconnect_clean("rd-resp");
        requester.disconnect_clean("rd-req");
    }
}

void test_stomp_transactions_and_nack_redelivery() {
    const std::string dest = "/queue/" + unique_name("cpp.stomp.tx");

    StompClient pub;
    require(pub.connect_v12().command == "CONNECTED", "tx pub connect");

    // 1. BEGIN / SEND / ABORT -> message discarded
    pub.send_frame("BEGIN", {{"transaction", "tx-abort"}, {"receipt", "r-ba"}});
    require(pub.recv_frame()->command == "RECEIPT", "r-ba missing");
    pub.send_frame("SEND", {{"destination", dest}, {"transaction", "tx-abort"}}, "aborted-tx-msg");
    pub.send_frame("ABORT", {{"transaction", "tx-abort"}, {"receipt", "r-ab"}});
    require(pub.recv_frame()->command == "RECEIPT", "r-ab missing");

    // 2. BEGIN / SEND / COMMIT -> message visible
    pub.send_frame("BEGIN", {{"transaction", "tx-commit"}, {"receipt", "r-bc"}});
    require(pub.recv_frame()->command == "RECEIPT", "r-bc missing");
    pub.send_frame("SEND", {{"destination", dest}, {"transaction", "tx-commit"}}, "committed-tx-msg");
    pub.send_frame("COMMIT", {{"transaction", "tx-commit"}, {"receipt", "r-cm"}});
    require(pub.recv_frame()->command == "RECEIPT", "r-cm missing");
    pub.disconnect_clean("rd-txp");

    // 3. Subscribe with client-individual, verify only committed-tx-msg arrives, then NACK -> redelivered
    StompClient sub;
    require(sub.connect_v12().command == "CONNECTED", "tx sub connect");
    sub.send_frame("SUBSCRIBE", {
        {"id", "s-tx"}, {"destination", dest}, {"ack", "client-individual"}, {"receipt", "r-stx"}
    });
    require(sub.recv_frame()->command == "RECEIPT", "r-stx missing");

    auto m1 = sub.recv_frame(3000);
    require(m1.has_value() && m1->command == "MESSAGE" && m1->body == "committed-tx-msg",
            "expected committed-tx-msg, got: " + (m1 ? m1->body : "<none>"));
    std::string ack1 = m1->header("ack");
    require(!ack1.empty(), "missing ack header before NACK");

    sub.send_frame("NACK", {{"id", ack1}, {"receipt", "r-nack"}});

    // Wait for NACK receipt and redelivered MESSAGE (either on same subscription or upon reconnect)
    bool got_nack_receipt = false;
    std::optional<StompFrame> redeliv;
    for (int i = 0; i < 2; ++i) {
        auto f = sub.recv_frame(500, true);
        if (!f.has_value()) break;
        if (f->command == "RECEIPT" && f->header("receipt-id") == "r-nack") {
            got_nack_receipt = true;
        } else if (f->command == "MESSAGE") {
            redeliv = *f;
        }
    }
    require(got_nack_receipt, "missing RECEIPT for NACK");

    if (redeliv.has_value()) {
        require(redeliv->body == "committed-tx-msg", "NACK redelivered body mismatch");
        sub.send_frame("ACK", {{"id", redeliv->header("ack")}, {"receipt", "r-ack-after-nack"}});
        require(sub.recv_frame()->command == "RECEIPT", "r-ack-after-nack missing");
        sub.disconnect_clean("rd-txs");
    } else {
        // Disconnect and verify redelivery on a new subscriber
        sub.disconnect_clean("rd-txs");
        StompClient sub2;
        require(sub2.connect_v12().command == "CONNECTED", "tx sub2 connect");
        sub2.send_frame("SUBSCRIBE", {
            {"id", "s-tx2"}, {"destination", dest}, {"ack", "client-individual"}, {"receipt", "r-stx2"}
        });
        require(sub2.recv_frame()->command == "RECEIPT", "r-stx2 missing");
        auto m2 = sub2.recv_frame(3000);
        require(m2.has_value() && m2->command == "MESSAGE" && m2->body == "committed-tx-msg",
                "NACK did not requeue message for redelivery");
        sub2.send_frame("ACK", {{"id", m2->header("ack")}, {"receipt", "r-ack-after-nack2"}});
        require(sub2.recv_frame()->command == "RECEIPT", "r-ack-after-nack2 missing");
        sub2.disconnect_clean("rd-txs2");
    }
}

void test_stomp_binary_payload_with_nul_bytes() {
    const std::string dest = "/queue/" + unique_name("cpp.stomp.bin");
    const std::string bin_payload("\x00hello\x00world\x01\xff\x00end\x00", 18);

    StompClient c;
    require(c.connect_v12().command == "CONNECTED", "bin connect");
    c.send_frame("SUBSCRIBE", {{"id", "s-bin"}, {"destination", dest}, {"receipt", "r-sbin"}});
    require(c.recv_frame()->command == "RECEIPT", "r-sbin missing");

    c.send_frame("SEND", {
        {"destination", dest},
        {"content-type", "application/octet-stream"},
        {"content-length", std::to_string(bin_payload.size())},
    }, bin_payload);

    auto m = c.recv_frame(3000);
    require(m.has_value() && m->command == "MESSAGE", "binary MESSAGE missing");
    require(m->has_header("content-length"),
            "received binary STOMP MESSAGE missing content-length header");
    require(m->body.size() == bin_payload.size(),
            "binary payload length mismatch: expected " + std::to_string(bin_payload.size()) +
                ", got " + std::to_string(m->body.size()));
    require(m->body == bin_payload, "binary payload with NUL bytes corrupted");
    c.disconnect_clean("rd-bin");
}

void test_stomp_cross_protocol_amqp091_and_invalid_creds() {
    // 1. STOMP -> AMQP 0-9-1
    {
        const std::string q = unique_name("cpp.xproto.stomp2amqp");
        AmqpConn amqp;
        amqp.open_channel(1);
        amqp.declare_queue(1, q);

        StompClient c;
        require(c.connect_v12().command == "CONNECTED", "stomp->amqp connect");
        c.send_frame("SEND", {{"destination", "/amq/queue/" + q}, {"receipt", "r-s2a"}},
                     "from-stomp-to-amqp091");
        require(c.recv_frame()->command == "RECEIPT", "r-s2a missing");
        c.disconnect_clean("rd-s2a");

        auto got = amqp.basic_get(1, q, true);
        require(got.has_value() && got->body == "from-stomp-to-amqp091",
                "AMQP 0-9-1 missed message sent by STOMP");
        amqp.close_channel(1);
    }

    // 2. AMQP 0-9-1 -> STOMP
    {
        const std::string q = unique_name("cpp.xproto.amqp2stomp");
        AmqpConn amqp;
        amqp.open_channel(1);
        amqp.declare_queue(1, q);

        StompClient c;
        require(c.connect_v12().command == "CONNECTED", "amqp->stomp connect");
        c.send_frame("SUBSCRIBE", {{"id", "s-a2s"}, {"destination", "/amq/queue/" + q}, {"receipt", "r-a2s"}});
        require(c.recv_frame()->command == "RECEIPT", "r-a2s missing");

        amqp.publish(1, "", q, "from-amqp091-to-stomp");
        auto m = c.recv_frame(3000);
        require(m.has_value() && m->command == "MESSAGE" && m->body == "from-amqp091-to-stomp",
                "STOMP missed message published by AMQP 0-9-1");
        c.disconnect_clean("rd-a2s");
        amqp.close_channel(1);
    }

    // 3. Invalid credentials -> ERROR frame
    {
        StompClient bad;
        auto resp = bad.connect_v12("guest", "wrong-stomp-pass");
        require(resp.command == "ERROR",
                "invalid STOMP credentials expected ERROR frame, got " + resp.command);
    }
}

}  // namespace

void register_stomp_tests(std::vector<TestCase>& out) {
    out.push_back({"STOMP", "stomp_version_negotiation_and_heartbeat", test_stomp_version_negotiation_and_heartbeat});
    out.push_back({"STOMP", "stomp_queue_ack_modes_auto_client_client_individual_and_receipt", test_stomp_queue_ack_modes_and_receipts});
    out.push_back({"STOMP", "stomp_topic_fanout_and_exchange_routing", test_stomp_topic_fanout_and_exchange_routing});
    out.push_back({"STOMP", "stomp_amq_queue_and_temp_queue", test_stomp_amq_queue_and_temp_queue});
    out.push_back({"STOMP", "stomp_transactions_abort_commit_and_nack_redelivery", test_stomp_transactions_and_nack_redelivery});
    out.push_back({"STOMP", "stomp_binary_payload_with_nul_bytes_content_length", test_stomp_binary_payload_with_nul_bytes});
    out.push_back({"STOMP", "stomp_cross_protocol_amqp091_and_invalid_credentials", test_stomp_cross_protocol_amqp091_and_invalid_creds});
}

}  // namespace compat
