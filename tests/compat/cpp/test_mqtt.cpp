#include "amqp_helpers.hpp"
#include "test_common.hpp"

#include <MQTTClient.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace compat {
namespace {

std::string mqtt_uri() {
    return "tcp://" + rustmq_host() + ":" + std::to_string(rustmq_mqtt_port());
}

struct MqttReceived {
    std::string topic;
    std::string payload;
    int qos = 0;
    int retained = 0;
    std::string response_topic;
    std::string correlation_data;
    std::map<std::string, std::string> user_props;
};

struct MqttClientGuard {
    MQTTClient client = nullptr;
    bool is_v5 = false;
    bool connected = false;

    ~MqttClientGuard() {
        if (client) {
            if (connected) {
                if (is_v5) {
                    MQTTClient_disconnect5(client, 500, MQTTREASONCODE_NORMAL_DISCONNECTION, nullptr);
                } else {
                    MQTTClient_disconnect(client, 500);
                }
            }
            MQTTClient_destroy(&client);
        }
    }
};

std::optional<MqttReceived> mqtt_receive_one(MQTTClient client, unsigned long timeout_ms) {
    char* rx_topic = nullptr;
    int rx_topic_len = 0;
    MQTTClient_message* rx_msg = nullptr;
    int rc = MQTTClient_receive(client, &rx_topic, &rx_topic_len, &rx_msg, timeout_ms);
    require(rc == MQTTCLIENT_SUCCESS || rc == MQTTCLIENT_TOPICNAME_TRUNCATED,
            "MQTTClient_receive failed: rc=" + std::to_string(rc));
    if (rx_msg == nullptr) {
        if (rx_topic) MQTTClient_free(rx_topic);
        return std::nullopt;
    }

    MqttReceived out{};
    if (rx_topic_len > 0) {
        out.topic.assign(rx_topic, static_cast<size_t>(rx_topic_len));
    } else if (rx_topic) {
        out.topic = rx_topic;
    }
    if (rx_msg->payload && rx_msg->payloadlen > 0) {
        out.payload.assign(static_cast<const char*>(rx_msg->payload),
                           static_cast<size_t>(rx_msg->payloadlen));
    }
    out.qos = rx_msg->qos;
    out.retained = rx_msg->retained;

    for (int i = 0; i < rx_msg->properties.count; ++i) {
        const MQTTProperty& p = rx_msg->properties.array[i];
        if (p.identifier == MQTTPROPERTY_CODE_RESPONSE_TOPIC) {
            out.response_topic.assign(p.value.data.data, static_cast<size_t>(p.value.data.len));
        } else if (p.identifier == MQTTPROPERTY_CODE_CORRELATION_DATA) {
            out.correlation_data.assign(p.value.data.data, static_cast<size_t>(p.value.data.len));
        } else if (p.identifier == MQTTPROPERTY_CODE_USER_PROPERTY) {
            std::string k(p.value.data.data, static_cast<size_t>(p.value.data.len));
            std::string v(p.value.value.data, static_cast<size_t>(p.value.value.len));
            out.user_props[k] = v;
        }
    }

    MQTTClient_freeMessage(&rx_msg);
    MQTTClient_free(rx_topic);
    return out;
}

void mqtt_v311_connect(MqttClientGuard& g, const std::string& client_id,
                       bool clean_session = true,
                       const std::string& user = "guest",
                       const std::string& pass = "guest",
                       MQTTClient_willOptions* will = nullptr,
                       int* out_session_present = nullptr) {
    MQTTClient_createOptions create_opts = MQTTClient_createOptions_initializer;
    create_opts.MQTTVersion = MQTTVERSION_3_1_1;
    int rc = MQTTClient_createWithOptions(&g.client, mqtt_uri().c_str(), client_id.c_str(),
                                          MQTTCLIENT_PERSISTENCE_NONE, nullptr, &create_opts);
    require(rc == MQTTCLIENT_SUCCESS, "MQTTClient_createWithOptions(3.1.1) failed: " + std::to_string(rc));
    g.is_v5 = false;

    MQTTClient_connectOptions opts = MQTTClient_connectOptions_initializer;
    opts.MQTTVersion = MQTTVERSION_3_1_1;
    opts.keepAliveInterval = 20;
    opts.cleansession = clean_session ? 1 : 0;
    opts.username = user.c_str();
    opts.password = pass.c_str();
    opts.will = will;

    rc = MQTTClient_connect(g.client, &opts);
    require(rc == MQTTCLIENT_SUCCESS, "MQTTClient_connect(3.1.1) failed: rc=" + std::to_string(rc));
    g.connected = true;
    if (out_session_present) {
        *out_session_present = opts.returned.sessionPresent;
    }
}

void mqtt_v5_connect(MqttClientGuard& g, const std::string& client_id,
                     bool clean_start = true,
                     const std::string& user = "guest",
                     const std::string& pass = "guest") {
    MQTTClient_createOptions create_opts = MQTTClient_createOptions_initializer;
    create_opts.MQTTVersion = MQTTVERSION_5;
    int rc = MQTTClient_createWithOptions(&g.client, mqtt_uri().c_str(), client_id.c_str(),
                                          MQTTCLIENT_PERSISTENCE_NONE, nullptr, &create_opts);
    require(rc == MQTTCLIENT_SUCCESS, "MQTTClient_createWithOptions(5.0) failed: " + std::to_string(rc));
    g.is_v5 = true;

    MQTTClient_connectOptions opts = MQTTClient_connectOptions_initializer5;
    opts.MQTTVersion = MQTTVERSION_5;
    opts.keepAliveInterval = 20;
    opts.cleanstart = clean_start ? 1 : 0;
    opts.username = user.c_str();
    opts.password = pass.c_str();

    MQTTResponse resp = MQTTClient_connect5(g.client, &opts, nullptr, nullptr);
    int reason = resp.reasonCode;
    MQTTResponse_free(resp);
    require(reason == MQTTREASONCODE_SUCCESS,
            "MQTTClient_connect5 failed: reasonCode=" + std::to_string(reason));
    g.connected = true;
}

void append_mqtt_str(std::vector<uint8_t>& buf, const std::string& s) {
    buf.push_back(static_cast<uint8_t>((s.size() >> 8) & 0xFF));
    buf.push_back(static_cast<uint8_t>(s.size() & 0xFF));
    buf.insert(buf.end(), s.begin(), s.end());
}

void test_mqtt311_qos_and_wildcards() {
    const std::string base = "cpp/v311/" + unique_name("w");

    MqttClientGuard sub;
    mqtt_v311_connect(sub, unique_name("cpp-m311-sub"));

    require(MQTTClient_subscribe(sub.client, (base + "/+/temp").c_str(), 2) == MQTTCLIENT_SUCCESS,
            "subscribe + wildcard failed");
    require(MQTTClient_subscribe(sub.client, (base + "/logs/#").c_str(), 2) == MQTTCLIENT_SUCCESS,
            "subscribe # wildcard failed");

    MqttClientGuard pub;
    mqtt_v311_connect(pub, unique_name("cpp-m311-pub"));

    auto publish_v3 = [&](const std::string& topic, const std::string& payload, int qos) {
        MQTTClient_deliveryToken tok = 0;
        int rc = MQTTClient_publish(pub.client, topic.c_str(),
                                    static_cast<int>(payload.size()), payload.data(),
                                    qos, 0, &tok);
        require(rc == MQTTCLIENT_SUCCESS, "MQTT 3.1.1 publish failed: rc=" + std::to_string(rc));
        if (qos > 0) {
            require(MQTTClient_waitForCompletion(pub.client, tok, 5000) == MQTTCLIENT_SUCCESS,
                    "MQTT 3.1.1 waitForCompletion failed");
        }
    };

    publish_v3(base + "/room1/temp", "qos0-val", 0);
    publish_v3(base + "/room2/temp", "qos1-val", 1);
    publish_v3(base + "/logs/sys/kern", "qos2-val", 2);
    publish_v3(base + "/other/nomatch", "should-not-arrive", 1);

    std::map<std::string, std::string> got;
    for (int i = 0; i < 3; ++i) {
        auto m = mqtt_receive_one(sub.client, 3000);
        require(m.has_value(), "expected MQTT 3.1.1 message #" + std::to_string(i + 1));
        got[m->topic] = m->payload;
    }

    require(got[base + "/room1/temp"] == "qos0-val", "QoS 0 + wildcard message mismatch");
    require(got[base + "/room2/temp"] == "qos1-val", "QoS 1 + wildcard message mismatch");
    require(got[base + "/logs/sys/kern"] == "qos2-val", "QoS 2 # wildcard message mismatch");

    auto extra = mqtt_receive_one(sub.client, 250);
    if (extra.has_value()) {
        require(false, "received unexpected non-matching topic: " + extra->topic);
    }
}

void test_mqtt50_qos_and_properties() {
    const std::string base = "cpp/v5/" + unique_name("p");

    MqttClientGuard sub;
    mqtt_v5_connect(sub, unique_name("cpp-m5-sub"));
    MQTTSubscribe_options sub_opts = MQTTSubscribe_options_initializer;
    MQTTResponse sresp = MQTTClient_subscribe5(sub.client, (base + "/#").c_str(), 2, &sub_opts, nullptr);
    require(sresp.reasonCode == MQTTREASONCODE_GRANTED_QOS_2 ||
            sresp.reasonCode == MQTTREASONCODE_GRANTED_QOS_1 ||
            sresp.reasonCode == MQTTREASONCODE_SUCCESS,
            "MQTT 5.0 subscribe5 failed: rc=" + std::to_string(sresp.reasonCode));
    MQTTResponse_free(sresp);

    MqttClientGuard pub;
    mqtt_v5_connect(pub, unique_name("cpp-m5-pub"));

    const std::string corr_bytes = std::string("corr\x00\x01\xff", 7);
    const std::string resp_topic = base + "/reply";

    for (int qos = 0; qos <= 2; ++qos) {
        MQTTProperties props = MQTTProperties_initializer;

        MQTTProperty up1{};
        up1.identifier = MQTTPROPERTY_CODE_USER_PROPERTY;
        up1.value.data.data = const_cast<char*>("sdk");
        up1.value.data.len = 3;
        up1.value.value.data = const_cast<char*>("paho-c");
        up1.value.value.len = 6;
        MQTTProperties_add(&props, &up1);

        MQTTProperty up2{};
        up2.identifier = MQTTPROPERTY_CODE_USER_PROPERTY;
        up2.value.data.data = const_cast<char*>("qos-level");
        up2.value.data.len = 9;
        std::string qstr = std::to_string(qos);
        up2.value.value.data = const_cast<char*>(qstr.c_str());
        up2.value.value.len = static_cast<int>(qstr.size());
        MQTTProperties_add(&props, &up2);

        MQTTProperty rt{};
        rt.identifier = MQTTPROPERTY_CODE_RESPONSE_TOPIC;
        rt.value.data.data = const_cast<char*>(resp_topic.data());
        rt.value.data.len = static_cast<int>(resp_topic.size());
        MQTTProperties_add(&props, &rt);

        MQTTProperty cd{};
        cd.identifier = MQTTPROPERTY_CODE_CORRELATION_DATA;
        cd.value.data.data = const_cast<char*>(corr_bytes.data());
        cd.value.data.len = static_cast<int>(corr_bytes.size());
        MQTTProperties_add(&props, &cd);

        std::string payload = "mqtt5-qos-" + std::to_string(qos);
        MQTTClient_message msg = MQTTClient_message_initializer;
        msg.payload = const_cast<char*>(payload.data());
        msg.payloadlen = static_cast<int>(payload.size());
        msg.qos = qos;
        msg.retained = 0;
        msg.properties = props;

        MQTTClient_deliveryToken tok = 0;
        std::string topic = base + "/q" + std::to_string(qos);
        MQTTResponse presp = MQTTClient_publishMessage5(pub.client, topic.c_str(), &msg, &tok);
        int prc = presp.reasonCode;
        MQTTResponse_free(presp);
        MQTTProperties_free(&props);
        require(prc == MQTTREASONCODE_SUCCESS,
                "MQTT 5.0 publishMessage5 failed: rc=" + std::to_string(prc));
        if (qos > 0) {
            require(MQTTClient_waitForCompletion(pub.client, tok, 5000) == MQTTCLIENT_SUCCESS,
                    "MQTT 5.0 waitForCompletion failed");
        }

        auto rx = mqtt_receive_one(sub.client, 3000);
        require(rx.has_value(), "MQTT 5.0 did not receive QoS " + std::to_string(qos) + " msg");
        require(rx->topic == topic, "MQTT 5.0 topic mismatch");
        require(rx->payload == payload, "MQTT 5.0 payload mismatch");
        require(rx->response_topic == resp_topic,
                "MQTT 5.0 Response Topic mismatch: got '" + rx->response_topic + "'");
        require(rx->correlation_data == corr_bytes,
                "MQTT 5.0 Correlation Data mismatch (len=" + std::to_string(rx->correlation_data.size()) + ")");
        require(rx->user_props.count("sdk") && rx->user_props.at("sdk") == "paho-c",
                "MQTT 5.0 User Property sdk=paho-c missing");
        require(rx->user_props.count("qos-level") && rx->user_props.at("qos-level") == qstr,
                "MQTT 5.0 User Property qos-level missing");
    }
}

void test_mqtt_retained_set_overwrite_and_clear() {
    const std::string topic = "cpp/retained/" + unique_name("r");

    MqttClientGuard pub;
    mqtt_v311_connect(pub, unique_name("cpp-ret-pub"));

    auto pub_retained = [&](const std::string& payload) {
        MQTTClient_deliveryToken tok = 0;
        int rc = MQTTClient_publish(pub.client, topic.c_str(),
                                    static_cast<int>(payload.size()),
                                    payload.empty() ? "" : payload.data(),
                                    1, 1, &tok);
        require(rc == MQTTCLIENT_SUCCESS, "retained publish failed");
        require(MQTTClient_waitForCompletion(pub.client, tok, 5000) == MQTTCLIENT_SUCCESS,
                "retained waitForCompletion failed");
    };

    // 1. Set retained v1
    pub_retained("retained-v1");
    {
        MqttClientGuard sub1;
        mqtt_v311_connect(sub1, unique_name("cpp-ret-s1"));
        require(MQTTClient_subscribe(sub1.client, topic.c_str(), 1) == MQTTCLIENT_SUCCESS, "sub1 failed");
        auto m1 = mqtt_receive_one(sub1.client, 3000);
        require(m1.has_value(), "sub1 missed retained v1");
        require(m1->payload == "retained-v1", "retained v1 payload mismatch: " + m1->payload);
        require(m1->retained == 1, "expected retained flag=1 for v1");
    }

    // 2. Overwrite with retained v2
    pub_retained("retained-v2");
    {
        MqttClientGuard sub2;
        mqtt_v311_connect(sub2, unique_name("cpp-ret-s2"));
        require(MQTTClient_subscribe(sub2.client, topic.c_str(), 1) == MQTTCLIENT_SUCCESS, "sub2 failed");
        auto m2 = mqtt_receive_one(sub2.client, 3000);
        require(m2.has_value(), "sub2 missed retained v2");
        require(m2->payload == "retained-v2", "retained v2 payload mismatch: " + m2->payload);
        require(m2->retained == 1, "expected retained flag=1 for v2");
    }

    // 3. Clear retained with empty payload
    pub_retained("");
    {
        MqttClientGuard sub3;
        mqtt_v311_connect(sub3, unique_name("cpp-ret-s3"));
        require(MQTTClient_subscribe(sub3.client, topic.c_str(), 1) == MQTTCLIENT_SUCCESS, "sub3 failed");
        auto m3 = mqtt_receive_one(sub3.client, 350);
        require(!m3.has_value(), "retained message was NOT cleared by empty-payload publish");
    }
}

void test_mqtt_lwt_abrupt_drop_vs_clean_disconnect() {
    const std::string topic_clean = "cpp/lwt/clean/" + unique_name("l");
    const std::string topic_abrupt = "cpp/lwt/abrupt/" + unique_name("l");

    MqttClientGuard obs;
    mqtt_v311_connect(obs, unique_name("cpp-lwt-obs"));
    require(MQTTClient_subscribe(obs.client, topic_clean.c_str(), 1) == MQTTCLIENT_SUCCESS, "obs sub clean");
    require(MQTTClient_subscribe(obs.client, topic_abrupt.c_str(), 1) == MQTTCLIENT_SUCCESS, "obs sub abrupt");

    // 1. Clean disconnect with Paho Will options -> LWT MUST NOT fire
    {
        MQTTClient_willOptions will = MQTTClient_willOptions_initializer;
        will.topicName = topic_clean.c_str();
        will.message = "should-not-fire";
        will.qos = 1;
        will.retained = 0;

        MqttClientGuard clean_cli;
        mqtt_v311_connect(clean_cli, unique_name("cpp-lwt-clean"), true, "guest", "guest", &will);
        // Clean disconnect happens on explicit disconnect before destroy
        require(MQTTClient_disconnect(clean_cli.client, 1000) == MQTTCLIENT_SUCCESS, "clean disconnect failed");
        clean_cli.connected = false;
    }

    auto should_be_none = mqtt_receive_one(obs.client, 350);
    if (should_be_none.has_value()) {
        require(false,
                "LWT unexpectedly fired on clean DISCONNECT: " + should_be_none->payload);
    }

    // 2. Abrupt TCP drop without DISCONNECT packet -> LWT MUST fire!
    {
        int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        require(fd >= 0, "lwt raw socket failed");
        timeval tv{5, 0};
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        sockaddr_in sa{};
        sa.sin_family = AF_INET;
        sa.sin_port = htons(static_cast<uint16_t>(rustmq_mqtt_port()));
        require(::inet_pton(AF_INET, rustmq_host().c_str(), &sa.sin_addr) == 1, "inet_pton failed");
        require(::connect(fd, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0, "raw mqtt connect failed");

        // Build MQTT 3.1.1 CONNECT packet with Will Flag=1, Will QoS=1, CleanSession=1, User=1, Pass=1
        std::vector<uint8_t> vh_and_pl;
        append_mqtt_str(vh_and_pl, "MQTT");
        vh_and_pl.push_back(4);     // Protocol level 4 (3.1.1)
        vh_and_pl.push_back(0xCE);  // User(1)|Pass(1)|WillRetain(0)|WillQoS(01)|WillFlag(1)|Clean(1)|0
        vh_and_pl.push_back(0x00);  // KeepAlive MSB
        vh_and_pl.push_back(0x14);  // KeepAlive LSB (20s)
        append_mqtt_str(vh_and_pl, unique_name("cpp-lwt-drop"));
        append_mqtt_str(vh_and_pl, topic_abrupt);
        append_mqtt_str(vh_and_pl, "lwt-abrupt-fired");
        append_mqtt_str(vh_and_pl, "guest");
        append_mqtt_str(vh_and_pl, "guest");

        std::vector<uint8_t> pkt;
        pkt.push_back(0x10);  // CONNECT
        size_t rem = vh_and_pl.size();
        do {
            uint8_t byte = static_cast<uint8_t>(rem % 128);
            rem /= 128;
            if (rem > 0) byte |= 0x80;
            pkt.push_back(byte);
        } while (rem > 0);
        pkt.insert(pkt.end(), vh_and_pl.begin(), vh_and_pl.end());

        ssize_t wn = ::send(fd, pkt.data(), pkt.size(), 0);
        require(wn == static_cast<ssize_t>(pkt.size()), "send raw CONNECT failed");

        uint8_t connack[4]{};
        ssize_t rn = ::recv(fd, connack, sizeof(connack), MSG_WAITALL);
        require(rn == 4 && connack[0] == 0x20 && connack[1] == 0x02 && connack[3] == 0x00,
                "expected MQTT CONNACK success for LWT client");

        // Abrupt close (TCP RST via SO_LINGER{1, 0}, no DISCONNECT frame)
        linger lin{1, 0};
        ::setsockopt(fd, SOL_SOCKET, SO_LINGER, &lin, sizeof(lin));
        ::close(fd);
    }

    auto lwt = mqtt_receive_one(obs.client, 3000);
    require(lwt.has_value(), "LWT did not fire on abrupt socket drop");
    require(lwt->topic == topic_abrupt, "LWT topic mismatch: " + lwt->topic);
    require(lwt->payload == "lwt-abrupt-fired", "LWT payload mismatch: " + lwt->payload);
}

void test_mqtt_persistent_session_offline_qos1_buffering() {
    const std::string cid = unique_name("cpp-persist");
    const std::string topic = "cpp/persist/" + unique_name("t");

    // 1. Connect with cleansession=0, subscribe QoS 1, disconnect
    {
        MqttClientGuard cli;
        mqtt_v311_connect(cli, cid, false);
        require(MQTTClient_subscribe(cli.client, topic.c_str(), 1) == MQTTCLIENT_SUCCESS,
                "persistent subscribe failed");
    }

    // 2. While offline, another client publishes 2 QoS 1 messages
    {
        MqttClientGuard pub;
        mqtt_v311_connect(pub, unique_name("cpp-persist-pub"), true);
        for (const char* p_raw : {"offline-msg-1", "offline-msg-2"}) {
            const std::string p(p_raw);
            MQTTClient_deliveryToken tok = 0;
            require(MQTTClient_publish(pub.client, topic.c_str(),
                                       static_cast<int>(p.size()), p.data(), 1, 0, &tok) == MQTTCLIENT_SUCCESS,
                    "offline publish failed");
            require(MQTTClient_waitForCompletion(pub.client, tok, 5000) == MQTTCLIENT_SUCCESS,
                    "offline publish completion failed");
        }
    }

    // 3. Reconnect with same clientId & cleansession=0 (NO re-subscribe) -> receive buffered msgs
    {
        int session_present = 0;
        MqttClientGuard cli;
        mqtt_v311_connect(cli, cid, false, "guest", "guest", nullptr, &session_present);
        require(session_present == 1,
                "expected CONNACK sessionPresent=1 for persistent session, got " +
                    std::to_string(session_present));

        auto m1 = mqtt_receive_one(cli.client, 3000);
        auto m2 = mqtt_receive_one(cli.client, 3000);
        require(m1.has_value() && m1->payload == "offline-msg-1",
                "offline buffered msg #1 mismatch");
        require(m2.has_value() && m2->payload == "offline-msg-2",
                "offline buffered msg #2 mismatch");
    }

    // 4. Clean up persistent session state
    {
        MqttClientGuard cleanup;
        mqtt_v311_connect(cleanup, cid, true);
    }
}

void test_mqtt_bidirectional_cross_protocol_amqp091() {
    const std::string tag = unique_name("xp");
    // Replace dots in tag with dashes so MQTT '/' <-> AMQP '.' mapping is unambiguous
    std::string clean_tag = tag;
    for (char& c : clean_tag) {
        if (c == '.') c = '-';
    }

    AmqpConn amqp;
    amqp.open_channel(1);
    const std::string amqp_q = "cpp.mqtt2amqp." + clean_tag;
    amqp.declare_queue(1, amqp_q);
    amqp.bind_queue(1, amqp_q, "amq.topic", "cpp.xproto." + clean_tag + ".#");

    MqttClientGuard mqtt;
    mqtt_v311_connect(mqtt, "cpp-xproto-" + clean_tag);
    const std::string mqtt_sub_filter = "cpp/xproto/" + clean_tag + "/cmd/+";
    require(MQTTClient_subscribe(mqtt.client, mqtt_sub_filter.c_str(), 1) == MQTTCLIENT_SUCCESS,
            "MQTT cross-protocol subscribe failed");

    // Direction 1: MQTT -> AMQP 0-9-1
    {
        const std::string mqtt_pub_topic = "cpp/xproto/" + clean_tag + "/sensor/t1";
        const std::string payload = "from-paho-mqtt-to-amqp091";
        MQTTClient_deliveryToken tok = 0;
        require(MQTTClient_publish(mqtt.client, mqtt_pub_topic.c_str(),
                                   static_cast<int>(payload.size()), payload.data(),
                                   1, 0, &tok) == MQTTCLIENT_SUCCESS,
                "MQTT->AMQP publish failed");
        require(MQTTClient_waitForCompletion(mqtt.client, tok, 5000) == MQTTCLIENT_SUCCESS,
                "MQTT->AMQP waitForCompletion failed");

        std::optional<AmqpGotMessage> got;
        for (int i = 0; i < 30; ++i) {
            got = amqp.basic_get(1, amqp_q, true);
            if (got.has_value()) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
        }
        require(got.has_value(), "AMQP 0-9-1 did not receive MQTT message via amq.topic");
        require(got->body == payload, "MQTT->AMQP payload mismatch: " + got->body);
        require(got->routing_key == "cpp.xproto." + clean_tag + ".sensor.t1",
                "MQTT->AMQP routing_key translation mismatch: " + got->routing_key);
    }

    // Direction 2: AMQP 0-9-1 -> MQTT
    {
        const std::string rk = "cpp.xproto." + clean_tag + ".cmd.reboot";
        const std::string payload = "from-librabbitmq-to-paho-mqtt";
        amqp.publish(1, "amq.topic", rk, payload);

        auto got = mqtt_receive_one(mqtt.client, 3000);
        require(got.has_value(), "MQTT did not receive AMQP 0-9-1 message via amq.topic");
        require(got->topic == "cpp/xproto/" + clean_tag + "/cmd/reboot",
                "AMQP->MQTT topic translation mismatch: " + got->topic);
        require(got->payload == payload, "AMQP->MQTT payload mismatch: " + got->payload);
    }

    amqp.close_channel(1);
}

void test_mqtt_invalid_credentials_rejected() {
    // 1. MQTT 3.1.1 invalid credentials -> CONNACK return code 4 (Bad user/pass) or 5 (Not authorized)
    {
        MQTTClient cli = nullptr;
        MQTTClient_createOptions copts = MQTTClient_createOptions_initializer;
        copts.MQTTVersion = MQTTVERSION_3_1_1;
        require(MQTTClient_createWithOptions(&cli, mqtt_uri().c_str(),
                                             unique_name("cpp-bad311").c_str(),
                                             MQTTCLIENT_PERSISTENCE_NONE, nullptr, &copts) == MQTTCLIENT_SUCCESS,
                "create v3.1.1 bad-auth client failed");
        MQTTClient_connectOptions opts = MQTTClient_connectOptions_initializer;
        opts.MQTTVersion = MQTTVERSION_3_1_1;
        opts.cleansession = 1;
        opts.username = "guest";
        opts.password = "wrong-mqtt-pass";
        int rc = MQTTClient_connect(cli, &opts);
        MQTTClient_destroy(&cli);
        require(rc == 4 || rc == 5,
                "MQTT 3.1.1 bad creds expected CONNACK 4 or 5, got rc=" + std::to_string(rc));
    }

    // 2. MQTT 5.0 invalid credentials -> CONNACK 134 (BAD_USER_NAME_OR_PASSWORD) or 135 (NOT_AUTHORIZED)
    {
        MQTTClient cli = nullptr;
        MQTTClient_createOptions copts = MQTTClient_createOptions_initializer;
        copts.MQTTVersion = MQTTVERSION_5;
        require(MQTTClient_createWithOptions(&cli, mqtt_uri().c_str(),
                                             unique_name("cpp-bad5").c_str(),
                                             MQTTCLIENT_PERSISTENCE_NONE, nullptr, &copts) == MQTTCLIENT_SUCCESS,
                "create v5.0 bad-auth client failed");
        MQTTClient_connectOptions opts = MQTTClient_connectOptions_initializer5;
        opts.MQTTVersion = MQTTVERSION_5;
        opts.cleanstart = 1;
        opts.username = "guest";
        opts.password = "wrong-mqtt-pass";
        MQTTResponse resp = MQTTClient_connect5(cli, &opts, nullptr, nullptr);
        int reason = resp.reasonCode;
        MQTTResponse_free(resp);
        MQTTClient_destroy(&cli);
        require(reason == MQTTREASONCODE_BAD_USER_NAME_OR_PASSWORD ||
                reason == MQTTREASONCODE_NOT_AUTHORIZED,
                "MQTT 5.0 bad creds expected reasonCode 134 or 135, got " + std::to_string(reason));
    }
}

}  // namespace

void register_mqtt_tests(std::vector<TestCase>& out) {
    out.push_back({"MQTT", "mqtt311_qos0_qos1_qos2_and_wildcards", test_mqtt311_qos_and_wildcards});
    out.push_back({"MQTT", "mqtt50_qos_user_properties_response_topic_and_correlation_data", test_mqtt50_qos_and_properties});
    out.push_back({"MQTT", "mqtt_retained_set_overwrite_and_clear", test_mqtt_retained_set_overwrite_and_clear});
    out.push_back({"MQTT", "mqtt_lwt_abrupt_drop_vs_clean_disconnect", test_mqtt_lwt_abrupt_drop_vs_clean_disconnect});
    out.push_back({"MQTT", "mqtt_persistent_session_offline_qos1_buffering", test_mqtt_persistent_session_offline_qos1_buffering});
    out.push_back({"MQTT", "mqtt_bidirectional_cross_protocol_amqp091", test_mqtt_bidirectional_cross_protocol_amqp091});
    out.push_back({"MQTT", "mqtt_invalid_credentials_rejected_v311_and_v50", test_mqtt_invalid_credentials_rejected});
}

}  // namespace compat
