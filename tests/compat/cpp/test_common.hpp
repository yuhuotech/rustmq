#pragma once

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

namespace compat {

struct TestCase {
    std::string protocol;
    std::string name;
    std::function<void()> fn;
};

inline std::string env_or(const char* key, const char* fallback) {
    const char* v = std::getenv(key);
    return (v && *v) ? std::string(v) : std::string(fallback);
}

inline int env_int_or(const char* key, int fallback) {
    const char* v = std::getenv(key);
    return (v && *v) ? std::atoi(v) : fallback;
}

inline std::string rustmq_host() {
    return env_or("RUSTMQ_HOST", "127.0.0.1");
}

inline int rustmq_amqp_port() {
    return env_int_or("RUSTMQ_AMQP_PORT", 25672);
}

inline int rustmq_mqtt_port() {
    return env_int_or("RUSTMQ_MQTT_PORT", 21883);
}

inline int rustmq_stomp_port() {
    return env_int_or("RUSTMQ_STOMP_PORT", 26161);
}

inline std::string rustmq_mgmt_addr() {
    return env_or("RUSTMQ_MGMT_ADDR", "127.0.0.1:25673");
}

inline void require(bool cond, const std::string& msg) {
    if (!cond) {
        throw std::runtime_error(msg);
    }
}

inline std::string unique_name(const std::string& prefix) {
    static std::atomic<uint64_t> counter{0};
    static const uint64_t run_tag = static_cast<uint64_t>(
        std::chrono::steady_clock::now().time_since_epoch().count() & 0xFFFFF) ^
        (static_cast<uint64_t>(::getpid()) << 4);
    uint64_t id = counter.fetch_add(1, std::memory_order_relaxed) + 1;
    std::ostringstream oss;
    oss << prefix << "." << std::hex << run_tag << std::dec << "." << id;
    return oss.str();
}

// Protocol registration entry points implemented in each module.
void register_amqp091_tests(std::vector<TestCase>& out);
void register_amqp10_tests(std::vector<TestCase>& out);
void register_mqtt_tests(std::vector<TestCase>& out);
void register_stomp_tests(std::vector<TestCase>& out);
void register_management_tests(std::vector<TestCase>& out);

}  // namespace compat
