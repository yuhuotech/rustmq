#include "test_common.hpp"

#include <curl/curl.h>

#include <chrono>
#include <iostream>
#include <map>
#include <string>
#include <vector>

int main(int argc, char** argv) {
    curl_global_init(CURL_GLOBAL_DEFAULT);

    std::vector<compat::TestCase> all_cases;
    compat::register_amqp091_tests(all_cases);
    compat::register_amqp10_tests(all_cases);
    compat::register_mqtt_tests(all_cases);
    compat::register_stomp_tests(all_cases);
    compat::register_management_tests(all_cases);

    std::string filter = (argc > 1 && argv[1]) ? std::string(argv[1]) : std::string{};
    std::vector<compat::TestCase> cases;
    for (auto& tc : all_cases) {
        if (filter.empty() || tc.name.find(filter) != std::string::npos ||
            tc.protocol.find(filter) != std::string::npos) {
            cases.push_back(std::move(tc));
        }
    }

    std::cout << "=== RustMQ C/C++ Official SDK Compatibility Suite (" << cases.size()
              << " test cases) ===\n"
              << "  AMQP=" << compat::rustmq_host() << ":" << compat::rustmq_amqp_port()
              << " MQTT=" << compat::rustmq_host() << ":" << compat::rustmq_mqtt_port()
              << " STOMP=" << compat::rustmq_host() << ":" << compat::rustmq_stomp_port()
              << " MGMT=" << compat::rustmq_mgmt_addr() << "\n";

    size_t passed = 0;
    size_t failed = 0;
    std::map<std::string, std::pair<size_t, size_t>> proto_stats;  // proto -> {pass, fail}
    std::vector<std::string> failures;

    const auto suite_start = std::chrono::steady_clock::now();

    for (size_t i = 0; i < cases.size(); ++i) {
        const auto& tc = cases[i];
        const auto t0 = std::chrono::steady_clock::now();
        try {
            tc.fn();
            const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            std::cout << "[PASS] [" << (i + 1) << "/" << cases.size() << "] (" << tc.protocol
                      << ") " << tc.name << " (" << ms << " ms)\n"
                      << std::flush;
            passed++;
            proto_stats[tc.protocol].first++;
        } catch (const std::exception& e) {
            const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            std::cerr << "[FAIL] [" << (i + 1) << "/" << cases.size() << "] (" << tc.protocol
                      << ") " << tc.name << " (" << ms << " ms): " << e.what() << "\n"
                      << std::flush;
            failed++;
            proto_stats[tc.protocol].second++;
            failures.push_back(tc.protocol + " :: " + tc.name + " -> " + e.what());
        }
    }

    const auto total_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - suite_start)
                              .count();

    std::cout << "\n--- Summary by Protocol (" << total_ms << " ms total) ---\n";
    for (const auto& [proto, st] : proto_stats) {
        std::cout << "  " << proto << ": " << st.first << "/" << (st.first + st.second)
                  << " passed\n";
    }

    curl_global_cleanup();

    if (failed > 0) {
        std::cerr << "\n" << failed << "/" << cases.size()
                  << " C/C++ COMPAT TEST CASES FAILED:\n";
        for (const auto& f : failures) {
            std::cerr << "  - " << f << "\n";
        }
        return 1;
    }

    std::cout << "\nALL " << passed << "/" << cases.size()
              << " C/C++ COMPAT TEST CASES PASSED!\n";
    return 0;
}
