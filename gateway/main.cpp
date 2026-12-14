// orderflow_server: run the matching engine behind a TCP gateway.
//
//   ./orderflow_server --port 9000 --symbols 4 --max-orders 1048576
//                      --journal orders.ofj [--busy-spin]
//
// Exit codes: 0 clean shutdown, 1 startup failure (e.g. port in use),
// 2 bad command line.

#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

#include "gateway.hpp"

namespace {
volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }

void usage() {
    std::puts(
        "usage: orderflow_server [--port N] [--symbols N] [--max-orders N]\n"
        "                        [--ring N] [--max-write-buffer BYTES]\n"
        "                        [--journal PATH] [--busy-spin]");
}

// Parses a whole decimal number; exits with a usage error on anything else.
unsigned long long parse_number(const char* flag, const char* text) {
    char* end = nullptr;
    errno = 0;
    const unsigned long long v = std::strtoull(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || text[0] == '-') {
        std::fprintf(stderr, "orderflow_server: %s expects a non-negative integer, got '%s'\n", flag, text);
        std::exit(2);
    }
    return v;
}
}  // namespace

int main(int argc, char** argv) {
    orderflow::GatewayConfig cfg;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto val = [&]() -> const char* {
            if (i + 1 >= argc) {
                usage();
                std::exit(2);
            }
            return argv[++i];
        };
        if (a == "--port") {
            const auto port = parse_number("--port", val());
            if (port > 65535) {
                std::fprintf(stderr, "orderflow_server: --port must be at most 65535\n");
                return 2;
            }
            cfg.port = static_cast<std::uint16_t>(port);
        } else if (a == "--symbols") cfg.num_symbols = parse_number("--symbols", val());
        else if (a == "--max-orders") cfg.max_orders = parse_number("--max-orders", val());
        else if (a == "--ring") cfg.ring_capacity = parse_number("--ring", val());
        else if (a == "--max-write-buffer") cfg.max_write_buffer = parse_number("--max-write-buffer", val());
        else if (a == "--journal") cfg.journal_path = val();
        else if (a == "--busy-spin") cfg.busy_spin = true;
        else {
            usage();
            return a == "--help" || a == "-h" ? 0 : 2;
        }
    }

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    std::unique_ptr<orderflow::Gateway> gw;
    try {
        gw = std::make_unique<orderflow::Gateway>(cfg);
    } catch (const std::invalid_argument& e) {
        std::fprintf(stderr, "orderflow_server: %s\n", e.what());
        usage();
        return 2;
    }
    try {
        gw->start();
    } catch (const std::exception& e) {
        std::fprintf(stderr, "failed to start: %s\n", e.what());
        return 1;
    }
    std::printf("OrderFlow listening on port %u (%zu symbols, %zu max resting orders%s)\n",
                gw->port(), cfg.num_symbols, cfg.max_orders,
                cfg.journal_path.empty() ? "" : (", journal " + cfg.journal_path).c_str());
    std::fflush(stdout);

    while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));

    gw->stop();
    const auto& s = gw->stats();
    std::printf("\nshutdown: %llu commands, %llu events, %llu connections, %llu cancels rejected at gateway (unknown or not owned), %llu slow consumers disconnected\n",
                static_cast<unsigned long long>(s.commands_in.load()),
                static_cast<unsigned long long>(s.events_out.load()),
                static_cast<unsigned long long>(s.connections.load()),
                static_cast<unsigned long long>(s.ownership_rejects.load()),
                static_cast<unsigned long long>(s.slow_consumer_disconnects.load()));
    return 0;
}
