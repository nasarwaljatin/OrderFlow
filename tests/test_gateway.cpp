// End-to-end tests: real TCP sockets against a running Gateway.
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <thread>
#include <vector>

#include "gateway.hpp"

using namespace orderflow;

namespace {

class TcpClient {
public:
    // rcvbuf > 0 shrinks the socket's receive buffer, so the server's
    // write buffer fills sooner when this client doesn't read. Keep it above
    // the loopback segment size (~64 KiB): smaller windows stall on
    // delayed-ACK timers and make bulk reads very slow.
    explicit TcpClient(std::uint16_t port, int rcvbuf = 0) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (rcvbuf > 0) ::setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof rcvbuf);
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons(port);
        ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
        connected_ = ::connect(fd_, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0;
    }
    ~TcpClient() { ::close(fd_); }

    bool connected() const { return connected_; }

    void send(const Command& c) { ASSERT_EQ(::send(fd_, &c, sizeof c, 0), static_cast<ssize_t>(sizeof c)); }

    // Blocking send of a whole buffer. Safe to call from a second thread while
    // another thread is in read(): it touches only the socket.
    bool send_all(const void* data, std::size_t len) {
        const char* p = static_cast<const char*>(data);
        while (len > 0) {
            const ssize_t n = ::send(fd_, p, len, MSG_NOSIGNAL);
            if (n <= 0) return false;
            p += n;
            len -= static_cast<std::size_t>(n);
        }
        return true;
    }

    // Unblocks a send_all() stuck on a server that stopped reading.
    void shutdown() { ::shutdown(fd_, SHUT_RDWR); }

    // Reads and discards everything until the server closes the connection.
    // Returns false if it is still open after timeout_ms without data.
    bool drain_until_closed(int timeout_ms = 3000) {
        char tmp[64 * 1024];
        for (;;) {
            pollfd p{fd_, POLLIN, 0};
            if (::poll(&p, 1, timeout_ms) <= 0) return false;
            const ssize_t got = ::recv(fd_, tmp, sizeof tmp, 0);
            if (got == 0) return true;                             // orderly close
            if (got < 0) return errno != EAGAIN && errno != EINTR;  // reset
        }
    }

    // Reads exactly `n` events (or fewer on timeout).
    std::vector<Event> read(std::size_t n, int timeout_ms = 2000) {
        std::vector<Event> out;
        while (out.size() < n) {
            pollfd p{fd_, POLLIN, 0};
            if (::poll(&p, 1, timeout_ms) <= 0) break;
            char tmp[4096];
            const ssize_t got = ::recv(fd_, tmp, sizeof tmp, 0);
            if (got <= 0) break;
            buf_.insert(buf_.end(), tmp, tmp + got);
            while (buf_.size() >= sizeof(Event)) {
                Event e;
                std::memcpy(&e, buf_.data(), sizeof e);
                buf_.erase(buf_.begin(), buf_.begin() + sizeof(Event));
                out.push_back(e);
            }
        }
        return out;
    }

private:
    int fd_{-1};
    bool connected_{false};
    std::vector<char> buf_;
};

class GatewayTest : public ::testing::Test {
protected:
    void SetUp() override {
        GatewayConfig cfg;
        cfg.port = 0;  // ephemeral port: tests can run in parallel
        cfg.num_symbols = 2;
        cfg.max_orders = 1024;
        cfg.ring_capacity = 1024;
        gw_ = std::make_unique<Gateway>(cfg);
        gw_->start();
    }
    void TearDown() override { gw_->stop(); }
    std::unique_ptr<Gateway> gw_;
};

}  // namespace

TEST_F(GatewayTest, BindsToEphemeralPort) { EXPECT_GT(gw_->port(), 0); }

TEST_F(GatewayTest, NewOrderIsAcknowledged) {
    TcpClient c(gw_->port());
    ASSERT_TRUE(c.connected());
    c.send(Command::limit(0, 1, Side::Buy, 100, 10));
    const auto ev = c.read(1);
    ASSERT_EQ(ev.size(), 1u);
    EXPECT_EQ(ev[0].type, EventType::Accepted);
    EXPECT_EQ(ev[0].id, 1u);
}

TEST_F(GatewayTest, BothCounterpartiesReceiveTheTrade) {
    TcpClient maker(gw_->port()), taker(gw_->port());
    maker.send(Command::limit(0, 1, Side::Sell, 100, 5));
    ASSERT_EQ(maker.read(1).size(), 1u);  // Accepted

    taker.send(Command::limit(0, 2, Side::Buy, 100, 5));
    const auto t = taker.read(2);  // Accepted + Trade
    ASSERT_EQ(t.size(), 2u);
    EXPECT_EQ(t[1].type, EventType::Trade);
    EXPECT_EQ(t[1].maker_id, 1u);

    const auto m = maker.read(1);  // Trade
    ASSERT_EQ(m.size(), 1u);
    EXPECT_EQ(m[0].type, EventType::Trade);
    EXPECT_EQ(m[0].qty, 5u);
}

TEST_F(GatewayTest, ClientCannotCancelSomeoneElsesOrder) {
    TcpClient owner(gw_->port()), attacker(gw_->port());
    owner.send(Command::limit(0, 7, Side::Buy, 100, 5));
    ASSERT_EQ(owner.read(1).size(), 1u);

    attacker.send(Command::cancel(0, 7));
    const auto ev = attacker.read(1);
    ASSERT_EQ(ev.size(), 1u);
    EXPECT_EQ(ev[0].type, EventType::Rejected);
    EXPECT_EQ(ev[0].reason, Reason::UnknownOrder);

    owner.send(Command::cancel(0, 7));  // the real owner can
    const auto ok = owner.read(1);
    ASSERT_EQ(ok.size(), 1u);
    EXPECT_EQ(ok[0].type, EventType::Cancelled);
}

TEST_F(GatewayTest, HandlesCommandsSplitAcrossTcpWrites) {
    const auto cmd = Command::limit(1, 3, Side::Sell, 200, 1);
    const char* p = reinterpret_cast<const char*>(&cmd);
    // Send the 32-byte frame in two pieces; the gateway must reassemble it.
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(gw_->port());
    ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    ASSERT_EQ(::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a), 0);
    ASSERT_EQ(::send(fd, p, 10, 0), 10);
    usleep(20'000);
    ASSERT_EQ(::send(fd, p + 10, sizeof cmd - 10, 0), static_cast<ssize_t>(sizeof cmd - 10));
    pollfd pf{fd, POLLIN, 0};
    ASSERT_GT(::poll(&pf, 1, 2000), 0);
    Event e;
    ASSERT_EQ(::recv(fd, &e, sizeof e, MSG_WAITALL), static_cast<ssize_t>(sizeof e));
    EXPECT_EQ(e.type, EventType::Accepted);
    EXPECT_EQ(e.id, 3u);
    ::close(fd);
}

TEST_F(GatewayTest, ManyOrdersPipelined) {
    TcpClient c(gw_->port());
    constexpr int kN = 500;
    for (int i = 1; i <= kN; ++i) c.send(Command::limit(0, static_cast<OrderId>(i), Side::Buy, 100, 1));
    const auto ev = c.read(kN);
    ASSERT_EQ(ev.size(), static_cast<std::size_t>(kN));
    for (int i = 0; i < kN; ++i) EXPECT_EQ(ev[static_cast<std::size_t>(i)].id, static_cast<OrderId>(i + 1));
}

// Regression test. A client that sends far more Commands than both rings can
// hold, without reading any replies, used to stall the gateway for good: the
// network thread waited for room in the full inbound ring while the engine
// thread waited for room in the full outbound ring, which only the network
// thread drains. Tiny rings make a 20k-command burst overflow both many times.
TEST(GatewayBackpressure, BurstLargerThanBothRingsDoesNotStall) {
    GatewayConfig cfg;
    cfg.port = 0;
    cfg.num_symbols = 1;
    cfg.max_orders = 1024;
    cfg.ring_capacity = 64;
    Gateway gw(cfg);
    gw.start();

    // IOC buys on an empty book: each one gives exactly two events
    // (Accepted, then Cancelled with IocRemainder) and never rests.
    constexpr std::size_t kN = 20'000;
    std::vector<Command> burst;
    burst.reserve(kN);
    for (std::size_t i = 0; i < kN; ++i)
        burst.push_back(Command::new_order(0, i + 1, Side::Buy, OrderType::IOC, 100, 1));

    TcpClient c(gw.port());
    ASSERT_TRUE(c.connected());
    // Send from a second thread so a stalled server cannot block the test itself.
    bool sent_ok = false;
    std::thread sender([&] { sent_ok = c.send_all(burst.data(), burst.size() * sizeof(Command)); });

    const auto ev = c.read(2 * kN);
    c.shutdown();  // frees the sender if the server stopped reading
    sender.join();
    gw.stop();

    EXPECT_TRUE(sent_ok);
    ASSERT_EQ(ev.size(), 2 * kN) << "gateway stalled after " << ev.size() << " events";
    for (std::size_t i = 0; i < kN; ++i) {
        const Event& acc = ev[2 * i];
        const Event& cxl = ev[2 * i + 1];
        ASSERT_EQ(acc.type, EventType::Accepted);
        ASSERT_EQ(acc.id, i + 1);
        ASSERT_EQ(cxl.type, EventType::Cancelled);
        ASSERT_EQ(cxl.reason, Reason::IocRemainder);
        ASSERT_EQ(cxl.id, i + 1);
    }
}

TEST(GatewayConfigValidation, RejectsOutOfRangeSettings) {
    // Builds (but doesn't start) a gateway from a valid base config plus one change.
    const auto build = [](auto change) {
        GatewayConfig cfg;
        cfg.port = 0;
        cfg.max_orders = 16;
        change(cfg);
        Gateway gw(cfg);
    };
    EXPECT_THROW(build([](GatewayConfig& c) { c.ring_capacity = 1000; }), std::invalid_argument);
    EXPECT_THROW(build([](GatewayConfig& c) { c.ring_capacity = 1; }), std::invalid_argument);
    EXPECT_THROW(build([](GatewayConfig& c) { c.num_symbols = 0; }), std::invalid_argument);
    EXPECT_THROW(build([](GatewayConfig& c) { c.num_symbols = 65537; }), std::invalid_argument);
    EXPECT_THROW(build([](GatewayConfig& c) { c.max_orders = 0; }), std::invalid_argument);
    EXPECT_THROW(build([](GatewayConfig& c) { c.max_write_buffer = 1024; }), std::invalid_argument);

    EXPECT_NO_THROW(build([](GatewayConfig& c) { c.num_symbols = 65536; }));
    EXPECT_NO_THROW(build([](GatewayConfig& c) { c.ring_capacity = 2; }));
}

// A client that pipelines a large burst and doesn't read must be slowed down
// (the gateway stops reading its commands) rather than disconnected. The
// burst's replies (~9.6 MB) far exceed the 1 MiB write limit plus the kernel's
// socket buffers, so without the read pause this client would be dropped.
TEST(GatewayBackpressure, ClientThatReadsLateIsSlowedNotDropped) {
    GatewayConfig cfg;
    cfg.port = 0;
    cfg.num_symbols = 1;
    cfg.max_orders = 1024;
    cfg.ring_capacity = 64;
    cfg.max_write_buffer = 1u << 20;
    Gateway gw(cfg);
    gw.start();

    constexpr std::size_t kN = 150'000;  // IOC on an empty book: 2 events each
    std::vector<Command> burst;
    burst.reserve(kN);
    for (std::size_t i = 0; i < kN; ++i)
        burst.push_back(Command::new_order(0, i + 1, Side::Buy, OrderType::IOC, 100, 1));

    TcpClient c(gw.port(), 64 * 1024);
    ASSERT_TRUE(c.connected());
    bool sent_ok = false;
    std::thread sender([&] { sent_ok = c.send_all(burst.data(), burst.size() * sizeof(Command)); });
    std::this_thread::sleep_for(std::chrono::milliseconds(500));  // don't read yet

    const auto ev = c.read(2 * kN);
    c.shutdown();
    sender.join();
    gw.stop();

    EXPECT_TRUE(sent_ok);
    EXPECT_EQ(gw.stats().slow_consumer_disconnects.load(), 0u);
    ASSERT_EQ(ev.size(), 2 * kN);
    for (std::size_t i = 0; i < kN; ++i) {
        ASSERT_EQ(ev[2 * i].type, EventType::Accepted);
        ASSERT_EQ(ev[2 * i].id, i + 1);
        ASSERT_EQ(ev[2 * i + 1].type, EventType::Cancelled);
        ASSERT_EQ(ev[2 * i + 1].id, i + 1);
    }
}

// Fills on a client's resting orders are caused by other clients, so the
// gateway can't slow them down. A maker that stops reading while ~9.6 MB of
// fills pile up must be disconnected, and the taker must be unaffected.
TEST(GatewayBackpressure, SlowConsumerIsDisconnected) {
    GatewayConfig cfg;
    cfg.port = 0;
    cfg.num_symbols = 1;
    cfg.max_orders = 1u << 19;
    cfg.ring_capacity = 1024;
    cfg.max_write_buffer = 1u << 20;
    Gateway gw(cfg);
    gw.start();

    constexpr std::size_t kMakerOrders = 300'000;
    constexpr std::size_t kTakerQty = 1'000;
    constexpr std::size_t kRounds = kMakerOrders / kTakerQty;

    // 1. The maker rests 300k one-lot asks, reading every acknowledgement.
    TcpClient maker(gw.port(), 64 * 1024);
    ASSERT_TRUE(maker.connected());
    std::vector<Command> asks;
    asks.reserve(kMakerOrders);
    for (std::size_t i = 0; i < kMakerOrders; ++i)
        asks.push_back(Command::limit(0, i + 1, Side::Sell, 100, 1));
    bool maker_sent = false;
    std::thread maker_sender(
        [&] { maker_sent = maker.send_all(asks.data(), asks.size() * sizeof(Command)); });
    const auto acks = maker.read(kMakerOrders);
    maker_sender.join();
    ASSERT_TRUE(maker_sent);
    ASSERT_EQ(acks.size(), kMakerOrders);

    // 2. The maker stops reading. The taker lifts every ask, 1,000 at a time,
    //    reading its own Accepted + 1,000 Trades after each order.
    TcpClient taker(gw.port());
    ASSERT_TRUE(taker.connected());
    for (std::size_t r = 0; r < kRounds; ++r) {
        const OrderId id = kMakerOrders + 1 + r;
        taker.send(Command::new_order(0, id, Side::Buy, OrderType::IOC, 100,
                                      static_cast<Qty>(kTakerQty)));
        const auto ev = taker.read(kTakerQty + 1);
        ASSERT_EQ(ev.size(), kTakerQty + 1) << "taker starved in round " << r;
        ASSERT_EQ(ev.front().type, EventType::Accepted);
        ASSERT_EQ(ev.back().type, EventType::Trade);
    }

    // 3. The gateway dropped the maker, and only the maker.
    EXPECT_EQ(gw.stats().slow_consumer_disconnects.load(), 1u);
    EXPECT_TRUE(maker.drain_until_closed());
    gw.stop();
}
