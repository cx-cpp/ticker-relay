// A market data relay: one upstream feed, re-broadcast to every WebSocket client at /ticker.
//
//   relay --source upbit                      live Upbit KRW tickers
//   relay --source synthetic --rate 1000      Upbit-shaped tickers made up here, for load tests
//
// Every server thread keeps its own list of clients. The feed hands each batch of messages to every thread once,
// and each thread writes them to its own clients, so no work is done per client across threads.
#include <ieum/itda.hpp>
#include <ieum/itda/tls.hpp>
#include <sys/resource.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace itda = ieum::itda;
namespace http = ieum::itda::http;
using namespace std::chrono_literals;

using Batch = std::shared_ptr<const std::vector<std::string>>;

// A server thread that falls behind gets no more batches until it catches up: memory stays bounded, and the
// batches it missed are counted as skipped.
constexpr int max_pending_batches = 50; // 50 ms of a synthetic feed

struct Thread {
    itda::EventLoop::Remote remote;
    std::shared_ptr<std::atomic<int>> pending = std::make_shared<std::atomic<int>>(0); // batches handed over, not yet written
};

// What every thread shares: how to reach each server thread, and counters.
struct Hub {
    std::mutex mutex;
    std::vector<Thread> threads; // one per server thread that has had a client
    long rate = 0, server_threads = 0; // of the settings, for /stats
    std::atomic<long> clients{0};
    std::atomic<long> messages{0};   // from the feed
    std::atomic<long> deliveries{0}; // messages queued to clients
    std::atomic<long> skipped{0};    // messages not handed to a server thread that was behind

    void join(itda::EventLoop::Remote remote) {
        const std::lock_guard lock(mutex);
        threads.push_back({std::move(remote)});
    }
    void broadcast(Batch batch);
};

// The clients of the server thread this runs on.
struct Local {
    std::vector<http::WebSocket> clients;
    bool joined = false;
};
thread_local Local local;

void fan_out(Hub &hub, const std::vector<std::string> &batch) {
    long queued = 0;
    for (const auto &text : batch)
        for (auto &client : local.clients) queued += client.post(text); // on its own thread: queued at once
    hub.deliveries.fetch_add(queued, std::memory_order_relaxed);
}

void Hub::broadcast(Batch batch) {
    const auto size = static_cast<long>(batch->size());
    messages.fetch_add(size, std::memory_order_relaxed);
    const std::lock_guard lock(mutex);
    for (auto &thread : threads) {
        if (thread.pending->load(std::memory_order_relaxed) >= max_pending_batches) {
            skipped.fetch_add(size, std::memory_order_relaxed);
            continue;
        }
        thread.pending->fetch_add(1, std::memory_order_relaxed);
        thread.remote.call([this, batch, pending = thread.pending] {
            fan_out(*this, *batch);
            pending->fetch_sub(1, std::memory_order_relaxed);
        });
    }
}

itda::Async<> subscriber(http::WebSocket ws, std::shared_ptr<Hub> hub) {
    if (!local.joined) {
        hub->join(itda::EventLoop::current().remote());
        local.joined = true;
    }
    local.clients.push_back(ws);
    hub->clients.fetch_add(1, std::memory_order_relaxed);
    while (co_await ws.receive()) {} // clients only listen; this ends when the connection does
    std::erase(local.clients, ws);
    hub->clients.fetch_sub(1, std::memory_order_relaxed);
}

// CPU time of this process so far, and its resident memory: the load client may be on another machine.
long cpu_ms() {
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    return (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1000 + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000;
}

long rss_kib() {
    std::ifstream file("/proc/self/status");
    for (std::string line; std::getline(file, line);)
        if (line.starts_with("VmRSS:")) return std::stol(line.substr(6));
    return 0;
}

http::Response stats(std::shared_ptr<Hub> hub) {
    return http::Response::json(itda::Json{{"clients", hub->clients.load()}, {"messages", hub->messages.load()}, {"deliveries", hub->deliveries.load()}, {"skipped", hub->skipped.load()},
                                           {"rate", hub->rate}, {"threads", hub->server_threads}, {"cpu_ms", cpu_ms()}, {"rss_kib", rss_kib()}});
}

std::int64_t now_ns() { return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// This machine's clock, so a load client on another one can work out the difference between the two.
http::Response time_now() { return http::Response::json(itda::Json{{"ns", now_ns()}}); }

// Feeds ---------------------------------------------------------------------------------------------------------

// An Upbit ticker as the exchange sends it (about 700 bytes), led by the time the relay sent it, so a client on
// the same machine can measure the delay: steady_clock is the same clock in every process.
std::string synthetic_ticker(int market, std::int64_t sent_ns) {
    char text[1024];
    const int n = std::snprintf(text, sizeof text,
        R"({"relay_ns":%lld,"type":"ticker","code":"KRW-M%03d","opening_price":60769000.0,"high_price":61120000.0,"low_price":60400000.0,)"
        R"("trade_price":60689000.0,"prev_closing_price":60769000.0,"acc_trade_price":28366938638.1354,"change":"FALL","change_price":80000.0,)"
        R"("signed_change_price":-80000.0,"change_rate":0.0013164607,"signed_change_rate":-0.0013164607,"ask_bid":"BID","trade_volume":0.00123,)"
        R"("acc_trade_volume":467.12345678,"trade_date":"20261218","trade_time":"044053","trade_timestamp":1797569028171,)"
        R"("acc_ask_volume":231.123,"acc_bid_volume":236.0004,"highest_52_week_price":163325000.0,"highest_52_week_date":"2025-10-09",)"
        R"("lowest_52_week_price":58000000.0,"lowest_52_week_date":"2026-11-21","market_state":"ACTIVE","is_trading_suspended":false,)"
        R"("delisting_date":null,"market_warning":"NONE","timestamp":1797569028208,"acc_trade_price_24h":137812556898.1469,)"
        R"("acc_trade_volume_24h":2270.68443152,"stream_type":"REALTIME"})",
        static_cast<long long>(sent_ns), market);
    return std::string(text, static_cast<std::size_t>(n));
}

// rate messages a second, handed over every millisecond.
itda::Async<> synthetic_feed(std::shared_ptr<Hub> hub, long rate, int markets) {
    const auto start = std::chrono::steady_clock::now();
    long sent = 0;
    while (true) {
        co_await itda::sleep_for(1ms);
        const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        const long due = static_cast<long>(elapsed * static_cast<double>(rate)) - sent;
        if (due <= 0) continue;
        auto batch = std::make_shared<std::vector<std::string>>();
        batch->reserve(static_cast<std::size_t>(due));
        const auto stamp = now_ns();
        for (long i = 0; i < due; ++i) batch->push_back(synthetic_ticker(static_cast<int>((sent + i) % markets), stamp));
        sent += due;
        hub->broadcast(std::move(batch));
    }
}

// Every KRW market on Upbit, relayed as received. Reconnects a second after the connection ends.
itda::Async<> upbit_feed(std::shared_ptr<Hub> hub) {
    http::Client upbit({.timeout = 5s, .max_response_body = 4 * 1024 * 1024});
    const auto markets = itda::Json::parse((co_await upbit.get("https://api.upbit.com/v1/market/all")).body);
    std::string codes;
    for (const auto &market : markets.items())
        if (const auto code = market["market"].as_string(); code.starts_with("KRW-")) codes += (codes.empty() ? "\"" : ",\"") + code + "\"";
    const std::string subscribe = R"([{"ticket":"ticker-relay"},{"type":"ticker","codes":[)" + codes + "]}]";
    while (true) {
        try {
            auto ws = co_await http::connect_websocket("wss://api.upbit.com/websocket/v1");
            co_await ws.send(subscribe);
            std::fprintf(stderr, "upbit: connected\n");
            while (auto message = co_await ws.receive()) hub->broadcast(std::make_shared<const std::vector<std::string>>(1, std::move(*message)));
        } catch (const std::exception &error) {
            std::fprintf(stderr, "upbit: %s\n", error.what());
        }
        co_await itda::sleep_for(1s);
    }
}

// Main ----------------------------------------------------------------------------------------------------------

struct Settings {
    std::string host = "127.0.0.1";
    std::uint16_t port = 8080;
    std::size_t threads = 1;
    std::string source = "synthetic";
    long rate = 1000;
    int markets = 300;
};

Settings parse(int argc, char **argv) {
    Settings s;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string name = argv[i], value = argv[i + 1];
        if (name == "--host") s.host = value;
        else if (name == "--port") s.port = static_cast<std::uint16_t>(std::stoi(value));
        else if (name == "--threads") s.threads = std::stoul(value);
        else if (name == "--source") s.source = value;
        else if (name == "--rate") s.rate = std::stol(value);
        else if (name == "--markets") s.markets = std::stoi(value);
        else throw std::invalid_argument("unknown option " + name);
    }
    if (s.source != "synthetic" && s.source != "upbit") throw std::invalid_argument("--source is synthetic or upbit");
    return s;
}

void raise_fd_limit() { // one fd per client
    rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit) == 0 && limit.rlim_cur < limit.rlim_max) {
        limit.rlim_cur = limit.rlim_max;
        setrlimit(RLIMIT_NOFILE, &limit);
    }
}

int main(int argc, char **argv) {
    try {
        const Settings settings = parse(argc, argv);
        raise_fd_limit();
        auto hub = std::make_shared<Hub>();
        hub->rate = settings.source == "synthetic" ? settings.rate : 0;
        hub->server_threads = static_cast<long>(settings.threads);

        // The feed runs on a thread of its own, so the server threads only write to clients.
        itda::EventLoop feed_loop;
        std::thread feed([&] {
            if (settings.source == "upbit") feed_loop.spawn(upbit_feed(hub));
            else feed_loop.spawn(synthetic_feed(hub, settings.rate, settings.markets));
            feed_loop.run();
        });

        http::Router router;
        router.websocket("/ticker", subscriber, hub);
        router.get("/stats", stats, hub);
        router.get("/time", time_now);
        std::fprintf(stderr, "relay: ws://%s:%u/ticker, %zu threads, source %s\n", settings.host.c_str(), settings.port, settings.threads, settings.source.c_str());
        http::run({.host = settings.host, .port = settings.port, .threads = settings.threads, .timeouts = {.ping = 0ms},
                   .limits = {.max_send_queue = 128 * 1024}}, router); // a client 128 KiB behind is disconnected

        feed_loop.remote().call([&] { feed_loop.stop(); });
        feed.join();
    } catch (const std::exception &error) {
        std::fprintf(stderr, "relay: %s\n", error.what());
        return 1;
    }
}
