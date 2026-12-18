// Load client for the relay: opens many WebSocket connections, then measures for a fixed window how many messages
// arrive and how long each took from the relay to here (the relay stamps "relay_ns" when it hands a message over).
// Prints one JSON object. With --server-pid it also reports the relay's CPU use over the window.
//
//   load --url ws://127.0.0.1:8080/ticker --connections 1000 --threads 2 --warmup 3 --duration 10 --server-pid 1234
#include <ieum/itda.hpp>
#include <sys/resource.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace itda = ieum::itda;
namespace http = ieum::itda::http;
using namespace std::chrono_literals;

std::int64_t now_ns() { return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// Delay in microseconds: 1 µs steps below 1 ms, 10 µs below 10 ms, 100 µs below 100 ms, 1 ms up to 10 s.
struct Histogram {
    static constexpr std::size_t size = 1000 + 900 + 900 + 9900 + 1;
    std::vector<std::uint64_t> counts = std::vector<std::uint64_t>(size);

    static std::size_t index(std::int64_t us) {
        if (us < 0) us = 0;
        if (us < 1000) return static_cast<std::size_t>(us);
        if (us < 10'000) return 1000 + static_cast<std::size_t>((us - 1000) / 10);
        if (us < 100'000) return 1900 + static_cast<std::size_t>((us - 10'000) / 100);
        return std::min<std::size_t>(2800 + static_cast<std::size_t>((us - 100'000) / 1000), size - 1);
    }
    static double value(std::size_t i) { // the bucket's lower edge, in µs
        if (i < 1000) return static_cast<double>(i);
        if (i < 1900) return 1000.0 + static_cast<double>(i - 1000) * 10;
        if (i < 2800) return 10'000.0 + static_cast<double>(i - 1900) * 100;
        return 100'000.0 + static_cast<double>(i - 2800) * 1000;
    }
    void add(std::int64_t us) { ++counts[index(us)]; }
    void merge(const Histogram &other) {
        for (std::size_t i = 0; i < size; ++i) counts[i] += other.counts[i];
    }
    double percentile(double p) const {
        std::uint64_t total = 0;
        for (const auto c : counts) total += c;
        if (!total) return 0;
        const auto target = std::min(total - 1, static_cast<std::uint64_t>(p / 100.0 * static_cast<double>(total)));
        std::uint64_t seen = 0;
        for (std::size_t i = 0; i < size; ++i)
            if ((seen += counts[i]) > target) return value(i);
        return value(size - 1);
    }
};

struct Shared {
    std::atomic<long> connected{0};
    std::atomic<long> failed{0};       // could not connect
    std::atomic<long> disconnected{0}; // closed by the relay after connecting
    std::atomic<std::int64_t> start_ns{INT64_MAX}, end_ns{INT64_MAX}; // the measuring window
};

struct PerThread {
    Histogram delays;
    long received = 0; // in the window
    long timed = 0;    // of those, the ones with a relay_ns stamp (all with --source synthetic, none with upbit)
    long bytes = 0;
};

itda::Async<> reader(http::WebSocket ws, std::shared_ptr<Shared> shared, PerThread *mine) {
    while (auto message = co_await ws.receive()) {
        const auto arrived = now_ns();
        if (arrived < shared->start_ns.load(std::memory_order_relaxed) || arrived >= shared->end_ns.load(std::memory_order_relaxed)) continue;
        ++mine->received;
        mine->bytes += static_cast<long>(message->size());
        // A synthetic message starts with {"relay_ns":<number>
        constexpr std::string_view prefix = R"({"relay_ns":)";
        long long sent = 0;
        if (!message->starts_with(prefix) || std::from_chars(message->data() + prefix.size(), message->data() + message->size(), sent).ec != std::errc{}) continue;
        mine->delays.add((arrived - sent) / 1000);
        ++mine->timed;
    }
    shared->disconnected.fetch_add(1, std::memory_order_relaxed);
}

itda::Async<> connector(std::string url, long count, std::shared_ptr<Shared> shared, PerThread *mine) {
    for (long i = 0; i < count; ++i) {
        try {
            auto ws = co_await http::connect_websocket(url, {.timeout = 10s});
            shared->connected.fetch_add(1, std::memory_order_relaxed);
            itda::EventLoop::current().spawn(reader(std::move(ws), shared, mine));
        } catch (const std::exception &error) {
            if (shared->failed.fetch_add(1) < 5) std::fprintf(stderr, "load: connect: %s\n", error.what());
        }
    }
}

// utime + stime of a process, in seconds.
double cpu_seconds(const std::string &pid) {
    std::ifstream file("/proc/" + pid + "/stat");
    std::string text((std::istreambuf_iterator<char>(file)), {});
    const auto close = text.rfind(')'); // the name may hold spaces
    if (close == std::string::npos) return 0;
    std::vector<std::string> fields;
    std::string field;
    for (std::size_t i = close + 2; i <= text.size(); ++i) {
        if (i == text.size() || text[i] == ' ') { fields.push_back(field); field.clear(); }
        else field += text[i];
    }
    if (fields.size() < 13) return 0;
    return static_cast<double>(std::stol(fields[11]) + std::stol(fields[12])) / static_cast<double>(sysconf(_SC_CLK_TCK)); // fields 14 and 15 of stat
}

long rss_kib(const std::string &pid) {
    std::ifstream file("/proc/" + pid + "/status");
    for (std::string line; std::getline(file, line);)
        if (line.starts_with("VmRSS:")) return std::stol(line.substr(6));
    return 0;
}

int main(int argc, char **argv) {
    std::string url = "ws://127.0.0.1:8080/ticker", server_pid;
    long connections = 100;
    int threads = 1;
    double warmup = 3, duration = 10;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string name = argv[i], value = argv[i + 1];
        if (name == "--url") url = value;
        else if (name == "--connections") connections = std::stol(value);
        else if (name == "--threads") threads = std::stoi(value);
        else if (name == "--warmup") warmup = std::stod(value);
        else if (name == "--duration") duration = std::stod(value);
        else if (name == "--server-pid") server_pid = value;
        else { std::fprintf(stderr, "load: unknown option %s\n", name.c_str()); return 2; }
    }
    rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit) == 0) { limit.rlim_cur = limit.rlim_max; setrlimit(RLIMIT_NOFILE, &limit); }

    auto shared = std::make_shared<Shared>();
    std::vector<std::unique_ptr<itda::EventLoop>> loops;
    std::vector<std::unique_ptr<PerThread>> results;
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        loops.push_back(std::make_unique<itda::EventLoop>());
        results.push_back(std::make_unique<PerThread>());
    }
    for (int t = 0; t < threads; ++t) {
        const long share = connections / threads + (t < connections % threads ? 1 : 0);
        workers.emplace_back([&, t, share] {
            loops[t]->spawn(connector(url, share, shared, results[t].get()));
            loops[t]->run();
        });
    }

    // Wait for every connection, give the relay time to settle, then measure.
    const auto give_up = std::chrono::steady_clock::now() + 120s;
    while (shared->connected + shared->failed < connections && std::chrono::steady_clock::now() < give_up) std::this_thread::sleep_for(10ms);
    std::this_thread::sleep_for(std::chrono::duration<double>(warmup));
    const double cpu_before = server_pid.empty() ? 0 : cpu_seconds(server_pid);
    const double self_before = cpu_seconds("self");
    const auto start = now_ns();
    shared->start_ns = start;
    shared->end_ns = start + static_cast<std::int64_t>(duration * 1e9);
    std::this_thread::sleep_for(std::chrono::duration<double>(duration));
    const double cpu_after = server_pid.empty() ? 0 : cpu_seconds(server_pid);
    const double self_after = cpu_seconds("self");
    const long rss = server_pid.empty() ? 0 : rss_kib(server_pid);
    std::this_thread::sleep_for(500ms); // messages sent inside the window still arriving are not counted: they arrived after it

    for (auto &loop : loops) loop->remote().call([&loop] { loop->stop(); });
    for (auto &worker : workers) worker.join();

    Histogram delays;
    long received = 0, timed = 0, bytes = 0;
    for (const auto &r : results) {
        delays.merge(r->delays);
        received += r->received;
        timed += r->timed;
        bytes += r->bytes;
    }
    std::printf("{\"connections\":%ld,\"connected\":%ld,\"failed\":%ld,\"disconnected\":%ld,\"duration_s\":%.3f,"
                "\"received\":%ld,\"timed\":%ld,\"messages_per_s\":%.0f,\"mbytes_per_s\":%.1f,"
                "\"delay_us\":{\"p50\":%.0f,\"p90\":%.0f,\"p99\":%.0f,\"p999\":%.0f,\"max\":%.0f},"
                "\"server_cpu_percent\":%.1f,\"server_rss_mib\":%.1f,\"load_cpu_percent\":%.1f}\n",
                connections, shared->connected.load(), shared->failed.load(), shared->disconnected.load(), duration,
                received, timed, static_cast<double>(received) / duration, static_cast<double>(bytes) / duration / 1e6,
                delays.percentile(50), delays.percentile(90), delays.percentile(99), delays.percentile(99.9), delays.percentile(100),
                (cpu_after - cpu_before) / duration * 100, static_cast<double>(rss) / 1024, (self_after - self_before) / duration * 100);
}
