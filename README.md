# ticker-relay

A market data relay built with [itda](https://github.com/ieum-cpp/ieum), the C++20 coroutine network library of IEUM.
It receives one ticker feed and sends every message to every WebSocket client connected to it, and comes with a load
client that measures how fast it does that.

```
Upbit (wss) ──> relay ──> ws://host:8080/ticker ──> clients
```

## Build

Linux with GCC 13 or newer (or Clang 17), CMake 3.22, OpenSSL 3 and git. On Ubuntu 24.04:

```sh
sudo apt install -y build-essential cmake git libssl-dev ca-certificates
git clone https://github.com/ieum-cpp/ticker-relay.git
cd ticker-relay
cmake -S . -B build
cmake --build build -j
```

CMake fetches ieum v0.4.0 itself. `-DRELAY_IOURING=ON` builds itda with io_uring (Linux 5.19 or newer).

## Run

```sh
./build/relay --source upbit                 # live tickers of every KRW market on Upbit
./build/relay --source synthetic --rate 1000 # 1000 made-up tickers a second, for load tests
```

| Option | Default | |
|---|---|---|
| `--source` | `synthetic` | `upbit` or `synthetic` |
| `--rate` | `1000` | synthetic only: messages a second |
| `--threads` | `1` | server threads writing to clients |
| `--host`, `--port` | `127.0.0.1`, `8080` | |

Clients connect to `ws://127.0.0.1:8080/ticker`. `GET /stats` returns the client count and message counters.
Synthetic messages have the shape of Upbit tickers (about 700 bytes) and start with `{"relay_ns":...}`, the time the
relay handed them over.

## Measure

```sh
python3 scripts/bench.py build
```

For each client count and feed rate in the grid it starts the relay, opens the connections with `load`, waits 3
seconds, then measures for 10 seconds, three times. It prints a table of medians and saves every run to
`results/<time>.json`.

- **deliveries/s**: messages all clients received per second. It should match the expected count, clients × rate.
- **delay**: from the relay handing a message over to a client reading it. Both run on one machine, so they read the
  same clock.
- **relay CPU %**: CPU time of the relay process over the window; 100% is one core.
- **dropped**: connections that failed or were closed. The relay closes a client that lets 128 KiB of messages pile up.
- **skipped**: messages a server thread never got because it was more than 50 batches behind the feed. With both
  limits the relay's memory stays bounded however far the load goes past what it can send.

The relay and the load client are pinned to separate CPUs, half each. Use a machine with 4 or more CPUs, and keep other
work off it while measuring. Try `--server-threads 2` and `--grid` (pairs of `clients:rate`) for other loads.

### On Windows (WSL)

WSL 2 runs a real Linux kernel, so the steps above work as they are.

- Clone and build inside WSL (`~/...`), not under `/mnt/c`, where file access is slow.
- `nproc` and `free -g` show what WSL may use; `%UserProfile%\.wslconfig` raises it.
- Run the relay and the load client both inside WSL.

## Compare with Go

`go/main.go` is the same relay written in Go with gorilla/websocket (synthetic feed only; messages waiting for a client are written together, as itda does). It needs Go 1.21 or newer.
Put it next to the same load client, and `bench.py` runs it like the C++ relay:

```sh
mkdir -p build-go && cp build/load build-go/ && go -C go build -o ../build-go/relay .
python3 scripts/bench.py build    --server-threads 7
python3 scripts/bench.py build-go --server-threads 7
```

For the Go relay, `--server-threads` is the number of client shards, and `GOMAXPROCS` is that plus one for the feed.

## How it works

The feed runs on a thread of its own. Every server thread keeps a list of its own clients. The feed hands each batch
of messages to every server thread once (`EventLoop::Remote::call`), and each thread queues the messages to its clients
(`WebSocket::post`). Nothing is done per client across threads. See `src/relay.cpp`.

## License

MIT
