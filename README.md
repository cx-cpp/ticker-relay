# ticker-relay

A market data relay built with [cx::net](https://github.com/cx-cpp/cx), the C++20 coroutine network library of CX.
It receives one ticker feed and sends every message to every WebSocket client connected to it, and comes with a load
client that measures how fast it does that.

```
Upbit (wss) ──> relay ──> ws://host:8080/ticker ──> clients
```

## Build

Linux with GCC 13 or newer (or Clang 17), CMake 3.22, OpenSSL 3 and git. On Ubuntu 24.04:

```sh
sudo apt install -y build-essential cmake git libssl-dev ca-certificates
git clone https://github.com/cx-cpp/ticker-relay.git
cd ticker-relay
cmake -S . -B build
cmake --build build -j
```

CMake fetches cx v0.5.0 itself. `-DRELAY_IOURING=ON` builds cx::net with io_uring (Linux 5.19 or newer).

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

## Results

One machine: AMD Ryzen 7 8845HS (8 cores, 16 logical CPUs), WSL2 (Linux 6.6.87.2), loopback, synthetic feed of 100
messages a second (about 700 bytes each), ieum v0.4.0 (cx before it was renamed; cx::net was then called itda), Go 1.21. The relay ran on 8 logical CPUs (4 physical cores) with
7 server threads, the load client on the other 8. Each value is the median of 3 runs. The Go relay (`go/main.go`,
gorilla/websocket) was written for this comparison.

![Delay, CPU and memory at 5,000 and 10,000 clients](docs/go-comparison.svg)

| clients | deliveries/s | relay | p50 ms | p99 ms | CPU % | RSS MiB |
|---:|---:|---|---:|---:|---:|---:|
| 100 | 10,000 | cx::net | 0.41 | 1.13 | 28 | 7 |
| | | Go | 0.48 | 0.99 | 34 | 13 |
| 1,000 | 100,000 | cx::net | 1.37 | 3.59 | 149 | 20 |
| | | Go | 1.46 | 2.77 | 157 | 39 |
| 2,000 | 200,000 | cx::net | 2.25 | 4.60 | 262 | 33 |
| | | Go | 2.44 | 4.51 | 308 | 66 |
| 5,000 | 500,000 | cx::net | 5.0 | 19.2 | 583 | 73 |
| | | Go | 7.1 | 15.0 | 769 | 148 |
| 10,000 | 1,000,000 | cx::net | 43.0 | 73.8 | 679 | 167 |
| | | Go | 23.9 | 61.5 | 765 | 293 |

Every run in the table delivered all messages, with no connection dropped and nothing skipped.

- **5,000 clients:** delay is about the same; cx::net used 24% less CPU and half the memory.
- **10,000 clients:** Go had the lower delay. The load client used 754 to 774% of its 800% while reading from the cx::net
  relay, so this difference cannot be attributed to the relay alone on one machine.
- **Spread between sessions:** an earlier session measured p50 10.1 ms (5,000) and 54 ms (10,000) for the cx::net relay.
  The rows for 5,000 and 10,000 clients were measured back to back; the smaller ones were not.

### io_uring

Building cx::net with `-DRELAY_IOURING=ON` gave no gain for this load. One run of the grid (3 runs per row, median),
measured in a later session than the epoll rows, so small differences may be noise:

| clients | build | p50 ms | p99 ms | CPU % | RSS MiB |
|---:|---|---:|---:|---:|---:|
| 5,000 | epoll | 5.0 | 19.2 | 583 | 73 |
| | io_uring | 6.6 | 41.9 | 618 | 80 |
| 10,000 | epoll | 43.0 | 73.8 | 679 | 167 |
| | io_uring | 34.2 | 117.0 | 677 | 216 |

No messages were lost and no connection dropped with either build. epoll stays the default.

## Two machines

The relay on one machine, the load client on the other, both on wired Ethernet. The load client estimates the difference
between the two clocks from the relay's `/time`; the delay is then off by at most half the round trip it prints as
`clock_rtt_us`. 1 Gbps carries about 150,000 of these messages a second, so for 100 messages a second stay at 1,500
clients or fewer.

A relay binary that needs nothing installed on the other machine:

```sh
cmake -S . -B build-static -DCMAKE_EXE_LINKER_FLAGS=-static -DOPENSSL_USE_STATIC_LIBS=ON
cmake --build build-static -j --target relay
CGO_ENABLED=0 go -C go build -o ../build-static/relay-go .
scp build-static/relay build-static/relay-go user@192.168.0.10:
```

```sh
# on the relay's machine
./relay --host 0.0.0.0 --threads 2 --rate 100
./relay-go --host 0.0.0.0 --threads 2 --rate 100 --port 8081   # to compare, one at a time

# on the other
python3 scripts/bench.py build --url ws://192.168.0.10:8080/ticker --grid 500:100,1000:100,1500:100
```

### 테스트에 참여하시는 분

빌드 없이 아래 명령만 따라 하시면 됩니다.

```text
두 컴퓨터 모두 랜선을 연결하고, 다른 프로그램은 닫으세요. 설치할 것은 없고, 접속하는 컴퓨터에 python3만 있으면 됩니다.

[두 컴퓨터 모두] 내려받고 압축 풀기
  wget https://github.com/cx-cpp/ticker-relay/releases/download/bench-20261220/ticker-relay-bench.tar.gz
  tar xzf ticker-relay-bench.tar.gz
  cd ticker-relay-bench

[서버 컴퓨터] CPU 수와 IP 확인
  nproc
  hostname -I

[서버 컴퓨터] 서버 켜기 (켜 둔 채로 두세요)
  ./relay --host 0.0.0.0 --threads 4 --rate 100

[접속 컴퓨터] 측정 (서버IP는 위에서 확인한 주소로 바꾸세요)
  python3 bench.py . --url ws://서버IP:8080/ticker --grid 500:100,1000:100,1500:100

[서버 컴퓨터] Ctrl+C로 끄고 Go 서버 켜기
  ./relay-go --host 0.0.0.0 --threads 4 --rate 100

[접속 컴퓨터] 같은 명령으로 한 번 더 측정
  python3 bench.py . --url ws://서버IP:8080/ticker --grid 500:100,1000:100,1500:100

[접속 컴퓨터] 보내 주실 파일 확인 (json 파일 2개)
  ls results

[두 컴퓨터] CPU 이름과 랜 속도도 알려 주세요
  lscpu | grep "Model name"
  grep . /sys/class/net/*/speed

--threads는 서버의 CPU 수보다 1 작게, 최대 7로 하세요.
접속이 안 되면 서버에서: sudo ufw allow 8080/tcp
측정이 끝나면: sudo ufw delete allow 8080/tcp
1Gbps 랜에서는 1500명 부근에서 네트워크가 먼저 찰 수 있습니다.
```

## Compare with Go

`go/main.go` is the same relay written in Go with gorilla/websocket (synthetic feed only; messages waiting for a client are written together, as cx::net does). It needs Go 1.21 or newer.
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
