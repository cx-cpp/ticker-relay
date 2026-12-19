// The same relay in Go with gorilla/websocket, to compare against relay.cpp. Synthetic feed only.
//
// It takes the options scripts/bench.py passes and follows relay.cpp: the feed hands each batch to every shard
// once, messages waiting for a client are written together, a client 128 KiB behind is disconnected, and a shard
// 50 batches behind skips batches. gorilla/websocket does the handshake and reading; it writes one message per call,
// so the frames are built here and written to the connection in one call.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/sys/unix"
)

const (
	maxPendingBatches = 50
	maxSendQueue      = 128 * 1024 // bytes, as in relay.cpp
	clientQueue       = 256        // messages; maxSendQueue is reached first
)

var (
	nClients, messages, deliveries, skipped atomic.Int64
	shards                                  []*shard
	nextShard                               atomic.Uint64
	feedRate                                int64
)

type client struct {
	conn    *websocket.Conn
	send    chan []byte  // frames
	pending atomic.Int64 // bytes queued or being written
}

type shard struct {
	mu      sync.Mutex
	clients map[*client]struct{}
	batches chan [][]byte
}

func (s *shard) run() {
	for batch := range s.batches {
		queued := 0
		s.mu.Lock()
		for c := range s.clients {
			for _, frame := range batch {
				if c.pending.Add(int64(len(frame))) > maxSendQueue { // too far behind
					delete(s.clients, c)
					c.conn.Close()
					break
				}
				c.send <- frame // never blocks: maxSendQueue bytes are fewer than clientQueue frames
				queued++
			}
		}
		s.mu.Unlock()
		deliveries.Add(int64(queued))
	}
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  512,
	WriteBufferSize: 1024,
	WriteBufferPool: &sync.Pool{},
	CheckOrigin:     func(*http.Request) bool { return true },
}

var buffers = sync.Pool{New: func() any { return new([]byte) }}

// Writes everything that is waiting in one call, as cx::net's writer does.
func (c *client) write(done chan struct{}) {
	for {
		select {
		case frame := <-c.send:
			// Borrowed for one write: a buffer kept per client would stay at its largest backlog.
			buffer := buffers.Get().(*[]byte)
			out := append((*buffer)[:0], frame...)
			for n := len(c.send); n > 0; n-- {
				out = append(out, <-c.send...)
			}
			// One Write call is not interleaved with the control frames gorilla sends from the reader.
			if _, err := c.conn.UnderlyingConn().Write(out); err != nil {
				c.conn.Close()
				return
			}
			c.pending.Add(-int64(len(out)))
			*buffer = out
			buffers.Put(buffer)
		case <-done:
			return
		}
	}
}

// An unmasked text frame (RFC 6455), for payloads of 126 to 65535 bytes.
func textFrame(payload []byte) []byte {
	return append([]byte{0x81, 126, byte(len(payload) >> 8), byte(len(payload))}, payload...)
}

func ticker(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &client{conn: conn, send: make(chan []byte, clientQueue)}
	s := shards[nextShard.Add(1)%uint64(len(shards))]
	s.mu.Lock()
	s.clients[c] = struct{}{}
	s.mu.Unlock()
	nClients.Add(1)

	done := make(chan struct{})
	go c.write(done)
	for { // clients only listen; this ends when the connection does
		if _, _, err := conn.NextReader(); err != nil {
			break
		}
	}
	close(done)
	s.mu.Lock()
	delete(s.clients, c)
	s.mu.Unlock()
	conn.Close()
	nClients.Add(-1)
}

func stats(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int64{"clients": nClients.Load(), "messages": messages.Load(), "deliveries": deliveries.Load(), "skipped": skipped.Load(),
		"rate": feedRate, "threads": int64(len(shards)), "cpu_ms": cpuMs(), "rss_kib": rssKiB()})
}

// CPU time of this process so far, and its resident memory: the load client may be on another machine.
func cpuMs() int64 {
	var u unix.Rusage
	unix.Getrusage(unix.RUSAGE_SELF, &u)
	return (u.Utime.Nano() + u.Stime.Nano()) / 1e6
}

func rssKiB() int64 {
	data, _ := os.ReadFile("/proc/self/status")
	_, rest, _ := strings.Cut(string(data), "VmRSS:")
	var kib int64
	fmt.Sscan(rest, &kib)
	return kib
}

// This machine's clock, so a load client on another one can work out the difference between the two.
func timeNow(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"ns":%d}`, nowNs())
}

// CLOCK_MONOTONIC: the clock the load client reads (std::chrono::steady_clock).
func nowNs() int64 {
	var t unix.Timespec
	unix.ClockGettime(unix.CLOCK_MONOTONIC, &t)
	return t.Nano()
}

const tickerFormat = `{"relay_ns":%d,"type":"ticker","code":"KRW-M%03d","opening_price":60769000.0,"high_price":61120000.0,"low_price":60400000.0,` +
	`"trade_price":60689000.0,"prev_closing_price":60769000.0,"acc_trade_price":28366938638.1354,"change":"FALL","change_price":80000.0,` +
	`"signed_change_price":-80000.0,"change_rate":0.0013164607,"signed_change_rate":-0.0013164607,"ask_bid":"BID","trade_volume":0.00123,` +
	`"acc_trade_volume":467.12345678,"trade_date":"20261218","trade_time":"044053","trade_timestamp":1797569028171,` +
	`"acc_ask_volume":231.123,"acc_bid_volume":236.0004,"highest_52_week_price":163325000.0,"highest_52_week_date":"2025-10-09",` +
	`"lowest_52_week_price":58000000.0,"lowest_52_week_date":"2026-11-21","market_state":"ACTIVE","is_trading_suspended":false,` +
	`"delisting_date":null,"market_warning":"NONE","timestamp":1797569028208,"acc_trade_price_24h":137812556898.1469,` +
	`"acc_trade_volume_24h":2270.68443152,"stream_type":"REALTIME"}`

// rate messages a second, handed over every millisecond.
func feed(rate, markets int64) {
	start := time.Now()
	sent := int64(0)
	for {
		time.Sleep(time.Millisecond)
		due := int64(time.Since(start).Seconds()*float64(rate)) - sent
		if due <= 0 {
			continue
		}
		batch := make([][]byte, 0, due)
		stamp := nowNs()
		for i := int64(0); i < due; i++ {
			batch = append(batch, textFrame(fmt.Appendf(nil, tickerFormat, stamp, (sent+i)%markets)))
		}
		sent += due
		messages.Add(due)
		for _, s := range shards {
			select {
			case s.batches <- batch:
			default:
				skipped.Add(due)
			}
		}
	}
}

func main() {
	host := flag.String("host", "127.0.0.1", "")
	port := flag.Int("port", 8080, "")
	threads := flag.Int("threads", 1, "shards; GOMAXPROCS is this plus one for the feed")
	source := flag.String("source", "synthetic", "synthetic only")
	rate := flag.Int64("rate", 1000, "messages a second")
	markets := flag.Int64("markets", 300, "")
	flag.Parse()
	if *source != "synthetic" || *threads < 1 {
		log.Fatal("only --source synthetic, --threads 1 or more")
	}
	runtime.GOMAXPROCS(*threads + 1)
	for i := 0; i < *threads; i++ {
		s := &shard{clients: map[*client]struct{}{}, batches: make(chan [][]byte, maxPendingBatches)}
		shards = append(shards, s)
		go s.run()
	}
	feedRate = *rate
	go feed(*rate, *markets)
	http.HandleFunc("/ticker", ticker)
	http.HandleFunc("/stats", stats)
	http.HandleFunc("/time", timeNow)
	log.Printf("relay (go): ws://%s:%d/ticker, %d threads", *host, *port, *threads)
	log.Fatal(http.ListenAndServe(fmt.Sprintf("%s:%d", *host, *port), nil))
}
