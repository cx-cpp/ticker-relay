#!/usr/bin/env python3
"""Runs the relay against the load client over a grid of client counts and feed rates, and writes the results.

    python3 scripts/bench.py build                       # the default grid, 3 runs each
    python3 scripts/bench.py build --grid 1000:100,10000:100 --runs 5 --server-threads 2

The relay and the load client get separate CPUs (taskset): the first half of the CPUs for the relay, the rest
for the load client, so they do not slow each other down. Results go to results/<time>.json, and a table
of medians is printed.

Two machines: start the relay on one (./relay --host 0.0.0.0 --threads 2 --rate 100) and give its address on the other:

    python3 scripts/bench.py build --url ws://192.168.0.10:8080/ticker --grid 500:100,1000:100

The relay keeps running, so its rate and threads are the ones it was started with (the rate in the grid is ignored).
"""
import argparse, json, os, shutil, signal, socket, statistics, subprocess, sys, time, urllib.request

DEFAULT_GRID = "100:100,1000:100,2000:100,5000:100,10000:100"


def wait_for_port(port, timeout=5):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"relay did not open port {port}")


def cpu_split(server_threads):
    cpus = sorted(os.sched_getaffinity(0))
    half = max(server_threads + 1, len(cpus) // 2)  # the relay's threads plus its feed thread
    if len(cpus) - half < 1:
        return None, None
    return cpus[:half], cpus[half:]


def pinned(command, cpus):
    if cpus and shutil.which("taskset"):
        return ["taskset", "-c", ",".join(map(str, cpus))] + command
    return command


def relay_stats(url):
    base = "http://" + url.split("://", 1)[1].split("/", 1)[0]
    with urllib.request.urlopen(base + "/stats", timeout=10) as response:
        return json.load(response)


def run_load(build, clients, url, args, cpus):
    load_threads = args.load_threads or max(1, len(cpus or os.sched_getaffinity(0)))
    out = subprocess.run(pinned([os.path.join(build, "load"), "--url", url, "--connections", str(clients),
                                 "--threads", str(load_threads), "--warmup", str(args.warmup),
                                 "--duration", str(args.duration)], cpus),
                         capture_output=True, text=True, timeout=300)
    if out.returncode != 0:
        raise RuntimeError(out.stderr)
    result = json.loads(out.stdout)
    result.update(expected_per_s=clients * result["rate"], load_threads=load_threads)
    result["relay"] = {"skipped": result["skipped"]}  # skipped > 0: the relay could not keep up with the feed
    return result


def run_once(build, clients, rate, args, port):
    if args.url:
        end = time.time() + 30
        while relay_stats(args.url)["clients"] > 0 and time.time() < end:  # the previous run's are leaving
            time.sleep(0.5)
        return run_load(build, clients, args.url, args, None)
    relay_cpus, load_cpus = cpu_split(args.server_threads)
    relay = subprocess.Popen(pinned([os.path.join(build, "relay"), "--source", "synthetic", "--rate", str(rate),
                                     "--threads", str(args.server_threads), "--port", str(port)], relay_cpus),
                             stderr=subprocess.DEVNULL)
    try:
        wait_for_port(port)
        return run_load(build, clients, f"ws://127.0.0.1:{port}/ticker", args, load_cpus or [0])
    finally:
        relay.send_signal(signal.SIGINT)
        try:
            relay.wait(timeout=15)
        except subprocess.TimeoutExpired:
            relay.kill()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("build", help="the build directory holding relay and load")
    parser.add_argument("--grid", default=DEFAULT_GRID, help="clients:rate pairs, comma separated")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--server-threads", type=int, default=1)
    parser.add_argument("--load-threads", type=int, default=0, help="0: one per CPU left for the load client")
    parser.add_argument("--warmup", type=float, default=3)
    parser.add_argument("--duration", type=float, default=10)
    parser.add_argument("--url", help="a relay already running elsewhere, instead of starting one here")
    args = parser.parse_args()

    grid = [tuple(map(int, pair.split(":"))) for pair in args.grid.split(",")]
    if args.url:
        rate = relay_stats(args.url)["rate"]
        grid = list(dict.fromkeys((clients, rate) for clients, _ in grid))
    machine = {"cpus": len(os.sched_getaffinity(0)), "kernel": os.uname().release,
               "cpu_model": next((line.split(":", 1)[1].strip() for line in open("/proc/cpuinfo") if line.startswith("model name")), "?")}
    print(f"{machine['cpus']} CPUs, {machine['cpu_model']}, Linux {machine['kernel']}", file=sys.stderr)

    runs = []
    for clients, rate in grid:
        for i in range(args.runs):
            print(f"clients {clients}, {rate} msg/s, run {i + 1}/{args.runs}", file=sys.stderr)
            result = run_once(args.build, clients, rate, args, 18500 + len(runs) % 100)
            print(f"  {result['messages_per_s']:.0f} deliveries/s, p50 {result['delay_us']['p50']:.0f} us, "
                  f"p99 {result['delay_us']['p99']:.0f} us, relay CPU {result['server_cpu_percent']:.0f}%, "
                  f"RSS {result['server_rss_mib']:.0f} MiB, skipped {result['relay']['skipped']}, dropped {result['disconnected'] + result['failed']}", file=sys.stderr)
            runs.append(result)

    os.makedirs("results", exist_ok=True)
    path = time.strftime("results/%Y%m%d-%H%M%S.json")
    with open(path, "w") as file:
        json.dump({"machine": machine, "settings": vars(args), "runs": runs}, file, indent=1)

    print("| clients | feed msg/s | deliveries/s (expected) | p50 ms | p99 ms | p99.9 ms | relay CPU % | relay RSS MiB | dropped | skipped |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for clients, rate in grid:
        rows = [r for r in runs if r["connections"] == clients and r["rate"] == rate]
        med = lambda f: statistics.median(f(r) for r in rows)
        print(f"| {clients} | {rate} | {med(lambda r: r['messages_per_s']):.0f} ({clients * rate}) "
              f"| {med(lambda r: r['delay_us']['p50']) / 1000:.2f} | {med(lambda r: r['delay_us']['p99']) / 1000:.2f} "
              f"| {med(lambda r: r['delay_us']['p999']) / 1000:.2f} | {med(lambda r: r['server_cpu_percent']):.0f} "
              f"| {med(lambda r: r['server_rss_mib']):.0f} | {max(r['disconnected'] + r['failed'] for r in rows)} | {max(r['relay']['skipped'] for r in rows)} |")
    print(f"\nsaved {path}", file=sys.stderr)


if __name__ == "__main__":
    main()
