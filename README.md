# xdp-watch

I built this to answer a small question about rate limiting. When a noisy sender fills the flow table, can it force an active sender to start over with a full bucket?

The relay keeps active buckets in place. It drops new flows until a slot expires. The same Rust code drives an offline replay and a one-way UDP relay on loopback. No kernel XDP program, packet capture or elevated privileges are involved.

[CI runs](https://github.com/mekala27-45/xdp-watch/actions/workflows/ci.yml) · [Limiter](src/limiter.rs) · [Integration tests](tests/limiter_integration.rs)

## Replay seven packets

Install Rust with rustup. The toolchain file pins Rust 1.90.0, rustfmt and Clippy. This crate uses the standard library and has no third-party dependencies.

```sh
git clone https://github.com/mekala27-45/xdp-watch.git
cd xdp-watch
cargo run --locked --quiet -- replay --rate 2 --burst 2 --max-flows 2 --idle-secs 2 < examples/flows.txt
```

In Windows PowerShell, pipe the fixture into the same command.

```powershell
Get-Content .\examples\flows.txt | cargo run --locked --quiet -- replay --rate 2 --burst 2 --max-flows 2 --idle-secs 2
```

The integration suite checks this output byte for byte.

```text
1 allow
2 allow
3 rate_limited
4 allow
5 at_capacity
6 allow
7 allow
allowed=5 rate_limited=1 at_capacity=1 active=2 expired=1
```

Packet 3 spends no credit because the first two packets drained its bucket. Packet 4 uses TCP and gets a separate bucket. Packet 5 finds both slots occupied. At 500 ms the original flow has earned one token. At 2,000 ms the TCP flow expires, leaving space for the IPv6 flow.

Each [input row](examples/flows.txt) contains elapsed milliseconds, `tcp` or `udp`, a source socket address and a destination socket address. Use brackets around IPv6 addresses. Each packet costs one token regardless of size. Blank lines and lines beginning with `#` are ignored. Output uses physical line numbers. A malformed row, a clock reversal or a row longer than 1,024 bytes including the newline stops replay with a nonzero exit.

## Compare two table sizes

Would doubling the number of slots let more packets through? On [this four-packet trace](examples/capacity.txt), each table allows two packets. Only one of those packets is the same.

```sh
cargo run --locked --quiet -- compare --max-flows 1 --candidate-flows 2 --rate 1 --burst 1 --idle-secs 1 < examples/capacity.txt
```

| Time | Flow | One slot | Two slots |
| ---: | :--- | :--- | :--- |
| 0 ms | A | allow | allow |
| 800 ms | B | at_capacity | allow |
| 900 ms | B | at_capacity | rate_limited |
| 1,000 ms | B | allow | rate_limited |

At 1,000 ms, A expires. The smaller table admits B for the first time with a full bucket. The larger table already spent B's token at 800 ms. It has earned only 0.2 tokens since then.

The command reads the trace once and runs [two independent limiters](src/compare.rs) with the same rate, burst and idle timeout. It prints a CSV with one row per pair of decisions, including zero counts. Each row has the baseline decision, the candidate decision and the packet count. Sum the nine counts to recover the input packet count. Invalid input stops the comparison before it writes the CSV.

Memory scales with the two flow limits. The comparison keeps nine counters and no packet history. Use `replay` to identify specific lines in either configuration.

## Run a local relay

Start a receiver in the first terminal. This short Python example only demonstrates the receiving application.

```sh
python -c "import socket; s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.bind(('127.0.0.1',9001)); print(s.recv(2048))"
```

In the second terminal, start the relay.

```sh
cargo run --locked --release -- serve --listen 127.0.0.1:9000 --forward 127.0.0.1:9001 --metrics 127.0.0.1:9108
```

In a third terminal, send one packet and inspect the counters.

```sh
python -c "import socket; s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.sendto(b'hello',('127.0.0.1',9000))"
curl http://127.0.0.1:9108/metrics
```

The receiver prints `b'hello'`. On a fresh relay the following lines appear in the scrape.

```text
xdp_watch_packets_total{decision="allow"} 1
xdp_watch_packets_total{decision="rate_limited"} 0
xdp_watch_packets_total{decision="at_capacity"} 0
xdp_watch_forwarded_total 1
xdp_watch_send_errors_total 0
```

Use Ctrl+C to stop the relay. A successful send means the local socket accepted the datagram. UDP provides no delivery acknowledgment. The output socket replaces the original source address, and replies are outside the relay's scope.

## Design choices

- The key includes protocol, source IP and port, and destination IP and port. During live forwarding the destination is the listening socket. A new source port creates a separate budget.
- One packet costs a billion credit units. At rate `r`, each elapsed nanosecond earns `r` units. Integer arithmetic retains fractions across denials and caps accumulated credit at the burst size.
- A sorted flow map and a time index hold one entry each per tracked flow. Updates cost O(log n). Expiring k idle entries costs O(k log n). Rejected packets from a tracked flow refresh its last-seen time. A full table can therefore keep new senders waiting.
- The forwarding loop and HTTP thread share a short lock for decisions and counter snapshots. Network I/O happens outside it. A scrape can observe an admitted packet before its send completes. The exporter serves one scrape at a time and never adds addresses to metric labels.

| Option | Default | Meaning |
| --- | ---: | --- |
| `--rate` | 100 | Packets earned per second per flow |
| `--burst` | 20 | Initial and maximum tokens per flow |
| `--max-flows` | 4096 | Maximum active keys |
| `--idle-secs` | 60 | Time since last packet before removal |

All four limits are positive integers. Idle time must cover a full refill. Expiry runs on packet arrival and on scrapes. The relay accepts numeric loopback endpoints only and requires a fixed `--forward` target. Avoid wiring two relays back into each other.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

The suite checks a 10,001-packet trace against its token budget, exercises the exact expiration boundary, and starts the compiled relay on ephemeral ports to check forwarding, dropped packets and the HTTP response.
