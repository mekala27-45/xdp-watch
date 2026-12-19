use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};
use xdp_watch::{Decision, Flow, Limiter, Limits, Protocol};

const BIN: &str = env!("CARGO_BIN_EXE_xdp-watch");
const WAIT: Duration = Duration::from_secs(3);

fn key(port: u16) -> Flow {
    Flow {
        protocol: Protocol::Udp,
        source: ([192, 0, 2, 1], port).into(),
        destination: ([192, 0, 2, 2], 9000).into(),
    }
}

#[test]
fn capacity_preserves_active_buckets_until_exact_expiry() {
    let mut gate = Limiter::new(Limits::new(1, 1, 2, Duration::from_secs(2)).unwrap());
    let ms = Duration::from_millis;
    assert_eq!(gate.decide(key(1), ms(0)), Ok(Decision::Allow));
    assert_eq!(gate.decide(key(2), ms(0)), Ok(Decision::Allow));
    assert_eq!(gate.decide(key(1), ms(100)), Ok(Decision::RateLimited));
    assert_eq!(gate.decide(key(3), ms(1999)), Ok(Decision::AtCapacity));
    assert_eq!(gate.decide(key(3), ms(2000)), Ok(Decision::Allow));
    let metrics = gate.metrics();
    assert_eq!((metrics.expired, metrics.active), (1, 2));
    assert_eq!((metrics.capacity_drops, metrics.rate_drops), (1, 1));
    gate.advance(ms(4000)).unwrap();
    assert_eq!(gate.metrics().expired, 3);
    assert_eq!(gate.metrics().active, 0);
}

#[test]
fn each_five_tuple_has_its_own_credit() {
    let mut gate = Limiter::new(Limits::new(1, 1, 8, WAIT).unwrap());
    let mut tcp = key(1);
    tcp.protocol = Protocol::Tcp;
    let mut other_dst = key(1);
    other_dst.destination.set_port(9001);
    let mut other_ip = key(1);
    other_ip.source = ([192, 0, 2, 3], 1).into();
    for flow in [key(1), key(2), tcp, other_dst, other_ip] {
        assert_eq!(gate.decide(flow, Duration::ZERO), Ok(Decision::Allow));
        let second = gate.decide(flow, Duration::ZERO);
        assert_eq!(second, Ok(Decision::RateLimited));
    }
    let body = gate.metrics().render();
    assert!(body.contains("xdp_watch_active_flows 5\n"));
    assert!(!body.contains("192.0.2."));
}

#[test]
fn long_run_respects_the_integer_envelope() {
    let mut gate = Limiter::new(Limits::new(7, 3, 1, WAIT).unwrap());
    for ms in 0..=10_000 {
        gate.decide(key(1), Duration::from_millis(ms)).unwrap();
        assert!(gate.metrics().allowed <= 3 + ms * 7 / 1000);
    }
    assert_eq!(gate.metrics().allowed, 73);
    assert_eq!(gate.metrics().rate_drops, 9928);
}

fn replay(input: &[u8]) -> Output {
    let mut child = Command::new(BIN)
        .args(["replay", "--rate", "2", "--burst", "2", "--max-flows", "2"])
        .args(["--idle-secs", "2"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn replay_matches_the_documented_example() {
    let result = replay(include_bytes!("../examples/flows.txt"));
    assert!(result.status.success());
    let expected = concat!(
        "1 allow\n2 allow\n3 rate_limited\n4 allow\n5 at_capacity\n",
        "6 allow\n7 allow\n",
        "allowed=5 rate_limited=1 at_capacity=1 active=2 expired=1\n",
    );
    assert_eq!(String::from_utf8(result.stdout).unwrap(), expected);
}

#[test]
fn malformed_rows_and_regressing_clocks_stop_replay() {
    let first = "7 udp 127.0.0.1:10 127.0.0.1:20\n";
    for bad in [
        "6 udp 127.0.0.1:10 127.0.0.1:20",
        "8 udp [::1]:9 127.0.0.1:20",
        "8 icmp 127.0.0.1:10 127.0.0.1:20",
        "8 udp invalid bad",
        "8 udp 127.0.0.1:10 127.0.0.1:20 extra",
    ] {
        let result = replay(format!("{first}{bad}\n").as_bytes());
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("line 2"));
        assert_eq!(result.stdout, b"1 allow\n");
    }
    assert!(!replay(&[b'x'; 1025]).status.success());
    assert!(!replay(&[0xff, b'\n']).status.success());
    assert!(replay(b"\n# ignored\n").status.success());
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn scrape(addr: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&addr, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "{request} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    let mut out = String::new();
    stream.read_to_string(&mut out).unwrap();
    out
}

#[test]
fn live_relay_forwards_bytes_and_scrapes_decisions() {
    let sink = UdpSocket::bind("127.0.0.1:0").unwrap();
    sink.set_read_timeout(Some(WAIT)).unwrap();
    let child = Command::new(BIN)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .args(["--metrics", "127.0.0.1:0"])
        .args(["--rate", "1", "--burst", "2", "--max-flows", "1"])
        .arg("--forward")
        .arg(sink.local_addr().unwrap().to_string())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut relay = Running(child);
    let mut line = String::new();
    let mut log = BufReader::new(relay.0.stderr.take().unwrap());
    log.read_line(&mut line).unwrap();
    let field = |name: &str| -> SocketAddr {
        line.split_whitespace()
            .find_map(|word| word.strip_prefix(name))
            .unwrap()
            .parse()
            .unwrap()
    };
    let addr = field("listen=");
    let http = field("metrics=");
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    for seq in 1..=3 {
        a.send_to(&[seq; 16], addr).unwrap();
    }
    let mut buf = [0; 64];
    for seq in 1..=2 {
        let (n, _) = sink.recv_from(&mut buf).unwrap();
        assert_eq!(&buf[..n], &[seq; 16]);
    }
    b.send_to(b"other", addr).unwrap();
    let deadline = Instant::now() + WAIT;
    let answer = loop {
        let body = scrape(http, "GET /metrics");
        if body.contains("decision=\"at_capacity\"} 1\n") {
            break body;
        }
        assert!(Instant::now() < deadline, "{body}");
    };
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(head.contains("text/plain; version=0.0.4"));
    assert!(head.contains(&format!("Content-Length: {}", body.len())));
    assert!(body.contains("decision=\"rate_limited\"} 1\n"));
    assert!(body.contains("xdp_watch_forwarded_total 2\n"));
    assert!(body.contains("xdp_watch_send_errors_total 0\n"));
    assert!(scrape(http, "GET /bad").starts_with("HTTP/1.1 404"));
    assert!(scrape(http, "POST /metrics").starts_with("HTTP/1.1 405"));
    sink.set_nonblocking(true).unwrap();
    let error = sink.recv_from(&mut buf).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
}
