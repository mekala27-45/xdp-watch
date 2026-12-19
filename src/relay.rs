use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use xdp_watch::{Decision, Flow, Limiter, Metrics, Protocol};

struct State {
    start: Instant,
    gate: Limiter,
    forwarded: u64,
    send_errors: u64,
}

impl State {
    fn snapshot(&mut self) -> io::Result<Metrics> {
        self.gate
            .advance(self.start.elapsed())
            .map_err(io::Error::other)?;
        Ok(Metrics {
            forwarded: self.forwarded,
            send_errors: self.send_errors,
            ..self.gate.metrics()
        })
    }
}

type Shared = Arc<Mutex<State>>;

fn lock(state: &Shared) -> io::Result<std::sync::MutexGuard<'_, State>> {
    state.lock().map_err(|_| io::Error::other("state poisoned"))
}

fn request(stream: &mut TcpStream) -> io::Result<&'static str> {
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut buf = [0_u8; 4096];
    let mut used = 0;
    while used < buf.len() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok("408 Request Timeout");
        }
        stream.set_read_timeout(Some(remaining))?;
        let n = stream.read(&mut buf[used..])?;
        if n == 0 {
            return Ok("400 Bad Request");
        }
        used += n;
        if buf[..used].windows(4).any(|w| w == b"\r\n\r\n") {
            let line = buf[..used]
                .split(|&b| b == b'\r')
                .next()
                .unwrap_or_default();
            let fields: Vec<_> = line.split(|&b| b == b' ').collect();
            if fields.len() != 3 || !matches!(fields[2], b"HTTP/1.0" | b"HTTP/1.1") {
                return Ok("400 Bad Request");
            }
            return Ok(if fields[0] != b"GET" {
                "405 Method Not Allowed"
            } else if fields[1] != b"/metrics" {
                "404 Not Found"
            } else {
                "200 OK"
            });
        }
    }
    Ok("431 Request Header Fields Too Large")
}

fn respond(mut stream: TcpStream, state: &Shared) -> io::Result<()> {
    let status = request(&mut stream)?;
    let body = if status == "200 OK" {
        let snapshot = lock(state)?.snapshot()?;
        snapshot.render()
    } else {
        format!("{status}\n")
    };
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let allow = if status.starts_with("405") {
        "Allow: GET\r\n"
    } else {
        ""
    };
    write!(
        stream,
        "HTTP/1.1 {status}\r\n{allow}Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

pub fn serve(
    listen: SocketAddr,
    forward: SocketAddr,
    metrics: SocketAddr,
    gate: Limiter,
) -> io::Result<()> {
    let input = UdpSocket::bind(listen)?;
    let destination = input.local_addr()?;
    let out = UdpSocket::bind(SocketAddr::new(forward.ip(), 0))?;
    if destination == forward || out.local_addr()? == forward {
        return Err(io::Error::other("forward destination is a relay socket"));
    }
    out.connect(forward)?;
    let http = TcpListener::bind(metrics)?;
    let endpoint = http.local_addr()?;
    let shared = Arc::new(Mutex::new(State {
        start: Instant::now(),
        gate,
        forwarded: 0,
        send_errors: 0,
    }));
    let scrape = Arc::clone(&shared);
    thread::Builder::new()
        .name("metrics".into())
        .spawn(move || {
            for connection in http.incoming() {
                match connection {
                    Ok(stream) => {
                        // A failed scrape must not stop the forwarding loop.
                        let _ = respond(stream, &scrape);
                    }
                    Err(_) => thread::sleep(Duration::from_millis(100)),
                }
            }
        })?;
    eprintln!("listen={destination} metrics={endpoint} forward={forward}");
    let mut data = [0_u8; 65_536];
    loop {
        let (size, source) = input.recv_from(&mut data)?;
        let flow = Flow {
            protocol: Protocol::Udp,
            source,
            destination,
        };
        let admit = {
            let mut state = lock(&shared)?;
            let now = state.start.elapsed();
            state.gate.decide(flow, now).map_err(io::Error::other)?
        };
        if admit == Decision::Allow {
            let sent = out.send(&data[..size]);
            let mut state = lock(&shared)?;
            if matches!(sent, Ok(n) if n == size) {
                state.forwarded = state.forwarded.saturating_add(1);
            } else {
                state.send_errors = state.send_errors.saturating_add(1);
            }
        }
    }
}
