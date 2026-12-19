mod compare;
mod config;
mod relay;

use compare::Comparison;
use config::{Config, Mode, USAGE};
use std::io::{self, BufRead, Read, Write};
use std::process::ExitCode;
use std::time::Duration;
use xdp_watch::{Flow, Limiter, Protocol};

fn parse_row(line: &str) -> Result<(Duration, Flow), &'static str> {
    let mut words = line.split_whitespace();
    let ms = words.next().ok_or("missing timestamp")?;
    let now = Duration::from_millis(ms.parse().map_err(|_| "invalid timestamp")?);
    let protocol = match words.next() {
        Some("tcp") => Protocol::Tcp,
        Some("udp") => Protocol::Udp,
        _ => return Err("expected tcp or udp"),
    };
    let source = words.next().ok_or("missing source")?;
    let destination = words.next().ok_or("missing destination")?;
    if words.next().is_some() {
        return Err("unexpected column");
    }
    let flow = Flow {
        protocol,
        source: source.parse().map_err(|_| "invalid source")?,
        destination: destination.parse().map_err(|_| "invalid destination")?,
    };
    if flow.source.is_ipv4() != flow.destination.is_ipv4() {
        return Err("source and destination IP families differ");
    }
    Ok((now, flow))
}

fn read_trace(
    mut input: impl BufRead,
    mut observe: impl FnMut(u64, Duration, Flow) -> io::Result<()>,
) -> io::Result<()> {
    let mut line = String::new();
    let mut row = 0_u64;
    loop {
        line.clear();
        row += 1;
        let invalid = |msg: &str| io::Error::other(format!("line {row}: {msg}"));
        let bytes = input.by_ref().take(1025).read_line(&mut line)?;
        if bytes == 0 {
            break;
        }
        if bytes > 1024 {
            return Err(invalid("row exceeds 1024 bytes"));
        }
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let (at, flow) = parse_row(&line).map_err(invalid)?;
        observe(row, at, flow).map_err(|e| io::Error::new(e.kind(), format!("line {row}: {e}")))?;
    }
    Ok(())
}

fn compare(input: impl BufRead, out: impl Write, mut pair: Comparison) -> io::Result<()> {
    read_trace(input, |_, at, flow| {
        pair.observe(flow, at).map_err(io::Error::other)
    })?;
    pair.write_csv(out)
}

fn replay(input: impl BufRead, mut out: impl Write, mut gate: Limiter) -> io::Result<()> {
    read_trace(input, |row, at, flow| {
        let outcome = gate.decide(flow, at).map_err(io::Error::other)?;
        writeln!(out, "{row} {}", outcome.label())
    })?;
    let m = gate.metrics();
    writeln!(
        out,
        "allowed={} rate_limited={} at_capacity={} active={} expired={}",
        m.allowed, m.rate_drops, m.capacity_drops, m.active, m.expired
    )
}

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    if matches!(args.peek().map(String::as_str), Some("-h" | "--help")) {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let config = match Config::load(args) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let limits = config.limits;
    let result = match config.mode {
        Mode::Replay => replay(
            io::stdin().lock(),
            io::stdout().lock(),
            Limiter::new(limits),
        ),
        Mode::Compare { candidate } => compare(
            io::stdin().lock(),
            io::stdout().lock(),
            Comparison::new(limits, candidate),
        ),
        Mode::Serve {
            listen,
            forward,
            metrics,
        } => relay::serve(listen, forward, metrics, Limiter::new(limits)),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("xdp-watch: {error}");
            ExitCode::FAILURE
        }
    }
}
