use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::Duration;
use xdp_watch::Limits;

pub const USAGE: &str = "\
xdp-watch replay [LIMITS] < packets.txt
xdp-watch compare --candidate-flows N [LIMITS] < packets.txt
xdp-watch serve --forward IP:PORT [--listen IP:PORT] [--metrics IP:PORT] [LIMITS]

LIMITS: --rate 100 --burst 20 --max-flows 4096 --idle-secs 60
Listen defaults to 127.0.0.1:9000 and metrics to 127.0.0.1:9108.
Replay rows: milliseconds tcp|udp source:port destination:port";

pub enum Mode {
    Replay,
    Compare {
        candidate: Limits,
    },
    Serve {
        listen: SocketAddr,
        forward: SocketAddr,
        metrics: SocketAddr,
    },
}

pub struct Config {
    pub mode: Mode,
    pub limits: Limits,
}

fn parse<T: FromStr>(value: &str, flag: &str) -> Result<T, String> {
    value.parse().map_err(|_| format!("invalid {flag}"))
}

impl Config {
    pub fn load(mut args: impl Iterator<Item = String>) -> Result<Self, String> {
        let command = args.next().ok_or("expected replay, compare or serve")?;
        let serve = match command.as_str() {
            "serve" => true,
            "replay" | "compare" => false,
            _ => return Err(format!("unknown command {command}")),
        };
        let mut rate = 100;
        let mut burst = 20;
        let mut slots = 4096;
        let mut candidate_slots = None;
        let mut idle = 60;
        let mut listen = SocketAddr::from(([127, 0, 0, 1], 9000));
        let mut metrics = SocketAddr::from(([127, 0, 0, 1], 9108));
        let mut forward: Option<SocketAddr> = None;
        let mut seen = BTreeSet::new();
        while let Some(flag) = args.next() {
            if !seen.insert(flag.clone()) {
                return Err(format!("duplicate option {flag}"));
            }
            let value = args.next().ok_or_else(|| format!("missing {flag} value"))?;
            match flag.as_str() {
                "--rate" => rate = parse(&value, &flag)?,
                "--burst" => burst = parse(&value, &flag)?,
                "--max-flows" => slots = parse(&value, &flag)?,
                "--candidate-flows" if command == "compare" => {
                    candidate_slots = Some(parse(&value, &flag)?);
                }
                "--idle-secs" => idle = parse(&value, &flag)?,
                "--listen" if serve => listen = parse(&value, &flag)?,
                "--metrics" if serve => metrics = parse(&value, &flag)?,
                "--forward" if serve => forward = Some(parse(&value, &flag)?),
                _ => return Err(format!("unsupported option {flag}")),
            }
        }
        let limits = Limits::new(rate, burst, slots, Duration::from_secs(idle))?;
        let mode = if serve {
            let forward = forward.ok_or("serve requires --forward")?;
            if !listen.ip().is_loopback() || !metrics.ip().is_loopback() {
                return Err("listen and metrics addresses must be loopback".into());
            }
            if !forward.ip().is_loopback() || forward.port() == 0 || forward == listen {
                return Err("expected a distinct loopback destination with a nonzero port".into());
            }
            Mode::Serve {
                listen,
                forward,
                metrics,
            }
        } else if command == "compare" {
            let slots = candidate_slots.ok_or("compare requires --candidate-flows")?;
            Mode::Compare {
                candidate: Limits::new(rate, burst, slots, Duration::from_secs(idle))?,
            }
        } else {
            Mode::Replay
        };
        Ok(Self { mode, limits })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(line: &str) -> Result<Config, String> {
        Config::load(line.split_whitespace().map(String::from))
    }

    #[test]
    fn invalid_input_fails_closed() {
        for line in [
            "",
            "listen",
            "replay --rate",
            "replay --max-flows 0",
            "replay --rate 2 --rate 4",
            "replay --metrics 127.0.0.1:0",
            "replay --candidate-flows 2",
            "compare",
            "compare --candidate-flows 0",
            "compare --candidate-flows nope",
            "compare --candidate-flows 2 --candidate-flows 3",
            "compare --candidate-flows 2 --forward 127.0.0.1:9001",
            "serve --forward 127.0.0.1:9001 --candidate-flows 2",
            "serve",
            "serve --forward 127.0.0.1:9000",
            "serve --forward 127.0.0.1:0",
            "serve --forward 192.0.2.1:99",
            "serve --forward 127.0.0.1:7 --metrics 0.0.0.0:99",
            "serve --forward [::1]:7 --listen [::]:8000",
        ] {
            assert!(load(line).is_err(), "{line}");
        }
    }

    #[test]
    fn ipv6_endpoints_are_supported() {
        let cfg = load("serve --listen [::1]:0 --forward [::1]:9090").unwrap();
        assert!(matches!(cfg.mode, Mode::Serve { .. }));
    }
}
