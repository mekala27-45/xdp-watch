use crate::metrics::Metrics;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

// One nanosecond at one packet/second earns one unit of credit.
const PACKET: u128 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Protocol {
    Tcp,
    Udp,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Flow {
    pub protocol: Protocol,
    pub source: SocketAddr,
    pub destination: SocketAddr,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    rate: u32,
    burst: u32,
    max_flows: usize,
    idle: Duration,
}

impl Limits {
    /// Evict only after a completely empty bucket could have refilled.
    pub fn new(
        rate: u32,
        burst: u32,
        max_flows: usize,
        idle: Duration,
    ) -> Result<Self, &'static str> {
        if rate == 0 || burst == 0 || max_flows == 0 || idle.is_zero() {
            return Err("rate, burst, max-flows and idle timeout must be positive");
        }
        if idle.as_nanos() * u128::from(rate) < u128::from(burst) * PACKET {
            return Err("idle timeout is shorter than a full refill");
        }
        Ok(Self {
            rate,
            burst,
            max_flows,
            idle,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    Allow,
    RateLimited,
    AtCapacity,
}

impl Decision {
    pub fn label(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::RateLimited => "rate_limited",
            Self::AtCapacity => "at_capacity",
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct ClockError;

impl fmt::Display for ClockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("packet timestamps must be nondecreasing")
    }
}

impl std::error::Error for ClockError {}

#[derive(Debug)]
struct Bucket {
    credit: u128,
    last: Duration,
}

#[derive(Debug)]
pub struct Limiter {
    limits: Limits,
    now: Duration,
    buckets: BTreeMap<Flow, Bucket>,
    // Keep exactly one time index entry per flow, even under repeated denials.
    expiry: BTreeSet<(Duration, Flow)>,
    metrics: Metrics,
}

impl Limiter {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            now: Duration::ZERO,
            buckets: BTreeMap::new(),
            expiry: BTreeSet::new(),
            metrics: Metrics::default(),
        }
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics
    }

    /// Expire quiet flows even when a scrape is the only activity.
    pub fn advance(&mut self, now: Duration) -> Result<(), ClockError> {
        if now < self.now {
            return Err(ClockError);
        }
        self.now = now;
        while let Some(&(last, flow)) = self.expiry.first() {
            if now - last < self.limits.idle {
                break;
            }
            self.expiry.pop_first();
            self.buckets.remove(&flow);
            self.metrics.expired = self.metrics.expired.saturating_add(1);
        }
        self.metrics.active = self.buckets.len();
        Ok(())
    }

    /// Charge one packet. A full table preserves all live buckets.
    pub fn decide(&mut self, flow: Flow, now: Duration) -> Result<Decision, ClockError> {
        self.advance(now)?;
        let cap = u128::from(self.limits.burst) * PACKET;
        let mut credit = cap;
        if let Some(bucket) = self.buckets.get(&flow) {
            self.expiry.remove(&(bucket.last, flow));
            let earned = (now - bucket.last).as_nanos() * u128::from(self.limits.rate);
            credit = cap.min(bucket.credit + earned);
        } else if self.buckets.len() >= self.limits.max_flows {
            self.metrics.capacity_drops = self.metrics.capacity_drops.saturating_add(1);
            return Ok(Decision::AtCapacity);
        }

        let decision = if credit >= PACKET {
            credit -= PACKET;
            self.metrics.allowed = self.metrics.allowed.saturating_add(1);
            Decision::Allow
        } else {
            self.metrics.rate_drops = self.metrics.rate_drops.saturating_add(1);
            Decision::RateLimited
        };
        self.buckets.insert(flow, Bucket { credit, last: now });
        self.expiry.insert((now, flow));
        self.metrics.active = self.buckets.len();
        Ok(decision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flow(port: u16) -> Flow {
        Flow {
            protocol: Protocol::Udp,
            source: ([127, 0, 0, 1], port).into(),
            destination: ([127, 0, 0, 1], 9000).into(),
        }
    }

    fn limiter() -> Limiter {
        Limiter::new(Limits::new(2, 2, 2, Duration::from_secs(2)).unwrap())
    }

    #[test]
    fn configuration_rejects_zeroes_and_early_refills() {
        for (rate, burst, slots, secs) in [(0, 1, 1, 1), (1, 0, 1, 1), (1, 1, 0, 1), (1, 1, 1, 0)] {
            assert!(Limits::new(rate, burst, slots, Duration::from_secs(secs)).is_err());
        }
        assert!(Limits::new(1, 2, 1, Duration::from_secs(1)).is_err());
        assert!(Limits::new(2, 1, 1, Duration::from_millis(500)).is_ok());
    }

    #[test]
    fn repeated_denials_preserve_partial_credit_and_bound_the_index() {
        let mut gate = limiter();
        let key = flow(1);
        for _ in 0..2 {
            assert_eq!(gate.decide(key, Duration::ZERO), Ok(Decision::Allow));
        }
        for ms in 0..500 {
            let result = gate.decide(key, Duration::from_millis(ms));
            assert_eq!(result, Ok(Decision::RateLimited));
            assert_eq!(gate.expiry.len(), 1);
        }
        let at_boundary = gate.decide(key, Duration::from_millis(500));
        assert_eq!(at_boundary, Ok(Decision::Allow));
        assert_eq!(gate.metrics().rate_drops, 500);
    }

    #[test]
    fn clock_reversal_has_no_side_effects() {
        let mut gate = limiter();
        gate.decide(flow(1), Duration::from_secs(1)).unwrap();
        let before = gate.metrics();
        assert_eq!(gate.decide(flow(2), Duration::ZERO), Err(ClockError));
        assert_eq!(before, gate.metrics());
        assert_eq!(gate.buckets.len(), 1);
    }

    #[test]
    fn large_durations_and_rates_cannot_overflow_or_overfill() {
        let limits = Limits::new(u32::MAX, 1, 1, Duration::MAX).unwrap();
        let mut gate = Limiter::new(limits);
        gate.decide(flow(1), Duration::ZERO).unwrap();
        let later = Duration::MAX - Duration::from_nanos(1);
        assert_eq!(gate.decide(flow(1), later), Ok(Decision::Allow));
        assert_eq!(gate.decide(flow(1), later), Ok(Decision::RateLimited));
    }
}
