use std::io::{self, Write};
use std::time::Duration;
use xdp_watch::{ClockError, Decision, Flow, Limiter, Limits};

const ORDER: [Decision; 3] = [Decision::Allow, Decision::RateLimited, Decision::AtCapacity];

fn index(decision: Decision) -> usize {
    match decision {
        Decision::Allow => 0,
        Decision::RateLimited => 1,
        Decision::AtCapacity => 2,
    }
}

pub(crate) struct Comparison {
    baseline: Limiter,
    candidate: Limiter,
    transitions: [[u64; 3]; 3],
}

impl Comparison {
    pub(crate) fn new(baseline: Limits, candidate: Limits) -> Self {
        Self {
            baseline: Limiter::new(baseline),
            candidate: Limiter::new(candidate),
            transitions: [[0; 3]; 3],
        }
    }

    pub(crate) fn observe(&mut self, flow: Flow, at: Duration) -> Result<(), ClockError> {
        // Both clocks start at zero and see the same timestamps in the same order.
        let before = self.baseline.decide(flow, at)?;
        let after = self.candidate.decide(flow, at)?;
        self.transitions[index(before)][index(after)] += 1;
        Ok(())
    }

    pub(crate) fn write_csv(&self, mut out: impl Write) -> io::Result<()> {
        writeln!(out, "baseline,candidate,packets")?;
        for before in ORDER {
            for after in ORDER {
                let count = self.transitions[index(before)][index(after)];
                writeln!(out, "{},{},{count}", before.label(), after.label())?;
            }
        }
        Ok(())
    }
}
