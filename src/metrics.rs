//! Bounded Prometheus time series. A scrape never includes peer addresses.

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Metrics {
    pub allowed: u64,
    pub rate_drops: u64,
    pub capacity_drops: u64,
    pub active: usize,
    pub expired: u64,
    pub forwarded: u64,
    pub send_errors: u64,
}

impl Metrics {
    pub fn render(&self) -> String {
        format!(
            concat!(
                "# HELP xdp_watch_packets_total Packet decisions by outcome.\n",
                "# TYPE xdp_watch_packets_total counter\n",
                "xdp_watch_packets_total{{decision=\"allow\"}} {}\n",
                "xdp_watch_packets_total{{decision=\"rate_limited\"}} {}\n",
                "xdp_watch_packets_total{{decision=\"at_capacity\"}} {}\n",
                "# HELP xdp_watch_active_flows Tracked flows after expiry.\n",
                "# TYPE xdp_watch_active_flows gauge\n",
                "xdp_watch_active_flows {}\n",
                "# HELP xdp_watch_expired_flows_total Buckets removed after inactivity.\n",
                "# TYPE xdp_watch_expired_flows_total counter\n",
                "xdp_watch_expired_flows_total {}\n",
                "# HELP xdp_watch_forwarded_total Datagrams accepted by the output socket.\n",
                "# TYPE xdp_watch_forwarded_total counter\n",
                "xdp_watch_forwarded_total {}\n",
                "# HELP xdp_watch_send_errors_total Failed or incomplete UDP sends.\n",
                "# TYPE xdp_watch_send_errors_total counter\n",
                "xdp_watch_send_errors_total {}\n",
            ),
            self.allowed,
            self.rate_drops,
            self.capacity_drops,
            self.active,
            self.expired,
            self.forwarded,
            self.send_errors,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_series_are_present_before_the_first_packet() {
        let body = Metrics::default().render();
        let series: Vec<_> = body.lines().filter(|s| !s.starts_with('#')).collect();
        assert_eq!(series.len(), 7);
        assert!(series.iter().all(|line| line.ends_with(" 0")));
        assert_eq!(body.matches("# TYPE ").count(), 5);
        assert!(body.ends_with('\n'));
    }
}
