use std::time::Duration;

use serde_json::{Value, json};

#[derive(Default)]
pub(crate) struct Metrics {
    acks: Histogram,
    bytes: u64,
    last_deadline: Duration,
    max_delay: Duration,
}

impl Metrics {
    pub fn enqueued(&mut self, deadline: Duration, elapsed: Duration, bytes: usize) {
        self.last_deadline = deadline;
        self.max_delay = self.max_delay.max(elapsed.saturating_sub(deadline));
        self.bytes += bytes as u64;
    }

    pub fn acknowledged(&mut self, latency: Duration) {
        self.acks.record(latency);
    }

    pub fn summary(&self, duration: Duration, elapsed: Duration) -> Value {
        // A full cycle includes any trailing pause. Traces and count-limited runs
        // have no explicit end time beyond the last event's deadline.
        let scheduled = duration.max(self.last_deadline);
        let rate =
            |n: u64, span: Duration| (!span.is_zero()).then(|| n as f64 / span.as_secs_f64());
        json!({
            "acknowledged": self.acks.count,
            "elapsed_ms": elapsed.as_millis(),
            "scheduled_ms": scheduled.as_millis(),
            "max_send_delay_ms": self.max_delay.as_secs_f64() * 1000.0,
            "bytes_sent": self.bytes,
            "target_records_per_sec": rate(self.acks.count, scheduled),
            "records_per_sec": rate(self.acks.count, elapsed),
            "mb_per_sec": rate(self.bytes, elapsed).map(|n| n / 1_000_000.0),
            "ack_ms": {
                "p50": self.acks.percentile(50),
                "p95": self.acks.percentile(95),
                "p99": self.acks.percentile(99),
            },
        })
    }
}

// Keep the leading seven bits of microsecond values. Each doubling of
// latency adds 64 buckets, with a maximum of 3,776 buckets for a u64.
#[derive(Default)]
struct Histogram {
    counts: Vec<u64>,
    count: u64,
}

impl Histogram {
    fn record(&mut self, latency: Duration) {
        let micros = u64::try_from(latency.as_micros()).unwrap_or(u64::MAX);
        let shift = micros.max(1).ilog2().saturating_sub(6);
        let index = (micros >> shift) as usize + 64 * shift as usize;
        if index >= self.counts.len() {
            self.counts.resize(index + 1, 0);
        }
        self.counts[index] += 1;
        self.count += 1;
    }

    fn percentile(&self, p: u128) -> Option<f64> {
        let mut rank = (u128::from(self.count) * p).div_ceil(100) as u64;
        for (index, &n) in self.counts.iter().enumerate() {
            if rank <= n {
                let shift = (index / 64).saturating_sub(1);
                let micros = ((index - 64 * shift) as u64) << shift;
                return Some(micros as f64 / 1000.0);
            }
            rank -= n;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_stays_bounded_and_within_bucket_precision() {
        let mut h = Histogram::default();
        assert_eq!(h.percentile(50), None);
        for i in 1..=100_000 {
            h.record(Duration::from_micros(i));
        }
        for p in [50, 95, 99] {
            let exact = p as f64;
            let measured = h.percentile(p).unwrap();
            assert!((exact * 63.0 / 64.0..=exact).contains(&measured));
        }
        h.record(Duration::MAX);
        assert_eq!(h.counts.len(), 3776);
        assert!(h.percentile(100).unwrap() > 1e16);
    }

    #[test]
    fn throughput_uses_wall_time_and_target_includes_trailing_pauses() {
        let mut metrics = Metrics::default();
        metrics.enqueued(
            Duration::from_secs(1),
            Duration::from_millis(1500),
            5_000_000,
        );
        metrics.acknowledged(Duration::from_micros(100));
        let result = metrics.summary(Duration::from_secs(2), Duration::from_secs(4));
        assert_eq!(result["target_records_per_sec"], 0.5);
        assert_eq!(result["records_per_sec"], 0.25);
        assert_eq!(result["mb_per_sec"], 1.25);
        assert_eq!(result["ack_ms"]["p95"], 0.1);
        assert_eq!(result["max_send_delay_ms"], 500.0);
        let trace = metrics.summary(Duration::ZERO, Duration::from_secs(4));
        assert_eq!(trace["target_records_per_sec"], 1.0);
    }

    #[test]
    fn no_fictitious_rate_or_percentiles_for_an_empty_window() {
        let empty = Metrics::default().summary(Duration::ZERO, Duration::from_secs(2));
        assert!(empty["target_records_per_sec"].is_null());
        assert!(empty["ack_ms"]["p99"].is_null());
        assert_eq!(empty["records_per_sec"], 0.0);
    }
}
