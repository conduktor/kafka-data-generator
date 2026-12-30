use std::{collections::BTreeMap, time::Duration};

use serde_json::{Value, json};

#[derive(Default)]
pub(crate) struct Metrics {
    acks: Histogram,
    sizes: SizeStats,
    last_deadline: Duration,
    max_delay: Duration,
}

impl Metrics {
    pub fn enqueued(&mut self, deadline: Duration, elapsed: Duration, bytes: usize) {
        self.last_deadline = deadline;
        self.max_delay = self.max_delay.max(elapsed.saturating_sub(deadline));
        self.sizes.record(bytes);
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
            "bytes_sent": self.sizes.total,
            "value_bytes": self.sizes.summary(),
            "target_records_per_sec": rate(self.acks.count, scheduled),
            "records_per_sec": rate(self.acks.count, elapsed),
            "mb_per_sec": rate(self.sizes.total, elapsed).map(|n| n / 1_000_000.0),
            "ack_ms": {
                "p50": self.acks.percentile(50),
                "p95": self.acks.percentile(95),
                "p99": self.acks.percentile(99),
            },
        })
    }
}

#[derive(Default)]
pub(crate) struct SizeStats {
    count: u64,
    total: u64,
    min: usize,
    max: usize,
    counts: BTreeMap<usize, u64>,
    bucketed: bool,
}

impl SizeStats {
    // Preserve exact sizes, even adjacent ones, for typical workloads. On a
    // long stream with many distinct sizes, keep seven significant bits like
    // the latency histogram. This leaves at most 3,776 keys on 64-bit hosts.
    fn bucket(bytes: usize) -> usize {
        let shift = bytes.max(1).ilog2().saturating_sub(6);
        bytes >> shift << shift
    }

    pub(crate) fn record(&mut self, bytes: usize) {
        if self.count == 0 || bytes < self.min {
            self.min = bytes;
        }
        self.max = self.max.max(bytes);
        self.total += bytes as u64;
        self.count += 1;
        let key = if self.bucketed {
            Self::bucket(bytes)
        } else {
            bytes
        };
        *self.counts.entry(key).or_default() += 1;
        if !self.bucketed && self.counts.len() > 4096 {
            self.bucketed = true;
            for (size, n) in std::mem::take(&mut self.counts) {
                *self.counts.entry(Self::bucket(size)).or_default() += n;
            }
        }
    }

    pub(crate) fn summary(&self) -> Value {
        let percentile = |p| {
            nearest_rank(self.count, p, self.counts.iter().map(|(&k, &n)| (k, n)))
                .map(|size| size.max(self.min))
        };
        let mut summary = json!({
            "count": self.count,
            "total": self.total,
            "min": (self.count > 0).then_some(self.min),
            "max": (self.count > 0).then_some(self.max),
            "mean": (self.count > 0).then(|| self.total as f64 / self.count as f64),
            "p50": percentile(50),
            "p95": percentile(95),
            "p99": percentile(99),
        });
        if self.bucketed {
            summary["percentiles_approximate"] = Value::Bool(true);
        }
        summary
    }
}

fn nearest_rank(count: u64, p: u128, bins: impl Iterator<Item = (usize, u64)>) -> Option<usize> {
    let mut rank = (u128::from(count) * p).div_ceil(100) as u64;
    for (key, n) in bins {
        if rank <= n {
            return Some(key);
        }
        rank -= n;
    }
    None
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
        let index = nearest_rank(self.count, p, self.counts.iter().copied().enumerate())?;
        let shift = (index / 64).saturating_sub(1);
        let micros = ((index - 64 * shift) as u64) << shift;
        Some(micros as f64 / 1000.0)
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
        assert_eq!(
            empty["value_bytes"],
            json!({
                "count": 0, "total": 0, "min":null, "max":null, "mean":null,
                "p50":null, "p95":null, "p99":null,
            })
        );
    }

    #[test]
    fn tombstones_count_as_zero_and_adjacent_sizes_stay_distinct() {
        let mut metrics = Metrics::default();
        for bytes in [1001, 0, 1000] {
            metrics.enqueued(Duration::ZERO, Duration::ZERO, bytes);
            metrics.acknowledged(Duration::ZERO);
        }
        let report = metrics.summary(Duration::ZERO, Duration::from_secs(1));
        assert_eq!(report["bytes_sent"], 2001);
        assert_eq!(
            report["value_bytes"],
            json!({
                "count": 3, "total": 2001, "min": 0, "max": 1001, "mean": 667.0,
                "p50": 1000, "p95": 1001, "p99": 1001,
            })
        );
    }

    #[test]
    fn weighted_sizes_use_nearest_rank_not_interpolation() {
        let mut sizes = SizeStats::default();
        for (size, count) in [(100_000, 100), (5_000, 900), (500, 9_000)] {
            for _ in 0..count {
                sizes.record(size);
            }
        }
        assert_eq!(
            sizes.summary(),
            json!({
                "count": 10_000, "total": 19_000_000, "min": 500, "max": 100_000, "mean": 1900.0,
                "p50": 500, "p95": 5_000, "p99": 5_000,
            })
        );
    }

    #[test]
    fn many_distinct_sizes_bound_memory_and_preserve_totals() {
        let mut sizes = SizeStats::default();
        for n in 1..=100_000 {
            sizes.record(n);
        }
        let summary = sizes.summary();
        assert_eq!(summary["percentiles_approximate"], true);
        assert!(sizes.counts.len() <= 3776);
        assert_eq!(summary["count"], 100_000);
        assert_eq!(summary["total"], 5_000_050_000_u64);
        assert_eq!(summary["min"], 1);
        assert_eq!(summary["max"], 100_000);
        assert_eq!(summary["mean"], 50_000.5);
        for p in [50, 95, 99] {
            let exact = p * 1000;
            let measured = summary[format!("p{p}")].as_u64().unwrap();
            assert!((exact * 63 / 64..=exact).contains(&measured));
        }
    }
}
