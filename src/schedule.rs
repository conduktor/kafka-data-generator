use std::f64::consts::{PI, SQRT_2, TAU};
use std::time::Duration;

use serde::Deserialize;

use crate::{Limit, Result};

#[derive(Deserialize)]
pub struct Stage {
    pub seconds: u32,
    seed: Option<u64>,
    #[serde(flatten)]
    curve: Curve,
}

#[derive(Deserialize)]
#[serde(tag = "shape", rename_all = "lowercase", deny_unknown_fields)]
enum Curve {
    Pause,
    Stairs {
        from: u32,
        to: u32,
        levels: u32,
    },
    Burst {
        #[serde(default)]
        base: u32,
        peak: u32,
        period_ms: u32,
        width_ms: u32,
    },
    Sine {
        #[serde(default)]
        base: u32,
        peak: u32,
        period_ms: u32,
    },
    Exponential {
        from: u32,
        to: u32,
    },
    Constant {
        rate: u32,
    },
    Linear {
        from: u32,
        to: u32,
    },
    Bell {
        #[serde(default)]
        base: u32,
        peak: u32,
        sigma: f64,
    },
}

impl Stage {
    // Integral of the requested messages/second from the start of this stage.
    fn count(&self, t: f64) -> f64 {
        let duration = f64::from(self.seconds);
        match self.curve {
            Curve::Pause => 0.0,
            Curve::Constant { rate } => t * f64::from(rate),
            Curve::Stairs { from, to, levels } => {
                let width = duration / f64::from(levels);
                let complete = (t / width).floor().min(f64::from(levels - 1));
                let step = (f64::from(to) - f64::from(from)) / f64::from(levels - 1);
                // Sum complete plateaus and the partial one at time t.
                f64::from(from) * t + step * complete * (t - width * (complete + 1.0) / 2.0)
            }
            Curve::Burst {
                base,
                peak,
                period_ms,
                width_ms,
            } => {
                let period = f64::from(period_ms);
                let width = f64::from(width_ms);
                let ms = t * 1000.0;
                let on_ms = (ms / period).floor() * width + (ms % period).min(width);
                f64::from(base) * t + f64::from(peak - base) * on_ms / 1000.0
            }
            Curve::Sine {
                base,
                peak,
                period_ms,
            } => {
                let frequency = TAU * 1000.0 / f64::from(period_ms);
                let phase = (t * 1000.0 % f64::from(period_ms)) * TAU / f64::from(period_ms);
                f64::from(base) * t
                    + f64::from(peak - base) / 2.0 * (t - libm::sin(phase) / frequency)
            }
            Curve::Exponential { from, to } => {
                let k = libm::log(f64::from(to) / f64::from(from)) / duration;
                if from == to {
                    f64::from(from) * t
                } else {
                    f64::from(from) * libm::expm1(k * t) / k
                }
            }
            Curve::Linear { from, to } => {
                t * (f64::from(from) + (f64::from(to) - f64::from(from)) * t / (2.0 * duration))
            }
            Curve::Bell { base, peak, sigma } => {
                let center = duration / 2.0;
                let integral = sigma
                    * (PI / 2.0).sqrt()
                    * (libm::erf((t - center) / (SQRT_2 * sigma))
                        + libm::erf(center / (SQRT_2 * sigma)));
                t * f64::from(base) + integral * f64::from(peak - base)
            }
        }
    }

    // Invert the cumulative count so slow acknowledgements cannot shift the next deadline.
    fn deadline(&self, target: f64) -> Duration {
        if target <= 0.0 {
            return Duration::ZERO;
        }
        let duration = f64::from(self.seconds);
        match self.curve {
            Curve::Constant { rate } => return Duration::from_secs_f64(target / f64::from(rate)),
            Curve::Linear { from, to } => {
                let from = f64::from(from);
                let slope = (f64::from(to) - from) / duration;
                // Rationalized quadratic root also covers equal rates and ramps starting at zero.
                let rate = (from * from + 2.0 * slope * target).max(0.0).sqrt();
                return Duration::from_secs_f64(2.0 * target / (from + rate));
            }
            Curve::Exponential { from, to } if from != to => {
                let k = libm::log(f64::from(to) / f64::from(from)) / duration;
                let t = libm::log1p(target * k / f64::from(from)) / k;
                return Duration::from_secs_f64(t.min(duration));
            }
            _ => {}
        }
        let (mut low, mut high) = (0.0, duration);
        for _ in 0..48 {
            let mid = (low + high) / 2.0;
            if self.count(mid) < target {
                low = mid;
            } else {
                high = mid;
            }
        }
        Duration::from_secs_f64(high)
    }
}

pub fn validate(stages: &[Stage]) -> Result<()> {
    let mut total = 0.0;
    for stage in stages {
        if stage.seconds == 0 {
            return Err("stage duration must be positive".into());
        }
        match stage.curve {
            Curve::Bell { base, peak, sigma }
                if peak < base || sigma <= 0.0 || sigma > f64::from(stage.seconds) =>
            {
                return Err("bell requires peak >= base and 0 < sigma <= seconds".into());
            }
            Curve::Stairs { levels, .. } if levels < 2 => {
                return Err("stairs requires at least two levels".into());
            }
            Curve::Burst {
                base,
                peak,
                period_ms,
                width_ms,
            } if peak < base || width_ms == 0 || width_ms > period_ms => {
                return Err("burst requires peak >= base and 0 < width_ms <= period_ms".into());
            }
            Curve::Sine {
                base,
                peak,
                period_ms,
            } if peak < base || period_ms == 0 => {
                return Err("sine requires peak >= base and a positive period_ms".into());
            }
            Curve::Exponential { from: 0, .. } | Curve::Exponential { to: 0, .. } => {
                return Err("exponential requires positive start and end rates".into());
            }
            _ => {}
        }
        total += stage.count(f64::from(stage.seconds));
    }
    if total > (1u64 << 53) as f64 {
        return Err("schedule exceeds the precision of the rate calculation".into());
    }
    if total < 1.0 {
        return Err("schedule must produce at least one message".into());
    }
    Ok(())
}

fn spans(
    stages: &[Stage],
    repeat: bool,
    tail: Duration,
) -> impl Iterator<Item = (&Stage, Duration, f64, u64)> {
    let mut start = Duration::ZERO;
    let mut credit = 0.0;
    let length = if repeat { usize::MAX } else { stages.len() };
    stages
        .iter()
        .cycle()
        .take(length)
        .enumerate()
        .map(move |(index, stage)| {
            let offset = start;
            start += Duration::from_secs(stage.seconds.into());
            // A lifecycle flushes delayed events before the next cycle begins.
            if !tail.is_zero() && (index + 1).is_multiple_of(stages.len()) {
                start += tail;
            }
            // Keep fractional messages across stage boundaries, including quiet intervals.
            let carry = credit;
            let count = carry + stage.count(f64::from(stage.seconds));
            credit = count.fract();
            (stage, offset, carry, count as u64)
        })
}

pub fn cycle(stages: &[Stage]) -> (Duration, u128) {
    spans(stages, false, Duration::ZERO).fold(
        (Duration::ZERO, 0),
        |(_, records), (stage, start, _, n)| {
            (
                start + Duration::from_secs(stage.seconds.into()),
                records + u128::from(n),
            )
        },
    )
}

pub fn deadlines(stages: &[Stage], limit: Limit) -> impl Iterator<Item = Duration> {
    deadlines_with_tail(stages, limit, Duration::ZERO)
}

pub fn deadlines_with_tail(
    stages: &[Stage],
    limit: Limit,
    tail: Duration,
) -> impl Iterator<Item = Duration> {
    let max = match limit {
        Limit::Count(n) => n.get(),
        _ => usize::MAX,
    };
    spans(stages, !matches!(limit, Limit::Default), tail)
        .flat_map(|(stage, offset, carry, count)| {
            let mut rng = stage.seed.map(fastrand::Rng::with_seed);
            let volume = stage.count(f64::from(stage.seconds));
            let mut previous = 0.0;
            (1..=count).map(move |n| {
                // A seeded stage keeps its exact volume. Sample sorted arrival
                // quantiles one at a time, without allocating or sorting a trace.
                let target = if let Some(rng) = &mut rng {
                    let remaining = (count - n + 1) as f64;
                    let fraction = -libm::expm1(libm::log1p(-rng.f64()) / remaining);
                    previous += (volume - previous) * fraction;
                    previous
                } else {
                    n as f64 - carry
                };
                offset + stage.deadline(target)
            })
        })
        .take(max)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(input: &str) -> Vec<Duration> {
        let stages = serde_json::from_str::<Vec<Stage>>(input).unwrap();
        validate(&stages).unwrap();
        deadlines(&stages, Limit::Default).collect()
    }

    #[test]
    fn ramp_carries_fractions_across_a_pause() {
        let times = plan(
            r#"[
            {"shape":"linear","from":0,"to":3,"seconds":1},
            {"shape":"constant","rate":0,"seconds":2},
            {"shape":"linear","from":3,"to":0,"seconds":1}
        ]"#,
        );
        assert_eq!(times.len(), 3);
        assert!((times[0].as_secs_f64() - (2.0_f64 / 3.0).sqrt()).abs() < 1e-8);
        assert!((times[1].as_secs_f64() - (4.0 - (2.0_f64 / 3.0).sqrt())).abs() < 1e-8);
        assert!((times[2].as_secs_f64() - 4.0).abs() < 1e-7);
    }

    #[test]
    fn bell_has_the_expected_area_and_peak() {
        let times = plan(r#"[{"shape":"bell","base":2,"peak":102,"sigma":1,"seconds":10}]"#);
        assert_eq!(times.len(), 270);
        assert!(times.windows(2).all(|w| w[0] < w[1]));
        let bucket = |n| times.iter().filter(|t| t.as_secs() == n).count();
        assert!(bucket(4) > 85 && bucket(5) > 85);
        assert!(bucket(0) <= 3 && bucket(9) <= 3);
    }

    #[test]
    fn repeating_a_profile_keeps_its_fractional_remainder() {
        let stages: Vec<Stage> =
            serde_json::from_str(r#"[{"shape":"linear","from":0,"to":3,"seconds":1}]"#).unwrap();
        let times: Vec<_> = deadlines(&stages, Limit::Continuous).take(3).collect();
        assert!(times[0] < Duration::from_secs(1));
        assert!(times[1] > Duration::from_secs(1));
        assert_eq!(times[2], Duration::from_secs(2));
    }

    #[test]
    fn stairs_keep_each_level_for_the_same_duration() {
        let times = plan(r#"[{"shape":"stairs","from":2,"to":8,"levels":4,"seconds":8}]"#);
        let per_level: Vec<_> = (0..4)
            .map(|n| {
                times
                    .iter()
                    .filter(|t| {
                        t.as_secs_f64() > 2.0 * n as f64 && t.as_secs_f64() <= 2.0 * (n + 1) as f64
                    })
                    .count()
            })
            .collect();
        assert_eq!(per_level, [4, 8, 12, 16]);
        let reverse = plan(r#"[{"shape":"stairs","from":4,"to":0,"levels":3,"seconds":3}]"#);
        assert_eq!(reverse.len(), 6);
        assert_eq!(reverse.last(), Some(&Duration::from_secs(2)));
    }

    #[test]
    fn bursts_stop_during_gaps_and_resume_after_pause() {
        let times = plan(
            r#"[
            {"shape":"burst","seconds":3,"peak":4,"period_ms":2000,"width_ms":500},
            {"shape":"pause","seconds":2},
            {"shape":"constant","rate":1,"seconds":1}
        ]"#,
        );
        assert_eq!(
            times.iter().map(Duration::as_millis).collect::<Vec<_>>(),
            [250, 500, 2250, 2500, 6000]
        );
    }

    #[test]
    fn sine_and_exponential_integrate_the_requested_rates() {
        let sine = plan(r#"[{"shape":"sine","seconds":4,"base":10,"peak":90,"period_ms":2000}]"#);
        assert_eq!(sine.len(), 200);
        assert_eq!(sine[99], Duration::from_secs(2));
        assert!(sine[49] - sine[48] < sine[1] - sine[0]);
        let rising = plan(r#"[{"shape":"exponential","seconds":5,"from":10,"to":1000}]"#);
        let falling = plan(r#"[{"shape":"exponential","seconds":5,"from":1000,"to":10}]"#);
        assert_eq!(rising.len(), 1074);
        assert_eq!(rising.len(), falling.len());
        assert!(rising[1] - rising[0] > rising[900] - rising[899]);
        assert!(falling[1] - falling[0] < falling[900] - falling[899]);
    }

    #[test]
    fn randomized_arrivals_keep_the_count_and_reproduce_by_seed() {
        let input = r#"[{"shape":"linear","from":0,"to":100,"seconds":3,"seed":42}]"#;
        let times = plan(input);
        assert_eq!(times.len(), 150);
        assert_eq!(times, plan(input));
        assert_ne!(times, plan(&input.replace("42", "43")));
        assert!(times.windows(2).all(|t| t[0] < t[1]));
        assert!(times[149] < Duration::from_secs(3));
    }

    #[test]
    fn invalid_profiles_fail_before_running() {
        for input in [
            "[]",
            r#"[{"shape":"burst","seconds":2,"peak":10,"period_ms":50,"width_ms":100}]"#,
            r#"[{"shape":"stairs","seconds":1,"from":2,"to":8,"levels":1}]"#,
            r#"[{"shape":"sine","peak":1,"period_ms":0,"seconds":10}]"#,
            r#"[{"shape":"exponential","from":0,"to":10,"seconds":1}]"#,
            r#"[{"shape":"constant","rate":4294967295,"seconds":4294967295}]"#,
            r#"[{"shape":"constant","rate":0,"seconds":1}]"#,
            r#"[{"shape":"linear","from":1,"to":5,"seconds":0}]"#,
            r#"[{"shape":"bell","peak":2,"sigma":0,"seconds":3}]"#,
            r#"[{"shape":"bell","base":4,"peak":2,"sigma":1,"seconds":3}]"#,
        ] {
            assert!(validate(&serde_json::from_str::<Vec<Stage>>(input).unwrap()).is_err());
        }
    }
}
