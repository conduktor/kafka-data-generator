use std::f64::consts::{PI, SQRT_2};
use std::time::Duration;

use serde::Deserialize;

use crate::Result;

#[derive(Deserialize)]
pub struct Stage {
    pub seconds: u32,
    #[serde(flatten)]
    curve: Curve,
}

#[derive(Deserialize)]
#[serde(tag = "shape", rename_all = "lowercase", deny_unknown_fields)]
enum Curve {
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
            Curve::Constant { rate } => t * f64::from(rate),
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
            Curve::Bell { .. } => {}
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
        if let Curve::Bell { base, peak, sigma } = stage.curve
            && (peak < base || sigma <= 0.0 || sigma > f64::from(stage.seconds))
        {
            return Err("bell requires peak >= base and 0 < sigma <= seconds".into());
        }
        total += stage.count(f64::from(stage.seconds));
    }
    if total < 1.0 {
        return Err("schedule must produce at least one message".into());
    }
    Ok(())
}

pub fn deadlines(stages: &[Stage], repeat: bool) -> impl Iterator<Item = Duration> {
    let mut start = Duration::ZERO;
    let mut credit = 0.0;
    let length = if repeat { usize::MAX } else { stages.len() };
    stages.iter().cycle().take(length).flat_map(move |stage| {
        let offset = start;
        start += Duration::from_secs(stage.seconds.into());
        // Keep fractional messages across stage boundaries, including quiet intervals.
        let carry = credit;
        let count = carry + stage.count(f64::from(stage.seconds));
        credit = count.fract();
        (1..=count as u64).map(move |n| offset + stage.deadline(n as f64 - carry))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(input: &str) -> Vec<Duration> {
        let stages = serde_json::from_str::<Vec<Stage>>(input).unwrap();
        validate(&stages).unwrap();
        deadlines(&stages, false).collect()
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
        let times: Vec<_> = deadlines(&stages, true).take(3).collect();
        assert!(times[0] < Duration::from_secs(1));
        assert!(times[1] > Duration::from_secs(1));
        assert_eq!(times[2], Duration::from_secs(2));
    }

    #[test]
    fn invalid_profiles_fail_before_running() {
        for input in [
            "[]",
            r#"[{"shape":"constant","rate":0,"seconds":1}]"#,
            r#"[{"shape":"linear","from":1,"to":5,"seconds":0}]"#,
            r#"[{"shape":"bell","peak":2,"sigma":0,"seconds":3}]"#,
            r#"[{"shape":"bell","base":4,"peak":2,"sigma":1,"seconds":3}]"#,
        ] {
            assert!(validate(&serde_json::from_str::<Vec<Stage>>(input).unwrap()).is_err());
        }
    }
}
