use std::collections::BTreeMap;

use fastrand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Result;

pub(crate) const MAX_BYTES: usize = 1 << 20;

// Check every configured byte bucket before the first record reaches Kafka.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum SampleMode {
    Validate,
    Generate,
}

#[derive(Deserialize, Serialize)]
#[serde(
    untagged,
    expecting = "a byte count or an array of {bytes, weight} entries"
)]
pub(crate) enum ByteSize {
    Fixed(usize),
    Mix(Vec<WeightedSize>),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WeightedSize {
    bytes: usize,
    weight: u32,
}

impl ByteSize {
    pub fn validate(&self) -> Result<()> {
        let valid = |size| (1..=MAX_BYTES).contains(&size);
        let allowed = match self {
            Self::Fixed(n) => valid(*n),
            Self::Mix(entries) => {
                !entries.is_empty() && entries.iter().all(|e| valid(e.bytes) && e.weight > 0)
            }
        };
        if !allowed {
            return Err(format!(
                "size must be 1..={MAX_BYTES} bytes or a nonempty list of sizes with positive weights"
            ).into());
        }
        Ok(())
    }

    pub fn sample(&self, rng: &mut Rng) -> usize {
        match self {
            Self::Fixed(n) => *n,
            Self::Mix(entries) => {
                let total: u64 = entries.iter().map(|e| u64::from(e.weight)).sum();
                let mut draw = rng.u64(..total);
                for entry in entries {
                    if draw < u64::from(entry.weight) {
                        return entry.bytes;
                    }
                    draw -= u64::from(entry.weight);
                }
                unreachable!("validated nonempty distribution")
            }
        }
    }

    pub fn minimum(&self) -> usize {
        match self {
            Self::Fixed(n) => *n,
            Self::Mix(entries) => entries.iter().map(|e| e.bytes).min().unwrap_or_default(),
        }
    }

    fn maximum(&self) -> usize {
        match self {
            Self::Fixed(n) => *n,
            Self::Mix(entries) => entries.iter().map(|e| e.bytes).max().unwrap_or_default(),
        }
    }

    pub fn contains(&self, size: usize) -> bool {
        match self {
            Self::Fixed(n) => *n == size,
            Self::Mix(entries) => entries.iter().any(|e| e.bytes == size),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Spec {
    Uniform { cardinality: u32 },
    Zipf { cardinality: u32, exponent: f64 },
    Hot { cardinality: u32, share: f64 },
    Bytes { size: ByteSize },
}

#[derive(Default, Deserialize)]
#[serde(try_from = "BTreeMap<String, Spec>")]
pub(crate) struct Variables(BTreeMap<String, (u64, Distribution)>);

enum Distribution {
    Uniform(u32),
    Zipf(Zipf),
    Hot(u32, f64),
    Bytes(ByteSize),
}

impl TryFrom<BTreeMap<String, Spec>> for Variables {
    type Error = Box<dyn std::error::Error>;

    fn try_from(specs: BTreeMap<String, Spec>) -> Result<Self> {
        let mut vars = BTreeMap::new();
        for (name, spec) in specs {
            if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err(
                    format!("invalid variable name '{name}', use letters, digits or _").into(),
                );
            }
            let distribution = match spec {
                Spec::Uniform { cardinality } if cardinality > 0 => {
                    Distribution::Uniform(cardinality)
                }
                Spec::Uniform { .. } => {
                    return Err(format!("'{name}' requires cardinality >= 1").into());
                }
                Spec::Zipf {
                    cardinality,
                    exponent,
                } if cardinality > 0 && exponent > 0.0 => {
                    Distribution::Zipf(Zipf::new(cardinality, exponent))
                }
                Spec::Zipf { .. } => {
                    return Err(
                        format!("'{name}' requires cardinality >= 1 and exponent > 0").into(),
                    );
                }
                Spec::Hot { cardinality, share }
                    if cardinality > 1 && (0.0..=1.0).contains(&share) =>
                {
                    Distribution::Hot(cardinality, share)
                }
                Spec::Hot { .. } => {
                    return Err(
                        format!("'{name}' requires cardinality >= 2 and 0 <= share <= 1").into(),
                    );
                }
                Spec::Bytes { size } => {
                    size.validate()?;
                    Distribution::Bytes(size)
                }
            };
            // Stable FNV-1a name hash. Adding another variable must never move a key.
            let stream = name.bytes().fold(0xcbf29ce484222325_u64, |hash, b| {
                (hash ^ u64::from(b)).wrapping_mul(0x100000001b3)
            });
            vars.insert(name, (stream, distribution));
        }
        Ok(Self(vars))
    }
}

impl Variables {
    pub(crate) fn sampler(
        &self,
        seed: u64,
        index: usize,
        mode: SampleMode,
    ) -> impl FnMut(&str) -> Result<Value> {
        // Bound repeated references as well as individual fields.
        let mut remaining = MAX_BYTES;
        move |name| {
            let &(stream, ref distribution) = self
                .0
                .get(name)
                .ok_or_else(|| format!("unknown source variable '{name}'"))?;
            // Address samples independently, even when delayed records arrive out of order.
            let stream_seed = Rng::with_seed(seed ^ stream).u64(..);
            let mut rng = Rng::with_seed(stream_seed ^ index as u64);
            Ok(match *distribution {
                Distribution::Uniform(n) => rng.u32(..n).into(),
                Distribution::Zipf(ref law) => law.sample(&mut rng).into(),
                Distribution::Hot(n, share) => {
                    if rng.f64() < share { 0 } else { rng.u32(1..n) }.into()
                }
                Distribution::Bytes(ref sizes) => {
                    // A rare large field must fit even in the smallest padded value.
                    let size = match mode {
                        SampleMode::Validate => sizes.maximum(),
                        SampleMode::Generate => sizes.sample(&mut rng),
                    };
                    remaining = remaining
                        .checked_sub(size)
                        .ok_or("generated bytes exceed 1 MiB per source row")?;
                    ascii(&mut rng, size)?.into()
                }
            })
        }
    }
}

// Rejection sampling in power-of-two bins. For ranks [a, 2a), a^-s bounds
// every rank's weight from above. Only 32 bins even for four billion keys.
struct Zipf {
    cardinality: u32,
    exponent: f64,
    cumulative: Vec<f64>,
}

impl Zipf {
    fn new(cardinality: u32, exponent: f64) -> Self {
        let mut total = 0.0;
        let cumulative = (0..=cardinality.ilog2())
            .map(|i| {
                let first = 1u32 << i;
                let width = first.min(cardinality - first + 1);
                total += f64::from(width) * libm::pow(f64::from(first), -exponent);
                total
            })
            .collect();
        Self {
            cardinality,
            exponent,
            cumulative,
        }
    }

    fn sample(&self, rng: &mut Rng) -> u32 {
        loop {
            let target = rng.f64() * self.cumulative.last().unwrap();
            let first = 1u32 << self.cumulative.partition_point(|&weight| weight <= target);
            let last = self.cardinality.min(first + (first - 1));
            let rank = rng.u32(first..=last);
            if rank == first
                || rng.f64() < libm::pow(f64::from(first) / f64::from(rank), self.exponent)
            {
                return rank - 1;
            }
        }
    }
}

pub(crate) fn ascii(rng: &mut Rng, size: usize) -> Result<String> {
    // Printable ASCII with no JSON escaping. The field has exactly size bytes.
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut bytes = vec![0; size];
    for chunk in bytes.chunks_mut(8) {
        for (byte, random) in chunk.iter_mut().zip(rng.u64(..).to_le_bytes()) {
            *byte = ALPHABET[usize::from(random & 63)];
        }
    }
    Ok(String::from_utf8(bytes)?)
}
