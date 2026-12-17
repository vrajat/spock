//! Percentiles and means.

use serde_json::{Value, json};

/// Nearest-rank percentile of sorted values; `p` in 0..=100.
fn rank(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[idx.clamp(1, sorted.len()) - 1]
}

/// The p50 of `values` (0 when empty).
pub fn p50(values: &[f64]) -> f64 {
    summary(values).p50
}

/// Summary of a sample.
#[derive(Clone, Copy, Debug, Default)]
pub struct Summary {
    pub n: usize,
    pub mean: f64,
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub max: f64,
}

pub fn summary(values: &[f64]) -> Summary {
    let mut v: Vec<f64> = values.iter().copied().filter(|x| x.is_finite()).collect();
    v.sort_by(|a, b| a.total_cmp(b));
    Summary {
        n: v.len(),
        mean: if v.is_empty() {
            0.0
        } else {
            v.iter().sum::<f64>() / v.len() as f64
        },
        p50: rank(&v, 50.0),
        p90: rank(&v, 90.0),
        p99: rank(&v, 99.0),
        max: v.last().copied().unwrap_or(0.0),
    }
}

/// `{n, mean, p50, p90, p99, max}` of `values`.
pub fn pcts(values: &[f64]) -> Value {
    let s = summary(values);
    json!({"n": s.n, "mean": s.mean, "p50": s.p50, "p90": s.p90, "p99": s.p99, "max": s.max})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        let s = summary(&v);
        assert_eq!((s.p50, s.p90, s.p99, s.max), (50.0, 90.0, 99.0, 100.0));
        assert_eq!(summary(&[]).p50, 0.0);
    }
}
