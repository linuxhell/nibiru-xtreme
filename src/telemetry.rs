//! Per-transfer bounded statistics. No URLs, headers, filenames or raw errors.
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

pub(crate) type SharedStats = Arc<Mutex<Stats>>;
#[derive(Default)]
pub(crate) struct Stats {
    pub origin_history: Vec<(u64, u64)>,
    workers: BTreeMap<usize, Value>,
    retries: VecDeque<Value>,
    samples: VecDeque<u64>,
    ranges: u64,
    retry_count: u64,
}
impl Stats {
    pub fn range(&mut self, worker: usize, start: u64, end: u64, protocol: reqwest::Version) {
        self.ranges += 1;
        self.workers.insert(
            worker,
            json!({"start":start,"end":end,"protocol":format!("{protocol:?}")}),
        );
    }
    pub fn record(&mut self, event: &str, detail: &str) {
        let field = |name: &str| {
            detail
                .split_whitespace()
                .filter_map(|v| v.split_once('='))
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v)
        };
        let number = |name: &str| field(name).and_then(|n| n.parse::<u64>().ok());
        match event {
            "http.range_retry" | "http.range_body_retry" => {
                self.retry_count += 1;
                if self.retries.len() >= 16 {
                    self.retries.pop_front();
                }
                let reason = match field("transport_error") {
                    Some("timeout") => "timeout",
                    Some("connect") => "connect",
                    Some(_) => "request",
                    None if event == "http.range_body_retry" => "body",
                    _ => "http",
                };
                self.retries.push_back(json!({"reason":reason,"worker":number("worker"),"status":number("status"),"waitMs":number("wait_ms"),"attempt":number("retry")}));
            }
            "http.progress" => {
                if let Some(speed) = number("speed_bytes_per_second") {
                    if self.samples.len() >= 30 {
                        self.samples.pop_front();
                    }
                    self.samples.push_back(speed);
                }
            }
            _ => {}
        }
    }
    pub fn snapshot(&self, remaining: u64) -> Value {
        let mut speeds: Vec<_> = self.samples.iter().copied().collect();
        speeds.sort_unstable();
        let eta = if speeds.len() >= 4 && remaining > 0 && speeds[speeds.len() / 4] > 0 {
            Some([
                remaining.div_ceil(speeds[speeds.len() * 3 / 4]),
                remaining.div_ceil(speeds[speeds.len() / 4]),
            ])
        } else {
            None
        };
        json!({"originHistory":self.origin_history,"ranges":self.ranges,"lastRangeByWorker":self.workers,"retryCount":self.retry_count,"retries":self.retries,
        "speedSamples":self.samples,"etaSecondsQuartiles":eta})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_history_does_not_copy_raw_errors() {
        let mut s = Stats::default();
        for _ in 0..40 {
            s.record("http.range_body_retry", "worker=1 reason=private");
            s.record("http.progress", "speed_bytes_per_second=100");
        }
        let v = s.snapshot(150);
        assert!(!v.to_string().contains("private"));
        assert_eq!(v["retries"].as_array().unwrap().len(), 16);
        assert_eq!(v["retryCount"], 40);
        assert_eq!(v["etaSecondsQuartiles"], json!([2, 2]));
    }
}
