use crate::common::types::SloSample;
use crate::config::schema::StopConditions;

// ─── StopConditionChecker ─────────────────────────────────────────────────────

/// Evaluates SLO samples against configured thresholds.
/// Returns `Some(reason)` when a stop threshold is breached, `None` otherwise.
pub struct StopConditionChecker {
    cfg: StopConditions,
    /// Number of consecutive samples where 5xx rate exceeded the threshold.
    consecutive_5xx: u32,
    /// Timestamp (ms) when we first recorded the cluster as "recovered" = false
    /// after an injection.  `None` means the cluster is healthy right now.
    recovery_stall_since_ms: Option<i64>,
    /// Whether the run has already been flagged as corrupt (zero-tolerance
    /// guard — once set, we abort immediately on the next tick).
    pub corruption_detected: bool,
}

impl StopConditionChecker {
    pub fn new(cfg: StopConditions) -> Self {
        Self {
            cfg,
            consecutive_5xx: 0,
            recovery_stall_since_ms: None,
            corruption_detected: false,
        }
    }

    pub fn check(&mut self, sample: &SloSample, recovering: bool) -> Option<String> {

        if self.corruption_detected && self.cfg.abort_on_corruption {
            return Some(
                "data corruption detected — aborting run (abort_on_corruption = true)".to_string(),
            );
        }

        if sample.rate_5xx > self.cfg.max_5xx_rate {
            self.consecutive_5xx += 1;
            if self.consecutive_5xx >= 3 {
                return Some(format!(
                    "5xx rate {:.1}% exceeded threshold {:.1}% for {} consecutive samples",
                    sample.rate_5xx * 100.0,
                    self.cfg.max_5xx_rate * 100.0,
                    self.consecutive_5xx,
                ));
            }
        } else {
            self.consecutive_5xx = 0;
        }


        if recovering && sample.rate_5xx > self.cfg.max_5xx_rate * 0.5 {
            let now_ms = sample.timestamp_ms;
            let stall_start = *self.recovery_stall_since_ms.get_or_insert(now_ms);
            let stall_secs = (now_ms - stall_start) / 1000;
            let max_secs = self.cfg.unrecovered_minutes as i64 * 60;
            if stall_secs >= max_secs {
                return Some(format!(
                    "cluster not recovered after {} minutes — stop condition triggered",
                    self.cfg.unrecovered_minutes
                ));
            }
        } else {
            // System looks healthy — reset the recovery stall timer
            self.recovery_stall_since_ms = None;
        }

        None
    }

    /// Signal data corruption from the validator.
    pub fn flag_corruption(&mut self) {
        self.corruption_detected = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::schema::StopConditions;

    fn sample(rate_5xx: f64) -> SloSample {
        SloSample {
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
            rate_5xx,
            p99_read_ms: 50.0,
            p99_write_ms: 80.0,
            throughput_rps: 200.0,
        }
    }

    fn default_conds() -> StopConditions {
        StopConditions {
            max_5xx_rate: 0.20,
            unrecovered_minutes: 30,
            abort_on_corruption: true,
        }
    }

    #[test]
    fn no_stop_on_single_5xx_spike() {
        let mut checker = StopConditionChecker::new(default_conds());
        // Only one sample above threshold — should not trigger
        assert!(checker.check(&sample(0.30), false).is_none());
        assert!(checker.check(&sample(0.05), false).is_none()); // drops back
    }

    #[test]
    fn stops_after_three_consecutive() {
        let mut checker = StopConditionChecker::new(default_conds());
        assert!(checker.check(&sample(0.30), false).is_none());
        assert!(checker.check(&sample(0.35), false).is_none());
        assert!(checker.check(&sample(0.40), false).is_some());
    }

    #[test]
    fn corruption_flag_stops_immediately() {
        let mut checker = StopConditionChecker::new(default_conds());
        checker.flag_corruption();
        assert!(checker.check(&sample(0.00), false).is_some());
    }
}
