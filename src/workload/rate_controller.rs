use crate::common::types::WorkloadPhase;

// ─── Rates per phase ──────────────────────────────────────────────────────────

/// Target requests per second for each orchestration phase.
///
/// The defaults reflect the §2 traffic profile from the design doc:
///   Baseline : 30 % of client backlog → steady low-level health check
///   Warmup   : 80 % → build up data set
///   Inject   : 100 % (same as Warmup, fault is injected in parallel)
///   Recover  : 60 % → let the system drain after chaos removed
#[derive(Debug, Clone)]
pub struct PhaseRates {
    pub baseline_rps: u32,
    pub warmup_rps: u32,
    pub inject_rps: u32,
    pub recover_rps: u32,
}

impl PhaseRates {
    /// Derive phase rates from a total client concurrency count.
    pub fn from_client_count(clients: u32) -> Self {
        // Empirically chosen multipliers; each "client" drives ~1–2 RPS.
        Self {
            baseline_rps: (clients as f32 * 0.3).ceil() as u32,
            warmup_rps:   (clients as f32 * 0.8).ceil() as u32,
            inject_rps:   clients,
            recover_rps:  (clients as f32 * 0.6).ceil() as u32,
        }
    }
}

// ─── RateController ───────────────────────────────────────────────────────────

/// Maps [`WorkloadPhase`] → target RPS and computes inter-request delay.
pub struct RateController {
    rates: PhaseRates,
}

impl RateController {
    pub fn new(rates: PhaseRates) -> Self {
        Self { rates }
    }

    /// Convenience: build from client count with default scaling multipliers.
    pub fn from_client_count(clients: u32) -> Self {
        Self::new(PhaseRates::from_client_count(clients))
    }

    /// Target RPS for the given phase.
    pub fn target_rps(&self, phase: WorkloadPhase) -> u32 {
        match phase {
            WorkloadPhase::Baseline => self.rates.baseline_rps,
            WorkloadPhase::Warmup   => self.rates.warmup_rps,
            WorkloadPhase::Inject   => self.rates.inject_rps,
            WorkloadPhase::Recover  => self.rates.recover_rps,
        }
    }

    /// Inter-request delay for a single goroutine/task at the given phase.
    /// Returns `None` when target is 0 (pause the task completely).
    pub fn inter_request_delay(&self, phase: WorkloadPhase) -> Option<std::time::Duration> {
        let rps = self.target_rps(phase);
        if rps == 0 {
            None
        } else {
            // Convert RPS → single-task period (naive; real implementation
            // would use a token-bucket split across N concurrent tasks).
            Some(std::time::Duration::from_millis(1000 / rps as u64))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inject_phase_highest_rps() {
        let rc = RateController::from_client_count(100);
        assert!(rc.target_rps(WorkloadPhase::Inject) >= rc.target_rps(WorkloadPhase::Baseline));
        assert!(rc.target_rps(WorkloadPhase::Inject) >= rc.target_rps(WorkloadPhase::Recover));
    }
}
