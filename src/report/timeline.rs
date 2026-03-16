use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

// ─── Timeline event types ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TimelineEvent {
    PhaseStart {
        phase: String,
        ts: DateTime<Utc>,
    },
    PhaseEnd {
        phase: String,
        ts: DateTime<Utc>,
        duration_secs: f64,
    },
    ChaosInjected {
        step: String,
        kind: String,
        cr_name: String,
        ts: DateTime<Utc>,
    },
    ChaosRecovered {
        step: String,
        cr_name: String,
        ts: DateTime<Utc>,
    },
    StopConditionHit {
        reason: String,
        ts: DateTime<Utc>,
    },
    WorkloadPhaseChange {
        phase: String,
        ts: DateTime<Utc>,
    },
    SloViolation {
        metric: String,
        value: f64,
        threshold: f64,
        ts: DateTime<Utc>,
    },
    Custom {
        label: String,
        detail: Option<String>,
        ts: DateTime<Utc>,
    },
}

impl TimelineEvent {
    pub fn timestamp(&self) -> DateTime<Utc> {
        match self {
            Self::PhaseStart { ts, .. }
            | Self::PhaseEnd { ts, .. }
            | Self::ChaosInjected { ts, .. }
            | Self::ChaosRecovered { ts, .. }
            | Self::StopConditionHit { ts, .. }
            | Self::WorkloadPhaseChange { ts, .. }
            | Self::SloViolation { ts, .. }
            | Self::Custom { ts, .. } => *ts,
        }
    }
}

// ─── Timeline ─────────────────────────────────────────────────────────────────

/// Ordered log of key events during a scenario run.
/// Serialised as a JSON array in the report bundle.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Timeline {
    events: Vec<TimelineEvent>,
}

impl Timeline {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&mut self, event: TimelineEvent) {
        self.events.push(event);
    }

    pub fn events(&self) -> &[TimelineEvent] {
        &self.events
    }

    /// Serialize the entire timeline as a pretty-printed JSON array.
    pub fn to_json(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string_pretty(&self.events)?)
    }
}
