use std::collections::{HashMap, HashSet};
use std::env;

use crate::call::{Call, Source};

/// How dedup decisions are applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupMode {
    /// Compute and log decisions, but always insert.
    Logging,
    /// Suppress fuzzy duplicates.
    Enforce,
}

/// Strict real-time defaults. All values are overridable from the environment.
#[derive(Debug, Clone)]
pub struct DedupConfig {
    /// Candidate search half-width around the incoming `start_time`.
    pub window_secs: i64,
    /// `start_time` delta allowed for the strongest source-based rule.
    pub strong_start_delta_secs: i64,
    /// `start_time` delta allowed for the containment/timing rule.
    pub extended_start_delta_secs: i64,
    /// Allowed difference in source-event times relative to call start.
    pub timing_tolerance_ms: i64,
    /// Minimum share of the smaller source set that must be shared.
    pub containment_threshold: f64,
    /// Minimum interval overlap for the extended rule.
    pub overlap_ratio_threshold: f64,
    pub mode: DedupMode,
}

impl Default for DedupConfig {
    fn default() -> Self {
        Self {
            window_secs: 8,
            strong_start_delta_secs: 2,
            extended_start_delta_secs: 5,
            timing_tolerance_ms: 2_500,
            containment_threshold: 0.5,
            overlap_ratio_threshold: 0.5,
            mode: DedupMode::Logging,
        }
    }
}

impl DedupConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Some(value) = env_i64("DEDUP_WINDOW_SECS") {
            config.window_secs = value;
        }
        if let Some(value) = env_i64("DEDUP_STRONG_START_DELTA_SECS") {
            config.strong_start_delta_secs = value;
        }
        if let Some(value) = env_i64("DEDUP_EXTENDED_START_DELTA_SECS") {
            config.extended_start_delta_secs = value;
        }
        if let Some(value) = env_i64("DEDUP_TIMING_TOLERANCE_MS") {
            config.timing_tolerance_ms = value;
        }
        if let Some(value) = env_f64("DEDUP_CONTAINMENT_THRESHOLD") {
            config.containment_threshold = value;
        }
        if let Some(value) = env_f64("DEDUP_OVERLAP_RATIO_THRESHOLD") {
            config.overlap_ratio_threshold = value;
        }

        config.mode = match env::var("DEDUP_MODE")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "enforce" => DedupMode::Enforce,
            _ => DedupMode::Logging,
        };

        config
    }
}

fn env_i64(key: &str) -> Option<i64> {
    env::var(key).ok()?.parse().ok()
}

fn env_f64(key: &str) -> Option<f64> {
    env::var(key).ok()?.parse().ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchRule {
    Exact,
    Strong,
    Extended,
}

#[derive(Debug, Clone)]
pub struct MatchDetails {
    pub rule: MatchRule,
    pub start_delta_secs: i64,
    pub common_rids: usize,
    pub containment: f64,
    pub timing_delta_ms: Option<f64>,
    pub overlap_ratio: f64,
}

#[derive(Debug, Clone)]
pub struct DedupMatch {
    pub canonical_id: String,
    pub canonical_start_time: i64,
    pub details: MatchDetails,
}

#[derive(Debug)]
pub struct Candidate {
    pub call: Call,
    pub sources: Vec<Source>,
}

/// Returns the best matching candidate and its details.
pub fn find_best_match(
    incoming: &Call,
    candidates: &[Candidate],
    config: &DedupConfig,
) -> Option<(usize, MatchDetails)> {
    let mut best: Option<(usize, MatchDetails)> = None;

    for (index, candidate) in candidates.iter().enumerate() {
        let Some(details) = match_candidate(incoming, &candidate.call, &candidate.sources, config)
        else {
            continue;
        };

        let replace = match &best {
            None => true,
            Some((_, current)) => rank(&details) < rank(current),
        };
        if replace {
            best = Some((index, details));
        }
    }

    best
}

fn rank(details: &MatchDetails) -> (u8, i64, i64) {
    let rule = match details.rule {
        MatchRule::Exact => 0,
        MatchRule::Strong => 1,
        MatchRule::Extended => 2,
    };
    (
        rule,
        details.start_delta_secs.abs(),
        -(details.containment * 1_000_000.0) as i64,
    )
}

pub fn match_candidate(
    incoming: &Call,
    candidate: &Call,
    candidate_sources: &[Source],
    config: &DedupConfig,
) -> Option<MatchDetails> {
    let start_delta_secs = (incoming.start_time - candidate.start_time).abs();

    if start_delta_secs == 0 {
        let (common_rids, containment) = source_overlap(&incoming.source_list, candidate_sources);
        return Some(MatchDetails {
            rule: MatchRule::Exact,
            start_delta_secs,
            common_rids,
            containment,
            timing_delta_ms: None,
            overlap_ratio: 1.0,
        });
    }

    if start_delta_secs > config.window_secs {
        return None;
    }

    if incoming.end_time <= incoming.start_time || candidate.end_time <= candidate.start_time {
        return None;
    }

    // Allow two seconds of slop for hangtime and decoder differences.
    if incoming.start_time > candidate.end_time + 2 || candidate.start_time > incoming.end_time + 2
    {
        return None;
    }

    let incoming_rids = unique_rids(&incoming.source_list);
    let candidate_rids = unique_rids(candidate_sources);

    // Without source data, only an exact start-time match is safe.
    if incoming_rids.is_empty() || candidate_rids.is_empty() {
        return None;
    }

    let common: Vec<i32> = incoming_rids
        .intersection(&candidate_rids)
        .copied()
        .collect();
    if common.is_empty() {
        return None;
    }

    let containment = common.len() as f64 / incoming_rids.len().min(candidate_rids.len()) as f64;
    let timing_delta_ms = timing_delta(incoming, candidate, &common);
    let overlap_ratio = overlap_ratio(incoming, candidate);

    if start_delta_secs <= config.strong_start_delta_secs {
        if let Some(delta) = timing_delta_ms {
            if delta <= config.timing_tolerance_ms as f64 {
                return Some(MatchDetails {
                    rule: MatchRule::Strong,
                    start_delta_secs,
                    common_rids: common.len(),
                    containment,
                    timing_delta_ms,
                    overlap_ratio,
                });
            }
        }
    }

    if start_delta_secs <= config.extended_start_delta_secs
        && containment >= config.containment_threshold
        && timing_delta_ms
            .map(|delta| delta <= config.timing_tolerance_ms as f64)
            .unwrap_or(false)
        && overlap_ratio >= config.overlap_ratio_threshold
    {
        return Some(MatchDetails {
            rule: MatchRule::Extended,
            start_delta_secs,
            common_rids: common.len(),
            containment,
            timing_delta_ms,
            overlap_ratio,
        });
    }

    None
}

fn unique_rids(sources: &[Source]) -> HashSet<i32> {
    sources.iter().map(|source| source.source).collect()
}

fn source_overlap(incoming: &[Source], candidate: &[Source]) -> (usize, f64) {
    let incoming_rids = unique_rids(incoming);
    let candidate_rids = unique_rids(candidate);
    let common = incoming_rids.intersection(&candidate_rids).count();
    let smaller = incoming_rids.len().min(candidate_rids.len());

    (
        common,
        if smaller == 0 {
            0.0
        } else {
            common as f64 / smaller as f64
        },
    )
}

fn overlap_ratio(incoming: &Call, candidate: &Call) -> f64 {
    let overlap_start = incoming.start_time.max(candidate.start_time);
    let overlap_end = incoming.end_time.min(candidate.end_time);
    let overlap = (overlap_end - overlap_start).max(0) as f64;
    let shorter_duration = (incoming.end_time - incoming.start_time)
        .min(candidate.end_time - candidate.start_time) as f64;

    if shorter_duration <= 0.0 {
        0.0
    } else {
        overlap / shorter_duration
    }
}

fn timing_delta(incoming: &Call, candidate: &Call, common: &[i32]) -> Option<f64> {
    let incoming_events = events_by_rid(&incoming.source_list);
    let candidate_events = events_by_rid(&candidate.source_list);

    let mut time_deltas = Vec::new();
    let mut position_deltas = Vec::new();

    for rid in common {
        let Some(incoming_rid_events) = incoming_events.get(rid) else {
            continue;
        };
        let Some(candidate_rid_events) = candidate_events.get(rid) else {
            continue;
        };

        let incoming_time = incoming_rid_events
            .iter()
            .filter(|source| source.time > 0)
            .map(|source| source.time)
            .min();
        let candidate_time = candidate_rid_events
            .iter()
            .filter(|source| source.time > 0)
            .map(|source| source.time)
            .min();

        if let (Some(incoming_time), Some(candidate_time)) = (incoming_time, candidate_time) {
            let incoming_relative = incoming_time - incoming.start_time * 1000;
            let candidate_relative = candidate_time - candidate.start_time * 1000;
            time_deltas.push((incoming_relative - candidate_relative).abs() as f64);
            continue;
        }

        let incoming_position = incoming_rid_events
            .iter()
            .map(|source| source.position)
            .fold(f64::INFINITY, f64::min);
        let candidate_position = candidate_rid_events
            .iter()
            .map(|source| source.position)
            .fold(f64::INFINITY, f64::min);

        if incoming_position != 0.0 || candidate_position != 0.0 {
            position_deltas.push((incoming_position - candidate_position).abs() * 1000.0);
        }
    }

    if !time_deltas.is_empty() {
        median(&mut time_deltas)
    } else if !position_deltas.is_empty() {
        median(&mut position_deltas)
    } else {
        None
    }
}

fn events_by_rid(sources: &[Source]) -> HashMap<i32, Vec<&Source>> {
    let mut by_rid: HashMap<i32, Vec<&Source>> = HashMap::new();
    for source in sources {
        by_rid.entry(source.source).or_default().push(source);
    }
    by_rid
}

fn median(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }

    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let middle = values.len() / 2;

    Some(if values.len().is_multiple_of(2) {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewMode {
    /// Compute and log decisions, but never reject.
    Logging,
    /// Reject calls outside the configured bounds.
    Enforce,
    /// Do not evaluate skew.
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewOutcome {
    Ok,
    Warn,
    Reject,
    WouldReject,
    Historical,
    Disabled,
}

/// Strict real-time defaults. All values are overridable from the environment.
#[derive(Debug, Clone)]
pub struct SkewConfig {
    pub warn_secs: i64,
    pub reject_secs: i64,
    pub future_tolerance_secs: i64,
    pub mode: SkewMode,
}

impl Default for SkewConfig {
    fn default() -> Self {
        Self {
            warn_secs: 5,
            reject_secs: 15,
            future_tolerance_secs: 2,
            mode: SkewMode::Logging,
        }
    }
}

impl SkewConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Some(value) = env_i64("UPLOAD_SKEW_WARN_SECS") {
            config.warn_secs = value;
        }
        if let Some(value) = env_i64("UPLOAD_SKEW_REJECT_SECS") {
            config.reject_secs = value;
        }
        if let Some(value) = env_i64("UPLOAD_SKEW_FUTURE_TOLERANCE_SECS") {
            config.future_tolerance_secs = value;
        }

        config.mode = match env::var("UPLOAD_SKEW_MODE")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "enforce" => SkewMode::Enforce,
            "off" => SkewMode::Off,
            _ => SkewMode::Logging,
        };

        config
    }

    pub fn evaluate(&self, received_at: i64, end_time: i64, historical: bool) -> SkewOutcome {
        if historical {
            return SkewOutcome::Historical;
        }
        if self.mode == SkewMode::Off {
            return SkewOutcome::Disabled;
        }

        let lag = received_at - end_time;
        let outside_bounds = lag > self.reject_secs || lag < -self.future_tolerance_secs;

        if outside_bounds {
            return match self.mode {
                SkewMode::Enforce => SkewOutcome::Reject,
                _ => SkewOutcome::WouldReject,
            };
        }

        if lag >= self.warn_secs {
            SkewOutcome::Warn
        } else {
            SkewOutcome::Ok
        }
    }
}
