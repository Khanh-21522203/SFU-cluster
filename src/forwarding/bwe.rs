//! Bandwidth Estimation (BWE) module — TWCC-based layer selection.
//!
//! Implements a simple windowed rate estimator driven by TWCC acknowledgement
//! feedback. The estimator is intentionally conservative to avoid oscillation:
//! it uses a two-phase approach:
//!
//! 1. **Receive rate estimation**: tracks bytes acknowledged per TWCC interval
//!    and computes an exponential moving average.
//! 2. **Layer selection**: maps the estimated downstream bitrate to the highest
//!    `LayerConfig` that fits within the estimate, with a headroom buffer of 20%.
//!
//! ## Layer thresholds (default)
//!
//! | Layer            | Min kbps |
//! |------------------|----------|
//! | S2 T2 (highest)  | 2 000    |
//! | S2 T1            | 1 200    |
//! | S1 T2            | 600      |
//! | S1 T1            | 350      |
//! | S0 T2 (lowest)   | 0        |
//!
//! ## Integration
//!
//! The forwarding pipeline calls `BweEstimator::observe_feedback` whenever an
//! outgoing TWCC feedback RTCP packet is assembled. The pipeline then calls
//! `BweEstimator::recommended_layer` and compares it with the current egress
//! entry's `simulcast_config`. If they differ, a `UpdateLayerConfig` RPC is
//! dispatched.
//!
//! See `docs/data-plane/forwarding.md § Bandwidth Estimation`.

use crate::types::LayerConfig;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// BWE configuration.
pub struct BweConfig {
    /// Weight for exponential moving average (0.0 < alpha < 1.0).
    /// Higher = more responsive, lower = smoother.
    pub alpha: f64,
    /// Headroom fraction added to each layer threshold before committing
    /// to a downgrade (prevents rapid oscillation at threshold crossings).
    pub headroom_fraction: f64,
    /// Window over which feedback packets are collected for rate estimation.
    pub observation_window: Duration,
    /// Layer thresholds in ascending kbps order.
    pub layers: &'static [BweLayer],
}

/// A (layer, min_kbps_to_use_it) pair for the layer selection table.
pub struct BweLayer {
    pub config:    LayerConfig,
    pub min_kbps:  u32,
}

/// Default layer table.
static DEFAULT_LAYERS: &[BweLayer] = &[
    BweLayer { config: LayerConfig { spatial: 0, temporal: 2 }, min_kbps: 0 },
    BweLayer { config: LayerConfig { spatial: 0, temporal: 2 }, min_kbps: 80 },
    BweLayer { config: LayerConfig { spatial: 1, temporal: 1 }, min_kbps: 350 },
    BweLayer { config: LayerConfig { spatial: 1, temporal: 2 }, min_kbps: 600 },
    BweLayer { config: LayerConfig { spatial: 2, temporal: 1 }, min_kbps: 1200 },
    BweLayer { config: LayerConfig { spatial: 2, temporal: 2 }, min_kbps: 2000 },
];

impl Default for BweConfig {
    fn default() -> Self {
        Self {
            alpha:              0.125,
            headroom_fraction:  0.20,
            observation_window: Duration::from_millis(250),
            layers:             DEFAULT_LAYERS,
        }
    }
}

// ---------------------------------------------------------------------------
// Feedback observation record
// ---------------------------------------------------------------------------

/// A single TWCC acknowledgement sample.
#[derive(Debug, Clone)]
pub struct TwccSample {
    /// Transport-wide sequence number from the sender.
    pub transport_seq: u16,
    /// Arrival timestamp at the receiver (relative to session start).
    pub received_at: Instant,
    /// Estimated packet size in bytes (derived from RTP packet size).
    pub size_bytes: u16,
}

// ---------------------------------------------------------------------------
// BweEstimator
// ---------------------------------------------------------------------------

/// Per-subscriber bandwidth estimator.
///
/// One instance is held per outgoing stream (keyed by `TransportKey`).
/// `observe_feedback` is called whenever the remote peer's RTCP TWCC feedback
/// is received; `recommended_layer` is queried after each feedback batch.
pub struct BweEstimator {
    config:       BweConfig,
    /// Sliding window of recently observed samples.
    window:       VecDeque<TwccSample>,
    /// Exponential moving average of receive rate (kbps).
    ema_kbps:     f64,
    /// Current committed layer config.
    current:      LayerConfig,
    /// Prevents layer upgrades for a cooldown period after a downgrade.
    upgrade_hold_until: Option<Instant>,
}

impl BweEstimator {
    pub fn new() -> Self {
        Self::with_config(BweConfig::default())
    }

    pub fn with_config(config: BweConfig) -> Self {
        Self {
            config,
            window:             VecDeque::new(),
            ema_kbps:           10_000.0, // optimistic start
            current:            LayerConfig { spatial: 2, temporal: 2 },
            upgrade_hold_until: None,
        }
    }

    // -----------------------------------------------------------------------
    // Feed TWCC feedback
    // -----------------------------------------------------------------------

    /// Ingest a batch of TWCC acknowledgement samples.
    ///
    /// Called by the forwarding pipeline each time TWCC RTCP feedback is
    /// received from the subscriber's endpoint.
    pub fn observe_feedback(&mut self, samples: impl IntoIterator<Item = TwccSample>) {
        let now = Instant::now();
        for s in samples {
            self.window.push_back(s);
        }
        // Prune samples outside the observation window.
        let cutoff = now - self.config.observation_window;
        while self.window.front().map(|s| s.received_at < cutoff).unwrap_or(false) {
            self.window.pop_front();
        }
        self.update_estimate(now);
    }

    /// Update the EMA rate estimate from the current window.
    fn update_estimate(&mut self, now: Instant) {
        if self.window.len() < 2 {
            return;
        }
        let oldest = self.window.front().map(|s| s.received_at).unwrap();
        let window_secs = (now - oldest).as_secs_f64().max(0.001);
        let total_bytes: u64 = self.window.iter().map(|s| s.size_bytes as u64).sum();
        let rate_kbps = (total_bytes as f64 * 8.0 / 1000.0) / window_secs;

        // Exponential moving average.
        self.ema_kbps = self.config.alpha * rate_kbps
            + (1.0 - self.config.alpha) * self.ema_kbps;
    }

    // -----------------------------------------------------------------------
    // Layer recommendation
    // -----------------------------------------------------------------------

    /// Current estimated downstream receive rate in kbps.
    pub fn estimated_kbps(&self) -> u32 {
        self.ema_kbps.clamp(0.0, 100_000.0) as u32
    }

    /// Recommend a simulcast layer config based on the current estimate.
    ///
    /// Returns `None` if the recommendation is unchanged from the last call.
    pub fn recommended_layer(&mut self) -> Option<LayerConfig> {
        let est_kbps = self.estimated_kbps();
        let new_layer = self.select_layer(est_kbps);

        if new_layer == self.current {
            return None; // no change — suppress RPC
        }

        let is_upgrade = new_layer.spatial > self.current.spatial
            || (new_layer.spatial == self.current.spatial && new_layer.temporal > self.current.temporal);

        // Hold upgrades for 2 s after the last downgrade to prevent oscillation.
        if is_upgrade {
            if let Some(hold) = self.upgrade_hold_until {
                if Instant::now() < hold {
                    tracing::trace!(
                        est_kbps,
                        "BWE: upgrade suppressed (hold period active)"
                    );
                    return None;
                }
            }
        } else {
            // Downgrade: set hold period.
            self.upgrade_hold_until = Some(Instant::now() + Duration::from_secs(2));
            tracing::debug!(
                est_kbps,
                from_spatial = self.current.spatial,
                to_spatial   = new_layer.spatial,
                "BWE: layer downgrade"
            );
        }

        self.current = new_layer;
        Some(new_layer)
    }

    /// Select the highest layer that the estimate can sustain (with headroom).
    fn select_layer(&self, kbps: u32) -> LayerConfig {
        // Apply headroom: treat the estimate as (1 - headroom) of its real value
        // to avoid committing to a layer at exactly the threshold.
        let effective = (kbps as f64 * (1.0 - self.config.headroom_fraction)) as u32;

        // Walk the table from highest to lowest; pick the first that fits.
        let mut chosen = self.config.layers.first().map(|l| l.config)
            .unwrap_or(LayerConfig { spatial: 0, temporal: 0 });

        for tier in self.config.layers.iter() {
            if effective >= tier.min_kbps {
                chosen = tier.config;
            }
        }
        chosen
    }
}

impl Default for BweEstimator {
    fn default() -> Self { Self::new() }
}

// ---------------------------------------------------------------------------
// Convenience: build a TWCC sample batch from raw RTCP bytes
// ---------------------------------------------------------------------------
// NOTE: Full TWCC RTCP parsing (RFC 8888 / draft-ietf-avtcore-cc-feedback)
// requires a non-trivial parser.  Until a crate is wired in, callers can
// use this helper to synthesize samples from the existing `TwccState` records
// in `rtcp.rs` without parsing raw bytes, keeping the integration surface small.

/// Build a synthetic `TwccSample` batch from a list of (seq, size) pairs
/// with estimated arrival times based on the current wall clock.
///
/// Use this when inferring feedback from `generate_twcc_feedback` output rather
/// than parsing raw incoming RTCP from the subscriber.
pub fn samples_from_send_log(
    entries: impl IntoIterator<Item = (u16, u16)>,
) -> Vec<TwccSample> {
    let base = Instant::now();
    entries.into_iter().map(|(seq, size)| TwccSample {
        transport_seq: seq,
        received_at:   base,
        size_bytes:    size,
    }).collect()
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_at_highest_layer() {
        let bwe = BweEstimator::new();
        assert_eq!(bwe.current, LayerConfig { spatial: 2, temporal: 2 });
    }

    #[test]
    fn downgrades_on_low_bandwidth() {
        // alpha=1.0 means EMA = latest observation (no smoothing), so a single
        // batch of tiny packets is enough to drive the estimate below the
        // lowest layer threshold and trigger a downgrade.
        let mut bwe = BweEstimator::with_config(BweConfig {
            alpha: 1.0,
            ..BweConfig::default()
        });
        // 20 packets × 10 bytes over 200 ms ≈ 8 kbps — well below any threshold.
        let samples: Vec<_> = (0u16..20).map(|i| TwccSample {
            transport_seq: i,
            received_at:   Instant::now() - Duration::from_millis(200 - i as u64 * 10),
            size_bytes:    10,
        }).collect();
        bwe.observe_feedback(samples);
        let rec = bwe.recommended_layer();
        // Should have downgraded from S2T2
        assert!(rec.is_some(), "expected a layer change");
        let layer = rec.unwrap();
        assert!(layer.spatial < 2 || layer.temporal < 2, "should downgrade on low BW");
    }

    #[test]
    fn no_change_when_stable() {
        let mut bwe = BweEstimator::new();
        // Feed enough bytes to sustain highest layer.
        let samples: Vec<_> = (0u16..20).map(|i| TwccSample {
            transport_seq: i,
            received_at:   Instant::now() - Duration::from_millis(200 - i as u64 * 10),
            size_bytes:    5000, // 5 KB each → ~4 Mbps
        }).collect();
        bwe.observe_feedback(samples);
        let rec = bwe.recommended_layer();
        // Still at highest — no change needed.
        assert!(rec.is_none(), "no change expected at high bandwidth");
    }
}
