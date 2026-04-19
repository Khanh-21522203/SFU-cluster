//! Observability: Prometheus metrics definitions and OpenTelemetry tracing.
//!
//! Each module increments its own counters via the global registry.
//! This module only defines and registers the metrics — it does NOT
//! collect them.

/// Initialize the metrics and tracing subsystems.
///
/// Should be called once at startup before any other module is initialized.
pub fn init() {
    // TODO: Initialize Prometheus global registry
    // TODO: Register all metric families
    // TODO: Initialize tracing subscriber with OpenTelemetry exporter
    tracing::info!("Metrics and tracing initialized");
}

// ---------------------------------------------------------------------------
// Forwarding Metrics
// ---------------------------------------------------------------------------

// TODO: sfu_packets_forwarded_total        Counter
// TODO: sfu_packets_dropped_total          Counter
// TODO: sfu_subscription_table_version     Gauge
// TODO: sfu_subscription_table_entries     Gauge
// TODO: sfu_srtp_sessions_active           Gauge
// TODO: sfu_nack_retransmit_total          Counter
// TODO: sfu_pli_sent_total                 Counter
// TODO: sfu_twcc_feedback_sent_total       Counter

// ---------------------------------------------------------------------------
// Relay Metrics
// ---------------------------------------------------------------------------

// TODO: sfu_relay_streams_active           Gauge
// TODO: sfu_relay_packets_sent_total       Counter
// TODO: sfu_relay_packets_received_total   Counter
// TODO: sfu_relay_stall_total              Counter
// TODO: sfu_relay_reconnect_total          Counter
// TODO: sfu_relay_rtt_ms                   Histogram

// ---------------------------------------------------------------------------
// Control Plane Metrics
// ---------------------------------------------------------------------------

// TODO: sfu_rooms_active                   Gauge
// TODO: sfu_participants_active            Gauge
// TODO: sfu_subscription_recompute_total   Counter
// TODO: sfu_subscription_recompute_ms      Histogram
// TODO: sfu_placement_total                Counter
// TODO: sfu_placement_ms                   Histogram
// TODO: sfu_migration_total                Counter
// TODO: sfu_migration_ms                   Histogram

// ---------------------------------------------------------------------------
// State Store Metrics
// ---------------------------------------------------------------------------

// TODO: sfu_raft_commit_index              Gauge
// TODO: sfu_raft_term                      Gauge
// TODO: sfu_raft_write_ms                  Histogram
// TODO: sfu_gossip_entries                  Gauge
// TODO: sfu_gossip_expired_total           Counter

// ---------------------------------------------------------------------------
// Policy Metrics
// ---------------------------------------------------------------------------

// TODO: sfu_policy_call_total              Counter (labels: policy_type, result)
// TODO: sfu_policy_call_ms                 Histogram (labels: policy_type)
// TODO: sfu_policy_fallback_total          Counter (labels: policy_type, fallback_mode)

// ---------------------------------------------------------------------------
// Gateway Metrics
// ---------------------------------------------------------------------------

// TODO: sfu_gateway_connections_active     Gauge
// TODO: sfu_gateway_rate_limited_total     Counter
// TODO: sfu_gateway_auth_failures_total    Counter
