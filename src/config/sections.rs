//! Strongly-typed configuration sections matching `config/default.toml`.

use serde::Deserialize;

/// Top-level configuration struct.
#[derive(Debug, Clone, Deserialize)]
pub struct SfuConfig {
    pub node:             NodeConfig,
    pub ice:              IceConfig,
    pub dtls:             DtlsConfig,
    pub relay:            RelayConfig,
    pub control_plane:    ControlPlaneConfig,
    pub state_store:      StateStoreConfig,
    pub policy_executor:  PolicyExecutorConfig,
    pub room:             RoomDefaults,
    pub forwarding:       ForwardingConfig,
    pub rebalancing:      RebalancingConfig,
    pub gateway:          GatewayConfig,
    pub observability:    ObservabilityConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeConfig {
    pub node_id:        String,
    pub role:           String,
    pub advertise_addr: String,
    pub region:         String,
    pub data_center:    String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IceConfig {
    pub stun_servers:   Vec<String>,
    pub turn_servers:   Vec<String>,
    pub udp_port_range: (u16, u16),
}

#[derive(Debug, Clone, Deserialize)]
pub struct DtlsConfig {
    pub certificate_path:       String,
    pub private_key_path:       String,
    pub fingerprint_algorithm:  String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RelayConfig {
    pub quic_port:                    u16,
    pub max_streams_per_connection:   u32,
    pub cc_algorithm:                 String,
    pub idle_timeout_secs:            u64,
    pub renewal_interval_secs:        u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControlPlaneConfig {
    pub endpoint:                             String,
    pub heartbeat_interval_ms:                u64,
    pub subscription_table_update_timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StateStoreConfig {
    pub raft_peers:       Vec<String>,
    pub gossip_peers:     Vec<String>,
    pub gossip_fanout:    u32,
    pub hot_tier_ttl_ms:  u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PolicyExecutorConfig {
    pub endpoint:         String,
    pub timeout_ms:       u64,
    pub fallback:         String,
    pub audit_sample_pct: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RoomDefaults {
    pub default_placement_strategy: String,
    pub co_location_threshold:      u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ForwardingConfig {
    pub nack_buffer_ms:          u64,
    pub nack_buffer_packets:     u32,
    pub jitter_buffer_ms:        u64,
    pub max_srtp_sessions:       u32,
    pub max_ssrc_remap_entries:  u32,
    pub pli_interval_ms:         u64,
    pub fir_interval_ms:         u64,
    pub twcc_feedback_interval_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RebalancingConfig {
    pub cpu_threshold_pct:              u32,
    pub trigger_window_secs:            u64,
    pub max_migration_pct:              u32,
    pub wave_interval_secs:             u64,
    pub max_concurrent_migrations_pct:  u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GatewayConfig {
    pub websocket_port: u16,
    pub grpc_port:      u16,
    /// HMAC-SHA256 secret for JWT validation, hex-encoded.
    /// Set to an empty string in development to bypass auth (a WARN is logged).
    #[serde(default)]
    pub jwt_secret_hex: String,
    pub rate_limit:     RateLimitConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RateLimitConfig {
    pub join_per_room_per_sec:     u32,
    pub ice_candidates_per_sec:    u32,
    pub max_connections_per_ip:    u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObservabilityConfig {
    pub metrics_addr: String,
    pub log_level:    String,
}
