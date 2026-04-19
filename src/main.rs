//! SFU Cluster Platform -- Main Binary
//!
//! Single binary that supports multiple roles via `--role`:
//! - `gateway`  -- Signal Gateway only
//! - `node`     -- SFU Node (forwarding engine + relay + heartbeat)
//! - `control`  -- Control Plane (Room Manager + SE + NHM + Admin)
//! - `full`     -- All roles in one process (development mode)

use clap::Parser;
use sfu_cluster::state::{StateStoreConfig, init as state_init};

#[derive(Parser)]
#[command(
    name = "sfu-cluster",
    version,
    about = "Distributed SFU Cluster Platform for real-time audio/video"
)]
struct Cli {
    /// Role to run: gateway, node, control, full
    #[arg(long, default_value = "full")]
    role: String,

    /// Path to configuration file
    #[arg(long, default_value = "config/default.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing subscriber for structured logging.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    tracing::info!(role = %cli.role, config = %cli.config, "Starting SFU Cluster");

    // TODO: Load and validate configuration from TOML.
    // For now we use defaults, which boot a single-node dev cluster.
    // let config = sfu_cluster::config::load(&cli.config)?;
    let state_cfg = StateStoreConfig::default();

    // TODO: Initialize metrics registry.
    // sfu_cluster::metrics::init(&config.observability)?;

    // TODO: Initialize policy client.
    // let policy_client = sfu_cluster::policy::client::PolicyClient::new(
    //     &config.policy_executor.endpoint,
    //     config.policy_executor.timeout_ms,
    //     config.policy_executor.fallback,
    // ).await?;

    match cli.role.as_str() {
        "gateway" => {
            tracing::info!("Starting Signal Gateway");
            // TODO: Start Signal Gateway (WebSocket + gRPC signaling server).
            // State store is not required by the gateway tier.
            // sfu_cluster::gateway::start(config, ...).await?;
            tokio::signal::ctrl_c().await?;
        }
        "node" => {
            tracing::info!("Starting SFU Node");
            // TODO: Start SFU Node.
            //   - Initialize forwarding engine (SubscriptionTableHandle, SrtpSessionPool, RtpRouter)
            //   - Initialize relay connection manager (quinn endpoint)
            //   - Start heartbeat sender (1 s interval, publishes NodeCapacity to gossip)
            //   - Start gRPC server for SfuNodeControl service
            //   - Bind UDP socket for ICE/DTLS/SRTP
            tokio::signal::ctrl_c().await?;
        }
        "control" => {
            tracing::info!("Starting Control Plane");

            // Bootstrap the two-tier state store (Raft + SWIM gossip).
            let state_store = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            tracing::info!("State store ready");

            // TODO: Start Control Plane services.
            //   - Initialize Room Manager (consumes state_store)
            //   - Initialize Subscription Engine (subscribe to Raft commits)
            //       let commit_rx = state_store.subscribe_commits();
            //   - Initialize Node Health Monitor (consumes SWIM death channel)
            //   - Start Admin API gRPC server
            //   - Start background workers (policy executor watchdog, etc.)
            let _ = state_store; // prevent unused-variable warning until wired
            tokio::signal::ctrl_c().await?;
        }
        "full" => {
            tracing::info!("Starting Full mode (all roles)");

            // Bootstrap the state store for full-mode dev runs.
            let state_store = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            tracing::info!("State store ready (full mode)");

            // TODO: Start all roles in one process.
            let _ = state_store;
            tokio::signal::ctrl_c().await?;
        }
        _ => {
            anyhow::bail!("Unknown role: {}. Use: gateway, node, control, full", cli.role);
        }
    }

    tracing::info!("Shutting down gracefully");
    Ok(())
}
