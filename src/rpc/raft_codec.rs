//! Conversions between openraft Rust types and generated proto types.
//!
//! All functions follow the convention:
//!   `{type}_to_proto`   — Rust openraft type → proto message (infallible)
//!   `{type}_from_proto` — proto message → Rust type (returns Result<_, String>)
//!
//! ## Type-alias strategy
//!
//! `CommittedLeaderId<u64>` (the leader-id used inside `LogId`) is NOT
//! re-exported from `openraft::impls`. We access it exclusively through the
//! `CommittedLeaderIdOf<C>` type alias and the `From<u64>` impl.
//!
//! Type parameter for `EntryPayload`:
//!   openraft's `EntryPayload<D: AppData>` is parameterized by the *data* type
//!   (`RaftCommand`), not by the TypeConfig.  We avoid naming the payload type
//!   explicitly and let the compiler infer it from context.

use crate::rpc::raft_proto as proto;
use crate::types::{RoomId, PeerId, NodeId};
use crate::state::raft::commands::RaftCommand;
use crate::state::raft::SfuTypeConfig;
use openraft::{
    BasicNode, LogId, Membership, SnapshotMeta, StoredMembership,
    raft::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse, SnapshotResponse},
    impls::leader_id_std::LeaderId,
    vote::Vote,
    type_config::alias::{
        CommittedLeaderIdOf, LogIdOf, VoteOf,
        EntryOf, SnapshotMetaOf, StoredMembershipOf,
    },
};
use std::io::Cursor;
use std::net::SocketAddr;

// ── Private type alias (LeaderId only — CommittedLeaderId via alias) ───────

/// Full (non-committed) leader ID: term + optional voted_for.
type Lid = LeaderId<u64, u64>;

// ── LeaderId (non-committed, for Vote) ────────────────────────────────────

pub fn leader_id_to_proto(lid: &Lid) -> proto::LeaderId {
    proto::LeaderId { term: lid.term, voted_for: lid.voted_for }
}

pub fn leader_id_from_proto(p: proto::LeaderId) -> Lid {
    LeaderId { term: p.term, voted_for: p.voted_for }
}

// ── Vote ───────────────────────────────────────────────────────────────────

pub fn vote_to_proto(v: &VoteOf<SfuTypeConfig>) -> proto::Vote {
    proto::Vote {
        leader_id: Some(leader_id_to_proto(&v.leader_id)),
        committed: v.committed,
    }
}

pub fn vote_from_proto(p: proto::Vote) -> Result<VoteOf<SfuTypeConfig>, String> {
    let lid_proto = p.leader_id
        .ok_or_else(|| "Vote missing leader_id".to_string())?;
    Ok(Vote { leader_id: leader_id_from_proto(lid_proto), committed: p.committed })
}

// ── LogId ──────────────────────────────────────────────────────────────────
//
// `LogIdOf<SfuTypeConfig>` = `LogId<CommittedLeaderId<u64>>`.
// `CommittedLeaderId<u64>` implements `From<u64>` and `Deref<Target = u64>`.

pub fn log_id_to_proto(id: &LogIdOf<SfuTypeConfig>) -> proto::LogId {
    // `*id.leader_id` dereferences CommittedLeaderId<u64> → u64 (the term).
    proto::LogId { term: *id.leader_id, index: id.index }
}

pub fn log_id_from_proto(p: proto::LogId) -> LogIdOf<SfuTypeConfig> {
    LogId {
        leader_id: CommittedLeaderIdOf::<SfuTypeConfig>::from(p.term),
        index: p.index,
    }
}

pub fn opt_log_id_to_proto(id: &Option<LogIdOf<SfuTypeConfig>>) -> Option<proto::LogId> {
    id.as_ref().map(log_id_to_proto)
}

pub fn opt_log_id_from_proto(p: Option<proto::LogId>) -> Option<LogIdOf<SfuTypeConfig>> {
    p.map(log_id_from_proto)
}

// ── RaftCommand ────────────────────────────────────────────────────────────

pub fn raft_command_to_proto(cmd: &RaftCommand) -> proto::RaftCommandPb {
    use proto::raft_command_pb::Command;
    let command = match cmd {
        RaftCommand::PlaceParticipant { room_id, peer_id, node_id, joined_at_ms } =>
            Command::PlaceParticipant(proto::PlaceParticipant {
                room_id: room_id.to_string(),
                peer_id: peer_id.to_string(),
                node_id: node_id.to_string(),
                joined_at_ms: *joined_at_ms,
            }),
        RaftCommand::EvictParticipant { room_id, peer_id } =>
            Command::EvictParticipant(proto::EvictParticipant {
                room_id: room_id.to_string(),
                peer_id: peer_id.to_string(),
            }),
        RaftCommand::RegisterNode { node_id, advertise_addr, region, data_center } =>
            Command::RegisterNode(proto::RegisterNode {
                node_id: node_id.to_string(),
                advertise_addr: advertise_addr.to_string(),
                region: region.clone(),
                data_center: data_center.clone(),
            }),
        RaftCommand::DeregisterNode { node_id } =>
            Command::DeregisterNode(proto::DeregisterNode {
                node_id: node_id.to_string(),
            }),
        RaftCommand::DeclareNodeFailed { node_id, detected_at_ms, declared_by, rooms_affected } =>
            Command::DeclareNodeFailed(proto::DeclareNodeFailed {
                node_id: node_id.to_string(),
                detected_at_ms: *detected_at_ms,
                declared_by: declared_by.to_string(),
                rooms_affected: rooms_affected.iter().map(|r| r.to_string()).collect(),
            }),
        RaftCommand::CreateRoom { room_id, config } =>
            Command::CreateRoom(proto::CreateRoom {
                room_id: room_id.to_string(),
                config_json: serde_json::to_vec(config).unwrap_or_default(),
            }),
        RaftCommand::DestroyRoom { room_id } =>
            Command::DestroyRoom(proto::DestroyRoom { room_id: room_id.to_string() }),
    };
    proto::RaftCommandPb { command: Some(command) }
}

pub fn raft_command_from_proto(p: proto::RaftCommandPb) -> Result<RaftCommand, String> {
    use proto::raft_command_pb::Command;
    match p.command.ok_or_else(|| "RaftCommandPb missing command".to_string())? {
        Command::PlaceParticipant(m) => Ok(RaftCommand::PlaceParticipant {
            room_id: RoomId(m.room_id),
            peer_id: PeerId(m.peer_id),
            node_id: NodeId(m.node_id),
            joined_at_ms: m.joined_at_ms,
        }),
        Command::EvictParticipant(m) => Ok(RaftCommand::EvictParticipant {
            room_id: RoomId(m.room_id),
            peer_id: PeerId(m.peer_id),
        }),
        Command::RegisterNode(m) => {
            let addr: SocketAddr = m.advertise_addr.parse()
                .map_err(|e| format!("invalid addr '{}': {e}", m.advertise_addr))?;
            Ok(RaftCommand::RegisterNode {
                node_id: NodeId(m.node_id),
                advertise_addr: addr,
                region: m.region,
                data_center: m.data_center,
            })
        },
        Command::DeregisterNode(m) =>
            Ok(RaftCommand::DeregisterNode { node_id: NodeId(m.node_id) }),
        Command::DeclareNodeFailed(m) =>
            Ok(RaftCommand::DeclareNodeFailed {
                node_id: NodeId(m.node_id),
                detected_at_ms: m.detected_at_ms,
                declared_by: NodeId(m.declared_by),
                rooms_affected: m.rooms_affected.into_iter().map(RoomId).collect(),
            }),
        Command::CreateRoom(m) => {
            let config = serde_json::from_slice(&m.config_json)
                .map_err(|e| format!("invalid config_json: {e}"))?;
            Ok(RaftCommand::CreateRoom { room_id: RoomId(m.room_id), config })
        },
        Command::DestroyRoom(m) =>
            Ok(RaftCommand::DestroyRoom { room_id: RoomId(m.room_id) }),
    }
}

// ── Entry ──────────────────────────────────────────────────────────────────
//
// We do NOT name `EntryPayload<RaftCommand>` explicitly — we let the
// compiler infer it from the return type `EntryOf<SfuTypeConfig>`.

pub fn entry_to_proto(e: &EntryOf<SfuTypeConfig>) -> proto::Entry {
    use proto::entry_payload::Payload;
    let payload_inner = match &e.payload {
        openraft::EntryPayload::Blank =>
            Payload::Blank(proto::BlankEntry {}),
        openraft::EntryPayload::Normal(cmd) =>
            Payload::Normal(raft_command_to_proto(cmd)),
        openraft::EntryPayload::Membership(m) =>
            Payload::MembershipJson(serde_json::to_vec(m).unwrap_or_default()),
    };
    proto::Entry {
        log_id:  Some(log_id_to_proto(&e.log_id)),
        payload: Some(proto::EntryPayload { payload: Some(payload_inner) }),
    }
}

pub fn entry_from_proto(p: proto::Entry) -> Result<EntryOf<SfuTypeConfig>, String> {
    let log_id  = p.log_id.map(log_id_from_proto)
        .ok_or_else(|| "Entry missing log_id".to_string())?;
    let payload = {
        use proto::entry_payload::Payload;
        match p.payload
            .ok_or_else(|| "Entry missing payload".to_string())?
            .payload
            .ok_or_else(|| "Entry payload inner missing".to_string())?
        {
            Payload::Blank(_) => openraft::EntryPayload::Blank,
            Payload::Normal(cmd_pb) =>
                openraft::EntryPayload::Normal(raft_command_from_proto(cmd_pb)?),
            Payload::MembershipJson(bytes) => {
                let m: Membership<u64, BasicNode> = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("invalid membership_json: {e}"))?;
                openraft::EntryPayload::Membership(m)
            }
        }
    };
    Ok(openraft::Entry { log_id, payload })
}

// ── AppendEntriesRequest ───────────────────────────────────────────────────

pub fn append_entries_request_to_proto(
    rpc: &AppendEntriesRequest<SfuTypeConfig>,
) -> proto::AppendEntriesRequest {
    proto::AppendEntriesRequest {
        vote:         Some(vote_to_proto(&rpc.vote)),
        prev_log_id:  opt_log_id_to_proto(&rpc.prev_log_id),
        entries:      rpc.entries.iter().map(entry_to_proto).collect(),
        leader_commit: opt_log_id_to_proto(&rpc.leader_commit),
    }
}

pub fn append_entries_request_from_proto(
    p: proto::AppendEntriesRequest,
) -> Result<AppendEntriesRequest<SfuTypeConfig>, String> {
    let vote = vote_from_proto(
        p.vote.ok_or_else(|| "AppendEntriesRequest missing vote".to_string())?
    )?;
    let entries = p.entries.into_iter()
        .map(entry_from_proto)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(AppendEntriesRequest {
        vote,
        prev_log_id:  p.prev_log_id.map(log_id_from_proto),
        entries,
        leader_commit: p.leader_commit.map(log_id_from_proto),
    })
}

// ── AppendEntriesResponse ──────────────────────────────────────────────────

pub fn append_entries_response_to_proto(
    r: &AppendEntriesResponse<SfuTypeConfig>,
) -> proto::AppendEntriesResponse {
    use AppendEntriesResponse::*;
    use proto::AppendResult::*;
    match r {
        Success => proto::AppendEntriesResponse {
            result: AppendSuccess as i32,
            matching_log_id: None, higher_vote: None,
        },
        PartialSuccess(opt_id) => proto::AppendEntriesResponse {
            result: AppendPartialSuccess as i32,
            matching_log_id: opt_id.as_ref().map(log_id_to_proto),
            higher_vote: None,
        },
        Conflict => proto::AppendEntriesResponse {
            result: AppendConflict as i32,
            matching_log_id: None, higher_vote: None,
        },
        HigherVote(v) => proto::AppendEntriesResponse {
            result: AppendHigherVote as i32,
            matching_log_id: None,
            higher_vote: Some(vote_to_proto(v)),
        },
    }
}

pub fn append_entries_response_from_proto(
    p: proto::AppendEntriesResponse,
) -> Result<AppendEntriesResponse<SfuTypeConfig>, String> {
    use proto::AppendResult::*;
    match proto::AppendResult::try_from(p.result).unwrap_or(AppendSuccess) {
        AppendSuccess =>
            Ok(AppendEntriesResponse::Success),
        AppendPartialSuccess =>
            Ok(AppendEntriesResponse::PartialSuccess(p.matching_log_id.map(log_id_from_proto))),
        AppendConflict =>
            Ok(AppendEntriesResponse::Conflict),
        AppendHigherVote => {
            let v = vote_from_proto(
                p.higher_vote.ok_or_else(|| "HigherVote missing vote".to_string())?
            )?;
            Ok(AppendEntriesResponse::HigherVote(v))
        }
    }
}

// ── VoteRequest / VoteResponse ─────────────────────────────────────────────

pub fn vote_request_to_proto(r: &VoteRequest<SfuTypeConfig>) -> proto::VoteRequest {
    proto::VoteRequest {
        vote:        Some(vote_to_proto(&r.vote)),
        last_log_id: opt_log_id_to_proto(&r.last_log_id),
    }
}

pub fn vote_request_from_proto(p: proto::VoteRequest) -> Result<VoteRequest<SfuTypeConfig>, String> {
    let vote = vote_from_proto(
        p.vote.ok_or_else(|| "VoteRequest missing vote".to_string())?
    )?;
    Ok(VoteRequest { vote, last_log_id: p.last_log_id.map(log_id_from_proto) })
}

pub fn vote_response_to_proto(r: &VoteResponse<SfuTypeConfig>) -> proto::VoteResponse {
    proto::VoteResponse {
        vote:         Some(vote_to_proto(&r.vote)),
        vote_granted: r.vote_granted,
        last_log_id:  opt_log_id_to_proto(&r.last_log_id),
    }
}

pub fn vote_response_from_proto(p: proto::VoteResponse) -> Result<VoteResponse<SfuTypeConfig>, String> {
    let vote = vote_from_proto(
        p.vote.ok_or_else(|| "VoteResponse missing vote".to_string())?
    )?;
    Ok(VoteResponse { vote, vote_granted: p.vote_granted, last_log_id: p.last_log_id.map(log_id_from_proto) })
}

// ── SnapshotMeta ───────────────────────────────────────────────────────────

pub fn snapshot_meta_to_proto(m: &SnapshotMetaOf<SfuTypeConfig>) -> proto::SnapshotMeta {
    proto::SnapshotMeta {
        last_log_id:     m.last_log_id.as_ref().map(log_id_to_proto),
        membership_json: serde_json::to_vec(&m.last_membership).unwrap_or_default(),
        snapshot_id:     m.snapshot_id.clone(),
    }
}

pub fn snapshot_meta_from_proto(p: proto::SnapshotMeta) -> Result<SnapshotMetaOf<SfuTypeConfig>, String> {
    let last_membership: StoredMembershipOf<SfuTypeConfig> =
        serde_json::from_slice(&p.membership_json)
            .map_err(|e| format!("invalid membership_json: {e}"))?;
    Ok(SnapshotMeta {
        last_log_id:    p.last_log_id.map(log_id_from_proto),
        last_membership,
        snapshot_id:    p.snapshot_id,
    })
}

// ── SnapshotResponse ───────────────────────────────────────────────────────

pub fn snapshot_response_to_proto(r: &SnapshotResponse<SfuTypeConfig>) -> proto::SnapshotResponse {
    proto::SnapshotResponse { vote: Some(vote_to_proto(&r.vote)) }
}

pub fn snapshot_response_from_proto(
    p: proto::SnapshotResponse,
) -> Result<SnapshotResponse<SfuTypeConfig>, String> {
    let vote = vote_from_proto(
        p.vote.ok_or_else(|| "SnapshotResponse missing vote".to_string())?
    )?;
    Ok(SnapshotResponse { vote })
}
