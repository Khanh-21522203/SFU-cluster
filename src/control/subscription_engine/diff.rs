//! Plan diff algorithm — computes minimal changes between plan versions.
//!
//! Used to avoid sending a full `SubscriptionTable` swap when only a subset
//! of entries changed. The diff output drives:
//! - Relay demand recomputation (only if entries were added/removed, not just
//!   layer-changed).
//! - Efficient logging and metrics.

use crate::types::*;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Diff types
// ---------------------------------------------------------------------------

/// Describes a layer or active-flag change on an existing subscription entry.
#[derive(Debug, Clone)]
pub struct ModifiedEntry {
    pub track_id:   TrackId,
    pub old_layer:  LayerConfig,
    pub new_layer:  LayerConfig,
    pub old_active: bool,
    pub new_active: bool,
}

/// Minimal diff between two `SubscriptionPlan` versions for the same subscriber.
#[derive(Debug, Clone, Default)]
pub struct PlanDiff {
    /// Tracks newly added to the subscription.
    pub added:    Vec<SubscriptionEntry>,
    /// Track IDs removed from the subscription.
    pub removed:  Vec<TrackId>,
    /// Tracks that still exist but have a changed layer or active flag.
    pub modified: Vec<ModifiedEntry>,
}

impl PlanDiff {
    /// Returns `true` if there are no additions or removals (only layer
    /// changes). Signals that relay streams do not need to change.
    pub fn is_layer_only(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }

    /// Returns `true` if nothing changed at all.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.modified.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Core diff function
// ---------------------------------------------------------------------------

/// Compute the minimal diff between an old and new subscription plan.
///
/// `old` may be `None` if this subscriber has no previous plan (first compute).
/// In that case all entries in `new` are treated as additions.
pub fn compute_diff(old: Option<&SubscriptionPlan>, new: &SubscriptionPlan) -> PlanDiff {
    let old_entries: HashMap<&TrackId, &SubscriptionEntry> = old
        .map(|p| p.entries.iter().map(|e| (&e.track_id, e)).collect())
        .unwrap_or_default();

    let new_entries: HashMap<&TrackId, &SubscriptionEntry> =
        new.entries.iter().map(|e| (&e.track_id, e)).collect();

    let mut diff = PlanDiff::default();

    // Added: in new, not in old.
    for (track_id, entry) in &new_entries {
        if !old_entries.contains_key(track_id) {
            diff.added.push((*entry).clone());
        }
    }

    // Removed: in old, not in new.
    for track_id in old_entries.keys() {
        if !new_entries.contains_key(track_id) {
            diff.removed.push((*track_id).clone());
        }
    }

    // Modified: in both, but layer or active flag changed.
    for (track_id, new_entry) in &new_entries {
        if let Some(old_entry) = old_entries.get(track_id) {
            let layer_changed = old_entry.max_layer != new_entry.max_layer;
            let active_changed = old_entry.active != new_entry.active;

            if layer_changed || active_changed {
                diff.modified.push(ModifiedEntry {
                    track_id:   (*track_id).clone(),
                    old_layer:  old_entry.max_layer,
                    new_layer:  new_entry.max_layer,
                    old_active: old_entry.active,
                    new_active: new_entry.active,
                });
            }
        }
    }

    diff
}
