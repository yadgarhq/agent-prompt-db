//! `SyncAgentPrompts` (seeds SD-AP2): the whole set of one origin, applied in
//! ONE transaction (D5), the only writer of SYSTEM, GOVERNED and STARTER rows
//! (ADR-1675, ADR-1707).
//!
//! # The order (`plans/the-seeds-module.md`, The sync verb)
//!
//! 1. **The caller.** `agent-prompt`'s leaf only ([`crate::caller`]), before
//!    anything else, so a refused caller takes no connection.
//! 2. **The whole request, validated** ([`declared`]). Any refusal names the
//!    seed key and its index and writes nothing.
//! 3. **The sentinel lock**: `agent_prompt_sync_lock` row 1 `FOR UPDATE`, the
//!    first statement of the transaction. Two syncs serialise on it, two first
//!    syncs into an empty store included. No plain read comes before it, so
//!    no snapshot is older than the lock.
//! 4. **The read**: every row of this origin, live or deleted, `FOR UPDATE` in
//!    `seed_key` order, over the `seed_key` index range of the origin's prefix
//!    (a USER row has a NULL key and is outside it).
//! 5. **The mass-removal guard** (ADR-1706), decided before a single write.
//! 6. **The writes**: removals first (a removal can free a name a restore or
//!    an insert needs), then updates and restores, then inserts; then the
//!    commit. Every declared entry lands in exactly one of `inserted`,
//!    `updated`, `restored` and `unchanged`. A tombstone the sweep cut short
//!    (its version row 1 gone) is not restored: its remnant is erased and the
//!    entry counts as `inserted` (yaadgaar #1427).
//!
//! # Isolation and 1213
//!
//! READ COMMITTED, as the plan's step 2 reads: every read here is a locking
//! read, so the level decides only that no gap lock is taken, and no snapshot
//! exists for MariaDB 11.8's snapshot isolation to refuse (error 1020).
//! A 1213 rolls the whole transaction back, so the sync runs again from the
//! sentinel lock, at most 3 times, then answers `UNAVAILABLE`; a 1205 answers
//! `UNAVAILABLE` at once (ADR-1616, [`crate::status`]). A live write never
//! takes the sentinel and locks one row, so it cannot form a cycle with a
//! sync. A tombstone sweep batch takes the sentinel first too
//! ([`crate::sweep`]), so it waits for a sync rather than crossing its row
//! order.
//!
//! # No D9 key, no `expect_version`
//!
//! Idempotent by CONVERGENCE (`SyncAgentPromptsRequest`): the same set twice
//! changes nothing the second time and moves no `version`. So there is no
//! claim table and no `*_write` row for this verb.

use std::collections::{HashMap, HashSet};

use sqlx::{MySql, Row as _, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::SYSTEM_USER_ID;

use crate::caller;
use crate::pb::yadgar::agentprompt::v1::*;
use crate::pb::yadgar::common::v1::Origin;
use crate::rows::composes_of;
use crate::service::AgentPromptDb;
use crate::status::{internal, Fail, Retry, STORAGE_ERROR};
use crate::txn::{self, Held};

pub mod declared;

use declared::Entry;

/// The checked request: its origin, its entries in `seed_key` order, and the
/// guard's flag (false is the guard ON).
struct Set {
    origin: Origin,
    entries: Vec<Entry>,
    allow_mass_removal: bool,
}

/// One stored row of the origin, as the read in step 4 sees it.
struct Stored {
    id: String,
    version: u64,
    deleted: bool,
    purpose: String,
    content: String,
    composes: Vec<String>,
}

impl AgentPromptDb {
    /// The sync as `caller`, the common name on the client leaf (`None` when
    /// the call carried no verified certificate). The gRPC handler reads it
    /// off the request; tests name it directly.
    pub async fn sync_as(
        &self,
        caller: Option<&str>,
        req: SyncAgentPromptsRequest,
        deadline: Deadline,
    ) -> Result<SyncAgentPromptsResponse, Status> {
        caller::admit(caller, req.scope.as_ref())?;
        let origin = declared::origin_of(req.origin)?;
        let mut entries = declared::validate(origin, &req.prompts)?;
        entries.sort_by(|a, b| a.seed_key.cmp(&b.seed_key));
        if !req.corpus_digest.is_empty() {
            tracing::info!(corpus_digest = %req.corpus_digest, "agent-prompt-db starter sync");
        }
        let set = Set {
            origin,
            entries,
            allow_mass_removal: req.allow_mass_removal,
        };
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut retry = Retry::new(deadline);
        loop {
            match once(&mut held, &set).await {
                Ok(mut answer) => {
                    answer.declared = set.entries.len() as u32;
                    return Ok(answer);
                }
                Err(fail) => retry.after(fail)?,
            }
        }
    }
}

/// The `seed_key` range of `origin`: every key with its prefix, and no other.
/// The upper bound replaces the prefix's final `/` with the next byte, `0`.
fn key_range(origin: Origin) -> (&'static str, &'static str) {
    match origin {
        Origin::System => ("system/", "system0"),
        Origin::Starter => ("starter/", "starter0"),
        _ => ("governed/", "governed0"),
    }
}

/// One attempt, in one READ COMMITTED transaction.
async fn once(held: &mut Held, set: &Set) -> Result<SyncAgentPromptsResponse, Fail> {
    let mut tx = held.begin_read_committed().await?;
    let sentinel = sqlx::query("SELECT id FROM agent_prompt_sync_lock WHERE id = 1 FOR UPDATE")
        .fetch_optional(&mut *tx)
        .await?;
    if sentinel.is_none() {
        tracing::error!(
            "agent-prompt-db has no agent_prompt_sync_lock row; migration 7 is missing"
        );
        return Err(Status::internal(STORAGE_ERROR).into());
    }
    let stored = read_origin(&mut tx, set.origin).await?;
    let mut answer = SyncAgentPromptsResponse::default();

    let declared: HashSet<&str> = set.entries.iter().map(|e| e.seed_key.as_str()).collect();
    let live = stored.values().filter(|s| !s.deleted).count();
    let mut gone: Vec<(&String, &Stored)> = stored
        .iter()
        .filter(|(key, s)| !s.deleted && !declared.contains(key.as_str()))
        .collect();
    gone.sort_by(|a, b| a.0.cmp(b.0));
    guard(set, gone.len(), live)?;

    for (_, row) in &gone {
        remove(&mut tx, row).await?;
        answer.removed += 1;
    }
    let mut fresh = Vec::new();
    for entry in &set.entries {
        match stored.get(&entry.seed_key) {
            None => fresh.push(entry),
            Some(row) if row.deleted && half_erased(&mut tx, row).await? => {
                erase_remnant(&mut tx, row).await?;
                fresh.push(entry);
            }
            Some(row) if row.deleted => {
                overwrite(&mut tx, entry, row).await?;
                answer.restored += 1;
            }
            Some(row) if differs(entry, row) => {
                overwrite(&mut tx, entry, row).await?;
                answer.updated += 1;
            }
            Some(_) => answer.unchanged += 1,
        }
    }
    for entry in fresh {
        insert(&mut tx, set.origin, entry).await?;
        answer.inserted += 1;
    }
    tx.commit().await?;
    Ok(answer)
}

/// Step 4: every row of `origin`, by seed key, locked in key order.
async fn read_origin(
    tx: &mut Transaction<'_, MySql>,
    origin: Origin,
) -> Result<HashMap<String, Stored>, Fail> {
    let (low, high) = key_range(origin);
    let rows = sqlx::query(
        "SELECT id, seed_key, version, deleted_at IS NOT NULL AS gone, purpose, content, \
         CAST(composes AS CHAR) AS composes FROM agent_prompt \
         WHERE seed_key >= ? AND seed_key < ? AND origin = ? ORDER BY seed_key FOR UPDATE",
    )
    .bind(low)
    .bind(high)
    .bind(origin as i8)
    .fetch_all(&mut **tx)
    .await?;
    let mut out = HashMap::with_capacity(rows.len());
    for r in rows {
        let composes: String = r.try_get("composes").map_err(internal)?;
        out.insert(
            r.try_get("seed_key").map_err(internal)?,
            Stored {
                id: r.try_get("id").map_err(internal)?,
                version: r.try_get("version").map_err(internal)?,
                deleted: r.try_get::<i64, _>("gone").map_err(internal)? != 0,
                purpose: r.try_get("purpose").map_err(internal)?,
                content: r.try_get("content").map_err(internal)?,
                composes: composes_of(&composes)?,
            },
        );
    }
    Ok(out)
}

/// Step 5 (ADR-1706): with the guard on, removing strictly more than half of
/// the origin's live rows is refused, naming both counts and the field.
/// Exactly half is admitted, and a first sync (no live row) never trips it.
fn guard(set: &Set, removing: usize, live: usize) -> Result<(), Status> {
    if set.allow_mass_removal || removing * 2 <= live {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "this sync would remove {removing} of the {live} live {} prompts, more than half; \
         nothing was written. Send allow_mass_removal true to apply it (ADR-1706)",
        set.origin.as_str_name()
    )))
}

/// A live row whose declared fields differ. Level, team, kind and name are
/// spelled by the seed key, so only these three can.
fn differs(entry: &Entry, row: &Stored) -> bool {
    entry.purpose != row.purpose || entry.content != row.content || entry.composes != row.composes
}

/// A tombstone the sweep began to erase: its version row 1 is gone. Every
/// create and every sync insert writes version row 1, and only the sweep
/// deletes version rows, oldest first, so a deleted row without it is one a
/// batch cut short (yaadgaar #1427, C2). Read after the row's lock, which every
/// writer of a version row takes first, so no batch is changing it now.
async fn half_erased(tx: &mut Transaction<'_, MySql>, row: &Stored) -> Result<bool, Fail> {
    let first =
        sqlx::query("SELECT 1 FROM agent_prompt_version WHERE prompt_id = ? AND version = 1")
            .bind(&row.id)
            .fetch_optional(&mut **tx)
            .await?;
    Ok(first.is_none())
}

/// Finish the sweep's erase of a half-erased tombstone: its version rows,
/// then the row. The entry is then inserted fresh at version 1, as it would be
/// had the sweep finished first (AO7), rather than restored on a history whose
/// start is gone.
async fn erase_remnant(tx: &mut Transaction<'_, MySql>, row: &Stored) -> Result<(), Fail> {
    sqlx::query("DELETE FROM agent_prompt_version WHERE prompt_id = ?")
        .bind(&row.id)
        .execute(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM agent_prompt WHERE id = ?")
        .bind(&row.id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Soft delete, `version + 1`, no version row (as the module's own Delete).
async fn remove(tx: &mut Transaction<'_, MySql>, row: &Stored) -> Result<(), Fail> {
    sqlx::query(
        "UPDATE agent_prompt SET deleted_at = CURRENT_TIMESTAMP, version = version + 1, \
         updated_by = ? WHERE id = ?",
    )
    .bind(SYSTEM_USER_ID)
    .bind(&row.id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// An update or a restore: the declared fields, `deleted_at` cleared,
/// `version + 1`, and the version row of the new version.
async fn overwrite(
    tx: &mut Transaction<'_, MySql>,
    entry: &Entry,
    row: &Stored,
) -> Result<(), Fail> {
    sqlx::query(
        "UPDATE agent_prompt SET purpose = ?, content = ?, content_bytes = ?, \
         content_sha256 = ?, composes = ?, deleted_at = NULL, version = version + 1, \
         updated_by = ? WHERE id = ?",
    )
    .bind(&entry.purpose)
    .bind(&entry.content)
    .bind(entry.content.len() as u32)
    .bind(&entry.sha256)
    .bind(&entry.composes_json)
    .bind(SYSTEM_USER_ID)
    .bind(&row.id)
    .execute(&mut **tx)
    .await?;
    version_row(tx, entry, &row.id, row.version + 1).await
}

/// A new row at version 1, owned by `U0` (ADR-1623), and version row 1.
async fn insert(
    tx: &mut Transaction<'_, MySql>,
    origin: Origin,
    entry: &Entry,
) -> Result<(), Fail> {
    sqlx::query(
        "INSERT INTO agent_prompt (id, version, project_id, owner_user_id, team_id, visibility, \
         created_by, updated_by, level, origin, seed_key, owner_key, kind, name, purpose, \
         content, content_bytes, content_sha256, composes) \
         VALUES (?, 1, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&entry.id)
    .bind(SYSTEM_USER_ID)
    .bind(&entry.team_id)
    .bind(entry.visibility)
    .bind(SYSTEM_USER_ID)
    .bind(SYSTEM_USER_ID)
    .bind(entry.level)
    .bind(origin as i8)
    .bind(&entry.seed_key)
    .bind(&entry.owner_key)
    .bind(entry.kind)
    .bind(&entry.name)
    .bind(&entry.purpose)
    .bind(&entry.content)
    .bind(entry.content.len() as u32)
    .bind(&entry.sha256)
    .bind(&entry.composes_json)
    .execute(&mut **tx)
    .await?;
    version_row(tx, entry, &entry.id, 1).await
}

async fn version_row(
    tx: &mut Transaction<'_, MySql>,
    entry: &Entry,
    id: &str,
    version: u64,
) -> Result<(), Fail> {
    sqlx::query(
        "INSERT INTO agent_prompt_version (prompt_id, version, purpose, content, content_bytes, \
         content_sha256, composes, updated_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(id)
    .bind(version)
    .bind(&entry.purpose)
    .bind(&entry.content)
    .bind(entry.content.len() as u32)
    .bind(&entry.sha256)
    .bind(&entry.composes_json)
    .bind(SYSTEM_USER_ID)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(allow: bool) -> Set {
        Set {
            origin: Origin::Governed,
            entries: vec![],
            allow_mass_removal: allow,
        }
    }

    #[test]
    fn the_guard_admits_half_and_refuses_more() {
        assert!(guard(&set(false), 2, 4).is_ok());
        assert!(guard(&set(false), 0, 0).is_ok());
        let err = guard(&set(false), 3, 4).expect_err("3 of 4");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(guard(&set(true), 3, 4).is_ok());
        assert!(guard(&set(false), 1, 1).is_err());
    }

    #[test]
    fn each_origin_s_key_range_holds_only_its_prefix() {
        for origin in [Origin::System, Origin::Starter, Origin::Governed] {
            let (low, high) = key_range(origin);
            let inside = format!("{low}pattern/x");
            assert!(inside.as_str() >= low && inside.as_str() < high);
            assert!(format!("{high}x").as_str() >= high);
        }
    }
}
