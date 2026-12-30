//! The tombstone sweep: the batch and the spec, and nothing else (stage AP8,
//! ADR-1719 BGQ5, ADR-1721, ADR-1722 BGQ10).
//!
//! The loop, the isolation, the 1213/1205 policy, the metrics and the shutdown
//! are the shared `yadgar-sweep` crate's (ADR-1721 BGQ8). This file supplies
//! what the crate cannot know: the two tables, the index and the window. It
//! holds no loop, no wait and no error policy of its own.
//!
//! **THE ERASE RULE.** A prompt soft-deleted longer ago than
//! `retention.tombstoneDays` is erased: its `agent_prompt_version` rows first,
//! then the prompt row. The crate reads the cutoff once per pass from the
//! engine's clock. Seeded tombstones are erased too (AO7 (a), seeds OR11): the
//! batch reads no origin or seed column. A live row's `deleted_at` is NULL,
//! and `NULL < cutoff` is never true, so no live row is erased however old.
//!
//! **A UNIT IS ONE DELETED ROW**, a version row or a prompt row. A batch erases
//! at most `limit` units and FILLS ITSELF: when one prompt's rows are gone
//! below the limit it goes on to the next expired prompt, so it returns fewer
//! than `limit` only when no expired row is left (the crate's stop rule ends a
//! pass on a short batch; background BC, #1198). A prompt row goes only in the
//! batch that deleted its last version row with budget left, so no version row
//! outlives its prompt row, even when a pass stops between batches.
//!
//! **THE SENTINEL FIRST (yaadgaar #1427).** A batch's first statement is
//! [`SENTINEL_STATEMENT`], the same `agent_prompt_sync_lock` row 1
//! `FOR UPDATE` that `SyncAgentPrompts` takes first. The sync then locks its
//! origin's rows in `seed_key` order, and the batch locks prompts in
//! `(deleted_at, id)` order. Two seeded tombstones whose two orders disagree
//! would otherwise be a deadlock cycle between a batch and a sync. With the
//! sentinel held by each for its whole transaction, they never hold prompt
//! rows at the same time. The cost: a batch waits for a sync in flight, and a
//! sync for a batch. A live write never takes the sentinel and locks one row,
//! so it forms no cycle with either.
//!
//! **LOCK FIRST (ADR-1852).** Each prompt starts with [`LOCK_STATEMENT`], a
//! locking read (`FOR UPDATE`) of the oldest expired prompt on migration 8's
//! index; no plain read opens a snapshot before it or before the sentinel.
//! The crate runs every batch at READ COMMITTED. Every writer of a version row
//! (update, the sync's restore) first locks the prompt row, so while the batch
//! holds that lock no version row of the prompt is added, and a sync cannot
//! restore a tombstone the batch is erasing. A tombstone a batch cut short
//! keeps its prompt row, without its oldest version rows, until the next
//! batch; a sync that finds one erases it and inserts the entry fresh
//! ([`crate::sync`]).
//!
//! **EVERY REPLICA SWEEPS**, with no lease (ADR-1722 BGQ10). A peer's batch
//! waits for the sentinel and finds the rows gone once this batch commits. No
//! `SKIP LOCKED`: a batch that skipped a held row could be short while expired
//! rows are left.

use std::future::Future;
use std::time::Duration;

use sqlx::{MySqlConnection, MySqlPool};
use tokio::task::JoinHandle;
use yadgar_sweep::{Batch, BatchFuture, Cutoff, SpecError, SweepSpec};

/// The `module` and the `kind` that name the metrics:
/// `yadgar_agentpromptdb_tombstones_deleted_total`,
/// `yadgar_agentpromptdb_tombstone_sweep_total{outcome}` and
/// `yadgar_agentpromptdb_tombstone_sweep_last_success_timestamp_seconds`.
pub const MODULE: &str = "agentpromptdb";
pub const TOMBSTONE: &str = "tombstone";

/// Units one batch deletes at most.
pub const BATCH_SIZE: u32 = 1000; // ADR-0569-EXCEPTION(CB): background B1's contract constant, as block-db B8's.
/// Batches one pass runs at most; the next pass resumes.
pub const BATCH_CAP: u32 = 100; // ADR-0569-EXCEPTION(CB): background B1's contract constant, as block-db B8's.
/// The wait between the end of one pass and the start of the next.
pub const INTERVAL: Duration = Duration::from_secs(3600); // ADR-0569-EXCEPTION(CB): background B1's contract constant, as block-db B8's.

/// The sync sentinel, locked: the batch's first statement, as the sync's.
pub const SENTINEL_STATEMENT: &str =
    "SELECT id FROM agent_prompt_sync_lock WHERE id = 1 FOR UPDATE";

/// The oldest expired prompt, locked. `FORCE INDEX`, as block-db's sweep, so
/// the optimizer cannot fall back to a table scan that locks every row it
/// reads; `tests/sweep_tombstone.rs` pins `EXPLAIN` to a `range` scan.
pub const LOCK_STATEMENT: &str =
    "SELECT id FROM agent_prompt FORCE INDEX (ix_agent_prompt_deleted) \
     WHERE deleted_at < ? ORDER BY deleted_at, id LIMIT 1 FOR UPDATE";

/// Up to the batch's remaining budget of the locked prompt's version rows,
/// on the primary key `(prompt_id, version)`.
pub const VERSIONS_STATEMENT: &str =
    "DELETE FROM agent_prompt_version WHERE prompt_id = ? ORDER BY version LIMIT ?";

/// The locked prompt row, once its version rows are gone.
pub const PROMPT_STATEMENT: &str = "DELETE FROM agent_prompt WHERE id = ?";

/// The tombstone sweep's spec, with the window from `retention.tombstoneDays`.
pub fn tombstone_spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        TOMBSTONE,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// Erase up to `limit` units, children first, prompt by prompt, behind the
/// sync sentinel.
async fn erase(
    conn: &mut MySqlConnection,
    cutoff: &Cutoff,
    limit: u32,
) -> Result<u64, sqlx::Error> {
    sqlx::query(SENTINEL_STATEMENT)
        .fetch_optional(&mut *conn)
        .await?;
    let limit = u64::from(limit);
    let mut done = 0;
    while done < limit {
        let Some(id) = sqlx::query_scalar::<_, String>(LOCK_STATEMENT)
            .bind(cutoff)
            .fetch_optional(&mut *conn)
            .await?
        else {
            break;
        };
        done += sqlx::query(VERSIONS_STATEMENT)
            .bind(&id)
            .bind(limit - done)
            .execute(&mut *conn)
            .await?
            .rows_affected();
        if done == limit {
            break;
        }
        let prompt = sqlx::query(PROMPT_STATEMENT)
            .bind(&id)
            .execute(&mut *conn)
            .await?
            .rows_affected();
        done += prompt;
        // The row is locked, so it is there to delete. Were it not, the same
        // id would come back next round: end the batch short instead, and the
        // next pass reads it again.
        if prompt == 0 {
            break;
        }
    }
    Ok(done)
}

/// One tombstone batch: erase up to `limit` units of prompts soft-deleted
/// before the cutoff.
pub struct TombstoneBatch;

impl Batch for TombstoneBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(erase(conn, cutoff, limit))
    }
}

/// Hand the spec and the batch to the crate's loop. Call it after the
/// migrations and the metrics exporter: the first pass starts at once, and the
/// loop ends when `shutdown` completes. A zero window is refused before the
/// loop starts.
pub fn start<S>(
    pool: MySqlPool,
    retention_days: u32,
    shutdown: S,
) -> Result<JoinHandle<()>, SpecError>
where
    S: Future<Output = ()> + Send + 'static,
{
    Ok(yadgar_sweep::spawn(
        pool,
        tombstone_spec(retention_days)?,
        TombstoneBatch,
        shutdown,
    ))
}
