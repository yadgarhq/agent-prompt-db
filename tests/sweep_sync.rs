//! The tombstone sweep beside `SyncAgentPrompts` (yaadgaar #1427, the AP8
//! review's C1, C2 and T1).
//!
//! - **The sentinel first.** A sweep batch locks `agent_prompt_sync_lock` row 1
//!   before any prompt, as the sync does, so a batch and a sync never hold
//!   prompt rows in two orders at once.
//! - **`FOR UPDATE` through the batch.** While a batch holds a prompt it did
//!   not finish, no other transaction can take even a shared lock on it.
//! - **A half-erased tombstone is erased, not restored.** A sync that finds a
//!   seeded tombstone whose oldest versions the sweep already deleted finishes
//!   the erase and inserts the entry fresh at version 1, so no listed history
//!   has lost its start.

mod support;

use std::sync::{Arc, Mutex};

use support::*;
use yadgar_agent_prompt_db::sweep::{TombstoneBatch, INTERVAL, MODULE, TOMBSTONE};
use yadgar_sweep::{run_pass, Hooks, Outcome, SweepSpec};

const WINDOW: u32 = 30;
const DAY: i64 = 86_400;

/// A spec of one batch of `size` units.
fn one_batch(size: u32) -> SweepSpec {
    SweepSpec::new(MODULE, TOMBSTONE, WINDOW, size, 1, INTERVAL).expect("a one-batch spec")
}

const SENTINEL_PROBE: &str = "SELECT id FROM agent_prompt_sync_lock WHERE id = ? FOR UPDATE NOWAIT";
const SHARED_PROBE: &str = "SELECT id FROM agent_prompt WHERE id = ? LOCK IN SHARE MODE NOWAIT";

/// Inside a batch, after its statements and before its commit: the sentinel
/// row is held (a sync's `FOR UPDATE` of it is refused), and the prompt the
/// batch cut short (2 of its 5 versions, the prompt row not yet deleted) is
/// held exclusively (even a shared lock is refused). Each probe is a fresh
/// connection with `NOWAIT`, so a refusal is the lock, not a timeout.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_holds_the_sentinel_and_its_prompt_exclusively() {
    let w = World::fresh("agent_prompt_db_sweep_sync_hold").await;
    let id = seed_prompt(&w.pool, "held-x", 5, Some(31 * DAY)).await;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (pool, record, tracked) = (w.pool.clone(), seen.clone(), id.clone());
    let hooks = Hooks::new().after_statement(Arc::new(move || {
        let (pool, record, tracked) = (pool.clone(), record.clone(), tracked.clone());
        Box::pin(async move {
            let sentinel = probe_nowait(&pool, SENTINEL_PROBE, "1").await;
            let shared = probe_nowait(&pool, SHARED_PROBE, &tracked).await;
            record.lock().expect("seen").push((sentinel, shared));
        })
    }));
    let report = run_pass(&w.pool, &one_batch(2).with_hooks(hooks), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Capped, 2));

    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 1, "one batch ran: {seen:?}");
    let (sentinel, shared) = seen[0];
    assert!(sentinel.is_some(), "the batch must hold the sentinel row");
    assert!(
        shared.is_some(),
        "the batch must hold the cut-short prompt FOR UPDATE, not FOR SHARE"
    );
    assert!(prompt_exists(&w.pool, &id).await);
    assert_eq!(version_count(&w.pool, &id).await, 3);
}

/// C2: a seeded tombstone at version 3 (versions 1 and 2, then a removal)
/// loses version row 1 to a capped pass. A sync that declares it again does
/// not restore the remnant: it erases it and inserts the entry, so the row is
/// at version 1 with exactly one version row, and no version row of the old
/// history is left.
#[tokio::test]
async fn a_sync_erases_a_half_erased_tombstone_and_inserts_it_fresh() {
    let w = World::fresh("agent_prompt_db_sweep_sync_partial").await;
    let key = "governed/org/pattern/half";
    let id = seeded_id(key);
    w.sync(sync_req(GOVERNED, vec![p(key, "v1")], false))
        .await
        .expect("insert");
    w.sync(sync_req(GOVERNED, vec![p(key, "v2")], false))
        .await
        .expect("update");
    w.sync(sync_req(GOVERNED, vec![], true))
        .await
        .expect("remove");
    age_prompt(&w.pool, &id, 31 * DAY).await;
    assert_eq!(
        w.version_rows(&id).await.len(),
        2,
        "the fixture: versions 1 and 2"
    );

    let cut = run_pass(&w.pool, &one_batch(1), &TombstoneBatch).await;
    assert_eq!((cut.outcome, cut.deleted), (Outcome::Capped, 1));
    assert_eq!(w.version_rows(&id).await.len(), 1, "version 1 is gone");

    let answer = w
        .sync(sync_req(GOVERNED, vec![p(key, "v3")], false))
        .await
        .expect("the sync");
    assert_eq!(
        counts(&answer),
        (1, 0, 0, 0, 0, 1),
        "inserted, not restored"
    );
    let row = w.stored_row(&id).await;
    assert_eq!((row.version, row.deleted), (1, false));
    assert_eq!(w.version_rows(&id).await, vec![(1, "v3".to_string())]);
    assert_eq!(orphan_versions(&w.pool).await, 0);
}

/// A seeded tombstone the sweep has not touched is still restored in place:
/// the same row, `version + 1`, its old version rows kept.
#[tokio::test]
async fn a_whole_tombstone_is_still_restored() {
    let w = World::fresh("agent_prompt_db_sweep_sync_whole").await;
    let key = "governed/org/pattern/whole";
    let id = seeded_id(key);
    w.sync(sync_req(GOVERNED, vec![p(key, "v1")], false))
        .await
        .expect("insert");
    w.sync(sync_req(GOVERNED, vec![], true))
        .await
        .expect("remove");
    age_prompt(&w.pool, &id, 31 * DAY).await;

    let answer = w
        .sync(sync_req(GOVERNED, vec![p(key, "v2")], false))
        .await
        .expect("the sync");
    assert_eq!(counts(&answer), (0, 0, 1, 0, 0, 1), "restored");
    assert_eq!(w.stored_row(&id).await.version, 3);
    assert_eq!(
        w.version_rows(&id).await,
        vec![(1, "v1".to_string()), (3, "v2".to_string())]
    );
}
