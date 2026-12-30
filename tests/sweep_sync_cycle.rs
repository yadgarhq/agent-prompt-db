//! A tombstone sweep and a `SyncAgentPrompts` at the same time (yaadgaar
//! #1427, the AP8 review's C1 and T3).
//!
//! The sync locks the sentinel, then the origin's rows in `seed_key` order.
//! The sweep locks expired prompts in `(deleted_at, id)` order. Two seeded
//! tombstones whose two orders disagree are the two-row cycle, unless the
//! sweep also takes the sentinel first. The interleaving is forced: a third
//! connection holds the row both sides need first, until both are waiting.
//!
//! Its own test binary, so `Innodb_deadlocks` counts this test's locks only.

mod support;

use sqlx::Connection as _;
use support::*;
use yadgar_agent_prompt_db::sweep::{self, TombstoneBatch};
use yadgar_sweep::{run_pass, Outcome};

const DAY: i64 = 86_400;

/// `a` sorts first by seed key and `b` is the older tombstone, so the sync
/// wants `a` then `b` and a sentinel-less sweep wants `b` then `a`. With the
/// sentinel first, the sweep waits for the whole sync: no deadlock, the sync
/// restores both rows, and the sweep then finds nothing expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_and_a_sync_at_once_form_no_cycle() {
    let name = "agent_prompt_db_sweep_sync_cycle";
    let w = World::with_pool_size(name, 8).await;
    let (ka, kb) = ("governed/org/pattern/a", "governed/org/pattern/b");
    let (a, b) = (seeded_id(ka), seeded_id(kb));
    let both = || vec![p(ka, "c"), p(kb, "c")];
    w.sync(sync_req(GOVERNED, both(), false))
        .await
        .expect("insert");
    w.sync(sync_req(GOVERNED, vec![], true))
        .await
        .expect("remove");
    age_prompt(&w.pool, &a, 31 * DAY).await;
    age_prompt(&w.pool, &b, 32 * DAY).await;
    let before = deadlocks(&w.pool).await;

    let mut gate = sqlx::MySqlConnection::connect(&format!("{}/{name}", base_dsn()))
        .await
        .expect("third connection");
    let mut held = gate.begin().await.expect("begin");
    sqlx::query("SELECT id FROM agent_prompt WHERE id = ? FOR UPDATE")
        .bind(&a)
        .fetch_one(&mut *held)
        .await
        .expect("hold a");

    let syncing = {
        let db = yadgar_agent_prompt_db::service::AgentPromptDb::new(w.pool.clone());
        let req = sync_req(GOVERNED, both(), false);
        tokio::spawn(async move {
            db.sync_as(Some(SYNC_CALLER), req, yadgar_dial::Deadline::none())
                .await
        })
    };
    assert!(
        await_lock_waits(&w.pool, name, 1).await,
        "the sync waits on a"
    );
    let sweeping = {
        let pool = w.pool.clone();
        tokio::spawn(async move {
            run_pass(
                &pool,
                &sweep::tombstone_spec(30).expect("spec"),
                &TombstoneBatch,
            )
            .await
        })
    };
    assert!(
        await_lock_waits(&w.pool, name, 2).await,
        "the sweep waits too"
    );
    held.commit().await.expect("release a");

    let answer = syncing.await.expect("sync task").expect("the sync");
    let report = sweeping.await.expect("sweep task");
    assert_eq!(
        deadlocks(&w.pool).await - before,
        0,
        "no deadlock was broken"
    );
    assert_eq!(counts(&answer), (0, 0, 2, 0, 0, 2), "both rows restored");
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.attempts), (0, report.batches));
    let _ = gate.close().await;
}
