//! The tombstone sweep, end to end against a real MariaDB (stage AP8,
//! ADR-1719 BGQ5, ADR-1721, ADR-1722 BGQ10).
//!
//! The loop and its policy are `yadgar-sweep`'s and are tested there. These
//! tests prove agent-prompt-db's half: the index, the children-first batch,
//! the window, and what is left on each side of the cutoff.
//!
//! The window is 30 days throughout, as the plan's criteria state it. An age
//! is relative to the engine's `NOW()`, the clock the crate reads the cutoff
//! from; the boundary tests freeze that clock (`SET timestamp`).

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::Row as _;
use support::*;
use yadgar_agent_prompt_db::sweep::{
    self, TombstoneBatch, BATCH_CAP, BATCH_SIZE, INTERVAL, LOCK_STATEMENT, MODULE, TOMBSTONE,
};
use yadgar_sweep::{run_pass, Hooks, Outcome, SweepSpec};

const WINDOW: u32 = 30;
const DAY: i64 = 86_400;

fn spec() -> SweepSpec {
    sweep::tombstone_spec(WINDOW).expect("spec")
}

/// The contract constants: 1,000 units a batch, 100 batches a pass, a pass an
/// hour (background B1's, ADR-0569-EXCEPTION(CB)), and the metrics named
/// `agentpromptdb` / `tombstone`.
#[test]
fn the_spec_carries_the_plans_constants() {
    assert_eq!(BATCH_SIZE, 1000);
    assert_eq!(BATCH_CAP, 100);
    assert_eq!(INTERVAL, Duration::from_secs(3600));
    assert_eq!((MODULE, TOMBSTONE), ("agentpromptdb", "tombstone"));
    let s = spec();
    assert_eq!((s.module(), s.kind()), ("agentpromptdb", "tombstone"));
    assert_eq!(s.retention_days(), WINDOW);
    assert_eq!((s.batch_size(), s.batch_cap()), (1000, 100));
    assert_eq!(s.interval(), Duration::from_secs(3600));
}

/// A zero window is the crate's refusal, before any loop starts.
#[test]
fn a_zero_window_is_refused() {
    assert!(sweep::tombstone_spec(0).is_err());
}

/// Criterion 2, on an injected clock: with window 30, a USER prompt deleted
/// 30 days plus 1 s before the clock is gone with every version row; one
/// deleted 30 days minus 1 s before it stays with its versions.
#[tokio::test]
async fn one_second_either_side_of_the_cutoff() {
    let w = World::fresh("agent_prompt_db_sweep_cutoff").await;
    let at: i64 = 1_767_225_600; // 2026-01-01T00:00:00Z
    let clock = w.frozen_pool(at).await;
    let past = seed_prompt(&clock, "past", 3, Some(30 * DAY + 1)).await;
    let inside = seed_prompt(&clock, "inside", 2, Some(30 * DAY - 1)).await;

    let report = run_pass(&clock, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 4));

    assert!(!prompt_exists(&w.pool, &past).await, "the expired prompt");
    assert_eq!(version_count(&w.pool, &past).await, 0, "its versions");
    assert!(prompt_exists(&w.pool, &inside).await, "the young prompt");
    assert_eq!(version_count(&w.pool, &inside).await, 2, "its versions");
}

/// The cutoff is strict: a prompt deleted exactly 30 days before the clock
/// stays.
#[tokio::test]
async fn a_tombstone_exactly_on_the_cutoff_stays() {
    let w = World::fresh("agent_prompt_db_sweep_exact").await;
    let clock = w.frozen_pool(1_767_225_600).await;
    let on = seed_prompt(&clock, "on", 1, Some(30 * DAY)).await;

    let report = run_pass(&clock, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 0));
    assert!(prompt_exists(&w.pool, &on).await);
}

/// Criterion 3: a seeded ORG prompt owned by U0, soft-deleted 31 days ago, is
/// erased with its version rows (AO7 (a), seeds OR11): the batch reads no
/// origin or seed column.
#[tokio::test]
async fn a_seeded_org_tombstone_is_erased() {
    assert_eq!(
        yadgar_store::SYSTEM_USER_ID,
        "yadgar:user:01938a6e-2c00-7000-8000-000000000001"
    );
    let w = World::fresh("agent_prompt_db_sweep_seeded").await;
    let id = w.seed(ORG, "", PATTERN, "org-rules").await;
    seed_versions(&w.pool, &id, 2).await;
    age_prompt(&w.pool, &id, 31 * DAY).await;
    let owner: String = sqlx::query_scalar("SELECT owner_user_id FROM agent_prompt WHERE id = ?")
        .bind(&id)
        .fetch_one(&w.pool)
        .await
        .expect("owner");
    assert_eq!(owner, yadgar_store::SYSTEM_USER_ID, "the fixture");

    let report = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 3));
    assert!(!prompt_exists(&w.pool, &id).await, "the seeded tombstone");
    assert_eq!(version_count(&w.pool, &id).await, 0, "its versions");
}

/// Criterion 4: a live prompt at version 5, last written 400 days ago, stays
/// with its five version rows.
#[tokio::test]
async fn a_live_prompt_stays_however_old() {
    let w = World::fresh("agent_prompt_db_sweep_live").await;
    let live = seed_prompt(&w.pool, "ancient", 5, None).await;
    sqlx::query(
        "UPDATE agent_prompt SET created_at = NOW() - INTERVAL 400 DAY, \
         updated_at = NOW() - INTERVAL 400 DAY WHERE id = ?",
    )
    .bind(&live)
    .execute(&w.pool)
    .await
    .expect("age the live prompt");

    let report = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 0));
    assert!(prompt_exists(&w.pool, &live).await);
    assert_eq!(version_count(&w.pool, &live).await, 5);
}

/// Criterion 5: a tombstone with 2,500 version rows goes in three batches:
/// 1,000 versions, 1,000 versions, then the last 500 and the prompt row. After
/// every committed batch no version row outlives its prompt row.
#[tokio::test(flavor = "multi_thread")]
async fn three_batches_erase_2500_versions_then_the_prompt() {
    let w = World::fresh("agent_prompt_db_sweep_batches").await;
    let id = seed_prompt(&w.pool, "big", 2500, Some(31 * DAY)).await;
    let live = seed_prompt(&w.pool, "kept", 3, None).await;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (pool, record, tracked) = (w.pool.clone(), seen.clone(), id.clone());
    let hooks = Hooks::new().after_batch(Arc::new(move || {
        let (pool, record, tracked) = (pool.clone(), record.clone(), tracked.clone());
        Box::pin(async move {
            let state = (
                version_count(&pool, &tracked).await,
                prompt_exists(&pool, &tracked).await,
                orphan_versions(&pool).await,
            );
            record.lock().expect("seen").push(state);
        })
    }));
    let report = run_pass(&w.pool, &spec().with_hooks(hooks), &TombstoneBatch).await;

    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.batches), (2501, 3));
    assert_eq!(
        *seen.lock().expect("seen"),
        [(1500, true, 0), (500, true, 0), (0, false, 0)],
        "(versions left, prompt row present, orphan versions) after each batch"
    );
    assert_eq!(version_count(&w.pool, &live).await, 3, "the live prompt");
}

/// Criterion 5, interrupted: a pass that stops after its first batch (a cap of
/// one batch) leaves 1,500 versions and the prompt row; the next pass leaves
/// no row of that prompt.
#[tokio::test]
async fn an_interrupted_pass_is_finished_by_the_next() {
    let w = World::fresh("agent_prompt_db_sweep_resume").await;
    let id = seed_prompt(&w.pool, "resume", 2500, Some(31 * DAY)).await;
    let one_batch = SweepSpec::new(MODULE, TOMBSTONE, WINDOW, BATCH_SIZE, 1, INTERVAL)
        .expect("a one-batch spec");

    let first = run_pass(&w.pool, &one_batch, &TombstoneBatch).await;
    assert_eq!((first.outcome, first.deleted), (Outcome::Capped, 1000));
    assert_eq!(version_count(&w.pool, &id).await, 1500);
    assert!(prompt_exists(&w.pool, &id).await);
    assert_eq!(orphan_versions(&w.pool).await, 0);

    let second = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!((second.outcome, second.deleted), (Outcome::Ok, 1501));
    assert!(!prompt_exists(&w.pool, &id).await);
    assert_eq!(version_count(&w.pool, &id).await, 0);
}

/// Each batch fills itself across prompts (background BC, #1198): three
/// tombstones of 400 versions are 1,203 units, so the first batch is full
/// (two whole prompts and 198 versions of the third) and the second is short.
/// A batch that stopped after one prompt would end the pass early.
#[tokio::test]
async fn a_batch_goes_on_to_the_next_expired_prompt() {
    let w = World::fresh("agent_prompt_db_sweep_fill").await;
    for tag in ["fill-a", "fill-b", "fill-c"] {
        seed_prompt(&w.pool, tag, 400, Some(31 * DAY)).await;
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (pool, record) = (w.pool.clone(), seen.clone());
    let hooks = Hooks::new().after_batch(Arc::new(move || {
        let (pool, record) = (pool.clone(), record.clone());
        Box::pin(async move {
            let rows = table_rows(&pool).await;
            record.lock().expect("seen").push(rows);
        })
    }));
    let report = run_pass(&w.pool, &spec().with_hooks(hooks), &TombstoneBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.batches), (1203, 2));
    assert_eq!(
        *seen.lock().expect("seen"),
        [(1, 202), (0, 0)],
        "(prompts, versions) after each batch: the first stops at exactly 1,000 units"
    );
}

/// The batch's locking read holds the prompt row: while it is held, a sync's
/// restore of that tombstone (`deleted_at = NULL`) waits, so the batch never
/// erases a row a sync is bringing back (ADR-1852, lock first).
#[tokio::test]
async fn the_locking_read_holds_the_prompt_against_a_restore() {
    let w = World::fresh("agent_prompt_db_sweep_lock").await;
    let id = seed_prompt(&w.pool, "held", 1, Some(31 * DAY)).await;
    let cutoff: String =
        sqlx::query_scalar("SELECT DATE_FORMAT(NOW() - INTERVAL 30 DAY, '%Y-%m-%d %H:%i:%s')")
            .fetch_one(&w.pool)
            .await
            .expect("cutoff");
    let mut sweeper = w.pool.begin().await.expect("begin");
    let locked: String = sqlx::query_scalar(LOCK_STATEMENT)
        .bind(&cutoff)
        .fetch_one(&mut *sweeper)
        .await
        .expect("the locking read");
    assert_eq!(locked, id);

    let mut restorer = w.pool.acquire().await.expect("acquire");
    sqlx::query("SET SESSION innodb_lock_wait_timeout = 1")
        .execute(&mut *restorer)
        .await
        .expect("short wait");
    let restored = sqlx::query("UPDATE agent_prompt SET deleted_at = NULL WHERE id = ?")
        .bind(&id)
        .execute(&mut *restorer)
        .await;
    let err = restored.expect_err("the restore must wait on the held prompt row");
    let number = err
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number());
    assert_eq!(number, Some(1205), "a lock wait timeout: {err}");
    sweeper.rollback().await.expect("rollback");
}

/// A prompt with exactly 1,000 versions fills the first batch with versions;
/// its prompt row goes in the second, a short batch of one unit.
#[tokio::test]
async fn exactly_one_batch_of_versions_leaves_the_prompt_for_the_next() {
    let w = World::fresh("agent_prompt_db_sweep_exact1000").await;
    let id = seed_prompt(&w.pool, "even", 1000, Some(31 * DAY)).await;

    let report = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.batches), (1001, 2));
    assert!(!prompt_exists(&w.pool, &id).await);
}

/// The batch's locking read is a `range` scan on migration 8's index, so it
/// locks the expired rows and not the table.
#[tokio::test]
async fn the_locking_read_is_a_range_scan_on_the_deleted_index() {
    let w = World::fresh("agent_prompt_db_sweep_explain").await;
    for i in 0..50 {
        seed_prompt(&w.pool, &format!("live-{i}"), 1, None).await;
    }
    seed_prompt(&w.pool, "gone", 1, Some(31 * DAY)).await;
    sqlx::query("ANALYZE TABLE agent_prompt")
        .execute(&w.pool)
        .await
        .expect("analyze");
    let cutoff: String =
        sqlx::query_scalar("SELECT DATE_FORMAT(NOW() - INTERVAL 30 DAY, '%Y-%m-%d %H:%i:%s')")
            .fetch_one(&w.pool)
            .await
            .expect("cutoff");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN {LOCK_STATEMENT}")))
        .bind(&cutoff)
        .fetch_one(&w.pool)
        .await
        .expect("explain");
    let key: Option<String> = row.try_get("key").expect("key");
    let access: String = row.try_get("type").expect("type");
    assert_eq!(key.as_deref(), Some("ix_agent_prompt_deleted"));
    assert_eq!(access, "range");
}

/// Criterion 8: `yadgar-sweep` is a dependency (one copy in `Cargo.lock`),
/// and `src/` holds no sweep loop of its own: no `loop`, `while`, sleep,
/// interval or retry in `src/sweep.rs` outside the batch, and no other file
/// names the crate's loop.
#[test]
fn the_crate_owns_the_loop() {
    let root = env!("CARGO_MANIFEST_DIR");
    let lock = std::fs::read_to_string(format!("{root}/Cargo.lock")).expect("Cargo.lock");
    assert_eq!(
        lock.matches("name = \"yadgar-sweep\"").count(),
        1,
        "exactly one yadgar-sweep in Cargo.lock"
    );
    let manifest = std::fs::read_to_string(format!("{root}/Cargo.toml")).expect("Cargo.toml");
    assert!(manifest.contains("yadgar-sweep = { git = \"https://github.com/yadgarhq/sweep.git\""));
    let sweep = std::fs::read_to_string(format!("{root}/src/sweep.rs")).expect("src/sweep.rs");
    for banned in [
        "loop {",
        "tokio::time",
        "sleep(",
        "interval(",
        "retry",
        "Retry",
    ] {
        assert!(!sweep.contains(banned), "src/sweep.rs carries `{banned}`");
    }
    for entry in std::fs::read_dir(format!("{root}/src")).expect("src") {
        let path = entry.expect("entry").path();
        if path.extension().is_some_and(|e| e == "rs") && !path.ends_with("main.rs") {
            let text = std::fs::read_to_string(&path).expect("source");
            assert!(
                !text.contains("yadgar_sweep::spawn") || path.ends_with("sweep.rs"),
                "{} spawns a sweep loop",
                path.display()
            );
        }
    }
}

/// `sweep::start`, the call `main` makes, runs a first pass at once with the
/// window it is given, and its loop ends when the shutdown future completes.
#[tokio::test(flavor = "multi_thread")]
async fn start_runs_a_first_pass_and_stops_on_shutdown() {
    let w = World::fresh("agent_prompt_db_sweep_start").await;
    let old = seed_prompt(&w.pool, "start-old", 2, Some(31 * DAY)).await;
    let young = seed_prompt(&w.pool, "start-young", 2, Some(29 * DAY)).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let handle = sweep::start(w.pool.clone(), WINDOW, async move {
        let _ = stopped.await;
    })
    .expect("start");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while prompt_exists(&w.pool, &old).await {
        assert!(
            std::time::Instant::now() < deadline,
            "no first pass within 10 s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(prompt_exists(&w.pool, &young).await, "the 29-day tombstone");
    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the loop did not stop on shutdown")
        .expect("the loop task");
}
