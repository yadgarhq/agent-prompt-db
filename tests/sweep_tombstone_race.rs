//! The tombstone sweep on two replicas at once (stage AP8, criterion 6;
//! ADR-1722 BGQ10, ADR-1852).
//!
//! **EVERY REPLICA SWEEPS, WITH NO LEASE.** Each batch starts by locking the
//! sync sentinel row, then the oldest expired prompt, at the crate's READ
//! COMMITTED. A peer's batch waits for the sentinel, and finds the rows gone
//! once the holder commits. No `SKIP LOCKED`: a replica that skipped a held
//! row could return a short batch while expired rows are left.
//!
//! **THE OVERLAP IS FORCED.** The first batch of each round to finish its
//! statements does not commit until the other replica is seen in `LOCK WAIT`,
//! so the two passes overlap every round rather than by luck.
//!
//! Its own test binary, so the captured subscriber, with `log` bridged, sees
//! every line both passes emit on any thread, and no other test's.

mod support;

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use support::*;
use tokio::sync::Barrier;
use yadgar_agent_prompt_db::sweep::{self, TombstoneBatch};
use yadgar_sweep::{run_pass, Hooks, Outcome};

const ROUNDS: usize = 6;
const DAY: i64 = 86_400;

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("captured").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Two sweepers in two connections behind a barrier over the same
/// tombstones (a 1,500-version prompt, so both batch boundaries fall inside
/// one prompt, and 40 small ones), for 6 rounds. Each round the erased units
/// sum to the rows there were, so each row is deleted once; nothing expired
/// is left; both passes answer `ok`; the passes overlapped (one waited on the
/// other's lock); and no line at WARN or ERROR is logged, and none names the
/// content.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_erase_the_same_tombstones_once_and_log_no_error() {
    let out = Captured::default();
    let writer = out.clone();
    tracing_log::LogTracer::init().expect("bridge log into tracing");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");

    let name = "agent_prompt_db_sweep_race";
    let w = World::with_pool_size(name, 8).await;
    let live = seed_prompt(&w.pool, "race-live", 4, None).await;
    for round in 0..ROUNDS {
        seed_prompt(&w.pool, &format!("r{round}-big"), 1500, Some(31 * DAY)).await;
        for i in 0..40 {
            seed_prompt(&w.pool, &format!("r{round}-s{i}"), 2, Some(31 * DAY)).await;
        }
        let units = 1501 + 40 * 3;
        out.0.lock().expect("captured").clear();

        let first = Arc::new(AtomicBool::new(true));
        let overlapped = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(2));
        let mut racers = Vec::new();
        for _ in 0..2 {
            let (pool, barrier) = (w.pool.clone(), barrier.clone());
            let spec = sweep::tombstone_spec(30)
                .expect("spec")
                .with_hooks(overlap_hook(&w.pool, name, &first, &overlapped));
            racers.push(tokio::spawn(async move {
                barrier.wait().await;
                run_pass(&pool, &spec, &TombstoneBatch).await
            }));
        }
        let mut erased = 0;
        for racer in racers {
            let report = racer.await.expect("racer");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            erased += report.deleted;
        }
        assert!(
            overlapped.load(Ordering::SeqCst),
            "round {round}: the passes did not overlap"
        );
        assert_eq!(erased, units, "round {round}: each row deleted once");
        assert_eq!(table_rows(&w.pool).await, (1, 4), "round {round}");
        assert_eq!(version_count(&w.pool, &live).await, 4, "round {round}");

        let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
        assert!(text.contains("agentpromptdb"), "round {round}: {text}");
        for level in [" WARN ", " ERROR "] {
            assert!(
                !text.contains(level),
                "round {round} logged{level}:\n{text}"
            );
        }
        assert!(!text.contains("-content"), "round {round}: content logged");
    }
}

/// Before the commit of the round's first batch (whichever replica runs it),
/// wait until the other replica is in `LOCK WAIT` on this database, and record
/// that it was. Every later batch commits at once.
fn overlap_hook(
    pool: &sqlx::MySqlPool,
    db: &'static str,
    first: &Arc<AtomicBool>,
    overlapped: &Arc<AtomicBool>,
) -> Hooks {
    let (pool, first, overlapped) = (pool.clone(), first.clone(), overlapped.clone());
    Hooks::new().after_statement(Arc::new(move || {
        let (pool, first, overlapped) = (pool.clone(), first.clone(), overlapped.clone());
        Box::pin(async move {
            if first.swap(false, Ordering::SeqCst) && await_lock_waits(&pool, db, 1).await {
                overlapped.store(true, Ordering::SeqCst);
            }
        })
    }))
}
