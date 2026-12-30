//! The tombstone sweep on two replicas at once (stage AP8, criterion 6;
//! ADR-1722 BGQ10, ADR-1852).
//!
//! **EVERY REPLICA SWEEPS, WITH NO LEASE.** Each batch starts with a locking
//! read of the oldest expired prompt, at the crate's READ COMMITTED. A peer
//! that reaches a row the other replica holds waits for it, and finds it gone
//! once the holder commits. No `SKIP LOCKED`: a replica that skipped a held
//! row could return a short batch while expired rows are left.
//!
//! Its own test binary, so the captured subscriber, with `log` bridged, sees
//! every line both passes emit on any thread, and no other test's.

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use support::*;
use tokio::sync::Barrier;
use yadgar_agent_prompt_db::sweep::{self, TombstoneBatch};
use yadgar_sweep::{run_pass, Outcome};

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
/// is left; both passes answer `ok`; and no line at WARN or ERROR is logged,
/// and none names the content.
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

    let w = World::with_pool_size("agent_prompt_db_sweep_race", 8).await;
    let live = seed_prompt(&w.pool, "race-live", 4, None).await;
    for round in 0..ROUNDS {
        seed_prompt(&w.pool, &format!("r{round}-big"), 1500, Some(31 * DAY)).await;
        for i in 0..40 {
            seed_prompt(&w.pool, &format!("r{round}-s{i}"), 2, Some(31 * DAY)).await;
        }
        let units = 1501 + 40 * 3;
        out.0.lock().expect("captured").clear();

        let barrier = Arc::new(Barrier::new(2));
        let mut racers = Vec::new();
        for _ in 0..2 {
            let (pool, barrier) = (w.pool.clone(), barrier.clone());
            racers.push(tokio::spawn(async move {
                barrier.wait().await;
                run_pass(
                    &pool,
                    &sweep::tombstone_spec(30).expect("spec"),
                    &TombstoneBatch,
                )
                .await
            }));
        }
        let mut erased = 0;
        for racer in racers {
            let report = racer.await.expect("racer");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            erased += report.deleted;
        }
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
