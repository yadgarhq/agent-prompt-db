//! The binary starts the tombstone sweep (stage AP8): the boot reads
//! `RETENTION_TOMBSTONE_DAYS`, states the window on its "listening" line, and
//! runs a first pass at once, so an expired tombstone in the store is erased
//! without any call. A `main` that read the window and never started the loop
//! passes every suite that drives `sweep::start` or `run_pass` directly.
//!
//! See `tests/support/mod.rs` for why each run is in its own mount namespace.

mod support;

use std::time::{Duration, Instant};

use support::{prompt_exists, seed_prompt, Booted, World, MARGIN};
use yadgar_lifecycle::DRAIN_BUDGET;

const DAY: i64 = 86_400;

#[tokio::test]
async fn the_binary_states_the_window_and_erases_an_expired_tombstone() {
    let db_name = "agent_prompt_db_sweep_boot";
    let w = World::fresh(db_name).await;
    let old = seed_prompt(&w.pool, "boot-old", 3, Some(31 * DAY)).await;
    let young = seed_prompt(&w.pool, "boot-young", 3, Some(29 * DAY)).await;

    let root = std::env::temp_dir().join(format!(
        "yadgar-agent-prompt-db-sweep-boot-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("the fixture directory must be created");
    let env = support::boot_cleartext_env(db_name, &root.join("db-password"));
    let mut binary = Booted::start(&env);
    let line = binary.wait_for_line(
        "the \"agent-prompt-db listening\" line",
        support::BOOT_DEADLINE,
        |l| l.contains("\"agent-prompt-db listening\""),
    );
    assert!(
        line.contains("\"retention.tombstoneDays\":30"),
        "the listening line states the window: {line}"
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    while prompt_exists(&w.pool, &old).await {
        if Instant::now() > deadline {
            binary.fail("no sweep pass erased the expired tombstone within 15 s");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(prompt_exists(&w.pool, &young).await, "the 29-day tombstone");

    binary.terminate();
    let status = binary.wait_for_exit("after SIGTERM", DRAIN_BUDGET + MARGIN);
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM ends the sweep and the server"
    );
}
