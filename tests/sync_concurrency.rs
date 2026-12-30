//! Two `SyncAgentPrompts` at once serialise on `agent_prompt_sync_lock`
//! (seeds SD-AP2, criterion 15).
//!
//! The interleaving is forced: a third connection holds the sentinel row while
//! both syncs start, so both are waiting on it before either can read. On a
//! first sync no seeded row exists, so nothing but the sentinel can order them.

mod support;

use std::time::Duration;

use sqlx::Connection as _;
use support::*;

#[tokio::test]
async fn two_concurrent_first_syncs_both_succeed_one_inserting() {
    let name = "agent_prompt_db_sync_concurrency";
    let w = World::fresh(name).await;
    let prompts: Vec<_> = ["a", "b", "c"]
        .iter()
        .map(|n| p(&format!("governed/org/pattern/{n}"), "c"))
        .collect();

    let mut other = sqlx::MySqlConnection::connect(&format!("{}/{name}", base_dsn()))
        .await
        .expect("third connection");
    let mut tx = other.begin().await.expect("begin");
    sqlx::query("SELECT id FROM agent_prompt_sync_lock WHERE id = 1 FOR UPDATE")
        .fetch_one(&mut *tx)
        .await
        .expect("the sentinel row exists");

    let first = w.sync(sync_req(GOVERNED, prompts.clone(), false));
    let second = w.sync(sync_req(GOVERNED, prompts.clone(), false));
    let release = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tx.commit().await.expect("release the sentinel");
    };
    let (a, b, ()) = tokio::join!(first, second, release);
    let mut answers = vec![
        counts(&a.expect("first succeeds")),
        counts(&b.expect("second succeeds")),
    ];
    answers.sort();
    assert_eq!(answers, vec![(0, 0, 0, 0, 3, 3), (3, 0, 0, 0, 0, 3)]);
    assert_eq!(w.prompt_rows().await, 3);
    let _ = other.close().await;
}
