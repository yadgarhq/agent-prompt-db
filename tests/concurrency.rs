//! Two creates of one name (AP3): the unique key decides, with no locking
//! read, and the loser answers `ALREADY_EXISTS` naming the winner.

mod support;

use std::time::Duration;

use sqlx::Connection as _;
use support::*;
use tonic::Code;

#[tokio::test]
async fn two_racing_creates_one_succeeds_one_already_exists() {
    let w = World::fresh("agent_prompt_db_concurrency_race").await;
    for round in 0..10 {
        let name = format!("race-{round}");
        let (a, b) = tokio::join!(
            w.create(create_req(PATTERN, &name, "a")),
            w.create(create_req(PATTERN, &name, "b")),
        );
        let (won, lost) = match (a, b) {
            (Ok(m), Err(e)) | (Err(e), Ok(m)) => (m, e),
            other => panic!("round {round}: exactly one create succeeds: {other:?}"),
        };
        assert_eq!(lost.code(), Code::AlreadyExists, "round {round}: {lost:?}");
        assert!(lost.message().contains(&won.id), "{}", lost.message());
    }
    assert_eq!(w.prompt_rows().await, 10);
}

/// The interleaving the race above may or may not hit, forced: another
/// connection holds an uncommitted row of the name while the create runs,
/// then commits. The create waits on the unique key and then names that row.
#[tokio::test]
async fn a_create_behind_an_uncommitted_row_names_it_once_committed() {
    let w = World::fresh("agent_prompt_db_concurrency_forced").await;
    let mut other = sqlx::MySqlConnection::connect(&format!(
        "{}/agent_prompt_db_concurrency_forced",
        base_dsn()
    ))
    .await
    .expect("second connection");
    let mut tx = other.begin().await.expect("begin");
    let id = "yadgar:agent-prompt:00000000-0000-7000-8000-00000000f00d";
    sqlx::query(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, team_id, visibility, \
         created_by, updated_by, level, owner_key, kind, name, purpose, content, \
         content_bytes, content_sha256) \
         VALUES (?, 'acme/a', 'u1', '', 1, 'u1', 'u1', 4, 'u1', 1, 'held', 'p', 'c', 1, \
         UNHEX(SHA2('c', 256)))",
    )
    .bind(id)
    .execute(&mut *tx)
    .await
    .expect("uncommitted insert");

    let create = w.create(create_req(PATTERN, "held", "mine"));
    let commit = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tx.commit().await.expect("commit");
    };
    let (answer, ()) = tokio::join!(create, commit);
    let err = answer.expect_err("the committed row holds the name");
    assert_eq!(err.code(), Code::AlreadyExists, "{err:?}");
    assert!(err.message().contains(id), "{}", err.message());
    assert_eq!(w.prompt_rows().await, 1);
}
