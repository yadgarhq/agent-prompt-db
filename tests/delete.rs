//! `DeleteAgentPrompt` (AP4): soft, owner only, USER rows only, with
//! `expect_version`.

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;

/// Criterion 5: after the owner deletes at version 2, the get and both history
/// reads miss, and resolution answers `missing`.
#[tokio::test]
async fn a_deleted_prompt_is_gone_from_every_read() {
    let w = World::fresh("agent_prompt_db_delete_ok").await;
    let made = w
        .create(create_req(PATTERN, "gone", "c1"))
        .await
        .expect("create");
    w.update(update_req(&made.id, 1, "c2")).await.expect("v2");
    w.delete(delete_req(&made.id, 2)).await.expect("delete");

    let get = w.get(s1(), &made.id).await.expect_err("deleted");
    assert_eq!(get.code(), Code::NotFound);
    let list = w
        .versions(ListAgentPromptVersionsRequest {
            scope: s1(),
            id: made.id.clone(),
            ..Default::default()
        })
        .await
        .expect_err("deleted");
    assert_eq!(list.code(), Code::NotFound);
    let one = w.version(&made.id, 1).await.expect_err("deleted");
    assert_eq!(one.code(), Code::NotFound);

    let r = w.resolve(s1(), PATTERN, &["gone"]).await.expect("resolve");
    assert_eq!(r[0].outcome, Some(resolution::Outcome::Missing(true)));
    assert!(w.row(&made.id).await.3, "soft: the row stays, tombstoned");

    // The name is free again at that level.
    w.create(create_req(PATTERN, "gone", "again"))
        .await
        .expect("the name is free");
}

/// Criterion 6: `u2` deleting `u1`'s USER prompt is refused.
#[tokio::test]
async fn another_user_cannot_delete() {
    let w = World::fresh("agent_prompt_db_delete_other").await;
    let made = w
        .create(create_req(PATTERN, "mine", "c1"))
        .await
        .expect("create");
    let mut req = delete_req(&made.id, 1);
    req.scope = scope_of("u2", "acme/a", &["t1", "t2"]);
    let err = w.delete(req).await.expect_err("not the owner");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert!(!w.row(&made.id).await.3);
}

/// Criterion 3 (delete half), and the text of a stale version: one text with
/// the update refusal and with an id no row has.
#[tokio::test]
async fn a_seeded_row_and_a_stale_version_are_refused_with_one_text() {
    let w = World::fresh("agent_prompt_db_delete_seeded").await;
    let seeded = w.seed(SYSTEM, "", PATTERN, "sys").await;
    let before = w.row(&seeded).await;
    let err = w.delete(delete_req(&seeded, 1)).await.expect_err("SYSTEM");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert_eq!(w.row(&seeded).await, before, "the row is unchanged");

    let made = w
        .create(create_req(PATTERN, "mine", "c1"))
        .await
        .expect("create");
    let stale = w.delete(delete_req(&made.id, 7)).await.expect_err("stale");
    let missing = w
        .delete(delete_req("yadgar:agent-prompt:no-such-row", 1))
        .await
        .expect_err("missing");
    let update = w
        .update(update_req("yadgar:agent-prompt:no-such-row", 1, "x"))
        .await
        .expect_err("missing");
    assert_eq!(err.message(), missing.message());
    assert_eq!(stale.message(), missing.message());
    assert_eq!(update.message(), missing.message());
}

/// A delete of a deleted prompt is refused: the CAS matches live rows only.
#[tokio::test]
async fn a_second_delete_is_refused() {
    let w = World::fresh("agent_prompt_db_delete_twice").await;
    let made = w
        .create(create_req(PATTERN, "once", "c1"))
        .await
        .expect("create");
    w.delete(delete_req(&made.id, 1)).await.expect("delete");
    let err = w
        .delete(delete_req(&made.id, 1))
        .await
        .expect_err("already gone");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
}
