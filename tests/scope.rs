//! Scope on the reads (AP3): a USER row is its owner's, the setting is
//! enforced (ADR-0522), and no read filters on the project (ADR-1685).

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::ListAgentPromptsRequest;

#[tokio::test]
async fn another_users_prompt_is_not_found() {
    let w = World::fresh("agent_prompt_db_scope_other_user").await;
    let meta = w
        .create(create_req(PATTERN, "mine", "c"))
        .await
        .expect("create");
    let err = w
        .get(scope_of("u2", "acme/a", &["t1", "t2"]), &meta.id)
        .await
        .expect_err("u2 does not own it");
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn a_read_without_the_setting_is_refused() {
    let w = World::fresh("agent_prompt_db_scope_setting").await;
    let meta = w
        .create(create_req(PATTERN, "x", "c"))
        .await
        .expect("create");
    let mut bare = s1().expect("s1");
    bare.owner_reads_own_record = None;

    let get = w.get(Some(bare.clone()), &meta.id).await.expect_err("get");
    let resolve = w
        .resolve(Some(bare.clone()), PATTERN, &["x"])
        .await
        .expect_err("resolve");
    let list = w
        .list(ListAgentPromptsRequest {
            scope: Some(bare),
            ..Default::default()
        })
        .await
        .expect_err("list");
    for (rpc, err) in [("Get", get), ("Resolve", resolve), ("List", list)] {
        assert_eq!(err.code(), Code::InvalidArgument, "{rpc}: {err:?}");
        assert!(
            err.message().contains("owner_reads_own_record"),
            "{rpc}: {}",
            err.message()
        );
    }
}

#[tokio::test]
async fn a_prompt_resolves_from_another_project() {
    let w = World::fresh("agent_prompt_db_scope_project").await;
    let meta = w
        .create(create_req(PATTERN, "w", "c"))
        .await
        .expect("create under acme/a");
    let other = scope_of("u1", "other/b", &["t1", "t2"]);
    let r = w
        .resolve(other.clone(), PATTERN, &["w"])
        .await
        .expect("resolve");
    assert_eq!(winner_id(&r[0]), meta.id);
    let got = w.get(other, &meta.id).await.expect("get from other/b");
    assert_eq!(got.meta.expect("meta").project_id, "acme/a");
}
