//! `GetAgentPrompt` (AP3): by URN, under the read reach (The ladder, 9).

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Level;

#[tokio::test]
async fn every_governed_level_in_reach_is_read_by_id() {
    let w = World::fresh("agent_prompt_db_read_levels").await;
    let sys = w.seed(SYSTEM, "", PATTERN, "s").await;
    let org = w.seed(ORG, "", PATTERN, "o").await;
    let team = w.seed(TEAM, "t2", PATTERN, "t").await;
    for (id, level) in [
        (&sys, Level::System),
        (&org, Level::Org),
        (&team, Level::Team),
    ] {
        let got = w
            .get(s1(), id)
            .await
            .unwrap_or_else(|e| panic!("{id}: {e:?}"));
        assert_eq!(got.level, level as i32, "{id}");
        assert_eq!(
            got.meta.expect("meta").owner_user_id,
            yadgar_store::SYSTEM_USER_ID
        );
    }
}

#[tokio::test]
async fn a_team_row_of_another_team_is_not_found() {
    let w = World::fresh("agent_prompt_db_read_other_team").await;
    let id = w.seed(TEAM, "t9", PATTERN, "z").await;
    let err = w.get(s1(), &id).await.expect_err("t9 is not S1's team");
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn a_deleted_or_unknown_id_is_not_found() {
    let w = World::fresh("agent_prompt_db_read_deleted").await;
    let meta = w
        .create(create_req(PATTERN, "gone", "c"))
        .await
        .expect("create");
    w.soft_delete(&meta.id).await;
    let deleted = w.get(s1(), &meta.id).await.expect_err("deleted");
    let unknown_id = "yadgar:agent-prompt:00000000-0000-7000-8000-000000000000";
    let unknown = w.get(s1(), unknown_id).await.expect_err("unknown");
    assert_eq!(deleted.code(), Code::NotFound);
    assert_eq!(unknown.code(), Code::NotFound);
    assert_eq!(
        deleted.message().replace(&meta.id, "<id>"),
        unknown.message().replace(unknown_id, "<id>"),
        "one text for every miss"
    );
}
