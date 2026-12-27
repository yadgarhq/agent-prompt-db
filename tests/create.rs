//! `CreateAgentPrompt` (AP3): a USER row only, named once per kind, owner and
//! level, with a governed name in reach refused (AO2 (a)).

mod support;

use sha2::{Digest, Sha256};
use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::{Level, Visibility};

#[tokio::test]
async fn a_create_answers_a_user_meta_and_a_get_returns_the_content() {
    let w = World::fresh("agent_prompt_db_create_first").await;
    let meta = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");

    let id = &meta.id;
    let uuid = id
        .strip_prefix("yadgar:agent-prompt:")
        .unwrap_or_else(|| panic!("{id} has the agent-prompt prefix"));
    assert_eq!(uuid.len(), 36, "{id}");
    assert!(
        uuid.chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase() || c == '-'),
        "{id} matches ^yadgar:agent-prompt:[0-9a-f-]{{36}}$"
    );
    assert_eq!(meta.version, 1);
    assert_eq!(meta.owner_user_id, "u1");
    assert_eq!(meta.visibility, Visibility::Private as i32);
    assert_eq!(meta.project_id, "acme/a");

    let got = w.get(s1(), id).await.expect("get");
    assert_eq!(got.level, Level::User as i32);
    assert_eq!(got.content, "c1");
    assert_eq!(got.content_sha256, Sha256::digest(b"c1").to_vec());
    assert_eq!(got.content_bytes, 2);
    assert_eq!(got.name, "plan-audit");
    assert_eq!(got.kind, PATTERN);
    assert_eq!(
        got.meta.expect("meta"),
        meta,
        "a get answers the meta the create did"
    );
}

#[tokio::test]
async fn a_second_create_of_one_kind_and_name_names_the_first() {
    let w = World::fresh("agent_prompt_db_create_dup").await;
    let first = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    let err = w
        .create(create_req(PATTERN, "plan-audit", "c2"))
        .await
        .expect_err("the name is taken");
    assert_eq!(err.code(), Code::AlreadyExists, "{err:?}");
    assert!(err.message().contains(&first.id), "{}", err.message());
    assert_eq!(w.prompt_rows().await, 1);
}

#[tokio::test]
async fn the_kind_is_part_of_the_key() {
    let w = World::fresh("agent_prompt_db_create_kind").await;
    w.create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("pattern");
    w.create(create_req(DISCIPLINE, "plan-audit", "c1"))
        .await
        .expect("a discipline may share the name");
    assert_eq!(w.prompt_rows().await, 2);
}

#[tokio::test]
async fn a_soft_deleted_name_is_free_again() {
    let w = World::fresh("agent_prompt_db_create_deleted").await;
    let first = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    w.soft_delete(&first.id).await;
    let second = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("the deleted name is free");
    assert_ne!(second.id, first.id);
}

#[tokio::test]
async fn a_governed_name_in_reach_is_already_taken() {
    let w = World::fresh("agent_prompt_db_create_governed").await;
    let org = w.seed(ORG, "", PATTERN, "g").await;
    let team = w.seed(TEAM, "t1", PATTERN, "h").await;
    w.seed(TEAM, "t9", PATTERN, "h9").await;

    for (name, urn) in [("g", &org), ("h", &team)] {
        let err = w
            .create(create_req(PATTERN, name, "c"))
            .await
            .expect_err("a governed row in reach holds the name");
        assert_eq!(err.code(), Code::AlreadyExists, "{name}: {err:?}");
        assert!(
            err.message().contains(urn.as_str()),
            "{name}: {}",
            err.message()
        );
    }
    assert_eq!(w.rows_at(USER).await, 0, "no USER row exists");

    w.create(create_req(PATTERN, "h9", "c"))
        .await
        .expect("t9 is not a team of S1");
    assert_eq!(w.rows_at(USER).await, 1);
}

#[tokio::test]
async fn a_system_name_is_already_taken_too() {
    let w = World::fresh("agent_prompt_db_create_system").await;
    let sys = w.seed(SYSTEM, "", DISCIPLINE, "contract").await;
    let err = w
        .create(create_req(DISCIPLINE, "contract", "c"))
        .await
        .expect_err("SYSTEM is final");
    assert_eq!(err.code(), Code::AlreadyExists);
    assert!(err.message().contains(&sys), "{}", err.message());
    w.create(create_req(PATTERN, "contract", "c"))
        .await
        .expect("another kind is another name");
}

#[tokio::test]
async fn the_version_row_is_written_with_the_prompt() {
    let w = World::fresh("agent_prompt_db_create_version_row").await;
    let meta = w
        .create(create_req(PATTERN, "with-version", "body"))
        .await
        .expect("create");
    let (version, content, bytes): (u64, String, u32) = sqlx::query_as(
        "SELECT version, content, content_bytes FROM agent_prompt_version WHERE prompt_id = ?",
    )
    .bind(&meta.id)
    .fetch_one(&w.pool)
    .await
    .expect("version row 1");
    assert_eq!((version, content.as_str(), bytes), (1, "body", 4));
}
