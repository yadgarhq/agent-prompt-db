//! `ListAgentPrompts` (AP3): every row in reach, keyset `(level ASC, name,
//! id)` with SYSTEM first (ADR-1681, #1041 AO5 (c)), never the content.

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::{
    AgentPromptSummary, ListAgentPromptVersionsRequest, ListAgentPromptsRequest,
};
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Level;

fn req(page_size: i32, page_token: &str) -> ListAgentPromptsRequest {
    ListAgentPromptsRequest {
        scope: s1(),
        page_size,
        page_token: page_token.into(),
        ..Default::default()
    }
}

fn names(rows: &[AgentPromptSummary]) -> Vec<&str> {
    rows.iter().map(|r| r.name.as_str()).collect()
}

#[tokio::test]
async fn pages_run_system_first_then_by_name() {
    let w = World::fresh("agent_prompt_db_list_pages").await;
    for n in ["c", "a", "b"] {
        w.create(create_req(PATTERN, n, "c")).await.expect("create");
    }
    w.seed(SYSTEM, "", PATTERN, "d").await;

    let first = w.list(req(2, "")).await.expect("page 1");
    assert_eq!(names(&first.prompts), ["d", "a"]);
    assert_eq!(first.prompts[0].level, Level::System as i32);
    assert_eq!(first.prompts[1].level, Level::User as i32);
    assert!(!first.next_page_token.is_empty());

    let second = w
        .list(req(2, &first.next_page_token))
        .await
        .expect("page 2");
    assert_eq!(names(&second.prompts), ["b", "c"]);
    assert!(second.next_page_token.is_empty());
}

#[tokio::test]
async fn a_shadowed_user_row_is_listed_and_marked() {
    let w = World::fresh("agent_prompt_db_list_shadowed").await;
    let user = w
        .create(create_req(PATTERN, "s", "c"))
        .await
        .expect("create");
    let org = w.seed(ORG, "", PATTERN, "s").await;
    w.create(create_req(PATTERN, "free", "c"))
        .await
        .expect("create");

    let rows = w.list(req(0, "")).await.expect("list").prompts;
    let by_id = |id: &str| rows.iter().find(|r| r.id == id).expect("listed").clone();
    assert!(by_id(&user.id).shadowed, "the USER s row is shadowed");
    assert!(!by_id(&org).shadowed, "the ORG s row is not");
    assert!(rows
        .iter()
        .filter(|r| r.name == "free")
        .all(|r| !r.shadowed));

    let r = w.resolve(s1(), PATTERN, &["s"]).await.expect("resolve");
    assert_eq!(winner_id(&r[0]), org);

    // The mark does not depend on the shadowing row being on the page.
    let user_only = w
        .list(ListAgentPromptsRequest {
            scope: s1(),
            level: Level::User as i32,
            name_prefix: "s".into(),
            ..Default::default()
        })
        .await
        .expect("list")
        .prompts;
    assert_eq!(names(&user_only), ["s"]);
    assert!(user_only[0].shadowed);
}

#[tokio::test]
async fn filters_narrow_the_listing() {
    let w = World::fresh("agent_prompt_db_list_filters").await;
    w.create(create_req(PATTERN, "plan-audit", "c"))
        .await
        .expect("create");
    w.create(create_req(DISCIPLINE, "plain", "c"))
        .await
        .expect("create");
    w.create(create_req(PATTERN, "other", "c"))
        .await
        .expect("create");
    w.create(create_req(PATTERN, "pl_x", "c"))
        .await
        .expect("create");
    w.create(create_req(PATTERN, "plxx", "c"))
        .await
        .expect("create");
    w.seed(SYSTEM, "", PATTERN, "sys").await;
    w.seed(TEAM, "t9", PATTERN, "plz").await;

    let only = |r: ListAgentPromptsRequest| async { w.list(r).await.expect("list").prompts };
    let discipline = only(ListAgentPromptsRequest {
        scope: s1(),
        kind: DISCIPLINE,
        ..Default::default()
    })
    .await;
    assert_eq!(names(&discipline), ["plain"]);

    let system = only(ListAgentPromptsRequest {
        scope: s1(),
        level: Level::System as i32,
        ..Default::default()
    })
    .await;
    assert_eq!(names(&system), ["sys"]);

    let prefix = only(ListAgentPromptsRequest {
        scope: s1(),
        name_prefix: "pl".into(),
        ..Default::default()
    })
    .await;
    assert_eq!(names(&prefix), ["pl_x", "plain", "plan-audit", "plxx"]);

    // `_` is a name character, not a wildcard.
    let underscore = only(ListAgentPromptsRequest {
        scope: s1(),
        name_prefix: "pl_".into(),
        ..Default::default()
    })
    .await;
    assert_eq!(names(&underscore), ["pl_x"]);
}

#[tokio::test]
async fn no_row_carries_content_and_out_of_reach_rows_are_absent() {
    let w = World::fresh("agent_prompt_db_list_reach").await;
    w.create(create_req(PATTERN, "mine", "content"))
        .await
        .expect("create");
    w.seed_user("u2", PATTERN, "theirs").await;
    w.seed(TEAM, "t9", PATTERN, "far").await;
    let gone = w.seed(ORG, "", PATTERN, "gone").await;
    w.soft_delete(&gone).await;
    let rows = w.list(req(0, "")).await.expect("list").prompts;
    assert_eq!(names(&rows), ["mine"]);
    assert_eq!(rows[0].content_bytes, 7);
    assert_eq!(rows[0].version, 1);
    assert!(rows[0].updated_at.is_some());
}

#[tokio::test]
async fn page_sizes_are_bounded() {
    let w = World::fresh("agent_prompt_db_list_sizes").await;
    sqlx::query(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, team_id, visibility, \
         created_by, updated_by, level, owner_key, kind, name, purpose, content, \
         content_bytes, content_sha256) \
         SELECT CONCAT('yadgar:agent-prompt:bulk-', seq), 'acme/a', 'u1', '', 1, 'u1', 'u1', \
                4, 'u1', 1, CONCAT('n', LPAD(seq, 4, '0')), 'p', 'c', 1, UNHEX(SHA2('c', 256)) \
         FROM seq_1_to_600",
    )
    .execute(&w.pool)
    .await
    .expect("bulk insert");
    assert_eq!(w.list(req(0, "")).await.expect("0").prompts.len(), 50);
    assert_eq!(
        w.list(req(1000, "")).await.expect("1000").prompts.len(),
        500
    );
    assert_eq!(w.list(req(7, "")).await.expect("7").prompts.len(), 7);
}

#[tokio::test]
async fn a_bad_request_is_refused() {
    let w = World::fresh("agent_prompt_db_list_refused").await;
    for (why, r) in [
        ("a negative page size", req(-1, "")),
        ("a token this store never issued", req(0, "not-a-token")),
        (
            "an unknown level",
            ListAgentPromptsRequest {
                scope: s1(),
                level: 5,
                ..Default::default()
            },
        ),
        (
            "an unknown kind",
            ListAgentPromptsRequest {
                scope: s1(),
                kind: 3,
                ..Default::default()
            },
        ),
    ] {
        let err = w.list(r).await.expect_err(why);
        assert_eq!(err.code(), Code::InvalidArgument, "{why}: {err:?}");
    }
}

/// ADR-1623's `U0` owns every seeded row, and ADR-0522's owner arm lets an
/// owner read its own TEAM-visible rows. The arm must never reach a governed
/// row, so `U0` with the setting ON and no team reads no TEAM row, through
/// List, Get and the history reads (yaadgar task 1412, item 1).
#[tokio::test]
async fn u0_with_no_teams_reads_no_governed_team_row() {
    let w = World::fresh("agent_prompt_db_list_u0_owner_arm").await;
    let t1 = w.seed(TEAM, "t1", PATTERN, "t1-only").await;
    let t2 = w.seed(TEAM, "t2", PATTERN, "t2-only").await;
    let org = w.seed(ORG, "", PATTERN, "for-all").await;
    let u0 = || scope_of(U0, "acme/a", &[]);

    let listed = w
        .list(ListAgentPromptsRequest {
            scope: u0(),
            ..Default::default()
        })
        .await
        .expect("list")
        .prompts;
    assert_eq!(names(&listed), ["for-all"], "no TEAM row for U0");
    assert_eq!(listed[0].id, org);

    for id in [&t1, &t2] {
        let err = w
            .get(u0(), id)
            .await
            .expect_err("a team row is out of reach");
        assert_eq!(err.code(), Code::NotFound, "{err:?}");
        let err = w
            .versions(ListAgentPromptVersionsRequest {
                scope: u0(),
                id: id.clone(),
                ..Default::default()
            })
            .await
            .expect_err("history is gated the same way");
        assert_eq!(err.code(), Code::NotFound, "{err:?}");
    }
    // The member of a team still reads that team's row.
    let member = scope_of("u1", "acme/a", &["t1"]);
    assert_eq!(
        w.get(member, &t1)
            .await
            .expect("member")
            .meta
            .expect("meta")
            .id,
        t1
    );
}
