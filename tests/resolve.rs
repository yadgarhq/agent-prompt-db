//! `ResolveAgentPrompts` (AP3): every candidate in one read, then the ladder
//! SYSTEM, ORG, TEAM, USER (ADR-1618, ADR-1676 under the #990 erratum).

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::resolution::Outcome;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::AmbiguousTeams;

#[tokio::test]
async fn the_first_level_that_holds_the_name_wins() {
    let w = World::fresh("agent_prompt_db_resolve_ladder").await;
    let sys = w.seed(SYSTEM, "", PATTERN, "x").await;
    let org = w.seed(ORG, "", PATTERN, "x").await;
    let team = w.seed(TEAM, "t1", PATTERN, "x").await;
    let user = w.seed_user("u1", PATTERN, "x").await;

    for (expect, then_delete) in [(&sys, true), (&org, true), (&team, true), (&user, false)] {
        let r = w.resolve(s1(), PATTERN, &["x"]).await.expect("resolve");
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].name, "x");
        assert_eq!(&winner_id(&r[0]), expect);
        if then_delete {
            w.soft_delete(expect).await;
        }
    }
}

#[tokio::test]
async fn two_of_the_callers_teams_are_ambiguous_even_with_a_user_row() {
    let w = World::fresh("agent_prompt_db_resolve_ambiguous").await;
    w.seed(TEAM, "t2", PATTERN, "y").await;
    w.seed(TEAM, "t1", PATTERN, "y").await;
    w.seed_user("u1", PATTERN, "y").await;
    let r = w.resolve(s1(), PATTERN, &["y"]).await.expect("resolve");
    assert_eq!(
        r[0].outcome,
        Some(Outcome::AmbiguousTeams(AmbiguousTeams {
            team_ids: vec!["t1".into(), "t2".into()],
        }))
    );
}

#[tokio::test]
async fn an_org_row_settles_two_teams() {
    let w = World::fresh("agent_prompt_db_resolve_org_over_teams").await;
    w.seed(TEAM, "t1", PATTERN, "v").await;
    w.seed(TEAM, "t2", PATTERN, "v").await;
    let org = w.seed(ORG, "", PATTERN, "v").await;
    let r = w.resolve(s1(), PATTERN, &["v"]).await.expect("resolve");
    assert_eq!(winner_id(&r[0]), org);
}

#[tokio::test]
async fn a_team_the_caller_is_not_in_is_missing() {
    let w = World::fresh("agent_prompt_db_resolve_other_team").await;
    w.seed(TEAM, "t9", PATTERN, "z").await;
    let r = w.resolve(s1(), PATTERN, &["z"]).await.expect("resolve");
    assert_eq!(r[0].outcome, Some(Outcome::Missing(true)));
}

#[tokio::test]
async fn the_kind_is_part_of_the_name() {
    let w = World::fresh("agent_prompt_db_resolve_kind").await;
    w.seed(SYSTEM, "", DISCIPLINE, "k").await;
    let r = w.resolve(s1(), PATTERN, &["k"]).await.expect("resolve");
    assert_eq!(r[0].outcome, Some(Outcome::Missing(true)));
}

#[tokio::test]
async fn the_winner_is_returned_whole() {
    let w = World::fresh("agent_prompt_db_resolve_whole").await;
    let mut req = create_req(PATTERN, "whole", "the body");
    req.composes = vec!["contract".into(), "tdd".into()];
    let meta = w.create(req).await.expect("create");
    let r = w.resolve(s1(), PATTERN, &["whole"]).await.expect("resolve");
    let Some(Outcome::Winner(p)) = &r[0].outcome else {
        panic!("no winner: {:?}", r[0]);
    };
    assert_eq!(p.content, "the body");
    assert_eq!(p.composes, ["contract", "tdd"]);
    assert_eq!(p.meta.as_ref(), Some(&meta));
}

#[tokio::test]
async fn the_name_list_is_bounded_and_answered_in_order() {
    let w = World::fresh("agent_prompt_db_resolve_names").await;
    let a = w.seed(ORG, "", PATTERN, "a").await;

    let seventeen: Vec<String> = (0..17).map(|i| format!("n{i}")).collect();
    let seventeen: Vec<&str> = seventeen.iter().map(String::as_str).collect();
    for (why, names) in [
        ("seventeen names", seventeen.as_slice()),
        ("a repeated name", &["a", "a"][..]),
        ("no name", &[][..]),
        ("a name that breaks the rule", &["Bad"][..]),
    ] {
        let err = w.resolve(s1(), PATTERN, names).await.expect_err(why);
        assert_eq!(err.code(), Code::InvalidArgument, "{why}: {err:?}");
    }
    let err = w.resolve(s1(), 0, &["a"]).await.expect_err("no kind");
    assert_eq!(err.code(), Code::InvalidArgument);

    let r = w
        .resolve(s1(), PATTERN, &["missing-b", "a"])
        .await
        .expect("resolve");
    assert_eq!(r.len(), 2);
    assert_eq!(r[0].name, "missing-b");
    assert_eq!(r[0].outcome, Some(Outcome::Missing(true)));
    assert_eq!(r[1].name, "a");
    assert_eq!(winner_id(&r[1]), a);

    let r = w
        .resolve(s1(), PATTERN, &["a", "missing-b"])
        .await
        .expect("resolve");
    assert_eq!(
        r.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
        ["a", "missing-b"]
    );
    let sixteen: Vec<String> = (0..16).map(|i| format!("n{i}")).collect();
    let sixteen: Vec<&str> = sixteen.iter().map(String::as_str).collect();
    assert_eq!(
        w.resolve(s1(), PATTERN, &sixteen).await.expect("16").len(),
        16
    );
}
