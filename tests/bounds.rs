//! The field bounds (`plans/the-agent-prompt-module.md`, "Fields"), held by
//! `agent-prompt-db` as a backstop: every refusal is `INVALID_ARGUMENT` and
//! writes nothing.

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::CreateAgentPromptRequest;

async fn refused(w: &World, why: &str, req: CreateAgentPromptRequest) {
    let err = w.create(req).await.expect_err(why);
    assert_eq!(err.code(), Code::InvalidArgument, "{why}: {err:?}");
    assert_eq!(w.prompt_rows().await, 0, "{why}: no row exists");
}

#[tokio::test]
async fn a_bad_name_purpose_or_content_is_refused() {
    let w = World::fresh("agent_prompt_db_bounds_fields").await;
    for (why, name) in [
        ("upper case and underscore", "Plan_Audit".to_string()),
        ("a leading hyphen", "-x".into()),
        ("129 characters", "a".repeat(129)),
        ("empty", String::new()),
    ] {
        refused(&w, why, create_req(PATTERN, &name, "c")).await;
    }
    let mut newline = create_req(PATTERN, "n", "c");
    newline.purpose = "one\ntwo".into();
    refused(&w, "a purpose with a newline", newline).await;

    let mut long = create_req(PATTERN, "n", "c");
    long.purpose = "é".repeat(513);
    refused(&w, "a purpose of 513 code points", long).await;

    let mut empty_purpose = create_req(PATTERN, "n", "c");
    empty_purpose.purpose = String::new();
    refused(&w, "an empty purpose", empty_purpose).await;

    refused(
        &w,
        "65,537 bytes",
        create_req(PATTERN, "n", &"x".repeat(65_537)),
    )
    .await;
    refused(&w, "empty content", create_req(PATTERN, "n", "")).await;
    refused(&w, "no kind", create_req(0, "n", "c")).await;
    refused(&w, "an unknown kind", create_req(7, "n", "c")).await;
}

#[tokio::test]
async fn the_largest_content_and_purpose_succeed() {
    let w = World::fresh("agent_prompt_db_bounds_largest").await;
    let mut req = create_req(PATTERN, &"a".repeat(128), &"x".repeat(65_536));
    req.purpose = "é".repeat(512);
    let meta = w.create(req).await.expect("65,536 bytes is the bound");
    let got = w.get(s1(), &meta.id).await.expect("get");
    assert_eq!(got.content.len(), 65_536);
    assert_eq!(got.content_bytes, 65_536);
}

#[tokio::test]
async fn composes_belongs_to_a_pattern_and_is_bounded() {
    let w = World::fresh("agent_prompt_db_bounds_composes").await;
    let mut discipline = create_req(DISCIPLINE, "d", "c");
    discipline.composes = vec!["x".into()];
    refused(&w, "a discipline that composes", discipline).await;

    let mut nine = create_req(PATTERN, "p", "c");
    nine.composes = (0..9).map(|i| format!("d{i}")).collect();
    refused(&w, "nine composes", nine).await;

    let mut repeated = create_req(PATTERN, "p", "c");
    repeated.composes = vec!["x".into(), "x".into()];
    refused(&w, "a repeated name", repeated).await;

    let mut bad = create_req(PATTERN, "p", "c");
    bad.composes = vec!["Bad".into()];
    refused(&w, "a composed name that breaks the name rule", bad).await;

    let mut eight = create_req(PATTERN, "p", "c");
    eight.composes = (0..8).map(|i| format!("d{i}")).collect();
    let meta = w.create(eight).await.expect("eight is the bound");
    let got = w.get(s1(), &meta.id).await.expect("get");
    assert_eq!(
        got.composes,
        (0..8).map(|i| format!("d{i}")).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn a_create_without_a_caller_is_refused() {
    let w = World::fresh("agent_prompt_db_bounds_scope").await;
    let mut no_scope = create_req(PATTERN, "n", "c");
    no_scope.scope = None;
    refused(&w, "no scope", no_scope).await;

    let mut no_user = create_req(PATTERN, "n", "c");
    no_user.scope = scope_of("", "acme/a", &[]);
    refused(&w, "no user", no_user).await;

    let mut no_project = create_req(PATTERN, "n", "c");
    no_project.scope = scope_of("u1", "", &[]);
    refused(&w, "no project", no_project).await;
}
