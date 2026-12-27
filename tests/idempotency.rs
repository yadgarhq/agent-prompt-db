//! D9 on `CreateAgentPrompt`, through `yadgar-store`'s claim unit (ADR-1620).

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Idempotency;

fn key(k: &str) -> Option<Idempotency> {
    Some(Idempotency { key: k.into() })
}

async fn claims(w: &World) -> i64 {
    use sqlx::Row as _;
    sqlx::query("SELECT COUNT(*) AS n FROM agent_prompt_write")
        .fetch_one(&w.pool)
        .await
        .expect("count")
        .get("n")
}

#[tokio::test]
async fn a_repeat_replays_the_first_meta() {
    let w = World::fresh("agent_prompt_db_idem_replay").await;
    let mut req = create_req(PATTERN, "plan-audit", "c1");
    req.idempotency = key("k1");
    let first = w.create(req.clone()).await.expect("first");
    // A second apart, so a re-run would stamp other timestamps.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let again = w.create(req.clone()).await.expect("replay");
    assert_eq!(
        again, first,
        "the replay answers the first meta byte for byte"
    );
    assert_eq!(w.prompt_rows().await, 1);
    assert_eq!(claims(&w).await, 1);

    req.content = "c2".into();
    let err = w.create(req).await.expect_err("same key, other request");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.prompt_rows().await, 1);
}

#[tokio::test]
async fn a_refused_create_leaves_its_key_fresh() {
    let w = World::fresh("agent_prompt_db_idem_refused").await;
    w.seed(ORG, "", PATTERN, "taken").await;
    let mut req = create_req(PATTERN, "taken", "c1");
    req.idempotency = key("k-refused");
    let err = w.create(req).await.expect_err("ORG holds it");
    assert_eq!(err.code(), Code::AlreadyExists);
    assert_eq!(claims(&w).await, 0, "a refusal records no claim");
}

#[tokio::test]
async fn an_empty_key_takes_no_claim() {
    let w = World::fresh("agent_prompt_db_idem_empty").await;
    let mut req = create_req(PATTERN, "no-key", "c1");
    req.idempotency = None;
    w.create(req).await.expect("an empty key writes");
    assert_eq!(claims(&w).await, 0);
}

#[tokio::test]
async fn a_key_over_255_characters_is_refused() {
    let w = World::fresh("agent_prompt_db_idem_long").await;
    let mut req = create_req(PATTERN, "long-key", "c1");
    req.idempotency = key(&"k".repeat(256));
    let err = w.create(req.clone()).await.expect_err("256 characters");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.prompt_rows().await, 0);

    req.idempotency = key(&"k".repeat(255));
    w.create(req).await.expect("255 characters is the bound");
}
