//! The caller fingerprint on update and delete (ADR-1051 rules 4 and 8).

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Idempotency;

fn key(k: &str) -> Option<Idempotency> {
    Some(Idempotency { key: k.into() })
}

/// Criterion 10: the same caller fingerprint and a different store payload
/// replay the first outcome.
#[tokio::test]
async fn equal_caller_fingerprints_replay_over_a_different_payload() {
    let w = World::fresh("agent_prompt_db_callerfp_replay").await;
    let made = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    let f1 = vec![9u8; 32];
    let mut first = update_req(&made.id, 1, "c2");
    first.idempotency = key("k1");
    first.caller_fingerprint = f1.clone();
    let meta = w.update(first.clone()).await.expect("first");

    let mut again = first.clone();
    again.content = "c3".into();
    let replayed = w.update(again).await.expect("replay");
    assert_eq!(replayed, meta);
    assert_eq!(w.row(&made.id).await.1, "c2", "nothing was written again");
    assert_eq!(w.version_rows(&made.id).await.len(), 2);

    // Without the caller fingerprint the store digest decides: refused.
    let mut bare = first;
    bare.content = "c3".into();
    bare.caller_fingerprint = vec![];
    let err = w.update(bare).await.expect_err("different payload");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
}

/// A different caller fingerprint under one key is refused.
#[tokio::test]
async fn different_caller_fingerprints_are_refused() {
    let w = World::fresh("agent_prompt_db_callerfp_differ").await;
    let made = w
        .create(create_req(PATTERN, "p", "c1"))
        .await
        .expect("create");
    let mut first = delete_req(&made.id, 1);
    first.idempotency = key("kd");
    first.caller_fingerprint = vec![1u8; 32];
    w.delete(first.clone()).await.expect("delete");
    w.delete(first.clone())
        .await
        .expect("the same call replays");
    let mut other = first;
    other.caller_fingerprint = vec![2u8; 32];
    let err = w.delete(other).await.expect_err("another caller request");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
}

/// Empty is absent; 32 bytes is valid; any other length is refused.
#[tokio::test]
async fn a_fingerprint_is_empty_or_32_bytes() {
    let w = World::fresh("agent_prompt_db_callerfp_len").await;
    let made = w
        .create(create_req(PATTERN, "p", "c1"))
        .await
        .expect("create");
    let mut update = update_req(&made.id, 1, "c2");
    update.caller_fingerprint = vec![0u8; 31];
    assert_eq!(
        w.update(update).await.expect_err("31").code(),
        Code::InvalidArgument
    );
    let mut delete = delete_req(&made.id, 1);
    delete.caller_fingerprint = vec![0u8; 33];
    assert_eq!(
        w.delete(delete).await.expect_err("33").code(),
        Code::InvalidArgument
    );
    assert_eq!(w.row(&made.id).await.0, 1);
}

/// The mask is a set: two orders of one mask are one payload.
#[tokio::test]
async fn mask_order_does_not_change_the_payload() {
    let w = World::fresh("agent_prompt_db_callerfp_mask").await;
    let made = w
        .create(create_req(PATTERN, "p", "c1"))
        .await
        .expect("create");
    let mut first = update_req(&made.id, 1, "c2");
    first.idempotency = key("km");
    first.mask = mask(&["content", "purpose"]);
    first.purpose = "q".into();
    let meta = w.update(first.clone()).await.expect("first");
    let mut again = first;
    again.mask = mask(&["purpose", "content"]);
    // An unmasked field takes no part in the payload either.
    again.composes = vec!["ignored".into()];
    assert_eq!(w.update(again).await.expect("replay"), meta);
}
