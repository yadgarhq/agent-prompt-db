//! `LookupWrite` (AP4, ADR-1051): a read of the claim ledger by key, with no
//! write and no reach.

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Idempotency;

fn key(k: &str) -> Option<Idempotency> {
    Some(Idempotency { key: k.into() })
}

fn lookup_req(k: &str, rpc: WriteRpc, caller: &[u8]) -> LookupWriteRequest {
    LookupWriteRequest {
        scope: s1(),
        idempotency: key(k),
        rpc: rpc as i32,
        caller_fingerprint: caller.to_vec(),
    }
}

/// Criterion 9: the recorded meta with `f1`; another fingerprint is refused;
/// an unused key is a miss with status OK.
#[tokio::test]
async fn a_committed_update_is_found_by_its_key_and_fingerprint() {
    let w = World::fresh("agent_prompt_db_lookup_update").await;
    let made = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    let f1 = [1u8; 32];
    let mut req = update_req(&made.id, 1, "c2");
    req.idempotency = key("k1");
    req.caller_fingerprint = f1.to_vec();
    let meta = w.update(req).await.expect("update");

    let hit = w
        .lookup(lookup_req("k1", WriteRpc::UpdateAgentPrompt, &f1))
        .await
        .expect("hit");
    assert_eq!(
        hit.outcome,
        Some(lookup_write_response::Outcome::Update(
            UpdateAgentPromptResponse { meta: Some(meta) }
        ))
    );

    let other = w
        .lookup(lookup_req("k1", WriteRpc::UpdateAgentPrompt, &[2u8; 32]))
        .await
        .expect_err("another fingerprint");
    assert_eq!(other.code(), Code::InvalidArgument, "{other:?}");

    let miss = w
        .lookup(lookup_req("unused", WriteRpc::UpdateAgentPrompt, &f1))
        .await
        .expect("a miss is OK");
    assert_eq!(miss.outcome, None);
}

/// A key recorded for another rpc is refused; a create claim (no caller
/// fingerprint stored) replays; a delete replays its empty answer.
#[tokio::test]
async fn the_rpc_must_match_and_each_rpc_replays() {
    let w = World::fresh("agent_prompt_db_lookup_rpc").await;
    let mut create = create_req(PATTERN, "p1", "c1");
    create.idempotency = key("kc");
    let meta = w.create(create).await.expect("create");
    let f = [7u8; 32];

    let wrong = w
        .lookup(lookup_req("kc", WriteRpc::UpdateAgentPrompt, &f))
        .await
        .expect_err("recorded for create");
    assert_eq!(wrong.code(), Code::InvalidArgument);
    let hit = w
        .lookup(lookup_req("kc", WriteRpc::CreateAgentPrompt, &f))
        .await
        .expect("create replays");
    assert_eq!(
        hit.outcome,
        Some(lookup_write_response::Outcome::Create(
            CreateAgentPromptResponse {
                meta: Some(meta.clone())
            }
        ))
    );

    let mut delete = delete_req(&meta.id, 1);
    delete.idempotency = key("kd");
    delete.caller_fingerprint = f.to_vec();
    w.delete(delete).await.expect("delete");
    let gone = w
        .lookup(lookup_req("kd", WriteRpc::DeleteAgentPrompt, &f))
        .await
        .expect("delete replays");
    assert_eq!(
        gone.outcome,
        Some(lookup_write_response::Outcome::Delete(
            DeleteAgentPromptResponse {}
        ))
    );
}

/// Malformed lookups are refused before any read.
#[tokio::test]
async fn a_lookup_needs_a_key_an_rpc_and_a_fingerprint() {
    let w = World::fresh("agent_prompt_db_lookup_bad").await;
    let f = [1u8; 32];
    let mut no_key = lookup_req("k", WriteRpc::UpdateAgentPrompt, &f);
    no_key.idempotency = None;
    let mut no_rpc = lookup_req("k", WriteRpc::Unspecified, &f);
    no_rpc.rpc = 0;
    let short = lookup_req("k", WriteRpc::UpdateAgentPrompt, &[1u8; 31]);
    let absent = lookup_req("k", WriteRpc::UpdateAgentPrompt, &[]);
    let mut no_scope = lookup_req("k", WriteRpc::UpdateAgentPrompt, &f);
    no_scope.scope = None;
    for (what, req) in [
        ("no key", no_key),
        ("no rpc", no_rpc),
        ("31 bytes", short),
        ("no fingerprint", absent),
        ("no scope", no_scope),
    ] {
        let err = w.lookup(req).await.expect_err(what);
        assert_eq!(err.code(), Code::InvalidArgument, "{what}: {err:?}");
    }
}
