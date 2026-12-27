//! `ListAgentPromptVersions` and `GetAgentPromptVersion` (AP4), gated on the
//! current row's read reach, with one `NOT_FOUND` text for every miss.

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Level;

async fn at_version_3(w: &World) -> String {
    let made = w
        .create(create_req(PATTERN, "hist", "c1"))
        .await
        .expect("create");
    w.update(update_req(&made.id, 1, "c2")).await.expect("v2");
    w.update(update_req(&made.id, 2, "c3")).await.expect("v3");
    made.id
}

fn list_req(id: &str, page_size: i32, page_token: &str) -> ListAgentPromptVersionsRequest {
    ListAgentPromptVersionsRequest {
        scope: s1(),
        id: id.into(),
        page_size,
        page_token: page_token.into(),
    }
}

/// Criterion 7: versions 3, 2, 1, no content; version 2's content by number.
#[tokio::test]
async fn versions_newest_first_and_one_version_by_number() {
    let w = World::fresh("agent_prompt_db_history_list").await;
    let id = at_version_3(&w).await;
    let page = w.versions(list_req(&id, 0, "")).await.expect("list");
    let numbers: Vec<u64> = page.versions.iter().map(|v| v.version).collect();
    assert_eq!(numbers, [3, 2, 1]);
    assert!(page.next_page_token.is_empty());
    assert!(page.versions.iter().all(|v| v.updated_by == "u1"));
    assert!(page.versions.iter().all(|v| v.content_bytes == 2));

    let v2 = w.version(&id, 2).await.expect("version 2");
    assert_eq!(v2.content, "c2");
    assert_eq!(v2.meta.as_ref().expect("meta").version, 2);
    assert_eq!(v2.meta.as_ref().expect("meta").id, id);
    assert_eq!(v2.name, "hist");
    assert_eq!(v2.level, Level::User as i32);
    assert_eq!(v2.kind, PATTERN);
}

/// Pages of one version follow the keyset to the end.
#[tokio::test]
async fn versions_page_by_keyset() {
    let w = World::fresh("agent_prompt_db_history_pages").await;
    let id = at_version_3(&w).await;
    let first = w.versions(list_req(&id, 2, "")).await.expect("page 1");
    assert_eq!(
        first.versions.iter().map(|v| v.version).collect::<Vec<_>>(),
        [3, 2]
    );
    assert!(!first.next_page_token.is_empty());
    let second = w
        .versions(list_req(&id, 2, &first.next_page_token))
        .await
        .expect("page 2");
    assert_eq!(
        second
            .versions
            .iter()
            .map(|v| v.version)
            .collect::<Vec<_>>(),
        [1]
    );
    assert!(second.next_page_token.is_empty());
    let bad = w
        .versions(list_req(&id, 2, "not-a-token"))
        .await
        .expect_err("forged token");
    assert_eq!(bad.code(), Code::InvalidArgument);
}

/// Criterion 8: a version never held, an unknown id and a deleted prompt
/// answer `NOT_FOUND` with one text.
#[tokio::test]
async fn every_miss_has_one_text() {
    let w = World::fresh("agent_prompt_db_history_miss").await;
    let id = at_version_3(&w).await;
    let never = w.version(&id, 9).await.expect_err("version 9");
    let unknown = w
        .version("yadgar:agent-prompt:no-such-row", 1)
        .await
        .expect_err("unknown");
    let gone = w
        .create(create_req(PATTERN, "gone", "c1"))
        .await
        .expect("create");
    w.delete(delete_req(&gone.id, 1)).await.expect("delete");
    let deleted = w.version(&gone.id, 1).await.expect_err("deleted");
    for e in [&never, &unknown, &deleted] {
        assert_eq!(e.code(), Code::NotFound, "{e:?}");
    }
    assert_eq!(never.message(), unknown.message());
    assert_eq!(never.message(), deleted.message());

    let list = w
        .versions(list_req("yadgar:agent-prompt:no-such-row", 0, ""))
        .await
        .expect_err("unknown");
    assert_eq!(list.code(), Code::NotFound);
    assert_eq!(list.message(), never.message());
}

/// Out of reach is a miss too, and an unstated setting is refused.
#[tokio::test]
async fn history_follows_the_read_reach() {
    let w = World::fresh("agent_prompt_db_history_reach").await;
    let id = at_version_3(&w).await;
    let mut other = list_req(&id, 0, "");
    other.scope = scope_of("u2", "acme/a", &["t1"]);
    assert_eq!(
        w.versions(other).await.expect_err("u2").code(),
        Code::NotFound
    );
    let mut bare = list_req(&id, 0, "");
    bare.scope.as_mut().expect("scope").owner_reads_own_record = None;
    let err = w.versions(bare).await.expect_err("unstated");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("owner_reads_own_record"));
}
