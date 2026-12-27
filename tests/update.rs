//! `UpdateAgentPrompt` (AP4): the `expect_version` CAS over `purpose`,
//! `content` and `composes`, write reach only (The ladder 8).

mod support;

use sha2::{Digest, Sha256};
use support::*;
use tonic::Code;

/// Criterion 1: version 2, the row holds `c2` and its SHA-256, and the history
/// holds versions 1 (`c1`) and 2 (`c2`).
#[tokio::test]
async fn an_update_adds_one_to_the_version_and_writes_the_version_row() {
    let w = World::fresh("agent_prompt_db_update_ok").await;
    let made = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    let meta = w
        .update(update_req(&made.id, 1, "c2"))
        .await
        .expect("update");
    assert_eq!(meta.version, 2);
    assert_eq!(meta.id, made.id);
    let (version, content, sha, _) = w.row(&made.id).await;
    assert_eq!((version, content.as_str()), (2, "c2"));
    assert_eq!(sha, Sha256::digest(b"c2").to_vec());
    assert_eq!(
        w.version_rows(&made.id).await,
        vec![(1, "c1".to_string()), (2, "c2".to_string())]
    );
    let got = w.get(s1(), &made.id).await.expect("get");
    assert_eq!(got.content_bytes, 2);
    assert_eq!(got.purpose, "p", "an unmasked field keeps its value");
}

/// Criterion 2: a stale version and an id no row has answer one text, and no
/// version row is added.
#[tokio::test]
async fn a_stale_version_is_refused_with_the_text_of_a_missing_id() {
    let w = World::fresh("agent_prompt_db_update_stale").await;
    let made = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    w.update(update_req(&made.id, 1, "c2")).await.expect("v2");
    let stale = w
        .update(update_req(&made.id, 1, "c3"))
        .await
        .expect_err("version 1 is gone");
    let missing = w
        .update(update_req("yadgar:agent-prompt:no-such-row", 1, "c3"))
        .await
        .expect_err("no row");
    assert_eq!(stale.code(), Code::FailedPrecondition, "{stale:?}");
    assert_eq!(missing.code(), Code::FailedPrecondition, "{missing:?}");
    assert_eq!(stale.message(), missing.message());
    assert_eq!(w.version_rows(&made.id).await.len(), 2);
}

/// Criterion 3 (update half): a seeded SYSTEM row at its version is refused
/// with that text, and the row is unchanged.
#[tokio::test]
async fn a_seeded_row_is_not_updated() {
    let w = World::fresh("agent_prompt_db_update_seeded").await;
    let seeded = w.seed(SYSTEM, "", PATTERN, "sys").await;
    let missing = w
        .update(update_req("yadgar:agent-prompt:no-such-row", 1, "x"))
        .await
        .expect_err("no row");
    let before = w.row(&seeded).await;
    let err = w
        .update(update_req(&seeded, 1, "x"))
        .await
        .expect_err("SYSTEM is not the caller's");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert_eq!(err.message(), missing.message());
    assert_eq!(w.row(&seeded).await, before);
}

/// Criterion 4: `name`, `kind` and an empty mask are refused.
#[tokio::test]
async fn a_mask_outside_purpose_content_composes_is_refused() {
    let w = World::fresh("agent_prompt_db_update_mask").await;
    let made = w
        .create(create_req(PATTERN, "plan-audit", "c1"))
        .await
        .expect("create");
    for paths in [&["name"][..], &["kind"][..], &[][..]] {
        let mut req = update_req(&made.id, 1, "c2");
        req.mask = mask(paths);
        let err = w.update(req).await.expect_err("refused mask");
        assert_eq!(err.code(), Code::InvalidArgument, "{paths:?}: {err:?}");
    }
    let mut absent = update_req(&made.id, 1, "c2");
    absent.mask = None;
    let err = w.update(absent).await.expect_err("no mask");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.row(&made.id).await.0, 1);
}

/// The backstop bounds: a masked field over its bound, and `composes` on a
/// DISCIPLINE, are refused and change nothing.
#[tokio::test]
async fn masked_fields_are_held_to_the_create_bounds() {
    let w = World::fresh("agent_prompt_db_update_bounds").await;
    let pattern = w
        .create(create_req(PATTERN, "pat", "c1"))
        .await
        .expect("pattern");
    let discipline = w
        .create(create_req(DISCIPLINE, "dis", "c1"))
        .await
        .expect("discipline");

    let mut big = update_req(&pattern.id, 1, &"x".repeat(65_537));
    big.mask = mask(&["content"]);
    assert_eq!(
        w.update(big).await.expect_err("too big").code(),
        Code::InvalidArgument
    );
    let mut line = update_req(&pattern.id, 1, "");
    line.mask = mask(&["purpose"]);
    line.purpose = "a\nb".into();
    assert_eq!(
        w.update(line).await.expect_err("newline").code(),
        Code::InvalidArgument
    );

    let mut composes = update_req(&discipline.id, 1, "");
    composes.mask = mask(&["composes"]);
    composes.composes = vec!["x".into()];
    let err = w
        .update(composes)
        .await
        .expect_err("a DISCIPLINE composes nothing");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.row(&discipline.id).await.0, 1);
    assert_eq!(w.version_rows(&discipline.id).await.len(), 1);

    let mut ok = update_req(&pattern.id, 1, "");
    ok.mask = mask(&["composes", "purpose"]);
    ok.composes = vec!["a".into(), "b".into()];
    ok.purpose = "q".into();
    w.update(ok).await.expect("a PATTERN composes");
    let got = w.get(s1(), &pattern.id).await.expect("get");
    assert_eq!(got.composes, ["a", "b"]);
    assert_eq!((got.purpose.as_str(), got.content.as_str()), ("q", "c1"));
}

/// The owner of another user's row cannot update it either.
#[tokio::test]
async fn another_users_row_is_refused() {
    let w = World::fresh("agent_prompt_db_update_other").await;
    let made = w
        .create(create_req(PATTERN, "mine", "c1"))
        .await
        .expect("create");
    let mut req = update_req(&made.id, 1, "c2");
    req.scope = scope_of("u2", "acme/a", &["t1"]);
    let err = w.update(req).await.expect_err("u2 does not own it");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert_eq!(w.row(&made.id).await.0, 1);
}
