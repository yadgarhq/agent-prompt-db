//! `SyncAgentPrompts` (seeds SD-AP2): the whole set of one origin, applied in
//! one transaction, idempotent by convergence (ADR-1706, ADR-1707).
//!
//! LEVEL NUMBERS. The plan's criteria were written when USER was 1 and SYSTEM
//! 4. This store uses `common.v1.Level` (SYSTEM 1, ORG 2, TEAM 3, USER 4;
//! #1041 AO5 (c), docs #1229), so the assertions name the enum, not the
//! plan's literals.

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::{Level, Origin, Visibility};

const ORG_REVIEW: &str = "governed/org/pattern/review";
const TEAM_REVIEW_API: &str = "governed/team:backend/pattern/review-api";

fn governed_pair() -> Vec<yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::DeclaredAgentPrompt>
{
    vec![p(ORG_REVIEW, "c1"), p(TEAM_REVIEW_API, "c1")]
}

/// Criterion 1: an empty store gains both rows, stamped from the origin and
/// `U0`, and the org row's id is Identity's known answer.
#[tokio::test]
async fn a_first_governed_sync_inserts_both_rows() {
    let w = World::fresh("agent_prompt_db_sync_first").await;
    let r = w
        .sync(sync_req(GOVERNED, governed_pair(), false))
        .await
        .expect("sync");
    assert_eq!(counts(&r), (2, 0, 0, 0, 0, 2));

    let org_id = "yadgar:agent-prompt:adf28072-2fca-5b94-a116-48ad892b61b0";
    assert_eq!(seeded_id(ORG_REVIEW), org_id);
    let org = w.stored_row(org_id).await;
    let team = w.stored_row(&seeded_id(TEAM_REVIEW_API)).await;
    for row in [&org, &team] {
        assert_eq!(row.origin, Origin::Governed as i8);
        assert_eq!(row.owner_user_id, U0);
        assert_eq!(row.created_by, U0);
        assert_eq!(row.version, 1);
        assert!(!row.deleted);
    }
    assert_eq!(org.level, Level::Org as i8);
    assert_eq!(team.level, Level::Team as i8);
    assert_eq!(org.team_id, "");
    assert_eq!(team.team_id, "yadgar:team:backend");
    assert_eq!(org.visibility, Visibility::Org as i8);
    assert_eq!(team.visibility, Visibility::Team as i8);
    assert_eq!(w.version_rows(org_id).await, vec![(1, "c1".to_string())]);
}

/// Criterion 2: the same request again changes nothing.
#[tokio::test]
async fn the_same_request_again_is_unchanged() {
    let w = World::fresh("agent_prompt_db_sync_again").await;
    w.sync(sync_req(GOVERNED, governed_pair(), false))
        .await
        .expect("first");
    let before = w.stored().await;
    let r = w
        .sync(sync_req(GOVERNED, governed_pair(), false))
        .await
        .expect("again");
    assert_eq!(counts(&r), (0, 0, 0, 0, 2, 2));
    assert_eq!(w.stored().await, before, "no version moves");
    assert_eq!(w.version_count().await, 2);
}

/// Criterion 3: a changed content updates the row and writes version row 2.
#[tokio::test]
async fn a_changed_content_updates_the_row_and_writes_a_version_row() {
    let w = World::fresh("agent_prompt_db_sync_update").await;
    w.sync(sync_req(GOVERNED, governed_pair(), false))
        .await
        .expect("first");
    let r = w
        .sync(sync_req(
            GOVERNED,
            vec![p(ORG_REVIEW, "c2"), p(TEAM_REVIEW_API, "c1")],
            false,
        ))
        .await
        .expect("update");
    assert_eq!(counts(&r), (0, 1, 0, 0, 1, 2));
    let id = seeded_id(ORG_REVIEW);
    let row = w.stored_row(&id).await;
    assert_eq!((row.version, row.content.as_str()), (2, "c2"));
    assert_eq!(
        w.version_rows(&id).await,
        vec![(1, "c1".to_string()), (2, "c2".to_string())]
    );
    assert_eq!(w.stored_row(&seeded_id(TEAM_REVIEW_API)).await.version, 1);
}

/// Criterion 4: an undeclared row is soft-deleted, and declared again it is
/// restored (ADR-1706). One of two is exactly half: the guard admits it.
#[tokio::test]
async fn an_undeclared_row_is_removed_and_restored_when_declared_again() {
    let w = World::fresh("agent_prompt_db_sync_remove_restore").await;
    w.sync(sync_req(GOVERNED, governed_pair(), false))
        .await
        .expect("first");
    let id = seeded_id(ORG_REVIEW);
    let versions_before = w.version_count().await;

    let r = w
        .sync(sync_req(GOVERNED, vec![p(TEAM_REVIEW_API, "c1")], false))
        .await
        .expect("remove");
    assert_eq!(counts(&r), (0, 0, 0, 1, 1, 1));
    let row = w.stored_row(&id).await;
    assert!(row.deleted);
    assert_eq!(row.version, 2);
    assert_eq!(
        w.version_count().await,
        versions_before,
        "a removal writes no version row"
    );

    let r = w
        .sync(sync_req(GOVERNED, governed_pair(), false))
        .await
        .expect("restore");
    assert_eq!(counts(&r), (0, 0, 1, 0, 1, 2));
    let row = w.stored_row(&id).await;
    assert!(!row.deleted);
    assert_eq!(row.version, 3);
    assert_eq!(
        w.version_rows(&id).await.last(),
        Some(&(3, "c1".to_string())),
        "a restore writes the version row of its new version"
    );
}

fn four() -> Vec<yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::DeclaredAgentPrompt> {
    ["a", "b", "c", "d"]
        .iter()
        .map(|n| p(&format!("governed/org/pattern/{n}"), "c"))
        .collect()
}

/// Criterion 5: removing strictly more than half of the live rows is refused
/// unless `allow_mass_removal`; exactly half is admitted.
#[tokio::test]
async fn the_mass_removal_guard() {
    let w = World::fresh("agent_prompt_db_sync_guard").await;
    w.sync(sync_req(GOVERNED, four(), false))
        .await
        .expect("four");
    let before = w.stored().await;

    let err = w
        .sync(sync_req(GOVERNED, four()[..1].to_vec(), false))
        .await
        .expect_err("3 of 4");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    for needle in ["3", "4", "allow_mass_removal"] {
        assert!(
            err.message().contains(needle),
            "{needle}: {}",
            err.message()
        );
    }
    assert_eq!(w.stored().await, before, "nothing changes");

    let r = w
        .sync(sync_req(GOVERNED, four()[..2].to_vec(), false))
        .await
        .expect("2 of 4 is admitted");
    assert_eq!(r.removed, 2);

    let w = World::fresh("agent_prompt_db_sync_guard_allowed").await;
    w.sync(sync_req(GOVERNED, four(), false))
        .await
        .expect("four");
    let r = w
        .sync(sync_req(GOVERNED, four()[..1].to_vec(), true))
        .await
        .expect("3 of 4 with allow_mass_removal");
    assert_eq!(r.removed, 3);
}

/// Criterion 6: a GOVERNED sync never touches SYSTEM, STARTER or USER rows.
#[tokio::test]
async fn a_governed_sync_leaves_every_other_origin_alone() {
    let w = World::fresh("agent_prompt_db_sync_other_origins").await;
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![p("system/pattern/s", "c")],
        true,
    ))
    .await
    .expect("system");
    w.sync(sync_req(STARTER, vec![p("starter/pattern/st", "c")], true))
        .await
        .expect("starter");
    w.create(create_req(PATTERN, "mine", "c"))
        .await
        .expect("user row");
    w.sync(sync_req(GOVERNED, vec![p(ORG_REVIEW, "c")], true))
        .await
        .expect("governed");
    let others: Vec<Stored> = w
        .stored()
        .await
        .into_iter()
        .filter(|s| s.origin != Origin::Governed as i8)
        .collect();
    assert_eq!(others.len(), 3);

    let r = w
        .sync(sync_req(GOVERNED, vec![], true))
        .await
        .expect("empty governed");
    assert_eq!(r.removed, 1);
    let after: Vec<Stored> = w
        .stored()
        .await
        .into_iter()
        .filter(|s| s.origin != Origin::Governed as i8)
        .collect();
    assert_eq!(after, others, "SYSTEM, STARTER and USER rows are unchanged");
}

/// Criterion 7: the team sync refuses a name the org owns, naming both keys.
#[tokio::test]
async fn a_team_entry_with_an_org_entry_s_name_is_refused() {
    let w = World::fresh("agent_prompt_db_sync_team_org_name").await;
    let team = "governed/team:backend/pattern/review";
    let err = w
        .sync(sync_req(
            GOVERNED,
            vec![p(ORG_REVIEW, "c"), p(team, "c")],
            false,
        ))
        .await
        .expect_err("refused");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert!(err.message().contains(ORG_REVIEW), "{}", err.message());
    assert!(err.message().contains(team), "{}", err.message());
    assert_eq!(w.prompt_rows().await, 0, "nothing is written");
}

/// Criterion 8: each malformed entry is refused naming its seed key and its
/// index, and nothing is written.
#[tokio::test]
async fn a_malformed_entry_is_refused_naming_its_key_and_index() {
    let w = World::fresh("agent_prompt_db_sync_malformed").await;
    let at = |key: &str, level: Level| {
        let mut d = p(key, "c");
        d.level = level as i32;
        d
    };
    let mut no_team = p("governed/team:backend/pattern/t", "c");
    no_team.team_id = String::new();
    let cases = [
        (
            SYSTEM_ORIGIN,
            at("system/pattern/x", Level::Team),
            "system/pattern/x",
        ),
        (
            STARTER,
            at("starter/pattern/x", Level::Team),
            "starter/pattern/x",
        ),
        (
            GOVERNED,
            at("governed/org/pattern/x", Level::User),
            "governed/org/pattern/x",
        ),
        (
            GOVERNED,
            at("governed/org/pattern/x", Level::System),
            "governed/org/pattern/x",
        ),
        (STARTER, p("system/pattern/x", "c"), "system/pattern/x"),
        (GOVERNED, no_team.clone(), "governed/team:backend/pattern/t"),
    ];
    for (origin, bad, key) in cases {
        let req = sync_req(origin, vec![p_for(origin, "first"), bad], true);
        let err = w.sync(req).await.expect_err(key);
        assert_eq!(err.code(), Code::InvalidArgument, "{key}: {err:?}");
        assert!(err.message().contains(key), "{key}: {}", err.message());
        assert!(err.message().contains("[1]"), "{key}: {}", err.message());
    }
    // Two entries with one seed key: the second is named.
    let dup = "governed/org/pattern/dup";
    let err = w
        .sync(sync_req(GOVERNED, vec![p(dup, "a"), p(dup, "b")], true))
        .await
        .expect_err("duplicate key");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains(dup) && err.message().contains("[1]"));
    // An origin a sync may not name.
    for origin in [Origin::Unspecified, Origin::User] {
        let err = w
            .sync(sync_req(origin, vec![], true))
            .await
            .expect_err("origin");
        assert_eq!(err.code(), Code::InvalidArgument, "{origin:?}");
    }
    assert_eq!(w.prompt_rows().await, 0, "nothing is written");
}

/// A well-formed first entry of `origin`, so the bad one sits at index 1.
fn p_for(
    origin: Origin,
    name: &str,
) -> yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::DeclaredAgentPrompt {
    match origin {
        Origin::System => p(&format!("system/pattern/{name}"), "c"),
        Origin::Starter => p(&format!("starter/pattern/{name}"), "c"),
        _ => p(&format!("governed/org/pattern/{name}"), "c"),
    }
}

/// Criterion 9: a SYSTEM and a STARTER row of one name are both live (the
/// unique key includes `origin`).
#[tokio::test]
async fn a_system_and_a_starter_row_of_one_name_are_both_live() {
    let w = World::fresh("agent_prompt_db_sync_system_and_starter").await;
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![p("system/pattern/review", "s")],
        true,
    ))
    .await
    .expect("system");
    w.sync(sync_req(
        STARTER,
        vec![p("starter/pattern/review", "st")],
        true,
    ))
    .await
    .expect("starter");
    let live: Vec<Stored> = w
        .stored()
        .await
        .into_iter()
        .filter(|s| !s.deleted)
        .collect();
    assert_eq!(live.len(), 2);
    assert!(live.iter().all(|s| s.level == Level::System as i8));
}

/// A seed key that does not spell its own level, team, kind and name is
/// refused: the key derives the id, so it must say what the row is.
#[tokio::test]
async fn a_seed_key_that_disagrees_with_its_fields_is_refused() {
    let w = World::fresh("agent_prompt_db_sync_key_fields").await;
    let mut renamed = p("governed/org/pattern/review", "c");
    renamed.name = "other".into();
    let mut moved = p("governed/team:backend/pattern/r", "c");
    moved.team_id = "yadgar:team:frontend".into();
    for bad in [renamed, moved] {
        let key = bad.seed_key.clone();
        let err = w
            .sync(sync_req(GOVERNED, vec![bad], true))
            .await
            .expect_err(&key);
        assert_eq!(err.code(), Code::InvalidArgument, "{key}");
        assert!(err.message().contains(&key), "{}", err.message());
    }
    assert_eq!(w.prompt_rows().await, 0);
}

fn set_of(
    names: &[&str],
) -> Vec<yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::DeclaredAgentPrompt> {
    names
        .iter()
        .map(|n| p(&format!("governed/org/pattern/{n}"), "c"))
        .collect()
}

/// Item 2 of yaadgar task 1412: the guard's denominator is the LIVE rows, so
/// soft-deleted rows do not dilute it. 4 live and 2 soft-deleted: removing 3
/// is more than half of 4, though not of 6.
#[tokio::test]
async fn the_guard_counts_live_rows_only() {
    let w = World::fresh("agent_prompt_db_sync_guard_live").await;
    w.sync(sync_req(
        GOVERNED,
        set_of(&["a", "b", "c", "d", "e", "f"]),
        false,
    ))
    .await
    .expect("six");
    let r = w
        .sync(sync_req(GOVERNED, set_of(&["a", "b", "c", "d"]), false))
        .await
        .expect("2 of 6 is admitted");
    assert_eq!(r.removed, 2);
    let before = w.stored().await;
    assert_eq!(before.iter().filter(|s| s.deleted).count(), 2);

    let err = w
        .sync(sync_req(GOVERNED, set_of(&["a"]), false))
        .await
        .expect_err("3 of 4 live");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert!(
        err.message().contains("3 of the 4 live"),
        "{}",
        err.message()
    );
    assert_eq!(w.stored().await, before, "nothing changes");
}

/// Item 3: a row already removed is not removed again. The same reduced
/// request twice answers `removed 0` the second time and leaves every version.
#[tokio::test]
async fn a_removal_converges_on_the_second_request() {
    let w = World::fresh("agent_prompt_db_sync_converge").await;
    w.sync(sync_req(GOVERNED, set_of(&["a", "b", "c"]), false))
        .await
        .expect("three");
    let reduced = || sync_req(GOVERNED, set_of(&["a"]), true);
    let first = w.sync(reduced()).await.expect("first");
    assert_eq!(counts(&first), (0, 0, 0, 2, 1, 1));
    let before = w.stored().await;

    let second = w.sync(reduced()).await.expect("second");
    assert_eq!(counts(&second), (0, 0, 0, 0, 1, 1), "removed 0");
    assert_eq!(w.stored().await, before, "no version moves");
}

/// Item 4: a change of `purpose` alone, or of `composes` alone, is an update.
#[tokio::test]
async fn a_changed_purpose_or_composes_updates_the_row() {
    let w = World::fresh("agent_prompt_db_sync_differs").await;
    let key = "governed/org/pattern/review";
    w.sync(sync_req(GOVERNED, vec![p(key, "c")], false))
        .await
        .expect("first");

    let mut purpose = p(key, "c");
    purpose.purpose = "another purpose".into();
    let r = w
        .sync(sync_req(GOVERNED, vec![purpose.clone()], false))
        .await
        .expect("purpose");
    assert_eq!(counts(&r), (0, 1, 0, 0, 0, 1), "purpose alone updates");

    let mut composes = purpose;
    composes.composes = vec!["other".into()];
    let r = w
        .sync(sync_req(GOVERNED, vec![composes.clone()], false))
        .await
        .expect("composes");
    assert_eq!(counts(&r), (0, 1, 0, 0, 0, 1), "composes alone updates");

    let r = w
        .sync(sync_req(GOVERNED, vec![composes], false))
        .await
        .expect("same");
    assert_eq!(counts(&r), (0, 0, 0, 0, 1, 1));
}

/// Item 4: the team/org name check is per kind. An ORG pattern and a TEAM
/// discipline of one name are different names.
#[tokio::test]
async fn a_team_discipline_may_share_an_org_pattern_s_name() {
    let w = World::fresh("agent_prompt_db_sync_name_kind").await;
    let r = w
        .sync(sync_req(
            GOVERNED,
            vec![
                p("governed/org/pattern/review", "c"),
                p("governed/team:backend/discipline/review", "c"),
            ],
            false,
        ))
        .await
        .expect("a kind apart is a name apart");
    assert_eq!(counts(&r), (2, 0, 0, 0, 0, 2));
}
