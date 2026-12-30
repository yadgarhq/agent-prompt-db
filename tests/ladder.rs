//! The ADR-1618 ladder over seeded rows (seeds SD-AP2): SYSTEM, then ORG, then
//! the caller's TEAM, then the caller's own USER row, then STARTER. A STARTER
//! row sits at `LEVEL_SYSTEM` but ranks last, and a USER row of its name is an
//! overlay (seeds plan, Resolution of named items).

mod support;

use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::resolution::Outcome;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::{
    AmbiguousTeams, CreateAgentPromptRequest, ListAgentPromptsRequest,
};
use yadgar_agent_prompt_db::pb::yadgar::common::v1::{Level, Origin, Scope};

const BACKEND: &str = "yadgar:team:backend";
const FRONTEND: &str = "yadgar:team:frontend";

/// `u1`, a member of team `backend`.
fn u1() -> Option<Scope> {
    scope_of("u1", "acme/a", &[BACKEND])
}

/// A USER row of `u1` named `name`, through the create RPC.
async fn mine(w: &World, name: &str) -> String {
    w.create(CreateAgentPromptRequest {
        idempotency: fresh_key(),
        scope: u1(),
        kind: PATTERN,
        name: name.into(),
        purpose: "p".into(),
        content: "mine".into(),
        composes: vec![],
    })
    .await
    .unwrap_or_else(|e| panic!("create {name}: {e:?}"))
    .id
}

async fn winner(w: &World, scope: Option<Scope>, name: &str) -> String {
    let r = w.resolve(scope, PATTERN, &[name]).await.expect("resolve");
    winner_id(&r[0])
}

fn list_all(scope: Option<Scope>) -> ListAgentPromptsRequest {
    ListAgentPromptsRequest {
        scope,
        ..Default::default()
    }
}

/// Criterion 10: the five rungs, each against a USER row of `u1`.
#[tokio::test]
async fn each_rung_against_a_user_row() {
    let w = World::fresh("agent_prompt_db_ladder_rungs").await;
    let user_sys = mine(&w, "n-sys").await;
    let user_org = mine(&w, "n-org").await;
    let user_team = mine(&w, "n-team").await;
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![p("system/pattern/n-sys", "s")],
        true,
    ))
    .await
    .expect("system");
    w.sync(sync_req(
        GOVERNED,
        vec![
            p("governed/org/pattern/n-org", "o"),
            p("governed/team:backend/pattern/n-team", "t"),
        ],
        true,
    ))
    .await
    .expect("governed");
    w.sync(sync_req(
        STARTER,
        vec![
            p("starter/pattern/n-starter", "st"),
            p("starter/pattern/n-only", "st"),
        ],
        true,
    ))
    .await
    .expect("starter");
    // A create onto a STARTER name is admitted: that is an overlay.
    let overlay = mine(&w, "n-starter").await;

    assert_eq!(
        winner(&w, u1(), "n-sys").await,
        seeded_id("system/pattern/n-sys")
    );
    assert_eq!(
        winner(&w, u1(), "n-org").await,
        seeded_id("governed/org/pattern/n-org")
    );
    assert_eq!(
        winner(&w, u1(), "n-team").await,
        seeded_id("governed/team:backend/pattern/n-team")
    );
    assert_eq!(winner(&w, u1(), "n-starter").await, overlay);
    assert_eq!(
        winner(&w, u1(), "n-only").await,
        seeded_id("starter/pattern/n-only")
    );

    // Every shadowed USER row is still there, unchanged; the overlay is not
    // shadowed by its STARTER row.
    let listed = w.list(list_all(u1())).await.expect("list").prompts;
    let shadowed = |id: &str| {
        listed
            .iter()
            .find(|s| s.id == id)
            .unwrap_or_else(|| panic!("{id} is listed"))
            .shadowed
    };
    for id in [&user_sys, &user_org, &user_team] {
        assert!(shadowed(id), "{id} is shadowed");
    }
    assert!(!shadowed(&overlay), "a STARTER row shadows nothing");
    let got = w.get(u1(), &overlay).await.expect("get overlay");
    assert_eq!(got.shadowed_by, Level::Unspecified as i32);
    assert_eq!(got.origin, Origin::User as i32);
    let sys = w
        .get(u1(), &seeded_id("system/pattern/n-sys"))
        .await
        .expect("get system");
    assert_eq!(sys.origin, Origin::System as i32);
    assert_eq!(
        w.get(u1(), &user_sys).await.expect("get").shadowed_by,
        Level::System as i32
    );
    assert_eq!(
        w.get(u1(), &user_org).await.expect("get").shadowed_by,
        Level::Org as i32
    );
}

/// Criterion 11: a TEAM row claims a name a USER row holds without touching
/// it; removed again, the USER row resolves and is no longer shadowed.
#[tokio::test]
async fn a_team_claim_shadows_a_user_row_and_its_removal_frees_it() {
    let w = World::fresh("agent_prompt_db_ladder_shadow").await;
    let user = mine(&w, "review").await;
    let before = w.stored_row(&user).await;

    w.sync(sync_req(
        GOVERNED,
        vec![p("governed/team:backend/pattern/review", "t")],
        false,
    ))
    .await
    .expect("claim");
    assert_eq!(
        w.stored_row(&user).await,
        before,
        "the USER row is unchanged"
    );
    assert_eq!(
        winner(&w, u1(), "review").await,
        seeded_id("governed/team:backend/pattern/review")
    );
    let listed = w.list(list_all(u1())).await.expect("list").prompts;
    assert!(listed.iter().any(|s| s.id == user && s.shadowed));
    let got = w.get(u1(), &user).await.expect("get");
    assert_eq!(got.shadowed_by, Level::Team as i32);

    // Removing the only GOVERNED row is all of them: the guard needs the flag.
    w.sync(sync_req(GOVERNED, vec![], true))
        .await
        .expect("remove");
    assert_eq!(winner(&w, u1(), "review").await, user);
    let listed = w.list(list_all(u1())).await.expect("list").prompts;
    assert!(listed.iter().any(|s| s.id == user && !s.shadowed));
    let got = w.get(u1(), &user).await.expect("get");
    assert_eq!(got.shadowed_by, Level::Unspecified as i32);
}

/// Criterion 12: two of the caller's teams hold the name and no SYSTEM or ORG
/// row does: the store answers `ambiguous_teams` naming both, and
/// `agent-prompt` renders that as `FAILED_PRECONDITION` `AMBIGUOUS_LEVEL:`
/// (ADR-1676; this store never refuses for one name). An ORG row settles it.
#[tokio::test]
async fn two_teams_are_ambiguous_until_an_org_row_holds_the_name() {
    let w = World::fresh("agent_prompt_db_ladder_ambiguous").await;
    w.sync(sync_req(
        GOVERNED,
        vec![
            p("governed/team:backend/pattern/review", "b"),
            p("governed/team:frontend/pattern/review", "f"),
        ],
        false,
    ))
    .await
    .expect("two teams");
    let both = scope_of("u1", "acme/a", &[FRONTEND, BACKEND]);
    let r = w
        .resolve(both.clone(), PATTERN, &["review"])
        .await
        .expect("resolve");
    assert_eq!(
        r[0].outcome,
        Some(Outcome::AmbiguousTeams(AmbiguousTeams {
            team_ids: vec![BACKEND.into(), FRONTEND.into()],
        }))
    );
    // One GOVERNED request cannot hold an ORG and a TEAM `review` (criterion
    // 7), so the ORG row is written as the seeder's fixture writes it.
    let org = w.seed(ORG, "", PATTERN, "review").await;
    assert_eq!(winner(&w, both, "review").await, org);
}

/// Criterion 13: the live CAS never matches a seeded row, whatever version it
/// names; the answer is the module's one CAS refusal.
#[tokio::test]
async fn the_live_cas_never_matches_a_seeded_row() {
    let w = World::fresh("agent_prompt_db_ladder_cas").await;
    let keys = [
        "system/pattern/s",
        "governed/org/pattern/o",
        "governed/team:backend/pattern/t",
        "starter/pattern/st",
    ];
    for (origin, key) in [
        (SYSTEM_ORIGIN, keys[0]),
        (GOVERNED, keys[1]),
        (STARTER, keys[3]),
    ] {
        let mut prompts = vec![p(key, "c")];
        if origin == GOVERNED {
            prompts.push(p(keys[2], "c"));
        }
        w.sync(sync_req(origin, prompts, true)).await.expect("seed");
    }
    let before = w.stored().await;
    let refusal = w
        .update(update_req("yadgar:agent-prompt:nobody", 1, "x"))
        .await
        .expect_err("unknown id")
        .message()
        .to_string();
    for key in keys {
        let id = seeded_id(key);
        let mut req = update_req(&id, 1, "x");
        req.scope = u1();
        let err = w.update(req).await.expect_err(key);
        assert_eq!(err.code(), Code::FailedPrecondition, "{key}");
        assert_eq!(err.message(), refusal, "{key}");
        let mut del = delete_req(&id, 1);
        del.scope = u1();
        let err = w.delete(del).await.expect_err(key);
        assert_eq!(err.code(), Code::FailedPrecondition, "{key}");
    }
    assert_eq!(w.stored().await, before, "every seeded row is unchanged");
}

/// Item 4 of yaadgar task 1412: `shadowed_by` names the HIGHEST-ranked
/// governed level (the lowest number) when two levels hold the name.
#[tokio::test]
async fn shadowed_by_names_the_highest_of_two_governed_levels() {
    let w = World::fresh("agent_prompt_db_ladder_shadow_min").await;
    let user = mine(&w, "held").await;
    w.seed(SYSTEM, "", PATTERN, "held").await;
    w.seed(ORG, "", PATTERN, "held").await;
    let got = w.get(u1(), &user).await.expect("get");
    assert_eq!(got.shadowed_by, Level::System as i32);
}

/// A listing for `u1` carries the `origin` of every row (#1416). STARTER and
/// SYSTEM both sit at `LEVEL_SYSTEM`, so only `origin` tells them apart.
#[tokio::test]
async fn a_listing_carries_the_origin_of_every_row() {
    let w = World::fresh("agent_prompt_db_ladder_summary_origin").await;
    let user = mine(&w, "o-user").await;
    // One sync per origin: a second GOVERNED sync would remove the first's rows.
    for (origin, keys) in [
        (SYSTEM_ORIGIN, vec!["system/pattern/o-sys"]),
        (STARTER, vec!["starter/pattern/o-starter"]),
        (
            GOVERNED,
            vec![
                "governed/org/pattern/o-org",
                "governed/team:backend/pattern/o-team",
            ],
        ),
    ] {
        let prompts = keys.into_iter().map(|k| p(k, "x")).collect();
        w.sync(sync_req(origin, prompts, true)).await.expect("seed");
    }

    let listed = w.list(list_all(u1())).await.expect("list").prompts;
    let origin_of = |id: String| {
        listed
            .iter()
            .find(|s| s.id == id)
            .unwrap_or_else(|| panic!("{id} is listed"))
            .origin
    };
    let sys = seeded_id("system/pattern/o-sys");
    let starter = seeded_id("starter/pattern/o-starter");
    let level_of = |id: &str| listed.iter().find(|s| s.id == id).expect("listed").level;
    assert_eq!(level_of(&sys), level_of(&starter), "same level, by design");
    assert_eq!(origin_of(sys), Origin::System as i32);
    assert_eq!(origin_of(starter), Origin::Starter as i32);
    assert_eq!(
        origin_of(seeded_id("governed/org/pattern/o-org")),
        Origin::Governed as i32
    );
    assert_eq!(
        origin_of(seeded_id("governed/team:backend/pattern/o-team")),
        Origin::Governed as i32
    );
    assert_eq!(origin_of(user), Origin::User as i32);
}
