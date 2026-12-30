//! `ResolveAgentPrompts` (AP3): every live candidate of some names in reach,
//! in one statement (ADR-1675), then the ladder in code.
//!
//! **THE LADDER (ADR-1618; the plan, The ladder 5 and 6; the seeds plan,
//! Resolution of named items).** For one name the winner is the first rung,
//! in the order SYSTEM, ORG, TEAM, USER, STARTER, that holds a candidate. A
//! SYSTEM or ORG name is final; a TEAM name is final below ORG; a USER row
//! wins only where no governed row holds the name; a STARTER row wins only
//! where nothing else does. SYSTEM and STARTER rows share level SYSTEM, so
//! `origin` tells the first rung from the last. When no SYSTEM or ORG row
//! holds the name and two or more of the caller's teams do, the answer is
//! `ambiguous_teams`, even when the caller also holds a USER row (ADR-1676
//! under the #990 erratum); `agent-prompt` renders it as `AMBIGUOUS_LEVEL:`.
//! Nothing merges (D34).
//!
//! The store never refuses for one name: each name gets a winner, `missing`
//! or `ambiguous_teams`, in request order, and `agent-prompt` decides.

use std::collections::BTreeSet;

use sqlx::{MySql, QueryBuilder};
use tonic::Status;
use yadgar_dial::Deadline;

use crate::bounds;
use crate::pb::yadgar::agentprompt::v1::resolution::Outcome;
use crate::pb::yadgar::agentprompt::v1::*;
use crate::pb::yadgar::common::v1::Origin;
use crate::reach::{push_list, Reach, ORG, SYSTEM, TEAM, USER};
use crate::rows::{row_to_prompt, COLUMNS};
use crate::service::AgentPromptDb;
use crate::status::internal;
use crate::txn;

impl AgentPromptDb {
    pub(crate) async fn resolve(
        &self,
        req: ResolveAgentPromptsRequest,
        deadline: Deadline,
    ) -> Result<ResolveAgentPromptsResponse, Status> {
        let scope = bounds::caller(&req.scope)?;
        let reach = Reach::of(scope)?;
        let kind = bounds::check_kind(req.kind)?;
        bounds::check_names(&req.names)?;

        let mut qb = QueryBuilder::<MySql>::new(format!(
            "SELECT {COLUMNS} FROM agent_prompt a WHERE a.kind = "
        ));
        qb.push_bind(kind as i8);
        qb.push(" AND a.live_name IN ");
        push_list(&mut qb, &req.names);
        qb.push(" AND ");
        reach.push(&mut qb, "a");
        qb.push(" ORDER BY a.level, a.owner_key, a.id");

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let rows = qb.build().fetch_all(held.conn()).await.map_err(internal)?;
        let candidates = rows
            .iter()
            .map(row_to_prompt)
            .collect::<Result<Vec<_>, _>>()?;

        let resolutions = req
            .names
            .iter()
            .map(|name| Resolution {
                name: name.clone(),
                outcome: Some(ladder(
                    &reach,
                    candidates.iter().filter(|c| &c.name == name),
                )),
            })
            .collect();
        Ok(ResolveAgentPromptsResponse { resolutions })
    }
}

/// The ladder over one name's candidates, all of one kind and in reach.
///
/// The candidates arrive ordered by level, so the first of a level is the
/// one the unique key allows. A TEAM candidate counts only for a team the
/// caller is in: ADR-0522's owner arm can put another team's row in reach, but
/// rule 5 names `TEAM(t, N)` for `t` in the caller's teams only.
fn ladder<'a>(reach: &Reach, candidates: impl Iterator<Item = &'a AgentPrompt>) -> Outcome {
    let candidates: Vec<&AgentPrompt> = candidates.collect();
    let at = |level: i8| {
        candidates
            .iter()
            .copied()
            .filter(move |c| c.level == i32::from(level))
    };
    let starter = |c: &&AgentPrompt| c.origin == Origin::Starter as i32;
    if let Some(winner) = at(SYSTEM).find(|c| !starter(c)) {
        return Outcome::Winner(winner.clone());
    }
    if let Some(winner) = at(ORG).next() {
        return Outcome::Winner(winner.clone());
    }
    let team_rows: Vec<&AgentPrompt> = at(TEAM)
        .filter(|c| {
            let team = c.meta.as_ref().map(|m| m.team_id.as_str()).unwrap_or("");
            reach.teams().iter().any(|t| t == team)
        })
        .collect();
    let teams: BTreeSet<&str> = team_rows
        .iter()
        .filter_map(|c| c.meta.as_ref().map(|m| m.team_id.as_str()))
        .collect();
    match teams.len() {
        0 => {}
        1 => return Outcome::Winner(team_rows[0].clone()),
        _ => {
            return Outcome::AmbiguousTeams(AmbiguousTeams {
                team_ids: teams.into_iter().map(String::from).collect(),
            })
        }
    }
    let own = at(USER).find(|c| {
        c.meta
            .as_ref()
            .is_some_and(|m| m.owner_user_id == reach.user())
    });
    match own.or_else(|| at(SYSTEM).find(starter)) {
        Some(winner) => Outcome::Winner(winner.clone()),
        None => Outcome::Missing(true),
    }
}
