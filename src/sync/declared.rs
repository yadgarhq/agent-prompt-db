//! Plan step 1 of `SyncAgentPrompts`: the whole request, validated before any
//! connection is taken. Any refusal is `INVALID_ARGUMENT` naming the seed key
//! and its index, and nothing is written.
//!
//! **THE SEED KEY MUST SPELL ITS OWN ROW.** The key derives the id (the seeds
//! plan, Identity), so it must say what the row is: `system/<kind>/<name>`,
//! `starter/<kind>/<name>` or `governed/<org|team:<t>>/<kind>/<name>`, and the
//! entry's `level`, `team_id`, `kind` and `name` must match it. The plan's
//! criteria test the prefix; the rest of the grammar is the plan's own table,
//! held here so that moving a row between levels or teams is always a removal
//! plus an insert and never an overwrite of another row's identity.

use std::collections::{HashMap, HashSet};

use sha2::{Digest, Sha256};
use tonic::Status;

use crate::bounds;
use crate::pb::yadgar::agentprompt::v1::{DeclaredAgentPrompt, Kind};
use crate::pb::yadgar::common::v1::{Level, Origin, Visibility};
use crate::status::STORAGE_ERROR;

/// The longest seed key (the plan, Identity: `VARCHAR(255)`).
pub const SEED_KEY_MAX: usize = 255; // ADR-0569-EXCEPTION(CB): contract bound, the migration 4 column width.

/// `NS_AGENT_PROMPT`, the namespace of every seeded id: RFC 9562 UUIDv5 over
/// the URL namespace and "https://github.com/yadgarhq/seeds#agent-prompt",
/// as `SyncAgentPromptsRequest` states it.
pub const NS_AGENT_PROMPT: uuid::Uuid = uuid::uuid!("04559234-5cc9-56a1-a8d1-42114cd39213"); // ADR-0569-EXCEPTION(CB): contract literal, agentprompt.proto.

/// One declared prompt, checked, with every column the sync writes.
#[derive(Debug, Clone)]
pub struct Entry {
    pub index: usize,
    pub seed_key: String,
    pub id: String,
    pub level: i8,
    pub team_id: String,
    pub owner_key: String,
    pub visibility: i8,
    pub kind: i8,
    pub name: String,
    pub purpose: String,
    pub content: String,
    pub composes: Vec<String>,
    pub composes_json: String,
    pub sha256: Vec<u8>,
}

/// The row id `seed_key` derives.
pub fn seeded_id(seed_key: &str) -> String {
    format!(
        "yadgar:agent-prompt:{}",
        uuid::Uuid::new_v5(&NS_AGENT_PROMPT, seed_key.as_bytes())
    )
}

/// SYSTEM, GOVERNED or STARTER. Every other value is refused.
pub fn origin_of(origin: i32) -> Result<Origin, Status> {
    match Origin::try_from(origin) {
        Ok(o @ (Origin::System | Origin::Governed | Origin::Starter)) => Ok(o),
        _ => Err(Status::invalid_argument(format!(
            "origin {origin} is not ORIGIN_SYSTEM (4), ORIGIN_GOVERNED (3) or ORIGIN_STARTER (2): \
             a sync never writes USER rows"
        ))),
    }
}

/// The whole request, or the first refusal.
pub fn validate(origin: Origin, prompts: &[DeclaredAgentPrompt]) -> Result<Vec<Entry>, Status> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(prompts.len());
    for (index, d) in prompts.iter().enumerate() {
        let refuse = |why: String| {
            Status::invalid_argument(format!("prompts[{index}] {:?}: {why}", d.seed_key))
        };
        let entry = entry(origin, index, d).map_err(|s| refuse(s.message().to_string()))?;
        if !seen.insert(d.seed_key.as_str()) {
            return Err(refuse("an earlier entry has the same seed key".into()));
        }
        out.push(entry);
    }
    if origin == Origin::Governed {
        team_names_the_org_owns(&out)?;
    }
    Ok(out)
}

/// The lock 7: in one GOVERNED request, a TEAM entry whose kind and name an
/// ORG entry holds is refused, naming both seed keys.
fn team_names_the_org_owns(entries: &[Entry]) -> Result<(), Status> {
    let org: HashMap<(i8, &str), &Entry> = entries
        .iter()
        .filter(|e| e.level == Level::Org as i8)
        .map(|e| ((e.kind, e.name.as_str()), e))
        .collect();
    for team in entries.iter().filter(|e| e.level == Level::Team as i8) {
        if let Some(owner) = org.get(&(team.kind, team.name.as_str())) {
            return Err(Status::invalid_argument(format!(
                "prompts[{}] {:?}: the team sync refuses a name the org owns: \
                 prompts[{}] {:?} holds it",
                team.index, team.seed_key, owner.index, owner.seed_key
            )));
        }
    }
    Ok(())
}

/// What the seed key says the row is.
struct Spelled<'a> {
    level: Level,
    team: Option<&'a str>,
    kind: &'a str,
    name: &'a str,
}

fn spelled(origin: Origin, key: &str) -> Result<Spelled<'_>, Status> {
    let invalid = |why: &str| Err(Status::invalid_argument(why.to_string()));
    if key.is_empty() || key.len() > SEED_KEY_MAX || !key.is_ascii() {
        return invalid("a seed key is 1 to 255 ASCII bytes");
    }
    let prefix = match origin {
        Origin::System => "system/",
        Origin::Starter => "starter/",
        _ => "governed/",
    };
    let Some(rest) = key.strip_prefix(prefix) else {
        return Err(Status::invalid_argument(format!(
            "the seed key does not start with {prefix:?}, the prefix of its origin"
        )));
    };
    let parts: Vec<&str> = rest.split('/').collect();
    match (origin, parts.as_slice()) {
        (Origin::Governed, [owner, kind, name]) => {
            let (level, team) = match owner.strip_prefix("team:") {
                Some(t) => (Level::Team, Some(t)),
                None if *owner == "org" => (Level::Org, None),
                None => return invalid("a governed seed key names `org` or `team:<t>`"),
            };
            Ok(Spelled {
                level,
                team,
                kind,
                name,
            })
        }
        (Origin::System | Origin::Starter, [kind, name]) => Ok(Spelled {
            level: Level::System,
            team: None,
            kind,
            name,
        }),
        _ => invalid("the seed key does not follow the plan's grammar (Identity)"),
    }
}

/// `^[a-z][a-z0-9-]{0,62}$` (`iam.proto` `DeclaredTeam`).
fn valid_team(team: &str) -> bool {
    let b = team.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

fn entry(origin: Origin, index: usize, d: &DeclaredAgentPrompt) -> Result<Entry, Status> {
    let invalid = |why: String| Err(Status::invalid_argument(why));
    let level = match (origin, Level::try_from(d.level)) {
        (Origin::Governed, Ok(l @ (Level::Org | Level::Team))) => l,
        (Origin::Governed, _) => {
            return invalid("a GOVERNED entry is LEVEL_ORG or LEVEL_TEAM".into())
        }
        (_, Ok(Level::System)) => Level::System,
        _ => return invalid("a SYSTEM or STARTER entry is LEVEL_SYSTEM".into()),
    };
    if level == Level::Team && d.team_id.is_empty() {
        return invalid("a LEVEL_TEAM entry names its team_id".into());
    }
    if level != Level::Team && !d.team_id.is_empty() {
        return invalid("only a LEVEL_TEAM entry carries a team_id".into());
    }
    let kind = bounds::check_kind(d.kind)?;
    let key = spelled(origin, &d.seed_key)?;
    let kind_word = if kind == Kind::Pattern {
        "pattern"
    } else {
        "discipline"
    };
    if key.level != level || key.kind != kind_word || key.name != d.name {
        return invalid(format!(
            "the seed key spells another row than its fields (level {}, kind {kind_word}, \
             name {:?})",
            level.as_str_name(),
            d.name
        ));
    }
    if let Some(team) = key.team {
        if !valid_team(team) || d.team_id != format!("yadgar:team:{team}") {
            return invalid(format!(
                "team_id {:?} is not \"yadgar:team:<t>\" for the seed key's team, \
                 with <t> matching ^[a-z][a-z0-9-]{{0,62}}$",
                d.team_id
            ));
        }
    }
    bounds::check_name("name", &d.name)?;
    bounds::check_purpose(&d.purpose)?;
    bounds::check_content(&d.content)?;
    bounds::check_composes(kind, &d.composes)?;
    let visibility = if level == Level::Team {
        Visibility::Team
    } else {
        Visibility::Org
    };
    Ok(Entry {
        index,
        seed_key: d.seed_key.clone(),
        id: seeded_id(&d.seed_key),
        level: level as i8,
        owner_key: d.team_id.clone(),
        team_id: d.team_id.clone(),
        visibility: visibility as i8,
        kind: kind as i8,
        name: d.name.clone(),
        purpose: d.purpose.clone(),
        content: d.content.clone(),
        composes: d.composes.clone(),
        composes_json: serde_json::to_string(&d.composes).map_err(|e| {
            tracing::error!(error = %e, "agent-prompt-db could not encode composes");
            Status::internal(STORAGE_ERROR)
        })?,
        sha256: Sha256::digest(d.content.as_bytes()).to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_known_answer_of_identity() {
        assert_eq!(
            seeded_id("governed/org/pattern/review"),
            "yadgar:agent-prompt:adf28072-2fca-5b94-a116-48ad892b61b0"
        );
        assert_eq!(
            seeded_id("governed/team:backend/pattern/review"),
            "yadgar:agent-prompt:cb579524-8be7-5844-b156-16f068c84413"
        );
    }

    #[test]
    fn team_names() {
        assert!(valid_team("backend"));
        assert!(valid_team(&format!("a{}", "b".repeat(62))));
        for bad in [
            "",
            "Backend",
            "1team",
            "a_b",
            &format!("a{}", "b".repeat(63)),
        ] {
            assert!(!valid_team(bad), "{bad}");
        }
    }

    #[test]
    fn a_user_origin_is_refused() {
        for o in [Origin::Unspecified, Origin::User] {
            assert!(origin_of(o as i32).is_err());
        }
        assert!(origin_of(99).is_err());
    }
}
