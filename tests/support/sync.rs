//! The SD-AP2 fixtures (`plans/the-seeds-module.md`, SD-AP2).
//!
//! - Scope `Z` is the seeder's principal `U0` (ADR-1623, OR6 (a)), request id
//!   `r1`.
//! - `P(seed_key, …)` is a declared prompt. [`p`] derives its level, team,
//!   kind and name from the seed key, as the seeder builds the key.
//! - A sync goes through [`AgentPromptDb::sync_as`] with `agent-prompt`'s leaf
//!   name; `tests/sync_caller.rs` proves the handler reads that name off a real
//!   client certificate.

use sqlx::Row as _;
use tonic::Status;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::{Level, Origin, Scope};
use yadgar_dial::Deadline;

use super::World;

/// ADR-1623's user, the owner of every seeded row.
pub const U0: &str = yadgar_store::SYSTEM_USER_ID;
/// `agent-prompt`'s client leaf, the one caller the sync admits.
pub const SYNC_CALLER: &str = "agent-prompt-caller";

pub const GOVERNED: Origin = Origin::Governed;
pub const SYSTEM_ORIGIN: Origin = Origin::System;
pub const STARTER: Origin = Origin::Starter;

/// `Z`.
pub fn z() -> Option<Scope> {
    Some(Scope {
        user_id: U0.into(),
        request_id: "r1".into(),
        ..Default::default()
    })
}

/// `P(seed_key)` with `content`. The seed key is
/// `system/<kind>/<name>`, `starter/<kind>/<name>` or
/// `governed/<org|team:<t>>/<kind>/<name>`.
pub fn p(seed_key: &str, content: &str) -> DeclaredAgentPrompt {
    let parts: Vec<&str> = seed_key.split('/').collect();
    let (level, team_id, kind, name) = match parts.as_slice() {
        ["governed", "org", kind, name] => (Level::Org, String::new(), *kind, *name),
        ["governed", owner, kind, name] => {
            let team = owner.strip_prefix("team:").expect("governed/team:<t>");
            (Level::Team, format!("yadgar:team:{team}"), *kind, *name)
        }
        [_, kind, name] => (Level::System, String::new(), *kind, *name),
        _ => panic!("not a seed key: {seed_key}"),
    };
    let kind = match kind {
        "pattern" => Kind::Pattern,
        "discipline" => Kind::Discipline,
        other => panic!("not a kind: {other}"),
    };
    DeclaredAgentPrompt {
        seed_key: seed_key.into(),
        level: level as i32,
        team_id,
        kind: kind as i32,
        name: name.into(),
        purpose: "p".into(),
        content: content.into(),
        composes: vec![],
    }
}

/// A request of `origin` under `Z`.
pub fn sync_req(
    origin: Origin,
    prompts: Vec<DeclaredAgentPrompt>,
    allow_mass_removal: bool,
) -> SyncAgentPromptsRequest {
    SyncAgentPromptsRequest {
        scope: z(),
        origin: origin as i32,
        prompts,
        allow_mass_removal,
        corpus_digest: String::new(),
    }
}

/// `(inserted, updated, restored, removed, unchanged, declared)`.
pub fn counts(r: &SyncAgentPromptsResponse) -> (u32, u32, u32, u32, u32, u32) {
    (
        r.inserted,
        r.updated,
        r.restored,
        r.removed,
        r.unchanged,
        r.declared,
    )
}

/// The row id a seed key derives (the seeds plan, Identity).
pub fn seeded_id(seed_key: &str) -> String {
    const NS: uuid::Uuid = uuid::uuid!("04559234-5cc9-56a1-a8d1-42114cd39213");
    format!(
        "yadgar:agent-prompt:{}",
        uuid::Uuid::new_v5(&NS, seed_key.as_bytes())
    )
}

/// One stored row, as the sync criteria read it.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub id: String,
    pub origin: i8,
    pub level: i8,
    pub owner_user_id: String,
    pub created_by: String,
    pub team_id: String,
    pub visibility: i8,
    pub version: u64,
    pub deleted: bool,
    pub content: String,
}

impl World {
    /// `SyncAgentPrompts` as `agent-prompt`'s leaf.
    pub async fn sync(
        &self,
        req: SyncAgentPromptsRequest,
    ) -> Result<SyncAgentPromptsResponse, Status> {
        self.db
            .sync_as(Some(SYNC_CALLER), req, Deadline::none())
            .await
    }

    /// Every row, by id: what "nothing changes" compares.
    pub async fn stored(&self) -> Vec<Stored> {
        sqlx::query(
            "SELECT id, origin, level, owner_user_id, created_by, team_id, visibility, version, \
             deleted_at IS NOT NULL AS gone, content FROM agent_prompt ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await
        .expect("rows")
        .iter()
        .map(|r| Stored {
            id: r.get("id"),
            origin: r.get("origin"),
            level: r.get("level"),
            owner_user_id: r.get("owner_user_id"),
            created_by: r.get("created_by"),
            team_id: r.get("team_id"),
            visibility: r.get("visibility"),
            version: r.get("version"),
            deleted: r.get::<i64, _>("gone") != 0,
            content: r.get("content"),
        })
        .collect()
    }

    /// The stored row `id`.
    pub async fn stored_row(&self, id: &str) -> Stored {
        self.stored()
            .await
            .into_iter()
            .find(|s| s.id == id)
            .unwrap_or_else(|| panic!("no row {id}"))
    }

    /// Rows in `agent_prompt_version`.
    pub async fn version_count(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_prompt_version")
            .fetch_one(&self.pool)
            .await
            .expect("count")
    }
}
