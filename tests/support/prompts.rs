//! The AP3 fixtures (`plans/the-agent-prompt-module.md`, AP3).
//!
//! - Scope `S1` is user `u1`, project `acme/a`, teams `["t1","t2"]`, with
//!   `owner_reads_own_record` stated ON at the organisation.
//! - "Seed" is a direct SQL `INSERT` of a TEAM, ORG or SYSTEM row, owned and
//!   created by `yadgar_store::SYSTEM_USER_ID` (ADR-1623). From SD-AP2 it
//!   carries the `origin` and a `seed_key` the migration 5 `CHECK`s demand:
//!   GOVERNED (3) for ORG and TEAM, SYSTEM (4) for SYSTEM.
//! - "Soft-deleted by SQL" is a direct `UPDATE ... SET deleted_at`.

use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::Row as _;
use tonic::{Request, Status};
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::agent_prompt_db_service_server::AgentPromptDbService as _;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::pb::yadgar::common::v1::{
    Idempotency, InheritedSetting, Level, Meta, Scope, SettingValue,
};

use super::World;

pub const PATTERN: i32 = Kind::Pattern as i32;
pub const DISCIPLINE: i32 = Kind::Discipline as i32;
pub const SYSTEM: i8 = Level::System as i8;
pub const ORG: i8 = Level::Org as i8;
pub const TEAM: i8 = Level::Team as i8;
pub const USER: i8 = Level::User as i8;

/// `owner_reads_own_record` stated ON at the organisation, as task-db's
/// fixture states it.
pub fn setting_on() -> Option<InheritedSetting> {
    Some(InheritedSetting {
        org_value: SettingValue::On as i32,
        org_locked: false,
        team_override: Default::default(),
    })
}

/// A scope with the setting stated ON.
pub fn scope_of(user: &str, project: &str, teams: &[&str]) -> Option<Scope> {
    Some(Scope {
        user_id: user.into(),
        project_id: project.into(),
        team_ids: teams.iter().map(|t| t.to_string()).collect(),
        owner_reads_own_record: setting_on(),
        ..Default::default()
    })
}

/// `S1`.
pub fn s1() -> Option<Scope> {
    scope_of("u1", "acme/a", &["t1", "t2"])
}

/// A key no other call in this process uses.
pub fn fresh_key() -> Option<Idempotency> {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    Some(Idempotency {
        key: format!(
            "k-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ),
    })
}

/// A create request with a fresh key under `S1`.
pub fn create_req(kind: i32, name: &str, content: &str) -> CreateAgentPromptRequest {
    CreateAgentPromptRequest {
        idempotency: fresh_key(),
        scope: s1(),
        kind,
        name: name.into(),
        purpose: "p".into(),
        content: content.into(),
        composes: vec![],
    }
}

impl World {
    /// `CreateAgentPrompt` through the service.
    pub async fn create(&self, req: CreateAgentPromptRequest) -> Result<Meta, Status> {
        self.db
            .create_agent_prompt(Request::new(req))
            .await
            .map(|r| r.into_inner().meta.expect("a create answers a meta"))
    }

    /// `GetAgentPrompt` through the service.
    pub async fn get(&self, scope: Option<Scope>, id: &str) -> Result<AgentPrompt, Status> {
        self.db
            .get_agent_prompt(Request::new(GetAgentPromptRequest {
                scope,
                id: id.into(),
            }))
            .await
            .map(|r| r.into_inner().prompt.expect("a get answers a prompt"))
    }

    /// `ResolveAgentPrompts` through the service.
    pub async fn resolve(
        &self,
        scope: Option<Scope>,
        kind: i32,
        names: &[&str],
    ) -> Result<Vec<Resolution>, Status> {
        self.db
            .resolve_agent_prompts(Request::new(ResolveAgentPromptsRequest {
                scope,
                kind,
                names: names.iter().map(|n| n.to_string()).collect(),
            }))
            .await
            .map(|r| r.into_inner().resolutions)
    }

    /// `ListAgentPrompts` through the service.
    pub async fn list(
        &self,
        req: ListAgentPromptsRequest,
    ) -> Result<ListAgentPromptsResponse, Status> {
        self.db
            .list_agent_prompts(Request::new(req))
            .await
            .map(|r| r.into_inner())
    }

    /// A seeded row at `level` (SYSTEM, ORG or TEAM), as the seeder writes it.
    /// `team` is the team id of a TEAM row and ignored otherwise. Returns its id.
    pub async fn seed(&self, level: i8, team: &str, kind: i32, name: &str) -> String {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = format!(
            "yadgar:agent-prompt:00000000-0000-5000-8000-{:012}",
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let (team_id, owner_key, visibility) = if level == TEAM {
            (team, team, 2i8)
        } else {
            ("", "", 3i8)
        };
        let (origin, seed_key) = if level == SYSTEM {
            (4i8, format!("system/fixture/{id}"))
        } else {
            (3i8, format!("governed/fixture/{id}"))
        };
        self.insert_row(
            &id,
            (level, origin, Some(seed_key.as_str())),
            owner_key,
            team_id,
            visibility,
            yadgar_store::SYSTEM_USER_ID,
            kind,
            name,
        )
        .await;
        id
    }

    /// A USER row of `user`, inserted by SQL. Returns its id.
    pub async fn seed_user(&self, user: &str, kind: i32, name: &str) -> String {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = format!(
            "yadgar:agent-prompt:00000000-0000-7000-8000-{:012}",
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        self.insert_row(&id, (USER, 1, None), user, "", 1, user, kind, name)
            .await;
        id
    }

    /// `class` is `(level, origin, seed_key)`.
    #[allow(clippy::too_many_arguments)]
    async fn insert_row(
        &self,
        id: &str,
        class: (i8, i8, Option<&str>),
        owner_key: &str,
        team_id: &str,
        visibility: i8,
        owner: &str,
        kind: i32,
        name: &str,
    ) {
        sqlx::query(
            "INSERT INTO agent_prompt (id, project_id, owner_user_id, team_id, visibility, \
             created_by, updated_by, level, origin, seed_key, owner_key, kind, name, purpose, \
             content, content_bytes, content_sha256) \
             VALUES (?, 'seed', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'seeded', ?, ?, \
             UNHEX(SHA2(?, 256)))",
        )
        .bind(id)
        .bind(owner)
        .bind(team_id)
        .bind(visibility)
        .bind(owner)
        .bind(owner)
        .bind(class.0)
        .bind(class.1)
        .bind(class.2)
        .bind(owner_key)
        .bind(kind as i8)
        .bind(name)
        .bind(format!("body of {id}"))
        .bind(format!("body of {id}").len() as u32)
        .bind(format!("body of {id}"))
        .execute(&self.pool)
        .await
        .expect("seed insert");
    }

    /// Soft-delete a row by SQL.
    pub async fn soft_delete(&self, id: &str) {
        let done = sqlx::query("UPDATE agent_prompt SET deleted_at = NOW(6) WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await
            .expect("soft delete");
        assert_eq!(done.rows_affected(), 1, "{id} was soft-deleted");
    }

    /// Rows in `agent_prompt`.
    pub async fn prompt_rows(&self) -> i64 {
        sqlx::query("SELECT COUNT(*) AS n FROM agent_prompt")
            .fetch_one(&self.pool)
            .await
            .expect("count")
            .get("n")
    }

    /// Rows in `agent_prompt` of one level.
    pub async fn rows_at(&self, level: i8) -> i64 {
        sqlx::query("SELECT COUNT(*) AS n FROM agent_prompt WHERE level = ?")
            .bind(level)
            .fetch_one(&self.pool)
            .await
            .expect("count")
            .get("n")
    }
}

/// The winner's id of a resolution, or a panic naming what it held.
pub fn winner_id(r: &Resolution) -> String {
    match &r.outcome {
        Some(resolution::Outcome::Winner(p)) => p.meta.as_ref().expect("meta").id.clone(),
        other => panic!("{} has no winner: {other:?}", r.name),
    }
}

/// A mask over `paths`.
pub fn mask(paths: &[&str]) -> Option<prost_types::FieldMask> {
    Some(prost_types::FieldMask {
        paths: paths.iter().map(|p| p.to_string()).collect(),
    })
}

/// An update of `content` alone, under `S1`, with a fresh key.
pub fn update_req(id: &str, expect_version: u64, content: &str) -> UpdateAgentPromptRequest {
    UpdateAgentPromptRequest {
        idempotency: fresh_key(),
        scope: s1(),
        id: id.into(),
        expect_version,
        mask: mask(&["content"]),
        content: content.into(),
        ..Default::default()
    }
}

/// A delete under `S1`, with a fresh key.
pub fn delete_req(id: &str, expect_version: u64) -> DeleteAgentPromptRequest {
    DeleteAgentPromptRequest {
        idempotency: fresh_key(),
        scope: s1(),
        id: id.into(),
        expect_version,
        caller_fingerprint: vec![],
    }
}

impl World {
    /// `UpdateAgentPrompt` through the service.
    pub async fn update(&self, req: UpdateAgentPromptRequest) -> Result<Meta, Status> {
        self.db
            .update_agent_prompt(Request::new(req))
            .await
            .map(|r| r.into_inner().meta.expect("an update answers a meta"))
    }

    /// `DeleteAgentPrompt` through the service.
    pub async fn delete(&self, req: DeleteAgentPromptRequest) -> Result<(), Status> {
        self.db
            .delete_agent_prompt(Request::new(req))
            .await
            .map(|_| ())
    }

    /// `ListAgentPromptVersions` through the service.
    pub async fn versions(
        &self,
        req: ListAgentPromptVersionsRequest,
    ) -> Result<ListAgentPromptVersionsResponse, Status> {
        self.db
            .list_agent_prompt_versions(Request::new(req))
            .await
            .map(|r| r.into_inner())
    }

    /// `GetAgentPromptVersion` through the service, under `S1`.
    pub async fn version(&self, id: &str, version: u64) -> Result<AgentPrompt, Status> {
        self.db
            .get_agent_prompt_version(Request::new(GetAgentPromptVersionRequest {
                scope: s1(),
                id: id.into(),
                version,
            }))
            .await
            .map(|r| {
                r.into_inner()
                    .prompt
                    .expect("a version read answers a prompt")
            })
    }

    /// `LookupWrite` through the service.
    pub async fn lookup(&self, req: LookupWriteRequest) -> Result<LookupWriteResponse, Status> {
        self.db
            .lookup_write(Request::new(req))
            .await
            .map(|r| r.into_inner())
    }

    /// `(version, content)` of every `agent_prompt_version` row of `id`,
    /// oldest first.
    pub async fn version_rows(&self, id: &str) -> Vec<(u64, String)> {
        sqlx::query_as(
            "SELECT version, content FROM agent_prompt_version WHERE prompt_id = ? \
             ORDER BY version",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .expect("version rows")
    }

    /// `(version, content, content_sha256, deleted)` of the row `id`.
    pub async fn row(&self, id: &str) -> (u64, String, Vec<u8>, bool) {
        let r = sqlx::query(
            "SELECT version, content, content_sha256, deleted_at IS NOT NULL AS gone \
             FROM agent_prompt WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .expect("row");
        (
            r.get("version"),
            r.get("content"),
            r.get("content_sha256"),
            r.get::<i64, _>("gone") != 0,
        )
    }
}
