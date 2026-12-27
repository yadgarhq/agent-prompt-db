//! `CreateAgentPrompt` (AP3): a USER row only. `UpdateAgentPrompt` and
//! `DeleteAgentPrompt` (AP4) are in [`edit`].
//!
//! The row: `level` USER (4, #1041 AO5 (c)), `owner_key` = `owner_user_id` =
//! `created_by` = `updated_by` = `Scope.user_id`, visibility PRIVATE, `team_id`
//! empty, `project_id` = `Scope.project_id` (provenance only, ADR-1685), id
//! `yadgar:agent-prompt:<uuidv7>`, version 1, and version row 1.
//!
//! **ONE TRANSACTION, AT READ COMMITTED, IN THIS ORDER (the plan,
//! "Transactions and lock order").**
//! 1. The idempotency claim, through `yadgar-store`'s unit (ADR-1620). It is
//!    the first statement, so a repeat replays its first answer.
//! 2. AO2 (a): one plain, non-locking `SELECT` of a live SYSTEM or ORG row of
//!    this kind and name, or a TEAM row of one of the caller's teams. A hit is
//!    `ALREADY_EXISTS` naming that row's URN. A seeder write that races it
//!    leaves a USER row a governed row then shadows (The ladder 10).
//! 3. The `INSERT`. The unique key `(kind, level, owner_key, live_name)` is the
//!    only duplicate check, with no read of the name first. Error 1062 is
//!    `ALREADY_EXISTS`, and a plain `SELECT` then names the existing URN.
//! 4. Version row 1.
//! 5. The stored answer, `record`ed under the key, then `COMMIT`.
//!
//! A refusal returns before `record`, so the transaction rolls back with its
//! claim and the key stays fresh. On error 1213 the whole transaction runs
//! again up to 3 times, then `UNAVAILABLE`; 1205 is `UNAVAILABLE` at once
//! (ADR-1616). See `crate::txn` for why READ COMMITTED.
//!
//! **A HOLDER DELETED AFTER THE 1062 (AP4, #803).** Once `DeleteAgentPrompt`
//! is served, the row that refused the `INSERT` can be deleted before step 3's
//! `SELECT` reads it. The name is then free. AP3 answered `ABORTED`, which the
//! plan's failure table does not list. AP4 runs the whole transaction again
//! instead ([`Fail::Rerun`]), under the deadlock budget: the next attempt
//! creates the row, or names a new holder. A spent budget is `UNAVAILABLE`.

use prost::Message as _;
use sha2::{Digest, Sha256};
use sqlx::{MySql, QueryBuilder, Row as _, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed};

use crate::bounds;
use crate::pb::yadgar::agentprompt::v1::*;
use crate::pb::yadgar::common::v1::{Meta, Visibility};
use crate::reach::{push_governed, USER};
use crate::rows::{row_to_meta, COLUMNS};
use crate::service::AgentPromptDb;
use crate::status::{internal, Fail, Retry, STORAGE_ERROR};
use crate::txn::{self, Held};

// Update and delete: the CAS writes (AP4).
pub mod edit;

/// The claim table migration 3 creates.
pub const CLAIM_TABLE: &str = "agent_prompt_write";
/// The rpc a create's claim records (D9: a key used for another RPC is
/// refused).
pub const CREATE_AGENT_PROMPT: &str = "CreateAgentPrompt";
/// The rpc an update's claim records.
pub const UPDATE_AGENT_PROMPT: &str = "UpdateAgentPrompt";
/// The rpc a delete's claim records.
pub const DELETE_AGENT_PROMPT: &str = "DeleteAgentPrompt";

const PRIVATE: i8 = Visibility::Private as i8;

/// One create, checked and ready for the transaction.
struct Create {
    project: String,
    user: String,
    key: String,
    kind: i8,
    name: String,
    purpose: String,
    content: String,
    composes: String,
    sha256: Vec<u8>,
    /// D9's fingerprint input: `kind`, `name`, `purpose`, `content` and
    /// `composes` in order. Not the scope (the claim's key) or the key.
    payload: Vec<u8>,
}

impl AgentPromptDb {
    pub(crate) async fn create(
        &self,
        req: CreateAgentPromptRequest,
        deadline: Deadline,
    ) -> Result<CreateAgentPromptResponse, Status> {
        let scope = bounds::writer(&req.scope)?;
        let key = req
            .idempotency
            .as_ref()
            .map(|i| i.key.clone())
            .unwrap_or_default();
        bounds::check_key(&key)?;
        let kind = bounds::check_kind(req.kind)?;
        bounds::check_name("name", &req.name)?;
        bounds::check_purpose(&req.purpose)?;
        bounds::check_content(&req.content)?;
        bounds::check_composes(kind, &req.composes)?;
        // The caller's teams, for the governed-name check. A write reads no
        // row by id, so it does not consult the setting (no AP3 criterion
        // asks it to).
        let mut teams = scope.team_ids.clone();
        teams.sort();
        teams.dedup();

        let payload = CreateAgentPromptRequest {
            kind: req.kind,
            name: req.name.clone(),
            purpose: req.purpose.clone(),
            content: req.content.clone(),
            composes: req.composes.clone(),
            ..Default::default()
        }
        .encode_to_vec();
        let call = Create {
            project: scope.project_id.clone(),
            user: scope.user_id.clone(),
            key,
            kind: kind as i8,
            sha256: Sha256::digest(req.content.as_bytes()).to_vec(),
            composes: serde_json::to_string(&req.composes).map_err(|e| {
                tracing::error!(error = %e, "agent-prompt-db could not encode composes");
                Status::internal(STORAGE_ERROR)
            })?,
            name: req.name,
            purpose: req.purpose,
            content: req.content,
            payload,
        };
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let claim = Claim {
            project_id: &call.project,
            user_id: &call.user,
            key: &call.key,
            rpc: CREATE_AGENT_PROMPT,
            caller: None,
        };
        let mut retry = Retry::new(deadline);
        loop {
            match once(&mut held, &call, &claim, &teams).await {
                Ok(meta) => return Ok(CreateAgentPromptResponse { meta: Some(meta) }),
                Err(fail) => retry.after(fail)?,
            }
        }
    }
}

/// One attempt, in one READ COMMITTED transaction.
async fn once(
    held: &mut Held,
    call: &Create,
    claim: &Claim<'_>,
    teams: &[String],
) -> Result<Meta, Fail> {
    let table = ClaimTable::new(CLAIM_TABLE)?;
    let mut tx = held.begin_read_committed().await?;
    match idem::claim(&mut tx, &table, claim, &call.payload).await? {
        Claimed::Fresh => {}
        Claimed::Replay(stored) => {
            tx.rollback().await?;
            return CreateAgentPromptResponse::decode(stored.as_slice())
                .ok()
                .and_then(|r| r.meta)
                .ok_or_else(|| {
                    tracing::error!("agent-prompt-db stored a create answer it cannot decode");
                    Fail::Answer(Status::internal(STORAGE_ERROR))
                });
        }
        Claimed::Differs => return Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into()),
        Claimed::DifferentOperation => {
            return Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
        }
    }

    if let Some(urn) = governed(&mut tx, call, teams).await? {
        return Err(taken(call, &urn, "a governed row in reach holds it").into());
    }

    let id = format!("yadgar:agent-prompt:{}", uuid::Uuid::now_v7());
    let inserted = sqlx::query(
        "INSERT INTO agent_prompt (id, version, project_id, owner_user_id, team_id, visibility, \
         created_by, updated_by, level, owner_key, kind, name, purpose, content, content_bytes, \
         content_sha256, composes) VALUES (?, 1, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(&call.project)
    .bind(&call.user)
    .bind(PRIVATE)
    .bind(&call.user)
    .bind(&call.user)
    .bind(USER)
    .bind(&call.user)
    .bind(call.kind)
    .bind(&call.name)
    .bind(&call.purpose)
    .bind(&call.content)
    .bind(call.content.len() as u32)
    .bind(&call.sha256)
    .bind(&call.composes)
    .execute(&mut *tx)
    .await;
    match inserted {
        Ok(_) => {}
        Err(e) if is_duplicate(&e) => {
            let urn = existing(&mut tx, call).await?;
            return Err(taken(call, &urn, "the caller already holds it").into());
        }
        Err(e) => return Err(e.into()),
    }

    sqlx::query(
        "INSERT INTO agent_prompt_version (prompt_id, version, purpose, content, content_bytes, \
         content_sha256, composes, updated_by) VALUES (?, 1, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(&call.purpose)
    .bind(&call.content)
    .bind(call.content.len() as u32)
    .bind(&call.sha256)
    .bind(&call.composes)
    .bind(&call.user)
    .execute(&mut *tx)
    .await?;

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM agent_prompt a WHERE a.id = ?"
    )))
    .bind(&id)
    .fetch_one(&mut *tx)
    .await?;
    let meta = row_to_meta(&row)?;
    let answer = CreateAgentPromptResponse {
        meta: Some(meta.clone()),
    };
    idem::record(&mut tx, &table, claim, &answer.encode_to_vec()).await?;
    tx.commit().await?;
    Ok(meta)
}

/// AO2 (a): the URN of a live governed row of this kind and name in the
/// caller's reach, SYSTEM first. A plain read: it takes no lock.
async fn governed(
    tx: &mut Transaction<'_, MySql>,
    call: &Create,
    teams: &[String],
) -> Result<Option<String>, Fail> {
    let mut qb = QueryBuilder::<MySql>::new("SELECT g.id FROM agent_prompt g WHERE g.kind = ");
    qb.push_bind(call.kind);
    qb.push(" AND g.live_name = ").push_bind(call.name.clone());
    qb.push(" AND ");
    push_governed(&mut qb, "g", teams);
    qb.push(" ORDER BY g.level, g.owner_key LIMIT 1");
    let row = qb.build().fetch_optional(&mut **tx).await?;
    Ok(match row {
        Some(r) => Some(r.try_get("id").map_err(internal)?),
        None => None,
    })
}

/// The URN of the caller's live USER row of this kind and name, read after
/// the unique key refused the `INSERT`.
async fn existing(tx: &mut Transaction<'_, MySql>, call: &Create) -> Result<String, Fail> {
    let row = sqlx::query(
        "SELECT id FROM agent_prompt WHERE kind = ? AND level = ? AND owner_key = ? \
         AND live_name = ?",
    )
    .bind(call.kind)
    .bind(USER)
    .bind(&call.user)
    .bind(&call.name)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        Some(r) => Ok(r.try_get("id").map_err(internal)?),
        // The holder was deleted between the refusal and this read: the name
        // is free, so the whole create runs again (see the module header).
        None => Err(Fail::Rerun("the name was released while this create ran")),
    }
}

/// `ALREADY_EXISTS`, naming the row that holds the name (D48's deliberate
/// exception). No reason token: none is listed for it (ADR-1625).
fn taken(call: &Create, urn: &str, why: &str) -> Status {
    let kind = Kind::try_from(i32::from(call.kind))
        .map(|k| k.as_str_name())
        .unwrap_or("KIND_UNSPECIFIED");
    Status::already_exists(format!(
        "{kind} {:?} already exists: {why} ({urn})",
        call.name
    ))
}

fn is_duplicate(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .is_some_and(|d| d.is_unique_violation())
}
