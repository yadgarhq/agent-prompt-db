//! `UpdateAgentPrompt` and `DeleteAgentPrompt` (AP4): the `expect_version`
//! CAS on a USER row the caller owns (The ladder 8).
//!
//! **ONE TRANSACTION, AT REPEATABLE READ, LOCK FIRST (ADR-1852).**
//! 1. The idempotency claim, through `yadgar-store`'s unit (ADR-1620). It is
//!    the first statement, so a repeat replays its first answer. On a claim
//!    collision the unit compares the caller fingerprints when both sides
//!    carry one, and the store digests otherwise (ADR-1051 rules 4 and 8).
//! 2. The CAS `UPDATE agent_prompt ... WHERE id = ? AND version = ? AND
//!    deleted_at IS NULL AND level = 4 AND owner_user_id = ?` (#803: USER is
//!    `LEVEL_USER` 4, #1041 AO5 (c)). It is the only row lock and the first
//!    read of the row. Zero rows is `FAILED_PRECONDITION` with
//!    [`EDIT_REFUSED`]: a stale version, a missing or deleted id, a seeded row
//!    and another user's row are not told apart. The `SEEDED_READ_ONLY`
//!    refusal is the logic tier's (seeds SD-AP3).
//! 3. Update only: the version row, copied from the row the CAS just wrote
//!    (`INSERT ... SELECT`, a read of this transaction's own change), then
//!    the row's `Meta`.
//! 4. The stored answer, `record`ed under the key, then `COMMIT`.
//!
//! **WHY REPEATABLE READ IS SAFE HERE.** No plain `SELECT` runs before the
//! CAS, so no read view is open when the CAS waits on a racing writer. The CAS
//! then reads the latest committed row and matches zero rows. A plain read of
//! the row before the CAS would open the read view first, and the CAS behind a
//! racing commit would then fail with error 1020 (`innodb_snapshot_isolation`,
//! MariaDB 11.8). `tests/concurrency.rs`
//! `an_update_behind_an_uncommitted_bump_is_refused_once_committed` forces
//! that interleaving, and fails with such a read put first.
//!
//! **`composes` ON A DISCIPLINE.** The request carries no kind, so the backstop
//! reads the kind of the row the CAS locked, after the CAS. A DISCIPLINE then
//! refuses `INVALID_ARGUMENT`, and the transaction rolls back.

use prost::Message as _;
use prost_types::FieldMask;
use sha2::{Digest, Sha256};
use sqlx::{MySql, QueryBuilder, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed};

use super::{CLAIM_TABLE, DELETE_AGENT_PROMPT, UPDATE_AGENT_PROMPT};
use crate::bounds;
use crate::lookup::caller_fingerprint;
use crate::pb::yadgar::agentprompt::v1::*;
use crate::pb::yadgar::common::v1::Meta;
use crate::reach::USER;
use crate::rows::{row_to_meta, COLUMNS};
use crate::service::AgentPromptDb;
use crate::status::{Fail, Retry, STORAGE_ERROR};
use crate::txn::{self, Held};

/// The one text of every CAS refusal, update and delete alike. It names no id
/// and no version, so a caller learns nothing about rows it cannot write.
pub const EDIT_REFUSED: &str =
    "no agent prompt of the caller is live at that id and version (version mismatch, \
     not the caller's USER row, or no such row)";

/// The paths an update may name (the plan, "Behaviour").
const PURPOSE: &str = "purpose";
const CONTENT: &str = "content";
const COMPOSES: &str = "composes";

/// One update, checked and ready for the transaction.
struct Update {
    project: String,
    user: String,
    key: String,
    caller: Option<[u8; 32]>,
    id: String,
    expect_version: u64,
    purpose: Option<String>,
    content: Option<(String, Vec<u8>)>,
    composes: Option<(String, bool)>,
    payload: Vec<u8>,
}

/// One delete, checked and ready for the transaction.
struct Delete {
    project: String,
    user: String,
    key: String,
    caller: Option<[u8; 32]>,
    id: String,
    expect_version: u64,
    payload: Vec<u8>,
}

impl AgentPromptDb {
    pub(crate) async fn update(
        &self,
        req: UpdateAgentPromptRequest,
        deadline: Deadline,
    ) -> Result<UpdateAgentPromptResponse, Status> {
        let call = Update::of(req)?;
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let claim = Claim {
            project_id: &call.project,
            user_id: &call.user,
            key: &call.key,
            rpc: UPDATE_AGENT_PROMPT,
            caller: call.caller.as_ref(),
        };
        let mut retry = Retry::new(deadline);
        loop {
            match update_once(&mut held, &call, &claim).await {
                Ok(answer) => return Ok(answer),
                Err(fail) => retry.after(fail)?,
            }
        }
    }

    pub(crate) async fn delete(
        &self,
        req: DeleteAgentPromptRequest,
        deadline: Deadline,
    ) -> Result<DeleteAgentPromptResponse, Status> {
        let call = Delete::of(req)?;
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let claim = Claim {
            project_id: &call.project,
            user_id: &call.user,
            key: &call.key,
            rpc: DELETE_AGENT_PROMPT,
            caller: call.caller.as_ref(),
        };
        let mut retry = Retry::new(deadline);
        loop {
            match delete_once(&mut held, &call, &claim).await {
                Ok(answer) => return Ok(answer),
                Err(fail) => retry.after(fail)?,
            }
        }
    }
}

/// The request key, or empty.
fn key_of(idempotency: &Option<crate::pb::yadgar::common::v1::Idempotency>) -> String {
    idempotency
        .as_ref()
        .map(|i| i.key.clone())
        .unwrap_or_default()
}

/// The mask as a sorted set of the three paths. Absent, empty or any other
/// path is `INVALID_ARGUMENT`.
fn paths_of(mask: Option<&FieldMask>) -> Result<Vec<String>, Status> {
    let mut paths = mask.map(|m| m.paths.clone()).unwrap_or_default();
    if paths.is_empty() {
        return Err(Status::invalid_argument(
            "mask is required: name purpose, content or composes",
        ));
    }
    if let Some(bad) = paths
        .iter()
        .find(|p| ![PURPOSE, CONTENT, COMPOSES].contains(&p.as_str()))
    {
        return Err(Status::invalid_argument(format!(
            "mask path {bad:?} is not one of purpose, content, composes"
        )));
    }
    paths.sort();
    paths.dedup();
    Ok(paths)
}

impl Update {
    /// Every request check, before a connection is taken.
    fn of(req: UpdateAgentPromptRequest) -> Result<Self, Status> {
        let scope = bounds::writer(&req.scope)?;
        let key = key_of(&req.idempotency);
        bounds::check_key(&key)?;
        let caller = caller_fingerprint(&req.caller_fingerprint)?;
        let paths = paths_of(req.mask.as_ref())?;
        let has = |p: &str| paths.iter().any(|q| q == p);
        if has(PURPOSE) {
            bounds::check_purpose(&req.purpose)?;
        }
        if has(CONTENT) {
            bounds::check_content(&req.content)?;
        }
        if has(COMPOSES) {
            // The kind-free checks; a DISCIPLINE is refused after the CAS.
            bounds::check_composes(Kind::Pattern, &req.composes)?;
        }

        // D9's fingerprint input: `id`, `expect_version`, the sorted mask and
        // each masked field. Not the scope, the key or the caller fingerprint.
        let payload = UpdateAgentPromptRequest {
            id: req.id.clone(),
            expect_version: req.expect_version,
            mask: Some(FieldMask {
                paths: paths.clone(),
            }),
            purpose: if has(PURPOSE) {
                req.purpose.clone()
            } else {
                String::new()
            },
            content: if has(CONTENT) {
                req.content.clone()
            } else {
                String::new()
            },
            composes: if has(COMPOSES) {
                req.composes.clone()
            } else {
                Vec::new()
            },
            ..Default::default()
        }
        .encode_to_vec();
        let composes = if has(COMPOSES) {
            let json = serde_json::to_string(&req.composes).map_err(|e| {
                tracing::error!(error = %e, "agent-prompt-db could not encode composes");
                Status::internal(STORAGE_ERROR)
            })?;
            Some((json, !req.composes.is_empty()))
        } else {
            None
        };
        Ok(Self {
            project: scope.project_id.clone(),
            user: scope.user_id.clone(),
            key,
            caller,
            purpose: has(PURPOSE).then(|| req.purpose.clone()),
            content: has(CONTENT).then(|| {
                let sha = Sha256::digest(req.content.as_bytes()).to_vec();
                (req.content.clone(), sha)
            }),
            composes,
            id: req.id,
            expect_version: req.expect_version,
            payload,
        })
    }
}

impl Delete {
    /// Every request check, before a connection is taken.
    fn of(req: DeleteAgentPromptRequest) -> Result<Self, Status> {
        let scope = bounds::writer(&req.scope)?;
        let key = key_of(&req.idempotency);
        bounds::check_key(&key)?;
        let caller = caller_fingerprint(&req.caller_fingerprint)?;
        // D9's fingerprint input: `id` and `expect_version`.
        let payload = DeleteAgentPromptRequest {
            id: req.id.clone(),
            expect_version: req.expect_version,
            ..Default::default()
        }
        .encode_to_vec();
        Ok(Self {
            project: scope.project_id.clone(),
            user: scope.user_id.clone(),
            key,
            caller,
            id: req.id,
            expect_version: req.expect_version,
            payload,
        })
    }
}

/// Step 1: the claim. `Some` is the call's answer from a first call.
async fn claim_first<T: prost::Message + Default>(
    tx: &mut Transaction<'_, MySql>,
    claim: &Claim<'_>,
    payload: &[u8],
) -> Result<Option<T>, Fail> {
    let table = ClaimTable::new(CLAIM_TABLE)?;
    match idem::claim(tx, &table, claim, payload).await? {
        Claimed::Fresh => Ok(None),
        Claimed::Replay(stored) => T::decode(stored.as_slice()).map(Some).map_err(|e| {
            tracing::error!(error = %e, "agent-prompt-db stored an answer it cannot decode");
            Fail::Answer(Status::internal(STORAGE_ERROR))
        }),
        Claimed::Differs => Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into()),
        Claimed::DifferentOperation => {
            Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
        }
    }
}

/// Push the CAS predicate: the live USER row of the caller at that version.
fn push_cas(qb: &mut QueryBuilder<MySql>, id: &str, version: u64, user: &str) {
    qb.push(" WHERE id = ").push_bind(id.to_string());
    qb.push(" AND version = ").push_bind(version);
    qb.push(format!(
        " AND deleted_at IS NULL AND level = {USER} AND owner_user_id = "
    ));
    qb.push_bind(user.to_string());
}

/// One update attempt, in one REPEATABLE READ transaction.
async fn update_once(
    held: &mut Held,
    call: &Update,
    claim: &Claim<'_>,
) -> Result<UpdateAgentPromptResponse, Fail> {
    let mut tx = held.begin().await?;
    if let Some(first) = claim_first(&mut tx, claim, &call.payload).await? {
        tx.rollback().await?;
        return Ok(first);
    }

    let mut qb = QueryBuilder::<MySql>::new("UPDATE agent_prompt SET version = version + 1");
    qb.push(", updated_by = ").push_bind(call.user.clone());
    if let Some(purpose) = &call.purpose {
        qb.push(", purpose = ").push_bind(purpose.clone());
    }
    if let Some((content, sha)) = &call.content {
        qb.push(", content = ").push_bind(content.clone());
        qb.push(", content_bytes = ")
            .push_bind(content.len() as u32);
        qb.push(", content_sha256 = ").push_bind(sha.clone());
    }
    if let Some((json, _)) = &call.composes {
        qb.push(", composes = ").push_bind(json.clone());
    }
    push_cas(&mut qb, &call.id, call.expect_version, &call.user);
    if qb.build().execute(&mut *tx).await?.rows_affected() == 0 {
        tx.rollback().await?;
        return Err(Status::failed_precondition(EDIT_REFUSED).into());
    }

    if matches!(call.composes, Some((_, true))) {
        let kind: i8 = sqlx::query_scalar("SELECT kind FROM agent_prompt WHERE id = ?")
            .bind(&call.id)
            .fetch_one(&mut *tx)
            .await?;
        if i32::from(kind) == Kind::Discipline as i32 {
            tx.rollback().await?;
            return Err(Status::invalid_argument(
                "a KIND_DISCIPLINE prompt composes nothing; only a KIND_PATTERN carries composes",
            )
            .into());
        }
    }

    sqlx::query(
        "INSERT INTO agent_prompt_version (prompt_id, version, purpose, content, content_bytes, \
         content_sha256, composes, updated_by) SELECT id, version, purpose, content, \
         content_bytes, content_sha256, composes, updated_by FROM agent_prompt WHERE id = ?",
    )
    .bind(&call.id)
    .execute(&mut *tx)
    .await?;

    let meta = meta_of(&mut tx, &call.id).await?;
    let answer = UpdateAgentPromptResponse { meta: Some(meta) };
    let table = ClaimTable::new(CLAIM_TABLE)?;
    idem::record(&mut tx, &table, claim, &answer.encode_to_vec()).await?;
    tx.commit().await?;
    Ok(answer)
}

/// The `Meta` of the row this transaction just wrote.
async fn meta_of(tx: &mut Transaction<'_, MySql>, id: &str) -> Result<Meta, Fail> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM agent_prompt a WHERE a.id = ?"
    )))
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    Ok(row_to_meta(&row)?)
}

/// One delete attempt, in one REPEATABLE READ transaction. Soft (D26): the
/// tombstone frees the name (`live_name`); AP8's sweep erases it later.
async fn delete_once(
    held: &mut Held,
    call: &Delete,
    claim: &Claim<'_>,
) -> Result<DeleteAgentPromptResponse, Fail> {
    let mut tx = held.begin().await?;
    if let Some(first) = claim_first(&mut tx, claim, &call.payload).await? {
        tx.rollback().await?;
        return Ok(first);
    }

    let mut qb = QueryBuilder::<MySql>::new(
        "UPDATE agent_prompt SET deleted_at = CURRENT_TIMESTAMP, version = version + 1",
    );
    qb.push(", updated_by = ").push_bind(call.user.clone());
    push_cas(&mut qb, &call.id, call.expect_version, &call.user);
    if qb.build().execute(&mut *tx).await?.rows_affected() == 0 {
        tx.rollback().await?;
        return Err(Status::failed_precondition(EDIT_REFUSED).into());
    }

    let answer = DeleteAgentPromptResponse {};
    let table = ClaimTable::new(CLAIM_TABLE)?;
    idem::record(&mut tx, &table, claim, &answer.encode_to_vec()).await?;
    tx.commit().await?;
    Ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mask(paths: &[&str]) -> FieldMask {
        FieldMask {
            paths: paths.iter().map(|p| p.to_string()).collect(),
        }
    }

    #[test]
    fn the_mask_is_a_sorted_set_of_three_paths() {
        assert_eq!(
            paths_of(Some(&mask(&["content", "purpose", "content"]))).expect("ok"),
            ["content", "purpose"]
        );
        for bad in [
            &["name"][..],
            &["kind"][..],
            &[][..],
            &["content", "level"][..],
        ] {
            assert!(paths_of(Some(&mask(bad))).is_err(), "{bad:?}");
        }
        assert!(paths_of(None).is_err());
    }
}
