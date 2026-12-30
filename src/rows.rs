//! One row, one `AgentPrompt` or one `AgentPromptSummary`.

use sqlx::mysql::MySqlRow;
use sqlx::Row;
use tonic::Status;

use crate::pb::yadgar::agentprompt::v1::{AgentPrompt, AgentPromptSummary};
use crate::pb::yadgar::common::v1::Meta;
use crate::status::{internal, STORAGE_ERROR};

/// Every column a whole prompt needs, for the alias `a`. Named once, so the
/// read paths cannot drift apart.
///
/// The timestamps are selected as epoch seconds: this crate builds sqlx
/// without a date-time feature, and the columns hold seconds.
pub const COLUMNS: &str = "a.id, a.version, a.project_id, a.owner_user_id, a.team_id, \
     a.visibility, a.created_by, a.updated_by, \
     CAST(UNIX_TIMESTAMP(a.created_at) AS SIGNED) AS created_s, \
     CAST(UNIX_TIMESTAMP(a.updated_at) AS SIGNED) AS updated_s, \
     a.level, a.kind, a.name, a.purpose, a.content, a.content_bytes, a.content_sha256, \
     CAST(a.composes AS CHAR) AS composes, a.origin";

/// The columns of a summary, for the alias `a`: no content (D48). The caller
/// adds `shadowed`.
pub const SUMMARY_COLUMNS: &str = "a.id, a.version, a.level, a.kind, a.name, a.purpose, \
     a.content_bytes, CAST(UNIX_TIMESTAMP(a.updated_at) AS SIGNED) AS updated_s, a.origin";

fn seconds(row: &MySqlRow, column: &str) -> Result<prost_types::Timestamp, Status> {
    Ok(prost_types::Timestamp {
        seconds: row.try_get(column).map_err(internal)?,
        nanos: 0,
    })
}

fn text(row: &MySqlRow, column: &str) -> Result<String, Status> {
    row.try_get(column).map_err(internal)
}

fn small(row: &MySqlRow, column: &str) -> Result<i32, Status> {
    Ok(i32::from(row.try_get::<i8, _>(column).map_err(internal)?))
}

/// The JSON list in `composes`, as this store wrote it.
pub fn composes_of(json: &str) -> Result<Vec<String>, Status> {
    serde_json::from_str(json).map_err(|e| {
        tracing::error!(error = %e, "agent-prompt-db holds a composes value it cannot read");
        Status::internal(STORAGE_ERROR)
    })
}

/// A `Meta` from a row selected with [`COLUMNS`].
pub fn row_to_meta(row: &MySqlRow) -> Result<Meta, Status> {
    Ok(Meta {
        id: text(row, "id")?,
        version: row.try_get("version").map_err(internal)?,
        project_id: text(row, "project_id")?,
        owner_user_id: text(row, "owner_user_id")?,
        team_id: text(row, "team_id")?,
        visibility: small(row, "visibility")?,
        created_by: text(row, "created_by")?,
        updated_by: text(row, "updated_by")?,
        created_at: Some(seconds(row, "created_s")?),
        updated_at: Some(seconds(row, "updated_s")?),
        ..Default::default()
    })
}

/// An `AgentPrompt` from a row selected with [`COLUMNS`]. `shadowed_by` is
/// `LEVEL_UNSPECIFIED`; `GetAgentPrompt` sets it from its own column.
pub fn row_to_prompt(row: &MySqlRow) -> Result<AgentPrompt, Status> {
    Ok(AgentPrompt {
        meta: Some(row_to_meta(row)?),
        level: small(row, "level")?,
        kind: small(row, "kind")?,
        name: text(row, "name")?,
        purpose: text(row, "purpose")?,
        content: text(row, "content")?,
        composes: composes_of(&text(row, "composes")?)?,
        content_bytes: row.try_get("content_bytes").map_err(internal)?,
        content_sha256: row.try_get("content_sha256").map_err(internal)?,
        origin: small(row, "origin")?,
        // Derived per caller, never stored: a read that can tell sets it.
        shadowed_by: 0,
    })
}

/// An `AgentPromptSummary` from a row selected with [`SUMMARY_COLUMNS`] and
/// a `shadowed` column.
pub fn row_to_summary(row: &MySqlRow) -> Result<AgentPromptSummary, Status> {
    Ok(AgentPromptSummary {
        id: text(row, "id")?,
        version: row.try_get("version").map_err(internal)?,
        level: small(row, "level")?,
        kind: small(row, "kind")?,
        name: text(row, "name")?,
        purpose: text(row, "purpose")?,
        content_bytes: row.try_get("content_bytes").map_err(internal)?,
        updated_at: Some(seconds(row, "updated_s")?),
        shadowed: row.try_get::<i64, _>("shadowed").map_err(internal)? != 0,
        origin: small(row, "origin")?,
    })
}
