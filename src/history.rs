//! `ListAgentPromptVersions` and `GetAgentPromptVersion` (AP4).
//!
//! Each is one statement on one connection: the version rows joined to the
//! current row under [`Reach`] (The ladder 9), so a deleted or out-of-reach
//! prompt has no history. Every miss is `NOT_FOUND` with [`HISTORY_NOT_FOUND`],
//! one text with no id and no version, as wiki W4: an unknown id, a deleted
//! prompt and a version the prompt never had are not told apart.
//!
//! The page sizes are `ListAgentPrompts`' (50 when unset, at most 500): the
//! plan states none for history.

use sqlx::{MySql, QueryBuilder, Row as _};
use tonic::Status;
use yadgar_dial::Deadline;

use crate::bounds;
use crate::pb::yadgar::agentprompt::v1::*;
use crate::reach::Reach;
use crate::read::page_size;
use crate::rows::row_to_prompt;
use crate::service::AgentPromptDb;
use crate::status::internal;
use crate::txn;

/// The one text of every history miss.
pub const HISTORY_NOT_FOUND: &str = "no such agent prompt version in reach";

/// A whole prompt as one version held it, in [`row_to_prompt`]'s aliases:
/// identity, level, kind and name from the current row `a`; the content
/// fields, `updated_by` and the time from the version row `v`.
const VERSION_COLUMNS: &str = "a.id, v.version, a.project_id, a.owner_user_id, a.team_id, \
     a.visibility, a.created_by, v.updated_by, \
     CAST(UNIX_TIMESTAMP(a.created_at) AS SIGNED) AS created_s, \
     CAST(UNIX_TIMESTAMP(v.created_at) AS SIGNED) AS updated_s, \
     a.level, a.kind, a.name, v.purpose, v.content, v.content_bytes, v.content_sha256, \
     CAST(v.composes AS CHAR) AS composes, a.origin";

fn missing() -> Status {
    Status::not_found(HISTORY_NOT_FOUND)
}

impl AgentPromptDb {
    pub(crate) async fn list_versions(
        &self,
        req: ListAgentPromptVersionsRequest,
        deadline: Deadline,
    ) -> Result<ListAgentPromptVersionsResponse, Status> {
        let scope = bounds::caller(&req.scope)?;
        let reach = Reach::of(scope)?;
        let size = page_size(req.page_size)?;
        let before = if req.page_token.is_empty() {
            None
        } else {
            Some(decode_token(&req.page_token)?)
        };

        let mut qb = QueryBuilder::<MySql>::new(
            "SELECT v.version, v.updated_by, CAST(UNIX_TIMESTAMP(v.created_at) AS SIGNED) \
             AS created_s, v.content_bytes FROM agent_prompt_version v \
             JOIN agent_prompt a ON a.id = v.prompt_id WHERE a.id = ",
        );
        qb.push_bind(req.id.clone());
        qb.push(" AND ");
        reach.push(&mut qb, "a");
        if let Some(v) = before {
            qb.push(" AND v.version < ").push_bind(v);
        }
        // One row past the page says whether another page exists.
        qb.push(" ORDER BY v.version DESC LIMIT ")
            .push_bind((size + 1) as u64);

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let rows = qb.build().fetch_all(held.conn()).await.map_err(internal)?;
        // A live prompt always has version 1, so an empty page is a miss:
        // unknown, deleted, out of reach, or a token past a deleted prompt.
        if rows.is_empty() {
            return Err(missing());
        }
        let more = rows.len() > size;
        let versions = rows
            .iter()
            .take(size)
            .map(|r| {
                Ok(AgentPromptVersionSummary {
                    version: r.try_get("version").map_err(internal)?,
                    updated_by: r.try_get("updated_by").map_err(internal)?,
                    created_at: Some(prost_types::Timestamp {
                        seconds: r.try_get("created_s").map_err(internal)?,
                        nanos: 0,
                    }),
                    content_bytes: r.try_get("content_bytes").map_err(internal)?,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let next_page_token = match (more, versions.last()) {
            (true, Some(last)) => encode_token(last.version),
            _ => String::new(),
        };
        Ok(ListAgentPromptVersionsResponse {
            versions,
            next_page_token,
        })
    }

    pub(crate) async fn get_version(
        &self,
        req: GetAgentPromptVersionRequest,
        deadline: Deadline,
    ) -> Result<GetAgentPromptVersionResponse, Status> {
        let scope = bounds::caller(&req.scope)?;
        let reach = Reach::of(scope)?;
        if req.version == 0 {
            return Err(missing());
        }
        let mut qb = QueryBuilder::<MySql>::new(format!(
            "SELECT {VERSION_COLUMNS} FROM agent_prompt_version v \
             JOIN agent_prompt a ON a.id = v.prompt_id WHERE a.id = "
        ));
        qb.push_bind(req.id.clone());
        qb.push(" AND v.version = ").push_bind(req.version);
        qb.push(" AND ");
        reach.push(&mut qb, "a");

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let row = qb
            .build()
            .fetch_optional(held.conn())
            .await
            .map_err(internal)?
            .ok_or_else(missing)?;
        Ok(GetAgentPromptVersionResponse {
            prompt: Some(row_to_prompt(&row)?),
        })
    }
}

/// The last version of a page, as hex of its decimal: opaque to the caller.
fn encode_token(version: u64) -> String {
    version
        .to_string()
        .bytes()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn decode_token(token: &str) -> Result<u64, Status> {
    let refused = || Status::invalid_argument("page_token was not issued by this store");
    if !token.len().is_multiple_of(2) || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(refused());
    }
    let bytes = (0..token.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&token[i..i + 2], 16))
        .collect::<Result<Vec<u8>, _>>()
        .map_err(|_| refused())?;
    let text = String::from_utf8(bytes).map_err(|_| refused())?;
    match text.parse::<u64>() {
        Ok(v) if v > 1 && text.bytes().all(|b| b.is_ascii_digit()) => Ok(v),
        _ => Err(refused()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_round_trips_and_garbage_is_refused() {
        assert_eq!(decode_token(&encode_token(42)).expect("round trip"), 42);
        for bad in ["zz", "abc", "not-a-token", "", "31", "2b32"] {
            assert!(decode_token(bad).is_err(), "{bad:?}");
        }
    }
}
