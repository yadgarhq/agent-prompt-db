//! `GetAgentPrompt` and `ListAgentPrompts` (AP3).
//!
//! Each is one statement on one connection, under [`Reach`] (The ladder 9).
//! The setting and every request bound are checked before the acquire.

use sqlx::{MySql, QueryBuilder, Row as _};
use tonic::Status;
use yadgar_dial::Deadline;

use crate::bounds::{self, NAME_MAX};
use crate::pb::yadgar::agentprompt::v1::*;
use crate::reach::{Reach, USER};
use crate::rows::{row_to_prompt, row_to_summary, COLUMNS, SUMMARY_COLUMNS};
use crate::service::AgentPromptDb;
use crate::status::internal;
use crate::txn;

/// The page size when the request names none (the plan, "List").
pub const PAGE_SIZE_UNSET: usize = 50; // ADR-0569-EXCEPTION(CB): contract bound, the plan's "List".
/// The largest page (the plan, "List").
pub const PAGE_SIZE_MAX: usize = 500; // ADR-0569-EXCEPTION(CB): contract bound, the plan's "List".

/// The one text of every miss: unknown, deleted and out of reach are not told
/// apart, so a caller learns nothing about rows it cannot read.
pub fn not_found(id: &str) -> Status {
    Status::not_found(format!("no agent prompt {id:?} in reach"))
}

impl AgentPromptDb {
    pub(crate) async fn get(
        &self,
        req: GetAgentPromptRequest,
        deadline: Deadline,
    ) -> Result<GetAgentPromptResponse, Status> {
        let scope = bounds::caller(&req.scope)?;
        let reach = Reach::of(scope)?;
        // `shadowed_by` (seeds SD-AP2): for the caller's USER row, the
        // lowest-numbered (so highest-ranked) governed level in reach that
        // holds its kind and name; NULL, so LEVEL_UNSPECIFIED, otherwise. A
        // USER row in reach is the caller's own (`Reach`'s USER arm).
        let mut qb = QueryBuilder::<MySql>::new(format!(
            "SELECT {COLUMNS}, CASE WHEN a.level = {USER} THEN (\
             SELECT MIN(g.level) FROM agent_prompt g WHERE g.kind = a.kind \
             AND g.live_name = a.name AND "
        ));
        reach.push_governed(&mut qb, "g");
        qb.push(") END AS shadowed_by FROM agent_prompt a WHERE a.id = ");
        qb.push_bind(req.id.clone());
        qb.push(" AND ");
        reach.push(&mut qb, "a");

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let row = qb
            .build()
            .fetch_optional(held.conn())
            .await
            .map_err(internal)?
            .ok_or_else(|| not_found(&req.id))?;
        let mut prompt = row_to_prompt(&row)?;
        prompt.shadowed_by = row
            .try_get::<Option<i8>, _>("shadowed_by")
            .map_err(internal)?
            .map_or(0, i32::from);
        Ok(GetAgentPromptResponse {
            prompt: Some(prompt),
        })
    }

    pub(crate) async fn list(
        &self,
        req: ListAgentPromptsRequest,
        deadline: Deadline,
    ) -> Result<ListAgentPromptsResponse, Status> {
        let scope = bounds::caller(&req.scope)?;
        let reach = Reach::of(scope)?;
        let kind = bounds::check_kind_filter(req.kind)?;
        let level = bounds::check_level_filter(req.level)?;
        let size = page_size(req.page_size)?;
        if req.name_prefix.chars().count() > NAME_MAX {
            return Err(Status::invalid_argument(format!(
                "name_prefix takes at most {NAME_MAX} characters"
            )));
        }
        let after = if req.page_token.is_empty() {
            None
        } else {
            Some(Cursor::decode(&req.page_token)?)
        };

        let mut qb = QueryBuilder::<MySql>::new(format!(
            "SELECT {SUMMARY_COLUMNS}, CAST(a.level = {USER} AND EXISTS (\
             SELECT 1 FROM agent_prompt g WHERE g.kind = a.kind AND g.live_name = a.name AND "
        ));
        reach.push_governed(&mut qb, "g");
        qb.push(") AS SIGNED) AS shadowed FROM agent_prompt a WHERE ");
        reach.push(&mut qb, "a");
        if let Some(kind) = kind {
            qb.push(" AND a.kind = ").push_bind(kind as i8);
        }
        if let Some(level) = level {
            qb.push(" AND a.level = ").push_bind(level as i8);
        }
        if !req.name_prefix.is_empty() {
            qb.push(" AND a.name LIKE ")
                .push_bind(format!("{}%", escape_like(&req.name_prefix)))
                .push(" ESCAPE '!'");
        }
        if let Some(c) = &after {
            qb.push(" AND (a.level, a.name, a.id) > (")
                .push_bind(c.level)
                .push(", ")
                .push_bind(c.name.clone())
                .push(", ")
                .push_bind(c.id.clone())
                .push(")");
        }
        // One row past the page says whether another page exists.
        qb.push(" ORDER BY a.level, a.name, a.id LIMIT ")
            .push_bind((size + 1) as u64);

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let rows = qb.build().fetch_all(held.conn()).await.map_err(internal)?;
        let more = rows.len() > size;
        let prompts = rows
            .iter()
            .take(size)
            .map(row_to_summary)
            .collect::<Result<Vec<_>, _>>()?;
        let next_page_token = match (more, prompts.last()) {
            (true, Some(last)) => Cursor {
                level: last.level as i8,
                name: last.name.clone(),
                id: last.id.clone(),
            }
            .encode(),
            _ => String::new(),
        };
        Ok(ListAgentPromptsResponse {
            prompts,
            next_page_token,
        })
    }
}

/// 0 is the default of 50; anything over 500 is 500; below 0 is refused.
pub(crate) fn page_size(asked: i32) -> Result<usize, Status> {
    match asked {
        n if n < 0 => Err(Status::invalid_argument(format!(
            "page_size {n} is negative"
        ))),
        0 => Ok(PAGE_SIZE_UNSET),
        n => Ok((n as usize).min(PAGE_SIZE_MAX)),
    }
}

/// `LIKE` treats `_` and `%` as wildcards, and `_` is a name character.
fn escape_like(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len());
    for c in prefix.chars() {
        if matches!(c, '!' | '%' | '_') {
            out.push('!');
        }
        out.push(c);
    }
    out
}

/// The listing key of the last row of a page: `(level, name, id)`.
#[derive(Debug, PartialEq)]
struct Cursor {
    level: i8,
    name: String,
    id: String,
}

impl Cursor {
    /// Hex of `level \n name \n id`: opaque to the caller, and no field holds
    /// a newline.
    fn encode(&self) -> String {
        let plain = format!("{}\n{}\n{}", self.level, self.name, self.id);
        plain.bytes().map(|b| format!("{b:02x}")).collect()
    }

    fn decode(token: &str) -> Result<Self, Status> {
        let refused = || Status::invalid_argument("page_token was not issued by this store");
        if !token.len().is_multiple_of(2) || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(refused());
        }
        let bytes = (0..token.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&token[i..i + 2], 16))
            .collect::<Result<Vec<u8>, _>>()
            .map_err(|_| refused())?;
        let plain = String::from_utf8(bytes).map_err(|_| refused())?;
        let mut parts = plain.splitn(3, '\n');
        let (Some(level), Some(name), Some(id)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(refused());
        };
        let level: i8 = level.parse().map_err(|_| refused())?;
        if !(1..=4).contains(&level) || !bounds::valid_name(name) || id.is_empty() {
            return Err(refused());
        }
        Ok(Self {
            level,
            name: name.into(),
            id: id.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_round_trips_and_garbage_is_refused() {
        let c = Cursor {
            level: 4,
            name: "plan-audit".into(),
            id: "yadgar:agent-prompt:x".into(),
        };
        assert_eq!(Cursor::decode(&c.encode()).expect("round trip"), c);
        for bad in ["zz", "abc", "not-a-token", "00"] {
            assert!(Cursor::decode(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn page_sizes() {
        assert_eq!(page_size(0).expect("0"), 50);
        assert_eq!(page_size(1000).expect("1000"), 500);
        assert_eq!(page_size(7).expect("7"), 7);
        assert!(page_size(-1).is_err());
    }

    #[test]
    fn like_wildcards_are_escaped() {
        assert_eq!(escape_like("pl_a%b!"), "pl!_a!%b!!");
    }
}
