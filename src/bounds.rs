//! The request bounds this store holds as a backstop (the plan, "Fields" and
//! "Failure semantics"). `agent-prompt` checks the same bounds first; every
//! refusal here is `INVALID_ARGUMENT` and is decided before a connection is
//! taken, so a refused request costs the pool nothing and writes nothing.

use std::collections::HashSet;

use tonic::Status;

use crate::pb::yadgar::agentprompt::v1::Kind;
use crate::pb::yadgar::common::v1::{Level, Scope};

/// The longest name: the engine's `VARCHAR(128)` (F2).
pub const NAME_MAX: usize = 128; // ADR-0569-EXCEPTION(CB): contract bound, the plan's "Fields".
/// The longest purpose, in code points (F2: `VARCHAR(512)`).
pub const PURPOSE_MAX: usize = 512; // ADR-0569-EXCEPTION(CB): contract bound, the plan's "Fields".
/// The largest content, in UTF-8 bytes (ADR-1678).
pub const CONTENT_MAX: usize = 65_536; // ADR-0569-EXCEPTION(CB): contract bound, ADR-1678.
/// The most disciplines a pattern composes.
pub const COMPOSES_MAX: usize = 8; // ADR-0569-EXCEPTION(CB): contract bound, the plan's "Fields".
/// The most names one `ResolveAgentPrompts` carries.
pub const RESOLVE_MAX: usize = 16; // ADR-0569-EXCEPTION(CB): contract bound, agentprompt.proto.
/// The longest idempotency key: the column's `VARCHAR(255)` (ADR-1643, AP2).
pub const KEY_MAX: usize = 255; // ADR-0569-EXCEPTION(CB): the AP2 column width.
/// The widest `Scope.user_id` the owner columns hold (`VARCHAR(64)`).
pub const USER_MAX: usize = 64; // ADR-0569-EXCEPTION(CB): the migration 1 column width.
/// The widest `Scope.project_id` the project column holds (`VARCHAR(255)`).
pub const PROJECT_MAX: usize = 255; // ADR-0569-EXCEPTION(CB): the migration 1 column width.

fn invalid(what: String) -> Status {
    Status::invalid_argument(what)
}

/// `^[a-z0-9][a-z0-9_-]{0,127}$` (the plan, "Fields").
pub fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= NAME_MAX
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

/// Refuse a name that breaks the rule, naming the field.
pub fn check_name(field: &str, name: &str) -> Result<(), Status> {
    if valid_name(name) {
        return Ok(());
    }
    Err(invalid(format!(
        "{field} {name:?} must match ^[a-z0-9][a-z0-9_-]{{0,127}}$"
    )))
}

/// A write's kind: PATTERN or DISCIPLINE. UNSPECIFIED and any number the
/// enum does not declare are refused.
pub fn check_kind(kind: i32) -> Result<Kind, Status> {
    match Kind::try_from(kind) {
        Ok(k @ (Kind::Pattern | Kind::Discipline)) => Ok(k),
        _ => Err(invalid(format!(
            "kind {kind} is not KIND_PATTERN (1) or KIND_DISCIPLINE (2)"
        ))),
    }
}

/// A listing filter's kind: zero means every kind.
pub fn check_kind_filter(kind: i32) -> Result<Option<Kind>, Status> {
    if kind == 0 {
        return Ok(None);
    }
    check_kind(kind).map(Some)
}

/// A listing filter's level: zero means every level.
pub fn check_level_filter(level: i32) -> Result<Option<Level>, Status> {
    match Level::try_from(level) {
        Ok(Level::Unspecified) => Ok(None),
        Ok(l) => Ok(Some(l)),
        Err(_) => Err(invalid(format!("level {level} is not a common.v1.Level"))),
    }
}

/// One line of 1 to 512 code points.
pub fn check_purpose(purpose: &str) -> Result<(), Status> {
    let points = purpose.chars().count();
    if points == 0 || points > PURPOSE_MAX {
        return Err(invalid(format!(
            "purpose holds {points} code points; it takes 1 to {PURPOSE_MAX}"
        )));
    }
    if purpose.contains('\n') {
        return Err(invalid("purpose is one line: it holds a \\n".into()));
    }
    Ok(())
}

/// 1 to 65,536 UTF-8 bytes, never truncated (ADR-1678).
pub fn check_content(content: &str) -> Result<(), Status> {
    let bytes = content.len();
    if bytes == 0 || bytes > CONTENT_MAX {
        return Err(invalid(format!(
            "content holds {bytes} bytes; it takes 1 to {CONTENT_MAX}"
        )));
    }
    Ok(())
}

/// At most 8 distinct names, each under the name rule; a DISCIPLINE composes
/// none.
pub fn check_composes(kind: Kind, composes: &[String]) -> Result<(), Status> {
    if kind == Kind::Discipline && !composes.is_empty() {
        return Err(invalid(
            "a KIND_DISCIPLINE prompt composes nothing; only a KIND_PATTERN carries composes"
                .into(),
        ));
    }
    if composes.len() > COMPOSES_MAX {
        return Err(invalid(format!(
            "composes holds {} names; it takes at most {COMPOSES_MAX}",
            composes.len()
        )));
    }
    let mut seen = HashSet::new();
    for name in composes {
        check_name("composes entry", name)?;
        if !seen.insert(name.as_str()) {
            return Err(invalid(format!("composes repeats {name:?}")));
        }
    }
    Ok(())
}

/// 1 to 16 distinct names, each under the name rule.
pub fn check_names(names: &[String]) -> Result<(), Status> {
    if names.is_empty() || names.len() > RESOLVE_MAX {
        return Err(invalid(format!(
            "ResolveAgentPrompts takes 1 to {RESOLVE_MAX} names, not {}",
            names.len()
        )));
    }
    let mut seen = HashSet::new();
    for name in names {
        check_name("name", name)?;
        if !seen.insert(name.as_str()) {
            return Err(invalid(format!("names repeats {name:?}")));
        }
    }
    Ok(())
}

/// The caller every RPC needs: a scope with a user id the owner columns hold.
pub fn caller(scope: &Option<Scope>) -> Result<&Scope, Status> {
    let scope = scope
        .as_ref()
        .ok_or_else(|| invalid("scope is required".into()))?;
    let user = scope.user_id.chars().count();
    if user == 0 || user > USER_MAX {
        return Err(invalid(format!(
            "scope.user_id holds {user} characters; it takes 1 to {USER_MAX}"
        )));
    }
    Ok(scope)
}

/// A write's caller: [`caller`], plus the project the row records.
pub fn writer(scope: &Option<Scope>) -> Result<&Scope, Status> {
    let scope = caller(scope)?;
    let project = scope.project_id.chars().count();
    if project == 0 || project > PROJECT_MAX {
        return Err(invalid(format!(
            "scope.project_id holds {project} characters; it takes 1 to {PROJECT_MAX}"
        )));
    }
    Ok(scope)
}

/// An idempotency key of at most 255 characters; empty takes no claim.
pub fn check_key(key: &str) -> Result<(), Status> {
    let chars = key.chars().count();
    if chars > KEY_MAX {
        return Err(invalid(format!(
            "the idempotency key holds {chars} characters; it takes at most {KEY_MAX}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_name_rule() {
        for ok in ["a", "0", "plan-audit", "a_b-c9", &"a".repeat(128)] {
            assert!(valid_name(ok), "{ok:?}");
        }
        for bad in [
            "",
            "-x",
            "_x",
            "Plan_Audit",
            "a b",
            "é",
            "a.b",
            &"a".repeat(129),
        ] {
            assert!(!valid_name(bad), "{bad:?}");
        }
    }

    #[test]
    fn purpose_counts_code_points_not_bytes() {
        assert!(check_purpose(&"é".repeat(512)).is_ok());
        assert!(check_purpose(&"é".repeat(513)).is_err());
        assert!(check_purpose("").is_err());
        assert!(check_purpose("a\nb").is_err());
    }

    #[test]
    fn the_filters_take_zero_as_every_value() {
        assert_eq!(check_kind_filter(0).expect("0"), None);
        assert_eq!(check_level_filter(0).expect("0"), None);
        assert_eq!(check_level_filter(1).expect("1"), Some(Level::System));
        assert!(check_level_filter(5).is_err());
        assert!(check_kind_filter(3).is_err());
        assert!(check_kind(0).is_err());
    }
}
