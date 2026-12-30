//! The read reach (the plan, The ladder 9), written new for this store: no
//! project axis (ADR-1685), so task-db's `Reach` is not copied.
//!
//! A live row is in reach when:
//!
//! - it is SYSTEM or ORG: everyone reads it;
//! - it is TEAM and its `team_id` is one of `Scope.team_ids`;
//! - it is USER and the caller owns it (D12's PRIVATE arm);
//! - ADR-0522's owner arm: it is a runtime row (`origin = ORIGIN_USER`),
//!   TEAM-visible, the caller owns it, and `owner_reads_own_record` resolves
//!   ON for its `team_id`. A seeded row is owned by `U0` (ADR-1623) and is
//!   TEAM-visible at level TEAM, so without the `origin` clause a scope whose
//!   user is `U0` would read every team's governed rows.
//!
//! A deleted row is in nobody's reach. `Meta.project_id` never filters.
//!
//! **THE SETTING IS RESOLVED BEFORE ANY CONNECTION IS TAKEN.** [`Reach::of`]
//! calls `setting::owner_reach`, so a read whose setting states no value is
//! refused `INVALID_ARGUMENT` and costs the pool nothing.

use sqlx::{MySql, QueryBuilder};
use tonic::Status;

use crate::pb::yadgar::common::v1::{Level, Origin, Scope, Visibility};
use crate::setting::{owner_reach, OwnerReach};

pub const SYSTEM: i8 = Level::System as i8;
pub const ORG: i8 = Level::Org as i8;
pub const TEAM: i8 = Level::Team as i8;
pub const USER: i8 = Level::User as i8;
/// `origin` of a STARTER row: level SYSTEM, but ranked below every other row
/// of its name, so it governs nothing (ADR-1618, seeds SD-AP2).
pub const STARTER: i8 = Origin::Starter as i8;
/// `origin` of a row the runtime API wrote: the only kind a user owns.
const RUNTIME: i8 = Origin::User as i8;
const TEAM_VISIBLE: i8 = Visibility::Team as i8;

/// What one caller can read.
pub struct Reach {
    user: String,
    teams: Vec<String>,
    owner: OwnerReach,
}

impl Reach {
    /// The reach of `scope`, refused when its `owner_reads_own_record` states
    /// no value (ADR-0522: the ENFORCING state).
    pub fn of(scope: &Scope) -> Result<Self, Status> {
        let owner = owner_reach(&scope.owner_reads_own_record)?;
        let mut teams = scope.team_ids.clone();
        teams.sort();
        teams.dedup();
        Ok(Self {
            user: scope.user_id.clone(),
            teams,
            owner,
        })
    }

    /// The caller's user id.
    pub fn user(&self) -> &str {
        &self.user
    }

    /// The caller's teams, sorted and distinct.
    pub fn teams(&self) -> &[String] {
        &self.teams
    }

    /// Push the predicate for rows of the table alias `t`, in parentheses.
    pub fn push(&self, qb: &mut QueryBuilder<MySql>, t: &str) {
        qb.push(format!(
            "({t}.deleted_at IS NULL AND ({t}.level IN ({SYSTEM}, {ORG})"
        ));
        if !self.teams.is_empty() {
            qb.push(format!(" OR ({t}.level = {TEAM} AND {t}.team_id IN "));
            push_list(qb, &self.teams);
            qb.push(")");
        }
        qb.push(format!(" OR ({t}.level = {USER} AND {t}.owner_user_id = "));
        qb.push_bind(self.user.clone());
        qb.push(")");
        self.push_owner_arm(qb, t);
        qb.push("))");
    }

    /// ADR-0522's arm, rendered from `OwnerReach` and from nothing else.
    fn push_owner_arm(&self, qb: &mut QueryBuilder<MySql>, t: &str) {
        if self.owner.reaches_nothing() {
            return;
        }
        qb.push(format!(
            " OR ({t}.origin = {RUNTIME} AND {t}.visibility = {TEAM_VISIBLE} AND {t}.owner_user_id = "
        ));
        qb.push_bind(self.user.clone());
        let exceptions = self.owner.exceptions();
        if !exceptions.is_empty() {
            if self.owner.default_on() {
                qb.push(format!(" AND {t}.team_id NOT IN "));
            } else {
                qb.push(format!(" AND {t}.team_id IN "));
            }
            push_list(qb, exceptions);
        }
        qb.push(")");
    }

    /// [`push_governed`] for this caller's teams.
    pub fn push_governed(&self, qb: &mut QueryBuilder<MySql>, g: &str) {
        push_governed(qb, g, &self.teams);
    }
}

/// Push "a governed row in reach holds this kind and name" for the alias `g`:
/// a live SYSTEM or ORG row, or a live TEAM row of one of `teams` (The ladder
/// 5 and 10; AO2). The kind and name clauses are the caller's. It needs no
/// setting: the owner arm is limited to runtime rows (`origin = ORIGIN_USER`),
/// so it never reaches a governed row, though `U0` owns every one (ADR-1623).
///
/// A STARTER row sits at level SYSTEM and is NOT governed: a USER row of its
/// name is an overlay, which a create admits and a listing does not mark
/// shadowed (seeds SD-AP2, ADR-1618).
pub fn push_governed(qb: &mut QueryBuilder<MySql>, g: &str, teams: &[String]) {
    qb.push(format!(
        "({g}.deleted_at IS NULL AND (({g}.level IN ({SYSTEM}, {ORG}) AND {g}.origin <> {STARTER})"
    ));
    if !teams.is_empty() {
        qb.push(format!(" OR ({g}.level = {TEAM} AND {g}.team_id IN "));
        push_list(qb, teams);
        qb.push(")");
    }
    qb.push("))");
}

/// `(?, ?, ...)` over a non-empty list.
pub fn push_list(qb: &mut QueryBuilder<MySql>, values: &[String]) {
    qb.push("(");
    let mut list = qb.separated(", ");
    for v in values {
        list.push_bind(v.clone());
    }
    qb.push(")");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::yadgar::common::v1::{InheritedSetting, SettingValue};

    fn scope(org: SettingValue, teams: &[&str]) -> Scope {
        Scope {
            user_id: "u1".into(),
            team_ids: teams.iter().map(|t| t.to_string()).collect(),
            owner_reads_own_record: Some(InheritedSetting {
                org_value: org as i32,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn sql(reach: &Reach) -> String {
        let mut qb = QueryBuilder::new("");
        reach.push(&mut qb, "a");
        qb.sql().as_str().to_string()
    }

    #[test]
    fn no_team_arm_without_teams_and_no_owner_arm_when_off() {
        let reach = Reach::of(&scope(SettingValue::Off, &[])).expect("stated");
        let text = sql(&reach);
        assert!(!text.contains("team_id IN"), "{text}");
        assert!(!text.contains("visibility"), "{text}");
    }

    #[test]
    fn the_owner_arm_renders_when_on() {
        let reach = Reach::of(&scope(SettingValue::On, &["t2", "t1", "t1"])).expect("stated");
        assert_eq!(reach.teams(), ["t1", "t2"]);
        let text = sql(&reach);
        assert!(
            text.contains("a.level = 3 AND a.team_id IN (?, ?)"),
            "{text}"
        );
        assert!(text.contains("a.visibility = 2"), "{text}");
        assert!(text.contains("a.origin = 1 AND a.visibility = 2"), "{text}");
    }

    #[test]
    fn an_unstated_setting_is_refused() {
        let mut bare = scope(SettingValue::On, &[]);
        bare.owner_reads_own_record = None;
        let err = Reach::of(&bare).err().expect("refused");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("owner_reads_own_record"));
    }
}
