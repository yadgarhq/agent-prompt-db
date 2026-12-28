//! How an engine error becomes a status, and how a transaction that lost a
//! deadlock runs again (ADR-1616).
//!
//! **ADR-1616, AS `yadgar-store` CLASSIFIES IT.** On MariaDB error 1213 the
//! whole transaction runs again, up to `DEADLOCK_RETRIES` (3) times inside the
//! caller's deadline, then the call answers `UNAVAILABLE`. On error 1205 it
//! answers `UNAVAILABLE` at once. `yadgar_store::sqlstate::classify` matches
//! the error number, so this crate does not restate either number. (tag-db and
//! task-db still answer `ABORTED` for both; this store follows the ruling.)

use tonic::Status;
use yadgar_dial::{Deadline, DEADLINE_MARGIN};
use yadgar_store::idem::IdemError;
use yadgar_store::sqlstate::{classify, Contention, DEADLOCK_RETRIES};

/// The one text every engine error carries on the wire. An engine message
/// names tables, columns and sometimes values, so it is logged, not returned.
pub const STORAGE_ERROR: &str = "storage error";

/// The `UNAVAILABLE` text of a spent [`Fail::Rerun`] budget. A create whose
/// name was released between its 1062 and the read that names the holder is
/// not lock contention, so it does not say so.
pub const RERUN_SPENT: &str = "the prompt name kept changing during the call — retry";

/// An engine error as a status.
///
/// - `PoolTimedOut`: every connection was busy, `UNAVAILABLE`.
/// - 1213 or 1205 outside a retry loop: `UNAVAILABLE` (ADR-1616).
/// - Anything else: an opaque `INTERNAL`.
pub fn internal(e: sqlx::Error) -> Status {
    if matches!(e, sqlx::Error::PoolTimedOut) {
        tracing::warn!(error = %e, "agent-prompt-db pool exhausted; the caller may retry");
        return Status::unavailable("no connection was free in time — retry");
    }
    if classify(&e).is_some() {
        return contended(&e);
    }
    tracing::error!(error = %e, "agent-prompt-db engine error");
    Status::internal(STORAGE_ERROR)
}

fn contended(e: &dyn std::fmt::Display) -> Status {
    tracing::warn!(error = %e, "agent-prompt-db lock contention; the caller may retry");
    Status::unavailable("the store is under lock contention — retry")
}

/// Why one attempt of a transaction ended.
#[derive(Debug)]
pub enum Fail {
    /// MariaDB 1213: the engine rolled the transaction back; it may run again.
    Deadlock(sqlx::Error),
    /// The call's answer.
    Answer(Status),
    /// The attempt saw a state that a fresh transaction resolves, with no
    /// engine error: a create's 1062 whose holder was deleted before the read
    /// that names it (`crate::write`). It runs again under the same budget.
    Rerun(&'static str),
}

impl From<sqlx::Error> for Fail {
    fn from(e: sqlx::Error) -> Self {
        match classify(&e) {
            Some(Contention::Deadlock) => Fail::Deadlock(e),
            _ => Fail::Answer(internal(e)),
        }
    }
}

impl From<Status> for Fail {
    fn from(s: Status) -> Self {
        Fail::Answer(s)
    }
}

impl From<IdemError> for Fail {
    fn from(e: IdemError) -> Self {
        match e {
            IdemError::Database(e) => e.into(),
            IdemError::InvalidTable(t) => {
                tracing::error!(table = %t, "agent-prompt-db claim table name refused");
                Fail::Answer(Status::internal(STORAGE_ERROR))
            }
        }
    }
}

/// The deadlock retry budget of one call.
#[derive(Debug)]
pub struct Retry {
    deadline: Deadline,
    retries: u32,
}

impl Retry {
    pub fn new(deadline: Deadline) -> Self {
        Self {
            deadline,
            retries: 0,
        }
    }

    /// The retries taken so far.
    pub fn taken(&self) -> u32 {
        self.retries
    }

    /// The attempt just failed with `e`: a deadlock, or a [`Fail::Rerun`].
    /// `Ok` means run the transaction again. `Err` is the call's answer,
    /// `UNAVAILABLE`: the budget is spent, or the caller has no time left for
    /// another attempt.
    pub fn again(&mut self, e: &dyn std::fmt::Display) -> Result<(), Status> {
        self.step(|| contended(e))
    }

    /// As [`Retry::again`] for a [`Fail::Rerun`]: a spent budget answers
    /// `UNAVAILABLE` with [`RERUN_SPENT`], and `why` is logged, not returned.
    fn rerun(&mut self, why: &str) -> Result<(), Status> {
        self.step(|| {
            tracing::warn!(
                why,
                "agent-prompt-db create re-run budget spent; the caller may retry"
            );
            Status::unavailable(RERUN_SPENT)
        })
    }

    fn step(&mut self, spent: impl FnOnce() -> Status) -> Result<(), Status> {
        let short = self
            .deadline
            .remaining()
            .is_some_and(|left| left <= DEADLINE_MARGIN);
        if self.retries >= DEADLOCK_RETRIES || short {
            return Err(spent());
        }
        self.retries += 1;
        tracing::info!(
            retries = self.retries,
            "agent-prompt-db transaction deadlocked; running it again"
        );
        Ok(())
    }

    /// One [`Fail`] of an attempt: `Ok` runs the transaction again, `Err` is
    /// the call's answer.
    pub fn after(&mut self, fail: Fail) -> Result<(), Status> {
        match fail {
            Fail::Answer(status) => Err(status),
            Fail::Deadlock(e) => self.again(&e),
            Fail::Rerun(why) => self.rerun(why),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn stand_in() -> sqlx::Error {
        sqlx::Error::Protocol("a stand-in for error 1213".into())
    }

    #[test]
    fn three_retries_then_unavailable() {
        let mut retry = Retry::new(Deadline::none());
        for n in 1..=DEADLOCK_RETRIES {
            retry.again(&stand_in()).expect("a retry is left");
            assert_eq!(retry.taken(), n);
        }
        let err = retry.again(&stand_in()).expect_err("the budget is spent");
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert_eq!(retry.taken(), DEADLOCK_RETRIES);
    }

    #[test]
    fn under_the_margin_it_gives_up_at_once() {
        let mut retry = Retry::new(Deadline::after(DEADLINE_MARGIN / 2));
        let err = retry.again(&stand_in()).expect_err("no time left");
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert_eq!(retry.taken(), 0);
    }

    #[test]
    fn a_rerun_shares_the_deadlock_budget() {
        let mut retry = Retry::new(Deadline::none());
        retry
            .after(Fail::Rerun("released"))
            .expect("a retry is left");
        retry
            .after(Fail::Deadlock(stand_in()))
            .expect("a retry is left");
        retry
            .after(Fail::Rerun("released"))
            .expect("a retry is left");
        let err = retry.after(Fail::Rerun("released")).expect_err("spent");
        assert_eq!(err.code(), tonic::Code::Unavailable);
        let answer = retry
            .after(Fail::Answer(Status::not_found("x")))
            .expect_err("an answer is returned");
        assert_eq!(answer.code(), tonic::Code::NotFound);
    }

    #[test]
    fn a_spent_rerun_budget_is_not_called_lock_contention() {
        let mut retry = Retry::new(Deadline::none());
        for _ in 0..DEADLOCK_RETRIES {
            retry
                .after(Fail::Rerun("released"))
                .expect("a retry is left");
        }
        let err = retry.after(Fail::Rerun("released")).expect_err("spent");
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert_eq!(err.message(), RERUN_SPENT);
        assert!(!err.message().contains("lock contention"));
        // A spent deadlock budget keeps its own text.
        let mut retry = Retry::new(Deadline::none());
        for _ in 0..DEADLOCK_RETRIES {
            retry
                .after(Fail::Deadlock(stand_in()))
                .expect("a retry is left");
        }
        let err = retry.after(Fail::Deadlock(stand_in())).expect_err("spent");
        assert_eq!(err.message(), "the store is under lock contention — retry");
    }

    #[test]
    fn a_caller_with_time_to_spare_is_retried() {
        let mut retry = Retry::new(Deadline::after(Duration::from_secs(10)));
        retry.again(&stand_in()).expect("ten seconds left");
    }

    #[test]
    fn a_pool_timeout_is_unavailable_and_anything_else_internal() {
        assert_eq!(
            internal(sqlx::Error::PoolTimedOut).code(),
            tonic::Code::Unavailable
        );
        let status = internal(sqlx::Error::RowNotFound);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), STORAGE_ERROR);
    }
}
