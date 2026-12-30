//! ADR-1616 on the sync path (seeds SD-AP2, criterion 18): a 1213 rolls the
//! whole transaction back, so the store runs it again from the sentinel lock,
//! at most 3 times, then answers `UNAVAILABLE`; a 1205 answers `UNAVAILABLE`
//! with no retry. A 1020 (`ER_CHECKREAD`, a locking read of a row that changed
//! after this transaction's snapshot) takes the same retry path as a 1213
//! since `yadgar-store` v0.9.3 (yaadgaar 1430).
//!
//! The engine raises the error itself, from a test trigger on the sync's
//! first row write (`SIGNAL ... MYSQL_ERRNO`), so the real error number
//! travels the driver, `classify` and `Retry`. A MyISAM counter, which no
//! rollback undoes, counts the attempts: each attempt takes the sentinel and
//! then reaches the trigger once.

mod support;

use support::*;
use tonic::Code;

/// Raise `errno` on the first `failing` row inserts into `agent_prompt`.
async fn fail_inserts(w: &World, errno: u32, failing: u32) {
    let state = if errno == 1213 { "40001" } else { "HY000" };
    for ddl in [
        "CREATE TABLE attempts (n INT NOT NULL) ENGINE=MyISAM".to_string(),
        "INSERT INTO attempts (n) VALUES (0)".to_string(),
        format!(
            "CREATE TRIGGER forced_error BEFORE INSERT ON agent_prompt FOR EACH ROW \
             BEGIN UPDATE attempts SET n = n + 1; \
             IF (SELECT n FROM attempts) <= {failing} THEN \
             SIGNAL SQLSTATE '{state}' SET MYSQL_ERRNO = {errno}, MESSAGE_TEXT = 'forced'; \
             END IF; END"
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&w.pool)
            .await
            .expect("fixture");
    }
}

/// Raise a 1213 on the `nth` row insert only, so an attempt that writes
/// earlier rows is partial when it fails.
async fn fail_nth_insert(w: &World, nth: u32) {
    for ddl in [
        "CREATE TABLE attempts (n INT NOT NULL) ENGINE=MyISAM".to_string(),
        "INSERT INTO attempts (n) VALUES (0)".to_string(),
        format!(
            "CREATE TRIGGER forced_error BEFORE INSERT ON agent_prompt FOR EACH ROW \
             BEGIN UPDATE attempts SET n = n + 1; \
             IF (SELECT n FROM attempts) = {nth} THEN \
             SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, MESSAGE_TEXT = 'forced'; \
             END IF; END"
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&w.pool)
            .await
            .expect("fixture");
    }
}

async fn attempts(w: &World) -> i32 {
    sqlx::query_scalar("SELECT n FROM attempts")
        .fetch_one(&w.pool)
        .await
        .expect("attempts")
}

fn one() -> Vec<yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::DeclaredAgentPrompt> {
    vec![p("governed/org/pattern/review", "c")]
}

#[tokio::test]
async fn a_1213_on_every_attempt_is_unavailable_after_3_restarts() {
    let w = World::fresh("agent_prompt_db_sync_1213_every").await;
    fail_inserts(&w, 1213, u32::MAX).await;
    let err = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect_err("every attempt deadlocks");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(attempts(&w).await, 4, "the first attempt and 3 restarts");
    assert_eq!(w.prompt_rows().await, 0, "nothing is written");
    assert_eq!(w.version_count().await, 0);
}

#[tokio::test]
async fn a_1213_on_the_first_attempt_only_converges() {
    let w = World::fresh("agent_prompt_db_sync_1213_first").await;
    fail_inserts(&w, 1213, 1).await;
    let r = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect("the restart converges");
    assert_eq!(counts(&r), (1, 0, 0, 0, 0, 1));
    assert_eq!(attempts(&w).await, 2);
    assert_eq!(w.prompt_rows().await, 1);
    assert_eq!(w.version_count().await, 1, "one version row, not two");
}

#[tokio::test]
async fn a_1205_is_unavailable_with_no_retry() {
    let w = World::fresh("agent_prompt_db_sync_1205").await;
    fail_inserts(&w, 1205, u32::MAX).await;
    let err = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect_err("lock wait timeout");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(attempts(&w).await, 1, "no retry");
    assert_eq!(w.prompt_rows().await, 0);
}

/// yaadgaar 1430: `yadgar-store` v0.9.3 folds 1020 into the deadlock retry.
/// At v0.9.1 `classify` answered `Internal` and the sync ran once.
#[tokio::test]
async fn a_1020_on_every_attempt_is_unavailable_after_3_restarts() {
    let w = World::fresh("agent_prompt_db_sync_1020_every").await;
    fail_inserts(&w, 1020, u32::MAX).await;
    let err = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect_err("every attempt hits a snapshot conflict");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(attempts(&w).await, 4, "the first attempt and 3 restarts");
    assert_eq!(w.prompt_rows().await, 0, "nothing is written");
}

#[tokio::test]
async fn a_1020_on_the_first_attempt_only_converges() {
    let w = World::fresh("agent_prompt_db_sync_1020_first").await;
    fail_inserts(&w, 1020, 1).await;
    let r = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect("the restart converges");
    assert_eq!(counts(&r), (1, 0, 0, 0, 0, 1));
    assert_eq!(attempts(&w).await, 2);
    assert_eq!(w.prompt_rows().await, 1);
}

/// Item 4 of yaadgar task 1412: a 1213 on the SECOND row of an attempt, after
/// the first row was written, rolls the first row back too. The restart then
/// writes both rows once: two rows, two version rows, and four insert attempts.
#[tokio::test]
async fn a_1213_on_the_second_row_rolls_back_the_first() {
    let w = World::fresh("agent_prompt_db_sync_1213_partial").await;
    fail_nth_insert(&w, 2).await;
    let both = vec![
        p("governed/org/pattern/one", "c"),
        p("governed/org/pattern/two", "c"),
    ];
    let r = w
        .sync(sync_req(GOVERNED, both, false))
        .await
        .expect("the restart converges");
    assert_eq!(counts(&r), (2, 0, 0, 0, 0, 2));
    assert_eq!(attempts(&w).await, 4, "row 1, row 2 (fails), row 1, row 2");
    assert_eq!(w.prompt_rows().await, 2);
    assert_eq!(
        w.version_count().await,
        2,
        "no version row of the lost attempt"
    );
}
