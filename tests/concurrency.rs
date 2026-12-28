//! Two creates of one name (AP3): the unique key decides, with no locking
//! read, and the loser answers `ALREADY_EXISTS` naming the winner.

mod support;

use std::time::Duration;

use sqlx::Connection as _;
use support::*;
use tonic::Code;

#[tokio::test]
async fn two_racing_creates_one_succeeds_one_already_exists() {
    let w = World::fresh("agent_prompt_db_concurrency_race").await;
    for round in 0..10 {
        let name = format!("race-{round}");
        let (a, b) = tokio::join!(
            w.create(create_req(PATTERN, &name, "a")),
            w.create(create_req(PATTERN, &name, "b")),
        );
        let (won, lost) = match (a, b) {
            (Ok(m), Err(e)) | (Err(e), Ok(m)) => (m, e),
            other => panic!("round {round}: exactly one create succeeds: {other:?}"),
        };
        assert_eq!(lost.code(), Code::AlreadyExists, "round {round}: {lost:?}");
        assert!(lost.message().contains(&won.id), "{}", lost.message());
    }
    assert_eq!(w.prompt_rows().await, 10);
}

/// The interleaving the race above may or may not hit, forced: another
/// connection holds an uncommitted row of the name while the create runs,
/// then commits. The create waits on the unique key and then names that row,
/// in ONE attempt. A MyISAM counter (not rolled back) behind a trigger on the
/// claim table counts the attempts: the claim is each attempt's first
/// statement.
///
/// The count is what makes this test discriminate READ COMMITTED (ADR-1852).
/// Under REPEATABLE READ the naming `SELECT` reads the old snapshot and finds
/// no row, so the attempt ends in `Fail::Rerun`, and the second attempt names
/// the winner: the same answer, from 2 attempts. Measured on MariaDB 11.8.9.
#[tokio::test]
async fn a_create_behind_an_uncommitted_row_names_it_once_committed() {
    let w = World::fresh("agent_prompt_db_concurrency_forced").await;
    for ddl in [
        "CREATE TABLE attempts (n INT NOT NULL) ENGINE=MyISAM",
        "INSERT INTO attempts (n) VALUES (0)",
        "CREATE TRIGGER count_attempts BEFORE INSERT ON agent_prompt_write FOR EACH ROW \
         UPDATE attempts SET n = n + 1",
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&w.pool)
            .await
            .expect("fixture");
    }
    let mut other = sqlx::MySqlConnection::connect(&format!(
        "{}/agent_prompt_db_concurrency_forced",
        base_dsn()
    ))
    .await
    .expect("second connection");
    let mut tx = other.begin().await.expect("begin");
    let id = "yadgar:agent-prompt:00000000-0000-7000-8000-00000000f00d";
    sqlx::query(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, team_id, visibility, \
         created_by, updated_by, level, owner_key, kind, name, purpose, content, \
         content_bytes, content_sha256) \
         VALUES (?, 'acme/a', 'u1', '', 1, 'u1', 'u1', 4, 'u1', 1, 'held', 'p', 'c', 1, \
         UNHEX(SHA2('c', 256)))",
    )
    .bind(id)
    .execute(&mut *tx)
    .await
    .expect("uncommitted insert");

    let create = w.create(create_req(PATTERN, "held", "mine"));
    let commit = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tx.commit().await.expect("commit");
    };
    let (answer, ()) = tokio::join!(create, commit);
    let err = answer.expect_err("the committed row holds the name");
    assert_eq!(err.code(), Code::AlreadyExists, "{err:?}");
    assert!(err.message().contains(id), "{}", err.message());
    assert_eq!(w.prompt_rows().await, 1);
    let n: i32 = sqlx::query_scalar("SELECT n FROM attempts")
        .fetch_one(&w.pool)
        .await
        .expect("count");
    assert_eq!(n, 1, "the create named the winner in its first attempt");
}

/// A second connection to the test database `name`.
async fn connect(name: &str) -> sqlx::MySqlConnection {
    sqlx::MySqlConnection::connect(&format!("{}/{name}", base_dsn()))
        .await
        .expect("second connection")
}

/// AP4 criterion 11, first half: two updates at one `expect_version`, exactly
/// one succeeds and the other answers `FAILED_PRECONDITION`.
#[tokio::test]
async fn two_racing_updates_one_succeeds_one_failed_precondition() {
    let w = World::fresh("agent_prompt_db_concurrency_updates").await;
    for round in 0..10 {
        let made = w
            .create(create_req(PATTERN, &format!("upd-{round}"), "c1"))
            .await
            .expect("create");
        let (a, b) = tokio::join!(
            w.update(update_req(&made.id, 1, "a")),
            w.update(update_req(&made.id, 1, "b")),
        );
        let (won, lost) = match (a, b) {
            (Ok(m), Err(e)) | (Err(e), Ok(m)) => (m, e),
            other => panic!("round {round}: exactly one update succeeds: {other:?}"),
        };
        assert_eq!(won.version, 2);
        assert_eq!(
            lost.code(),
            Code::FailedPrecondition,
            "round {round}: {lost:?}"
        );
        assert_eq!(w.version_rows(&made.id).await.len(), 2);
    }
}

/// The interleaving the race above may or may not hit, forced (ADR-1852):
/// another connection holds an uncommitted version bump of the row while the
/// update runs, then commits. The CAS waits on the row lock, then reads the
/// committed version and matches zero rows. A plain read of the row before the
/// CAS at REPEATABLE READ fails this test (error 1020, `INTERNAL`): the lock
/// must come first.
#[tokio::test]
async fn an_update_behind_an_uncommitted_bump_is_refused_once_committed() {
    let name = "agent_prompt_db_concurrency_upd_forced";
    let w = World::fresh(name).await;
    let made = w
        .create(create_req(PATTERN, "held", "c1"))
        .await
        .expect("create");
    for (round, write) in ["update", "delete"].into_iter().enumerate() {
        let version = 1 + round as u64;
        let mut other = connect(name).await;
        let mut tx = other.begin().await.expect("begin");
        sqlx::query("UPDATE agent_prompt SET version = version + 1 WHERE id = ?")
            .bind(&made.id)
            .execute(&mut *tx)
            .await
            .expect("uncommitted bump");
        let call = async {
            match write {
                "update" => w
                    .update(update_req(&made.id, version, "mine"))
                    .await
                    .map(|_| ()),
                _ => w.delete(delete_req(&made.id, version)).await,
            }
        };
        let commit = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            tx.commit().await.expect("commit");
        };
        let (answer, ()) = tokio::join!(call, commit);
        let err = answer.expect_err("the committed bump moved the version");
        assert_eq!(err.code(), Code::FailedPrecondition, "{write}: {err:?}");
        let (now, content, _, gone) = w.row(&made.id).await;
        assert_eq!((now, content.as_str(), gone), (version + 1, "c1", false));
    }
    assert_eq!(w.version_rows(&made.id).await.len(), 1);
}

/// A real lock-cycle deadlock (MariaDB error 1213) on the first attempt: the
/// update runs again and succeeds (ADR-1616). The other transaction is made
/// heavier, so the engine picks the update as the victim; its own statement
/// then succeeds, which proves the update was the one rolled back. The
/// engine's `Innodb_deadlocks` count proves a cycle happened at all.
#[tokio::test]
async fn a_real_deadlock_is_retried_and_the_update_succeeds() {
    let name = "agent_prompt_db_concurrency_deadlock";
    let w = World::fresh(name).await;
    let made = w
        .create(create_req(PATTERN, "cycle", "c1"))
        .await
        .expect("create");
    sqlx::query("CREATE TABLE ballast (n INT PRIMARY KEY) ENGINE=InnoDB")
        .execute(&w.pool)
        .await
        .expect("ballast table");

    let before = deadlocks(&w).await;
    let mut other = connect(name).await;
    let mut tx = other.begin().await.expect("begin");
    sqlx::query("INSERT INTO ballast (n) SELECT seq FROM seq_1_to_500")
        .execute(&mut *tx)
        .await
        .expect("weight");
    // The version row the update will insert at version 2.
    sqlx::query(
        "INSERT INTO agent_prompt_version (prompt_id, version, purpose, content, \
         content_bytes, content_sha256, composes, updated_by) \
         VALUES (?, 2, 'p', 'x', 1, UNHEX(SHA2('x', 256)), '[]', 'other')",
    )
    .bind(&made.id)
    .execute(&mut *tx)
    .await
    .expect("hold version 2");

    let update = w.update(update_req(&made.id, 1, "c2"));
    let cycle = async {
        // By now the update holds the row lock and waits on version 2.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let closed = sqlx::query("UPDATE agent_prompt SET purpose = purpose WHERE id = ?")
            .bind(&made.id)
            .execute(&mut *tx)
            .await;
        tx.rollback().await.expect("rollback");
        closed
    };
    let (answer, closed) = tokio::join!(update, cycle);
    closed.expect("the heavier transaction survives the cycle");
    let meta = answer.expect("the retried update succeeds");
    assert!(deadlocks(&w).await > before, "the engine detected a cycle");
    assert_eq!(meta.version, 2);
    assert_eq!(
        w.version_rows(&made.id).await,
        vec![(1, "c1".to_string()), (2, "c2".to_string())]
    );
}

/// AP4 criterion 11, second half: a deadlock on EVERY attempt answers
/// `UNAVAILABLE` after 4 attempts (ADR-1616). The engine raises error 1213
/// itself, from a test trigger (`SIGNAL ... MYSQL_ERRNO = 1213`), so the real
/// error number travels the driver, `classify`, `Fail::Deadlock` and `Retry`.
/// It is not a lock cycle: a cycle cannot be made to repeat on every attempt.
/// A MyISAM counter counts the attempts: it is not rolled back.
#[tokio::test]
async fn a_deadlock_on_every_attempt_is_unavailable_after_4_attempts() {
    let w = World::fresh("agent_prompt_db_concurrency_every").await;
    let made = w
        .create(create_req(PATTERN, "doomed", "c1"))
        .await
        .expect("create");
    for ddl in [
        "CREATE TABLE attempts (n INT NOT NULL) ENGINE=MyISAM",
        "INSERT INTO attempts (n) VALUES (0)",
        "CREATE TRIGGER forced_deadlock BEFORE UPDATE ON agent_prompt FOR EACH ROW \
         BEGIN UPDATE attempts SET n = n + 1; \
         SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, MESSAGE_TEXT = 'forced deadlock'; END",
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&w.pool)
            .await
            .expect("fixture");
    }
    let err = w
        .update(update_req(&made.id, 1, "c2"))
        .await
        .expect_err("every attempt deadlocks");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    let n: i32 = sqlx::query_scalar("SELECT n FROM attempts")
        .fetch_one(&w.pool)
        .await
        .expect("count");
    assert_eq!(n, 4, "one attempt and 3 retries");
    assert_eq!(w.row(&made.id).await.0, 1);
}

/// The engine's count of detected deadlocks.
async fn deadlocks(w: &World) -> u64 {
    use sqlx::Row as _;
    let row = sqlx::query("SHOW GLOBAL STATUS LIKE 'Innodb_deadlocks'")
        .fetch_one(&w.pool)
        .await
        .expect("status");
    let value: String = row.try_get(1).expect("value");
    value.parse().expect("a count")
}

/// Fixture for the create re-run tests: the engine itself answers error 1062
/// (`SIGNAL ... MYSQL_ERRNO = 1062`) for the first `refusals` inserts into
/// `agent_prompt`, while no row holds the name. That is the state of a holder
/// deleted between the refusal and the read that names it: the create sees a
/// duplicate it cannot name, so the attempt ends in `Fail::Rerun`. The real
/// window cannot be hit from SQL: the 1062 leaves a shared lock on the
/// holder's key entry, so a delete waits until the create's attempt ends. A
/// MyISAM counter (not rolled back) counts the attempts.
async fn refuse_inserts(w: &World, refusals: u32) {
    for ddl in [
        "CREATE TABLE attempts (n INT NOT NULL) ENGINE=MyISAM".to_string(),
        "INSERT INTO attempts (n) VALUES (0)".to_string(),
        format!(
            "CREATE TRIGGER forced_duplicate BEFORE INSERT ON agent_prompt FOR EACH ROW \
             BEGIN UPDATE attempts SET n = n + 1; \
             IF (SELECT n FROM attempts) <= {refusals} THEN \
             SIGNAL SQLSTATE '23000' SET MYSQL_ERRNO = 1062, MESSAGE_TEXT = 'forced duplicate'; \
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
        .expect("count")
}

/// A 1062 whose holder is gone by the naming read runs the create again
/// (`Fail::Rerun`): the second attempt inserts the row. Two attempts, one row,
/// and the caller sees a plain success.
#[tokio::test]
async fn a_create_whose_holder_vanished_runs_again_and_succeeds() {
    let w = World::fresh("agent_prompt_db_concurrency_rerun").await;
    refuse_inserts(&w, 1).await;
    let made = w
        .create(create_req(PATTERN, "released", "c1"))
        .await
        .expect("the re-run creates the row");
    assert_eq!(w.prompt_rows().await, 1);
    assert_eq!(w.row(&made.id).await.0, 1);
    assert_eq!(attempts(&w).await, 2, "one refused attempt and one re-run");
}

/// The re-run shares the deadlock budget: a vanished holder on EVERY attempt
/// answers `UNAVAILABLE` after 4 attempts, with the re-run text and not the
/// lock-contention one, and no row is left behind.
#[tokio::test]
async fn a_create_whose_holder_vanishes_every_attempt_is_unavailable() {
    let w = World::fresh("agent_prompt_db_concurrency_rerun_spent").await;
    refuse_inserts(&w, 100).await;
    let err = w
        .create(create_req(PATTERN, "released", "c1"))
        .await
        .expect_err("every attempt is refused");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(err.message(), yadgar_agent_prompt_db::status::RERUN_SPENT);
    assert_eq!(attempts(&w).await, 4, "one attempt and 3 re-runs");
    assert_eq!(w.prompt_rows().await, 0);
}
