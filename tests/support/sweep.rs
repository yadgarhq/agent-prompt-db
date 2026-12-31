//! The AP8 fixtures: tombstoned prompts with their version rows, inserted by
//! SQL at a stated age, and the counts the sweep suites read.
//!
//! An age is relative to the engine's `NOW()`, the clock the sweep's cutoff is
//! read from. Bulk version rows come from MariaDB's `seq_1_to_<n>` table (the
//! Sequence engine), so 2,500 rows are one statement.

use sqlx::{MySqlPool, Row as _};

use super::World;

/// A USER prompt of owner `u-<tag>` with `versions` version rows (1 to
/// `versions`), soft-deleted `age_seconds` before `NOW()` when `age_seconds`
/// is `Some`, live when it is `None`. Its content is `<tag>-content`, so a log
/// suite can look for it. Returns its id.
pub async fn seed_prompt(
    pool: &MySqlPool,
    tag: &str,
    versions: u32,
    age_seconds: Option<i64>,
) -> String {
    let id = format!("yadgar:agent-prompt:{tag}");
    let owner = format!("u-{tag}");
    let content = format!("{tag}-content");
    sqlx::query(
        "INSERT INTO agent_prompt (id, version, project_id, owner_user_id, visibility, \
         created_by, updated_by, level, owner_key, kind, name, purpose, content, \
         content_bytes, content_sha256, deleted_at) \
         VALUES (?, ?, 'acme/sweep', ?, 1, ?, ?, 4, ?, 1, ?, 'swept', ?, ?, \
         UNHEX(SHA2(?, 256)), IF(? IS NULL, NULL, NOW() - INTERVAL ? SECOND))",
    )
    .bind(&id)
    .bind(u64::from(versions.max(1)))
    .bind(&owner)
    .bind(&owner)
    .bind(&owner)
    .bind(&owner)
    .bind(format!("{tag}-name"))
    .bind(&content)
    .bind(content.len() as u32)
    .bind(&content)
    .bind(age_seconds)
    .bind(age_seconds)
    .execute(pool)
    .await
    .expect("seed prompt");
    seed_versions(pool, &id, versions).await;
    id
}

/// Version rows 1 to `n` of `id`, each holding `<id>-v<i>`.
pub async fn seed_versions(pool: &MySqlPool, id: &str, n: u32) {
    if n == 0 {
        return;
    }
    // AUDIT: `n` is a number; the table name is built from it and nothing else.
    let sql = format!(
        "INSERT INTO agent_prompt_version (prompt_id, version, purpose, content, \
         content_bytes, content_sha256, updated_by) \
         SELECT ?, seq, 'swept', CONCAT(?, '-v', seq), LENGTH(CONCAT(?, '-v', seq)), \
                UNHEX(SHA2(CONCAT(?, '-v', seq), 256)), 'u-sweep' \
           FROM seq_1_to_{n}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .bind(id)
        .bind(id)
        .bind(id)
        .execute(pool)
        .await
        .expect("seed versions");
}

/// Move one prompt's `deleted_at` to `age_seconds` before `NOW()`.
pub async fn age_prompt(pool: &MySqlPool, id: &str, age_seconds: i64) {
    let done =
        sqlx::query("UPDATE agent_prompt SET deleted_at = NOW() - INTERVAL ? SECOND WHERE id = ?")
            .bind(age_seconds)
            .bind(id)
            .execute(pool)
            .await
            .expect("age prompt");
    assert_eq!(done.rows_affected(), 1, "{id} was aged");
}

/// Whether a prompt row with this id exists, live or not.
pub async fn prompt_exists(pool: &MySqlPool, id: &str) -> bool {
    sqlx::query("SELECT 1 FROM agent_prompt WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .expect("exists")
        .is_some()
}

/// Version rows of one prompt.
pub async fn version_count(pool: &MySqlPool, id: &str) -> i64 {
    sqlx::query("SELECT COUNT(*) AS n FROM agent_prompt_version WHERE prompt_id = ?")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("count versions")
        .get("n")
}

/// Version rows whose prompt row is gone. The erase order makes this 0 after
/// every committed batch.
pub async fn orphan_versions(pool: &MySqlPool) -> i64 {
    sqlx::query(
        "SELECT COUNT(*) AS n FROM agent_prompt_version v \
          WHERE NOT EXISTS (SELECT 1 FROM agent_prompt p WHERE p.id = v.prompt_id)",
    )
    .fetch_one(pool)
    .await
    .expect("count orphans")
    .get("n")
}

/// Every row in both tables: `(prompts, versions)`.
pub async fn table_rows(pool: &MySqlPool) -> (i64, i64) {
    let row = sqlx::query(
        "SELECT (SELECT COUNT(*) FROM agent_prompt) AS p, \
                (SELECT COUNT(*) FROM agent_prompt_version) AS v",
    )
    .fetch_one(pool)
    .await
    .expect("count rows");
    (row.get("p"), row.get("v"))
}

impl World {
    /// A fresh store behind a pool of `size` connections, for the race suites.
    pub async fn with_pool_size(name: &str, size: u32) -> Self {
        let migrated = Self::fresh(name).await;
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(size)
            .connect_with((*migrated.pool.connect_options()).clone())
            .await
            .expect("pool");
        migrated.pool.close().await;
        Self {
            db: yadgar_agent_prompt_db::service::AgentPromptDb::new(pool.clone()),
            pool,
            applied: migrated.applied,
        }
    }

    /// The same store behind a pool whose every connection reads `NOW()` as
    /// the fixed epoch second `at` (`SET timestamp`): the injected clock. The
    /// sweep reads its cutoff from that clock, and a row aged through this
    /// pool sits at an exact distance from the cutoff.
    pub async fn frozen_pool(&self, at: i64) -> MySqlPool {
        sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(2)
            .after_connect(move |conn, _| {
                Box::pin(async move {
                    sqlx::query("SET timestamp = ?")
                        .bind(at)
                        .execute(conn)
                        .await
                        .map(|_| ())
                })
            })
            .connect_with((*self.pool.connect_options()).clone())
            .await
            .expect("frozen pool")
    }
}

/// Lock requests now waiting on a table of database `db`, read from
/// `SHOW ENGINE INNODB STATUS`: how a race suite sees that one side is
/// blocked on a lock the other holds. (`information_schema.INNODB_TRX` was
/// measured missing a waiting transaction on MariaDB 11.8, so it is not used.)
pub async fn lock_waits(pool: &MySqlPool, db: &str) -> i64 {
    let row = sqlx::query("SHOW ENGINE INNODB STATUS")
        .fetch_one(pool)
        .await
        .expect("innodb status");
    let status: String = row.try_get("Status").expect("status text");
    let table = format!("of table `{db}`.");
    // The TRANSACTIONS section only: LATEST DETECTED DEADLOCK, above it,
    // keeps the lines of a deadlock already broken.
    let live = status.split("\nTRANSACTIONS\n").nth(1).unwrap_or("");
    live.lines()
        .filter(|l| l.contains(&table) && l.ends_with(" waiting"))
        .count() as i64
}

/// Poll [`lock_waits`] until it reaches `n`, for at most 10 s. Answers
/// whether it did.
pub async fn await_lock_waits(pool: &MySqlPool, db: &str, n: i64) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if lock_waits(pool, db).await >= n {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

/// Run `sql` (a locking read ending in `NOWAIT`, binding `id`) in its own
/// transaction on a fresh connection, then roll back. `None` when the lock
/// was granted, the MariaDB error number when it was refused.
pub async fn probe_nowait(pool: &MySqlPool, sql: &'static str, id: &str) -> Option<u16> {
    let mut tx = pool.begin().await.expect("begin the probe");
    let got = sqlx::query(sql).bind(id).fetch_optional(&mut *tx).await;
    let _ = tx.rollback().await;
    match got {
        Ok(_) => None,
        Err(e) => Some(
            e.as_database_error()
                .and_then(|d| d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .map(|d| d.number())
                .unwrap_or_else(|| panic!("the probe failed outside the engine: {e}")),
        ),
    }
}

/// `Innodb_deadlocks`, the engine's count of deadlocks it broke.
pub async fn deadlocks(pool: &MySqlPool) -> u64 {
    let row = sqlx::query("SHOW GLOBAL STATUS LIKE 'Innodb_deadlocks'")
        .fetch_one(pool)
        .await
        .expect("Innodb_deadlocks");
    let value: String = row.try_get(1).expect("value");
    value.parse().expect("a count")
}
