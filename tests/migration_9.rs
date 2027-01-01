//! Migration 9: `agent_prompt.seed_key` compares byte for byte (yaadgaar
//! #1494, ADR-1808; the same class as task-db's migration 12, project-db's
//! migration 10, iam-db's migration 24 and block-db's migration 11).
//!
//! Migration 4 put `seed_key` on `utf8mb4_bin`, which is PAD SPACE in MariaDB:
//! `'system/pattern/x '` equals `'system/pattern/x'`, so
//! `uq_agent_prompt_seed_key` refused the second as a duplicate of the first,
//! and `WHERE seed_key = 'system/pattern/x '` found the `system/pattern/x` row.
//! ADR-1808 allows `utf8mb4_bin` only where a CHECK forbids spaces; the sync's
//! grammar is application code, not a CHECK.
//!
//! The shape test reads `information_schema`, so it also proves that type,
//! nullability and default survived the MODIFY. The upgrade tests build at 8,
//! write rows, and run the ordinary `apply` over them.

mod support;

use sqlx::{Connection, MySqlPool};
use support::*;
use tonic::Code;
use yadgar_agent_prompt_db::schema;
use yadgar_store::migrate::{MigrationError, MigrationSet};

/// The migration this file tests, and the head of the set.
const HEAD: u64 = 9;

/// Every character column of the four tables, `(table, column)`. Each is
/// `utf8mb4_nopad_bin` but those in [`KEPT`]: the table default since
/// migration 1 for all but `seed_key`, which migration 9 moves. `purpose` and
/// `content` are text no query compares; they carry the table default and
/// nothing depends on it.
const CHARACTER_COLUMNS: [(&str, &str); 22] = [
    ("agent_prompt", "composes"),
    ("agent_prompt", "content"),
    ("agent_prompt", "created_by"),
    ("agent_prompt", "id"),
    ("agent_prompt", "live_name"),
    ("agent_prompt", "name"),
    ("agent_prompt", "owner_key"),
    ("agent_prompt", "owner_user_id"),
    ("agent_prompt", "project_id"),
    ("agent_prompt", "purpose"),
    ("agent_prompt", "seed_key"),
    ("agent_prompt", "team_id"),
    ("agent_prompt", "updated_by"),
    ("agent_prompt_version", "composes"),
    ("agent_prompt_version", "content"),
    ("agent_prompt_version", "prompt_id"),
    ("agent_prompt_version", "purpose"),
    ("agent_prompt_version", "updated_by"),
    ("agent_prompt_write", "idem_key"),
    ("agent_prompt_write", "project_id"),
    ("agent_prompt_write", "rpc"),
    ("agent_prompt_write", "user_id"),
];

/// A character column that stays off `utf8mb4_nopad_bin`, and why: `composes`
/// is declared `JSON`, which MariaDB stores as `LONGTEXT` with `utf8mb4_bin`
/// and a `json_valid` CHECK. It is a JSON document this store writes and reads
/// back whole; no SQL compares it, and a MODIFY would drop its JSON CHECK.
const KEPT: [(&str, &str); 2] = [
    ("agent_prompt", "composes"),
    ("agent_prompt_version", "composes"),
];

async fn count(pool: &MySqlPool, sql: &str) -> i64 {
    // AUDIT: `sql` is a literal in this file.
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_string()))
        .fetch_one(pool)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A SYSTEM pattern (level 1, origin 4, kind 1) named `name` with `seed_key`,
/// by SQL: the sync admits no key with a space, and the point is what the
/// ENGINE compares.
async fn insert_seeded(
    pool: &MySqlPool,
    id: &str,
    name: &str,
    seed_key: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, visibility, created_by, \
         updated_by, level, origin, seed_key, owner_key, kind, name, purpose, content, \
         content_bytes, content_sha256) VALUES (?, '', ?, 3, ?, ?, 1, 4, ?, '', 1, ?, \
         'p', 'c', 1, UNHEX(SHA2('c', 256)))",
    )
    .bind(id)
    .bind(U0)
    .bind(U0)
    .bind(U0)
    .bind(seed_key)
    .bind(name)
    .execute(pool)
    .await
    .map(|_| ())
}

// ------------------------------------------------------------- behaviour

/// `system/pattern/x` and `system/pattern/x ` are two seed keys: both rows are
/// stored, and a lookup of one finds only itself. Under PAD SPACE the second
/// insert was a duplicate of the first (1062).
#[tokio::test]
async fn seed_keys_differing_by_a_trailing_space_are_distinct() {
    let w = World::fresh("agent_prompt_db_m9_space").await;
    insert_seeded(&w.pool, "yadgar:agent-prompt:x", "x", "system/pattern/x")
        .await
        .expect("system/pattern/x");
    insert_seeded(&w.pool, "yadgar:agent-prompt:xs", "xs", "system/pattern/x ")
        .await
        .expect("a trailing space is another key");
    for (key, id) in [
        ("system/pattern/x", "yadgar:agent-prompt:x"),
        ("system/pattern/x ", "yadgar:agent-prompt:xs"),
    ] {
        let found: Vec<String> =
            sqlx::query_scalar("SELECT id FROM agent_prompt WHERE seed_key = ?")
                .bind(key)
                .fetch_all(&w.pool)
                .await
                .expect("lookup");
        assert_eq!(found, [id], "{key:?}");
    }
}

/// An exact duplicate is still refused: the unique key stands.
#[tokio::test]
async fn an_exact_duplicate_seed_key_is_still_refused() {
    let w = World::fresh("agent_prompt_db_m9_dup").await;
    insert_seeded(&w.pool, "yadgar:agent-prompt:x", "x", "system/pattern/x")
        .await
        .expect("system/pattern/x");
    let err = insert_seeded(&w.pool, "yadgar:agent-prompt:x2", "x2", "system/pattern/x")
        .await
        .expect_err("a second system/pattern/x");
    let number = err
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number())
        .expect("a MariaDB refusal");
    assert_eq!(number, 1062, "{err}");
}

/// Through the service: a row stored by hand under `system/pattern/x ` no
/// longer stands in the way of a sync that declares `system/pattern/x`. Under
/// PAD SPACE the sync's insert hit `uq_agent_prompt_seed_key` and the whole
/// call failed.
#[tokio::test]
async fn a_hand_written_variant_key_does_not_block_the_sync_of_the_exact_key() {
    let w = World::fresh("agent_prompt_db_m9_sync").await;
    insert_seeded(
        &w.pool,
        "yadgar:agent-prompt:hand",
        "hand",
        "system/pattern/x ",
    )
    .await
    .expect("a hand-written row");

    let r = w
        .sync(sync_req(
            SYSTEM_ORIGIN,
            vec![p("system/pattern/x", "c")],
            true,
        ))
        .await
        .expect("the sync applies");
    assert_eq!(r.inserted, 1, "{r:?}");
    let seed_key: Option<String> =
        sqlx::query_scalar("SELECT seed_key FROM agent_prompt WHERE id = ?")
            .bind(seeded_id("system/pattern/x"))
            .fetch_one(&w.pool)
            .await
            .expect("the synced row");
    assert_eq!(seed_key.as_deref(), Some("system/pattern/x"));
}

/// The sync refuses a declared key with a trailing space or in upper case
/// (INVALID_ARGUMENT, nothing written): its grammar still holds, and the
/// column no longer depends on it.
#[tokio::test]
async fn the_sync_refuses_a_variant_key_and_writes_nothing() {
    let w = World::fresh("agent_prompt_db_m9_sync_refuses").await;
    let before = w.stored().await;
    for key in ["system/pattern/x ", "system/pattern/X"] {
        let mut d = p("system/pattern/x", "c");
        d.seed_key = key.into();
        let err = w
            .sync(sync_req(SYSTEM_ORIGIN, vec![d], false))
            .await
            .expect_err("a variant key is outside the grammar");
        assert_eq!(err.code(), Code::InvalidArgument, "{key:?}: {err:?}");
    }
    assert_eq!(w.stored().await, before);
}

// ----------------------------------------------------------------- shape

/// `seed_key` is `utf8mb4` / `utf8mb4_nopad_bin`, still `varchar(255)`,
/// nullable with a NULL default, not generated, and still the one column of
/// `uq_agent_prompt_seed_key`.
#[tokio::test]
async fn seed_key_is_nopad_bin_with_its_shape_kept() {
    let w = World::fresh("agent_prompt_db_m9_shape").await;
    let row: (String, String, String, String, Option<String>, String) = sqlx::query_as(
        "SELECT CAST(CHARACTER_SET_NAME AS CHAR), CAST(COLLATION_NAME AS CHAR),
                CAST(COLUMN_TYPE AS CHAR), CAST(IS_NULLABLE AS CHAR),
                CAST(COLUMN_DEFAULT AS CHAR), CAST(IS_GENERATED AS CHAR)
           FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'agent_prompt'
            AND COLUMN_NAME = 'seed_key'",
    )
    .fetch_one(&w.pool)
    .await
    .expect("agent_prompt.seed_key");
    assert_eq!(
        row,
        (
            "utf8mb4".into(),
            "utf8mb4_nopad_bin".into(),
            "varchar(255)".into(),
            "YES".into(),
            Some("NULL".into()),
            "NEVER".into()
        )
    );
    let index: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CAST(COLUMN_NAME AS CHAR), CAST(NON_UNIQUE AS SIGNED)
           FROM information_schema.STATISTICS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'agent_prompt'
            AND INDEX_NAME = 'uq_agent_prompt_seed_key' ORDER BY SEQ_IN_INDEX",
    )
    .fetch_all(&w.pool)
    .await
    .expect("uq_agent_prompt_seed_key");
    assert_eq!(index, [("seed_key".to_string(), 0)]);
}

/// Every character column of every table is `utf8mb4_nopad_bin` but the
/// JSON ones, and no character column outside [`CHARACTER_COLUMNS`] exists: a
/// new one has to be classified here.
#[tokio::test]
async fn every_character_column_is_nopad_bin_and_classified() {
    let w = World::fresh("agent_prompt_db_m9_census").await;
    let all: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT CAST(TABLE_NAME AS CHAR), CAST(COLUMN_NAME AS CHAR),
                CAST(COLLATION_NAME AS CHAR)
           FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE() AND CHARACTER_SET_NAME IS NOT NULL
            AND TABLE_NAME <> 'yadgar_schema_migrations'
          ORDER BY TABLE_NAME, COLUMN_NAME",
    )
    .fetch_all(&w.pool)
    .await
    .expect("columns");
    let names: Vec<(&str, &str)> = all
        .iter()
        .map(|(t, c, _)| (t.as_str(), c.as_str()))
        .collect();
    assert_eq!(names, CHARACTER_COLUMNS, "a new column must be classified");
    for (table, column, collation) in &all {
        if KEPT.contains(&(table.as_str(), column.as_str())) {
            assert_eq!(collation, "utf8mb4_bin", "{table}.{column} is JSON");
        } else {
            assert_eq!(collation, "utf8mb4_nopad_bin", "{table}.{column}");
        }
    }
}

// --------------------------------------------------------------- upgrade

/// This release's migrations 1-8, the store as the previous release left it.
fn through_8() -> MigrationSet {
    MigrationSet::new(
        schema::migrations()
            .expect("set")
            .pending_after(0)
            .filter(|m| m.version < HEAD)
            .cloned()
            .collect(),
    )
    .expect("the previous release's set")
}

/// An empty database named `name`, with nothing applied.
async fn empty(name: &str) -> MySqlPool {
    assert_test_db_name(name);
    let mut root = sqlx::MySqlConnection::connect(&base_dsn())
        .await
        .expect("connect");
    for stmt in [
        format!("DROP DATABASE IF EXISTS {name}"),
        format!("CREATE DATABASE {name}"),
    ] {
        // AUDIT: `name` is a literal in this file, checked above.
        sqlx::raw_sql(sqlx::AssertSqlSafe(stmt))
            .execute(&mut root)
            .await
            .expect("ddl");
    }
    sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&format!("{}/{name}", base_dsn()))
        .await
        .expect("pool")
}

async fn apply(pool: &MySqlPool, set: &MigrationSet) -> Result<u64, MigrationError> {
    yadgar_store::migrate::apply(pool, set, &lock()).await
}

async fn apply_full(pool: &MySqlPool) -> Result<u64, MigrationError> {
    apply(pool, &schema::migrations().expect("set")).await
}

async fn ledger_head(pool: &MySqlPool) -> u64 {
    count(
        pool,
        "SELECT CAST(MAX(version) AS SIGNED) FROM yadgar_schema_migrations",
    )
    .await as u64
}

/// A store at 8 with a USER row (NULL key) and two SYSTEM rows.
async fn at_8_with_rows(name: &str) -> MySqlPool {
    let pool = empty(name).await;
    assert_eq!(apply(&pool, &through_8()).await.expect("1-8"), 8);
    insert_seeded(&pool, "yadgar:agent-prompt:x", "x", "system/pattern/x")
        .await
        .expect("system/pattern/x");
    insert_seeded(&pool, "yadgar:agent-prompt:y", "y", "system/pattern/Y")
        .await
        .expect("system/pattern/Y");
    sqlx::raw_sql(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, visibility, created_by, \
         updated_by, level, owner_key, kind, name, purpose, content, content_bytes, \
         content_sha256) VALUES ('yadgar:agent-prompt:u', 'acme/a', 'u1', 1, 'u1', 'u1', 4, \
         'u1', 1, 'mine', 'p', 'c', 1, UNHEX(SHA2('c', 256)))",
    )
    .execute(&pool)
    .await
    .expect("a USER row");
    pool
}

/// Over a database at 8 that holds rows, migration 9 applies and keeps every
/// row and key byte for byte, every CHECK and the unique keys. The CHECK tying
/// `seed_key` to `origin` still refuses a USER row with a key.
#[tokio::test]
async fn migration_9_keeps_the_rows_and_the_constraints() {
    let pool = at_8_with_rows("agent_prompt_db_m9_upgrade").await;
    let checks_before: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(CONSTRAINT_NAME AS CHAR) FROM information_schema.CHECK_CONSTRAINTS
          WHERE CONSTRAINT_SCHEMA = DATABASE() ORDER BY CONSTRAINT_NAME",
    )
    .fetch_all(&pool)
    .await
    .expect("check constraints");

    assert_eq!(apply_full(&pool).await.expect("migrate"), HEAD);
    assert_eq!(ledger_head(&pool).await, HEAD);

    let rows: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT id, seed_key FROM agent_prompt ORDER BY id")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(
        rows,
        [
            ("yadgar:agent-prompt:u".to_string(), None),
            (
                "yadgar:agent-prompt:x".to_string(),
                Some("system/pattern/x".to_string())
            ),
            (
                "yadgar:agent-prompt:y".to_string(),
                Some("system/pattern/Y".to_string())
            ),
        ]
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM agent_prompt WHERE seed_key = 'system/pattern/y'"
        )
        .await,
        0,
        "system/pattern/Y matches only its own spelling"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM agent_prompt_sync_lock").await,
        1,
        "the sync sentinel is kept"
    );

    let checks_after: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(CONSTRAINT_NAME AS CHAR) FROM information_schema.CHECK_CONSTRAINTS
          WHERE CONSTRAINT_SCHEMA = DATABASE() ORDER BY CONSTRAINT_NAME",
    )
    .fetch_all(&pool)
    .await
    .expect("check constraints");
    assert_eq!(checks_after, checks_before);
    assert!(checks_after.iter().any(|c| c == "ck_agent_prompt_seed_key"));

    let uniques: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(INDEX_NAME AS CHAR) FROM information_schema.STATISTICS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'agent_prompt' AND NON_UNIQUE = 0
          ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .expect("unique keys");
    assert_eq!(
        uniques,
        [
            "PRIMARY",
            "uq_agent_prompt_live",
            "uq_agent_prompt_seed_key"
        ]
    );

    let refused = sqlx::raw_sql(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, visibility, created_by, \
         updated_by, level, owner_key, kind, name, purpose, content, content_bytes, \
         content_sha256, seed_key) VALUES ('yadgar:agent-prompt:bad', 'acme/a', 'u1', 1, 'u1', \
         'u1', 4, 'u1', 1, 'bad', 'p', 'c', 1, UNHEX(SHA2('c', 256)), 'system/pattern/bad')",
    )
    .execute(&pool)
    .await
    .expect_err("a USER row with a seed key");
    assert!(
        refused.to_string().contains("ck_agent_prompt_seed_key"),
        "{refused}"
    );
}

/// DDL is not transactional: a boot can finish migration 9's ALTER and stop
/// before the ledger records 9. The next boot runs it again over the moved
/// column and succeeds.
#[tokio::test]
async fn migration_9_is_safe_to_re_run() {
    let w = World::fresh("agent_prompt_db_m9_rerun").await;
    sqlx::query("DELETE FROM yadgar_schema_migrations WHERE version = ?")
        .bind(HEAD)
        .execute(&w.pool)
        .await
        .expect("forget 9");
    assert_eq!(apply_full(&w.pool).await.expect("re-run"), HEAD);
}
