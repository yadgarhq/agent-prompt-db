//! The schema of stage AP2 (`plans/the-agent-prompt-module.md`, "Schema"):
//! migrations 1-3 and what the engine enforces itself (D82: a contract binds
//! where it is enforced).
//!
//! Every insert here goes straight to the table. AP2 has no RPC that writes a
//! row, and the point is what the ENGINE refuses, whoever the writer is.

mod support;

use sqlx::MySqlPool;
use support::World;

/// `4025` is `ER_CONSTRAINT_FAILED` (a `CHECK`). `1406` is `ER_DATA_TOO_LONG`:
/// under the strict `sql_mode` MariaDB ships with, a value wider than its
/// `VARCHAR` is refused. `1062` is `ER_DUP_ENTRY`.
const CHECK_FAILED: &str = "4025";
const DATA_TOO_LONG: &str = "1406";
const DUPLICATE: &str = "1062";

/// MariaDB's own error number, not the SQLSTATE: `CHECK` and duplicate-key
/// refusals share SQLSTATE `23000`, so only the number tells them apart.
fn code(err: &sqlx::Error) -> String {
    err.as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number().to_string())
        .unwrap_or_else(|| panic!("not a MariaDB refusal: {err}"))
}

/// One column of `information_schema.COLUMNS`, every text field cast to
/// `CHAR` so sqlx decodes it the same way on every engine version.
#[derive(Debug)]
struct Column {
    column_type: String,
    nullable: String,
    extra: String,
    collation: Option<String>,
}

async fn column(pool: &MySqlPool, table: &str, name: &str) -> Column {
    let row: (String, String, String, Option<String>) = sqlx::query_as(
        "SELECT CAST(column_type AS CHAR), CAST(is_nullable AS CHAR), CAST(extra AS CHAR), \
         CAST(collation_name AS CHAR) FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?",
    )
    .bind(table)
    .bind(name)
    .fetch_optional(pool)
    .await
    .expect("columns")
    .unwrap_or_else(|| panic!("{table}.{name} does not exist"));
    Column {
        column_type: row.0,
        nullable: row.1,
        extra: row.2,
        collation: row.3,
    }
}

async fn column_names(pool: &MySqlPool, table: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT CAST(column_name AS CHAR) FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("columns")
}

/// The columns of index `index` on `table`, in key order.
async fn index_columns(pool: &MySqlPool, table: &str, index: &str) -> (Vec<String>, bool) {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CAST(column_name AS CHAR), CAST(non_unique AS SIGNED) \
         FROM information_schema.statistics \
         WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? \
         ORDER BY seq_in_index",
    )
    .bind(table)
    .bind(index)
    .fetch_all(pool)
    .await
    .expect("statistics");
    let unique = rows.first().is_some_and(|r| r.1 == 0);
    (rows.into_iter().map(|r| r.0).collect(), unique)
}

/// Every index on `table` as (columns in key order, unique).
async fn indexes(pool: &MySqlPool, table: &str) -> Vec<(Vec<String>, bool)> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(index_name AS CHAR) FROM information_schema.statistics \
         WHERE table_schema = DATABASE() AND table_name = ? ORDER BY 1",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("index names");
    let mut out = Vec::new();
    for name in names {
        out.push(index_columns(pool, table, &name).await);
    }
    out
}

fn cols(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

#[tokio::test]
async fn an_empty_database_boots_to_migration_3_with_the_three_tables() {
    let w = World::fresh("agent_prompt_db_migration_boot").await;
    assert_eq!(w.applied, 3, "migrations 1-3 apply, and no other");
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(table_name AS CHAR) FROM information_schema.tables \
         WHERE table_schema = DATABASE() AND table_name LIKE 'agent\\_prompt%' \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(
        tables,
        ["agent_prompt", "agent_prompt_version", "agent_prompt_write"]
    );
}

#[tokio::test]
async fn the_columns_have_the_planned_types() {
    let w = World::fresh("agent_prompt_db_migration_columns").await;
    for table in ["agent_prompt", "agent_prompt_version"] {
        assert_eq!(
            column(&w.pool, table, "content").await.column_type,
            "mediumtext",
            "{table}.content"
        );
        assert_eq!(
            column(&w.pool, table, "purpose").await.column_type,
            "varchar(512)",
            "{table}.purpose"
        );
        assert_eq!(
            column(&w.pool, table, "content_sha256").await.column_type,
            "binary(32)",
            "{table}.content_sha256"
        );
    }
    assert_eq!(
        column(&w.pool, "agent_prompt", "name").await.column_type,
        "varchar(128)"
    );
    let deleted_at = column(&w.pool, "agent_prompt", "deleted_at").await;
    assert_eq!(deleted_at.nullable, "YES", "{deleted_at:?}");

    let live_name = column(&w.pool, "agent_prompt", "live_name").await;
    assert_eq!(live_name.column_type, "varchar(128)", "{live_name:?}");
    assert_eq!(live_name.extra, "STORED GENERATED", "{live_name:?}");

    // ADR-1681 (no uses counter) and ADR-1677 (no tags).
    let names = column_names(&w.pool, "agent_prompt").await;
    for absent in ["uses", "tags"] {
        assert!(!names.iter().any(|n| n == absent), "{absent}: {names:?}");
    }
}

/// `live_name` is `name` while the row is live and NULL once `deleted_at` is
/// set, so a deleted name is free again at its level.
#[tokio::test]
async fn live_name_follows_deleted_at() {
    let w = World::fresh("agent_prompt_db_migration_live_name").await;
    insert_prompt(&w.pool, "yadgar:agent-prompt:a", 4, 1, "u1", "n")
        .await
        .expect("insert");
    let live: Option<String> =
        sqlx::query_scalar("SELECT live_name FROM agent_prompt WHERE id = 'yadgar:agent-prompt:a'")
            .fetch_one(&w.pool)
            .await
            .expect("read");
    assert_eq!(live.as_deref(), Some("n"));
    sqlx::query(
        "UPDATE agent_prompt SET deleted_at = CURRENT_TIMESTAMP \
         WHERE id = 'yadgar:agent-prompt:a'",
    )
    .execute(&w.pool)
    .await
    .expect("delete");
    let live: Option<String> =
        sqlx::query_scalar("SELECT live_name FROM agent_prompt WHERE id = 'yadgar:agent-prompt:a'")
            .fetch_one(&w.pool)
            .await
            .expect("read");
    assert_eq!(live, None);
    insert_prompt(&w.pool, "yadgar:agent-prompt:b", 4, 1, "u1", "n")
        .await
        .expect("the name is free again once the first row is deleted");
}

#[tokio::test]
async fn the_indexes_serve_uniqueness_resolution_and_listing() {
    let w = World::fresh("agent_prompt_db_migration_indexes").await;
    let prompt = indexes(&w.pool, "agent_prompt").await;
    assert!(
        prompt.contains(&(cols(&["kind", "level", "owner_key", "live_name"]), true)),
        "the unique key (kind, level, owner_key, live_name): {prompt:?}"
    );
    assert!(
        prompt.contains(&(cols(&["kind", "live_name", "level"]), false)),
        "the resolution index (kind, live_name, level): {prompt:?}"
    );
    assert!(
        prompt.contains(&(cols(&["level", "name", "id"]), false)),
        "the listing index (level, name, id), #1041 AO5 (c): {prompt:?}"
    );

    let (pk, unique) = index_columns(&w.pool, "agent_prompt_version", "PRIMARY").await;
    assert_eq!(pk, ["prompt_id", "version"]);
    assert!(unique);

    let foreign: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.referential_constraints \
         WHERE constraint_schema = DATABASE()",
    )
    .fetch_one(&w.pool)
    .await
    .expect("referential constraints");
    assert_eq!(
        foreign, 0,
        "no foreign key: the AP8 sweep deletes versions first"
    );
}

async fn insert_prompt(
    pool: &MySqlPool,
    id: &str,
    level: i64,
    kind: i64,
    owner_key: &str,
    name: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agent_prompt (id, project_id, owner_user_id, visibility, created_by, \
         updated_by, level, owner_key, kind, name, purpose, content, content_bytes, \
         content_sha256) VALUES (?, 'p', 'u1', 1, 'u1', 'u1', ?, ?, ?, ?, 'a purpose', 'c', 1, \
         UNHEX(SHA2('c', 256)))",
    )
    .bind(id)
    .bind(level)
    .bind(owner_key)
    .bind(kind)
    .bind(name)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn count_prompts(pool: &MySqlPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM agent_prompt")
        .fetch_one(pool)
        .await
        .expect("count")
}

/// Level is SYSTEM=1 .. USER=4 (`common.v1.Level`, #1041 AO5 (c)); kind is
/// PATTERN=1, DISCIPLINE=2.
#[tokio::test]
async fn the_check_refuses_level_5_and_kind_3() {
    let w = World::fresh("agent_prompt_db_migration_check").await;
    for (i, (level, kind)) in [(5, 1), (0, 1), (4, 3), (4, 0)].into_iter().enumerate() {
        let err = insert_prompt(
            &w.pool,
            &format!("yadgar:agent-prompt:c{i}"),
            level,
            kind,
            "u1",
            "n",
        )
        .await
        .expect_err("out of range");
        assert_eq!(
            code(&err),
            CHECK_FAILED,
            "level {level}, kind {kind}: {err}"
        );
    }
    assert_eq!(count_prompts(&w.pool).await, 0);
    for level in 1..=4 {
        for kind in 1..=2 {
            insert_prompt(
                &w.pool,
                &format!("yadgar:agent-prompt:ok{level}{kind}"),
                level,
                kind,
                "u1",
                "n",
            )
            .await
            .expect("every level and kind in range is legal");
        }
    }
}

/// The key is (kind, level, owner_key, live_name): the same name is legal at
/// another kind, level or owner, and refused only within one.
#[tokio::test]
async fn the_unique_key_refuses_a_second_live_name_within_kind_level_and_owner() {
    let w = World::fresh("agent_prompt_db_migration_unique").await;
    insert_prompt(&w.pool, "yadgar:agent-prompt:1", 4, 1, "u1", "n")
        .await
        .expect("first");
    let err = insert_prompt(&w.pool, "yadgar:agent-prompt:2", 4, 1, "u1", "n")
        .await
        .expect_err("same kind, level, owner and name");
    assert_eq!(code(&err), DUPLICATE, "{err}");
    for (id, level, kind, owner) in [
        ("yadgar:agent-prompt:3", 4, 2, "u1"),
        ("yadgar:agent-prompt:4", 3, 1, "u1"),
        ("yadgar:agent-prompt:5", 4, 1, "u2"),
    ] {
        insert_prompt(&w.pool, id, level, kind, owner, "n")
            .await
            .expect("another kind, level or owner");
    }
    // Byte for byte (#1107): a case or trailing-space variant is another name.
    insert_prompt(&w.pool, "yadgar:agent-prompt:6", 4, 1, "u1", "N")
        .await
        .expect("case variant");
    insert_prompt(&w.pool, "yadgar:agent-prompt:7", 4, 1, "u1", "n ")
        .await
        .expect("trailing-space variant");
}

#[tokio::test]
async fn agent_prompt_write_has_the_claim_columns_and_key() {
    let w = World::fresh("agent_prompt_db_migration_write").await;
    let key = column(&w.pool, "agent_prompt_write", "idem_key").await;
    assert_eq!(key.column_type, "varchar(255)");
    column(&w.pool, "agent_prompt_write", "rpc").await;
    column(&w.pool, "agent_prompt_write", "response").await;
    for name in ["request_fingerprint", "caller_fingerprint"] {
        let c = column(&w.pool, "agent_prompt_write", name).await;
        assert_eq!(c.column_type, "binary(32)", "{name}");
        assert_eq!(c.nullable, "YES", "{name}");
    }
    let (pk, _) = index_columns(&w.pool, "agent_prompt_write", "PRIMARY").await;
    assert_eq!(pk, ["project_id", "user_id", "idem_key"]);
}

async fn insert_claim(pool: &MySqlPool, key: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agent_prompt_write (project_id, user_id, idem_key, rpc, response) \
         VALUES ('p', 'u', ?, 'CreateAgentPrompt', '')",
    )
    .bind(key)
    .execute(pool)
    .await
    .map(|_| ())
}

#[tokio::test]
async fn agent_prompt_write_takes_a_255_character_key_and_refuses_256() {
    let w = World::fresh("agent_prompt_db_migration_idem_key").await;
    insert_claim(&w.pool, &"k".repeat(255))
        .await
        .expect("255 characters is a legal key");
    let err = insert_claim(&w.pool, &"k".repeat(256))
        .await
        .expect_err("256 characters");
    assert_eq!(code(&err), DATA_TOO_LONG, "{err}");
    // Byte for byte (#1107): `k9 ` is not `k9`.
    insert_claim(&w.pool, "k9").await.expect("k9");
    insert_claim(&w.pool, "k9 ")
        .await
        .expect("a trailing space is another key");
}

/// Every key and id column compares byte for byte, with no pad (#1107).
#[tokio::test]
async fn every_key_and_id_column_is_utf8mb4_nopad_bin() {
    let w = World::fresh("agent_prompt_db_migration_collation").await;
    for (table, name) in [
        ("agent_prompt", "id"),
        ("agent_prompt", "project_id"),
        ("agent_prompt", "owner_user_id"),
        ("agent_prompt", "team_id"),
        ("agent_prompt", "created_by"),
        ("agent_prompt", "updated_by"),
        ("agent_prompt", "owner_key"),
        ("agent_prompt", "name"),
        ("agent_prompt", "live_name"),
        ("agent_prompt_version", "prompt_id"),
        ("agent_prompt_version", "updated_by"),
        ("agent_prompt_write", "project_id"),
        ("agent_prompt_write", "user_id"),
        ("agent_prompt_write", "idem_key"),
        ("agent_prompt_write", "rpc"),
    ] {
        let c = column(&w.pool, table, name).await;
        assert_eq!(
            c.collation.as_deref(),
            Some("utf8mb4_nopad_bin"),
            "{table}.{name}"
        );
    }
}

/// D56 asks for `ROW_FORMAT=DYNAMIC`. The argocd E4 class A grammar admits no
/// `ROW_FORMAT` option, so the DDL leaves it to the engine default, and this
/// test holds the result.
#[tokio::test]
async fn every_table_is_row_format_dynamic() {
    let w = World::fresh("agent_prompt_db_migration_row_format").await;
    let formats: Vec<(String, String)> = sqlx::query_as(
        "SELECT CAST(table_name AS CHAR), CAST(row_format AS CHAR) FROM information_schema.tables \
         WHERE table_schema = DATABASE() AND table_name LIKE 'agent\\_prompt%' \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(formats.len(), 3, "{formats:?}");
    for (table, format) in formats {
        assert_eq!(format, "Dynamic", "{table}");
    }
}

/// `composes` defaults to an empty JSON array, and a version row needs no
/// foreign row to exist.
#[tokio::test]
async fn composes_defaults_to_an_empty_list_and_a_version_row_stands_alone() {
    let w = World::fresh("agent_prompt_db_migration_composes").await;
    insert_prompt(&w.pool, "yadgar:agent-prompt:j", 4, 1, "u1", "j")
        .await
        .expect("insert");
    let composes: String = sqlx::query_scalar(
        "SELECT CAST(composes AS CHAR) FROM agent_prompt WHERE id = 'yadgar:agent-prompt:j'",
    )
    .fetch_one(&w.pool)
    .await
    .expect("read");
    assert_eq!(composes, "[]");
    sqlx::query(
        "INSERT INTO agent_prompt_version (prompt_id, version, purpose, content, content_bytes, \
         content_sha256, updated_by) VALUES ('yadgar:agent-prompt:none', 1, 'p', 'c', 1, \
         UNHEX(SHA2('c', 256)), 'u1')",
    )
    .execute(&w.pool)
    .await
    .expect("no foreign key holds a version row to a prompt row");
}
