//! A store the release before SD-AP2 migrated, with USER rows in it, boots
//! this release (seeds SD-AP2, criterion 17): the new migrations apply on top,
//! and every existing row reads `origin` 1 and `seed_key` NULL.

mod support;

use sqlx::Connection as _;
use support::*;
use yadgar_agent_prompt_db::schema;
use yadgar_store::migrate::{apply, MigrationSet};

/// The migrations the release before this one shipped: 1 to 3.
const BEFORE: u64 = 3;

#[tokio::test]
async fn an_older_store_with_user_rows_migrates_and_reads_origin_1() {
    let name = "agent_prompt_db_upgrade";
    assert_test_db_name(name);
    let mut root = sqlx::MySqlConnection::connect(&base_dsn())
        .await
        .expect("connect");
    for stmt in [
        format!("DROP DATABASE IF EXISTS {name}"),
        format!("CREATE DATABASE {name}"),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(stmt))
            .execute(&mut root)
            .await
            .expect("ddl");
    }
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&format!("{}/{name}", base_dsn()))
        .await
        .expect("pool");

    let all = schema::migrations().expect("set");
    let older = MigrationSet::new(
        all.pending_after(0)
            .filter(|m| m.version <= BEFORE)
            .cloned()
            .collect(),
    )
    .expect("older set");
    assert_eq!(apply(&pool, &older, &lock()).await.expect("older"), BEFORE);

    for (id, user) in [
        ("yadgar:agent-prompt:old-1", "u1"),
        ("yadgar:agent-prompt:old-2", "u2"),
    ] {
        sqlx::query(
            "INSERT INTO agent_prompt (id, project_id, owner_user_id, visibility, created_by, \
             updated_by, level, owner_key, kind, name, purpose, content, content_bytes, \
             content_sha256) VALUES (?, 'acme/a', ?, 1, ?, ?, 4, ?, 1, 'n', 'p', 'c', 1, \
             UNHEX(SHA2('c', 256)))",
        )
        .bind(id)
        .bind(user)
        .bind(user)
        .bind(user)
        .bind(user)
        .execute(&pool)
        .await
        .expect("an AP4 USER row");
    }

    let head = *all.versions().last().expect("a head");
    assert!(head > BEFORE);
    assert_eq!(
        apply(&pool, &all, &lock()).await.expect("this release"),
        head
    );

    let rows: Vec<(String, i8, Option<String>)> =
        sqlx::query_as("SELECT id, origin, seed_key FROM agent_prompt ORDER BY id")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(
        rows,
        vec![
            ("yadgar:agent-prompt:old-1".into(), 1, None),
            ("yadgar:agent-prompt:old-2".into(), 1, None),
        ]
    );
    let sentinel: Vec<u8> = sqlx::query_scalar("SELECT id FROM agent_prompt_sync_lock")
        .fetch_all(&pool)
        .await
        .expect("sentinel");
    assert_eq!(
        sentinel,
        vec![1],
        "the sentinel row exists after an upgrade"
    );
}
