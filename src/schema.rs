//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. A store that has applied version 1
//! never applies it again, and `yadgar-store` refuses to boot when an applied
//! migration's bytes changed, so `tests/migrations_frozen.rs` pins each digest.
//!
//! One function each rather than one list of literals: a migration is an
//! independent, immutable unit, and a name puts its reasoning next to its SQL.
//!
//! EACH MIGRATION IS ONE STATEMENT, a plain string literal: the argocd E4 pin
//! audit reads one statement per migration (ADR-1099), and a second statement,
//! a `format!` or a table option other than ENGINE, CHARSET, COLLATE and
//! COMMENT is red there. Migrations 1-3 and 6 are class A (`CREATE TABLE`) and
//! 4 is class C (`ADD COLUMN`, nullable or with a literal default). 5 (an
//! `ALTER` that adds `CHECK`s and unique keys) is in no class and 7 (the
//! sentinel `INSERT`) is class D only once the allowlist names it, so E4 holds
//! the SD-AP2 pin for a human. 8 (a non-unique `CREATE INDEX`) is class B. 9
//! (`ALTER TABLE ... MODIFY`) is in no class, so E4 holds its pin for a human.
//! One statement each also means a failed step re-runs alone: DDL is not
//! transactional on this engine.
//!
//! EVERY TABLE IS `utf8mb4_nopad_bin` (#1107). Ids, keys, names and claim keys
//! compare byte for byte, with no case or accent folding and no trailing-space
//! padding. No column here is searched by a folded comparison, so the table
//! default carries it to every text column rather than one clause per column.
//!
//! NO `ROW_FORMAT=DYNAMIC` CLAUSE, although D56 and the plan name it: the E4
//! class A grammar refuses the option. MariaDB's default row format is DYNAMIC,
//! and `tests/migration.rs` holds every table to it.

use yadgar_store::migrate::{Migration, MigrationError, MigrationSet};

pub fn migrations() -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(vec![
        create_agent_prompt(),
        create_agent_prompt_version(),
        agent_prompt_write_claim(),
        agent_prompt_origin_columns(),
        agent_prompt_origin_constraints(),
        create_agent_prompt_sync_lock(),
        seed_agent_prompt_sync_lock(),
        agent_prompt_deleted_index(),
        exact_seed_key(),
    ])
}

/// One row per prompt, at one of the four levels (ADR-1618, ADR-1675).
///
/// - The `Meta` envelope columns are task-db's.
/// - `level` is `common.v1.Level`: SYSTEM 1, ORG 2, TEAM 3, USER 4 (#1041
///   AO5 (c)). `kind` is PATTERN 1, DISCIPLINE 2. The two `CHECK`s refuse any
///   other number, whoever writes the row.
/// - `owner_key` is the owner within the level: the user id for USER, the team
///   id for TEAM (D90 as amended by #1041 AO11).
/// - `live_name` is `name` while the row is live and NULL once `deleted_at` is
///   set, so the unique key `(kind, level, owner_key, live_name)` frees a
///   deleted name. A pattern and a discipline may share a name: `kind` is part
///   of the key, because `ComposePrelude` reads them by kind.
/// - `ix_agent_prompt_resolve (kind, live_name, level)` serves
///   `ResolveAgentPrompts`, every live candidate of some names in one read.
/// - `ix_agent_prompt_list (level, name, id)` serves `ListAgentPrompts`' keyset
///   `(level ASC, name, id)`, SYSTEM first (ADR-1681, #1041 AO5 (c)).
/// - No `uses` column (ADR-1681) and no `tags` column (ADR-1677).
/// - `composes` is a JSON list of discipline names, empty by default.
fn create_agent_prompt() -> Migration {
    Migration {
        version: 1,
        name: "create_agent_prompt".into(),
        sql: "CREATE TABLE agent_prompt (
                  id             VARCHAR(96)  NOT NULL PRIMARY KEY,
                  version        BIGINT UNSIGNED NOT NULL DEFAULT 1,
                  project_id     VARCHAR(255) NOT NULL,
                  owner_user_id  VARCHAR(64)  NOT NULL,
                  team_id        VARCHAR(64)  NOT NULL DEFAULT '',
                  visibility     TINYINT      NOT NULL,
                  created_by     VARCHAR(64)  NOT NULL,
                  updated_by     VARCHAR(64)  NOT NULL,
                  created_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
                                              ON UPDATE CURRENT_TIMESTAMP,
                  deleted_at     TIMESTAMP    NULL DEFAULT NULL,
                  level          TINYINT      NOT NULL,
                  owner_key      VARCHAR(160) NOT NULL,
                  kind           TINYINT      NOT NULL,
                  name           VARCHAR(128) NOT NULL,
                  live_name      VARCHAR(128) AS (IF(deleted_at IS NULL, name, NULL)) STORED,
                  purpose        VARCHAR(512) NOT NULL,
                  content        MEDIUMTEXT   NOT NULL,
                  content_bytes  INT UNSIGNED NOT NULL,
                  content_sha256 BINARY(32)   NOT NULL,
                  composes       JSON         NOT NULL DEFAULT '[]',
                  UNIQUE KEY uq_agent_prompt_live (kind, level, owner_key, live_name),
                  KEY ix_agent_prompt_resolve (kind, live_name, level),
                  KEY ix_agent_prompt_list (level, name, id),
                  CONSTRAINT ck_agent_prompt_level CHECK (level BETWEEN 1 AND 4),
                  CONSTRAINT ck_agent_prompt_kind CHECK (kind IN (1, 2))
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// One row per version of a prompt, written in the same transaction as the
/// prompt row it records (from AP3).
///
/// NO FOREIGN KEY, as wiki's `wiki_page_version`: the AP8 tombstone sweep
/// deletes a tombstoned prompt's version rows first, in bounded batches, and
/// the prompt row last.
fn create_agent_prompt_version() -> Migration {
    Migration {
        version: 2,
        name: "create_agent_prompt_version".into(),
        sql: "CREATE TABLE agent_prompt_version (
                  prompt_id      VARCHAR(96)  NOT NULL,
                  version        BIGINT UNSIGNED NOT NULL,
                  purpose        VARCHAR(512) NOT NULL,
                  content        MEDIUMTEXT   NOT NULL,
                  content_bytes  INT UNSIGNED NOT NULL,
                  content_sha256 BINARY(32)   NOT NULL,
                  composes       JSON         NOT NULL DEFAULT '[]',
                  updated_by     VARCHAR(64)  NOT NULL,
                  created_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  PRIMARY KEY (prompt_id, version)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// The idempotency claim table, in the column contract of `yadgar-store`'s
/// claim unit (tag S1, ADR-1620: "Every new -db uses that unit and does not
/// copy it").
///
/// - `idem_key` is `VARCHAR(255)`, the bound the logic tier checks before any
///   upstream call (the plan, "Idempotency"), and the bound the AP2 criterion
///   states. tag-db widens its key to 288 for a `<module>:` prefix (ADR-1643);
///   no such prefix is planned here.
/// - `response` is a `BLOB`: the stored answer the unit replays.
/// - `request_fingerprint` and `caller_fingerprint` exist from the first
///   migration (D9 as amended, ADR-1051).
fn agent_prompt_write_claim() -> Migration {
    Migration {
        version: 3,
        name: "agent_prompt_write_claim".into(),
        sql: "CREATE TABLE agent_prompt_write (
                  project_id          VARCHAR(255) NOT NULL,
                  user_id             VARCHAR(64)  NOT NULL,
                  idem_key            VARCHAR(255) NOT NULL,
                  rpc                 VARCHAR(32)  NOT NULL,
                  response            BLOB         NOT NULL,
                  request_fingerprint BINARY(32)   NULL DEFAULT NULL,
                  caller_fingerprint  BINARY(32)   NULL DEFAULT NULL,
                  created_at          TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  PRIMARY KEY (project_id, user_id, idem_key)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// Seeds SD-AP2: where a row came from (ADR-1618) and its stable name in that
/// origin (`plans/the-seeds-module.md`, The lock 2 and Identity).
///
/// - `origin` is `common.v1.Origin`: USER 1, STARTER 2, GOVERNED 3, SYSTEM 4.
///   Every existing row is a runtime row, so the literal default 1 is true of
///   each one, and "origin <> 1" means "seeded".
/// - `seed_key` is NULL on a USER row. It is `utf8mb4_bin`, the collation the
///   plan states, not the table's `utf8mb4_nopad_bin`: the sync accepts ASCII
///   keys with no space only, so pad and no-pad compare them alike.
///   (Migration 9 moves it to `utf8mb4_nopad_bin`: ADR-1808 allows
///   `utf8mb4_bin` only where a CHECK forbids spaces.)
///
/// Class C for E4: two `ADD COLUMN`s, one with a literal default, one
/// nullable.
fn agent_prompt_origin_columns() -> Migration {
    Migration {
        version: 4,
        name: "agent_prompt_origin_columns".into(),
        sql: "ALTER TABLE agent_prompt
                  ADD COLUMN origin   TINYINT NOT NULL DEFAULT 1,
                  ADD COLUMN seed_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL"
            .into(),
    }
}

/// Seeds SD-AP2: what the engine holds every writer to.
///
/// LEVEL NUMBERS ARE `common.v1.Level` (SYSTEM 1, ORG 2, TEAM 3, USER 4;
/// #1041 AO5 (c)). The seeds plan writes these `CHECK`s in the older order
/// (USER 1, SYSTEM 4); docs #1229 tracks that text. Translated:
///
/// - `ck_agent_prompt_origin`: `origin` is 1 to 4.
/// - `ck_agent_prompt_seed_key`: `seed_key` is NULL exactly on a USER row.
/// - `ck_agent_prompt_origin_level`: a USER row exactly at level USER.
/// - `ck_agent_prompt_governed_level`: GOVERNED only at ORG or TEAM.
/// - `ck_agent_prompt_installation_level`: STARTER and SYSTEM only at level
///   SYSTEM.
/// - `uq_agent_prompt_seed_key`: one row per seed key, live or deleted, so a
///   re-sync addresses the same row.
/// - `uq_agent_prompt_live` gains `origin`, so a SYSTEM row and a STARTER row
///   of one kind and name (both level 1, empty owner key) both stand. Dropped
///   and re-added in this one statement, so no moment has no unique key.
///
/// Every existing row is a USER row (`origin` 1, level 4, NULL key), so each
/// `CHECK` holds on the rows the engine validates as it adds it.
fn agent_prompt_origin_constraints() -> Migration {
    Migration {
        version: 5,
        name: "agent_prompt_origin_constraints".into(),
        sql: "ALTER TABLE agent_prompt
                  ADD CONSTRAINT ck_agent_prompt_origin CHECK (origin BETWEEN 1 AND 4),
                  ADD CONSTRAINT ck_agent_prompt_seed_key CHECK ((origin = 1) = (seed_key IS NULL)),
                  ADD CONSTRAINT ck_agent_prompt_origin_level CHECK ((origin = 1) = (level = 4)),
                  ADD CONSTRAINT ck_agent_prompt_governed_level CHECK (origin <> 3 OR level IN (2, 3)),
                  ADD CONSTRAINT ck_agent_prompt_installation_level
                      CHECK (origin NOT IN (2, 4) OR level = 1),
                  ADD UNIQUE KEY uq_agent_prompt_seed_key (seed_key),
                  DROP INDEX uq_agent_prompt_live,
                  ADD UNIQUE KEY uq_agent_prompt_live (kind, level, origin, owner_key, live_name)"
            .into(),
    }
}

/// Seeds SD-AP2: the sync sentinel (the plan, The sync verb 2).
/// `SyncAgentPrompts` takes `id = 1` `FOR UPDATE` as its first statement, so
/// two syncs serialise even on an empty store, where a range lock over no row
/// would order nothing. The `CHECK` pins the one row: a sync locking row 1
/// would not exclude a writer that locked row 2. Class A for E4.
fn create_agent_prompt_sync_lock() -> Migration {
    Migration {
        version: 6,
        name: "create_agent_prompt_sync_lock".into(),
        sql: "CREATE TABLE agent_prompt_sync_lock (
                  id TINYINT UNSIGNED NOT NULL PRIMARY KEY,
                  CONSTRAINT ck_agent_prompt_sync_lock_one CHECK (id = 1)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// Seeds SD-AP2: the sentinel's one row. `INSERT IGNORE`, so a re-run after a
/// failure between this statement and the ledger write is a no-op. Class D
/// for E4 once `migration_seed_allowlist.json` names
/// `(agent-prompt-db, agent_prompt_sync_lock, [id])`; until then E4 holds it.
fn seed_agent_prompt_sync_lock() -> Migration {
    Migration {
        version: 7,
        name: "seed_agent_prompt_sync_lock".into(),
        sql: "INSERT IGNORE INTO agent_prompt_sync_lock (id) VALUES (1)".into(),
    }
}

/// The tombstone sweep's index (stage AP8, ADR-1719 BGQ5).
///
/// The sweep erases `agent_prompt` rows whose `deleted_at` is older than
/// `retention.tombstoneDays`, oldest first, locking each through this index.
/// No other index starts with `deleted_at`, so without this one every batch
/// scans the table and locks every row it reads. A live row's `deleted_at` is
/// NULL, which no `deleted_at < ?` range reaches. `agent_prompt_version` needs
/// no index of its own: the sweep deletes its rows by the primary key's
/// `prompt_id` prefix.
///
/// **`CREATE INDEX`, NOT `ALTER TABLE … ADD INDEX`**, as block-db's migration
/// 4: E4 admits `ALTER TABLE` only for `ADD COLUMN`, and a non-unique
/// `CREATE INDEX` is class B. MariaDB 11.8 builds a secondary InnoDB index in
/// place and without a write lock by default.
///
/// **`IF NOT EXISTS`, BECAUSE DDL IS NOT TRANSACTIONAL:** if the index is built
/// and the ledger row is not written, the next boot applies this again instead
/// of failing on a duplicate index name.
fn agent_prompt_deleted_index() -> Migration {
    Migration {
        version: 8,
        name: "agent_prompt_deleted_index".into(),
        sql: "CREATE INDEX IF NOT EXISTS ix_agent_prompt_deleted ON agent_prompt (deleted_at)"
            .into(),
    }
}

/// **`seed_key` COMPARES BYTE FOR BYTE** (ADR-1808, yaadgaar #1494; the same
/// class as task-db's migration 12, project-db's migration 10, iam-db's
/// migration 24 and block-db's migration 11).
///
/// Migration 4 put `seed_key` on `utf8mb4_bin`, which is PAD SPACE in
/// MariaDB: `'system/pattern/x '` equals `'system/pattern/x'`, so
/// `uq_agent_prompt_seed_key` held them as one key and `WHERE seed_key = ?`
/// found the row under either spelling. ADR-1808 allows `utf8mb4_bin` only
/// where a CHECK forbids spaces; the sync's grammar (`crate::sync`) is
/// application code, so the column takes the table's `utf8mb4_nopad_bin` like
/// every other key here. (The task's other option, a CHECK that forbids
/// spaces, would keep a second collation for one column.) Type, nullability
/// and default are kept.
///
/// **NO ROW CAN FAIL IT.** `agent_prompt` has no foreign key, and the new
/// collation holds apart everything the old one held apart, so
/// `uq_agent_prompt_seed_key` stays unique. No CHECK compares `seed_key`'s
/// text: `ck_agent_prompt_seed_key` tests only whether it is NULL. MariaDB
/// 11.8.9 makes the change without copying the table (`NOCOPY`: the unique
/// index is rebuilt).
///
/// **SAFE TO RE-RUN, SO NO GUARD.** A MODIFY to the definition the column
/// already has succeeds again.
///
/// `composes` stays `utf8mb4_bin`: it is declared `JSON`, a document written
/// and read back whole, never compared in SQL.
fn exact_seed_key() -> Migration {
    Migration {
        version: 9,
        name: "exact_seed_key".into(),
        sql:
            "ALTER TABLE agent_prompt
                  MODIFY seed_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_nopad_bin NULL"
                .into(),
    }
}
