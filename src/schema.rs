//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. A store that has applied version 1
//! never applies it again, and `yadgar-store` refuses to boot when an applied
//! migration's bytes changed, so `tests/migrations_frozen.rs` pins each digest.
//!
//! One function each rather than one list of literals: a migration is an
//! independent, immutable unit, and a name puts its reasoning next to its SQL.
//!
//! EACH MIGRATION IS ONE `CREATE TABLE`, a plain string literal: the argocd E4
//! pin audit admits it without a human only as class A (ADR-1099), and a second
//! statement, a `format!` or a table option other than ENGINE, CHARSET, COLLATE
//! and COMMENT is red there.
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
