//! Every migration agent-prompt-db has shipped stays byte for byte as it shipped
//! (the rule task-db learned in yaadgaar #488 and #249).
//!
//! `yadgar-store` records a SHA-256 of each applied migration's exact bytes and
//! refuses to boot when a recorded digest differs from the binary's. So a
//! cosmetic edit to an applied migration (a re-indent, a move to another
//! module, a change to a `format!` constant its SQL is built from) reaches no
//! deployed store as new SQL and instead stops every one of them booting.
//!
//! The digests are of each migration's SQL as the PR that added it shipped it. They are literals, never derived at run time. The
//! comparison uses `Migration::checksum`, the same function the boot check
//! calls, so this test and the boot refusal cannot disagree about what a digest
//! is.

use yadgar_agent_prompt_db::schema;

const FROZEN: [(u64, &str, &str); 9] = [
    (
        1,
        "create_agent_prompt",
        "b8dadd532c65aff149abaaab421bbab8d429a94209c52ce7f722c5d852aa9f79",
    ),
    (
        2,
        "create_agent_prompt_version",
        "ebdb02e2583b4aa15d29f86bbd8b8fcf5fd6060a3bf8945a650d1dc5225745c8",
    ),
    (
        3,
        "agent_prompt_write_claim",
        "80b1e65eeb7580b8ad927f5d022b71e841f1b3ef243d54dadf3814ff71d74d9f",
    ),
    // Seeds SD-AP2.
    (
        4,
        "agent_prompt_origin_columns",
        "79d53f3334e3097dc37edf196b233a68d555facb59dad01b5e2bce6e6bc11f87",
    ),
    (
        5,
        "agent_prompt_origin_constraints",
        "dc2d3bdc2d5f488063eb4611478c222a5472019b9e4096a37de9a55c60b6f8b4",
    ),
    (
        6,
        "create_agent_prompt_sync_lock",
        "69ff9ae45e949458788b36c9b33268a38b33e298d0f9a34f6af559cb8ed88c8c",
    ),
    (
        7,
        "seed_agent_prompt_sync_lock",
        "f9b4d1dabbda1fcc0a703673c0c43600f7bb8e872ae89d30f14d8a2140ef309f",
    ),
    // Stage AP8: the tombstone sweep's index.
    (
        8,
        "agent_prompt_deleted_index",
        "35aaa86ce8837808a60a9f28d464944a5febb73f25fd1204a9810a6b2defba13",
    ),
    (
        9,
        "exact_seed_key",
        "d7b101d41cda0fddd2793d7ea9f53a761393caf49d8a99911d02e5a309f7d75f",
    ),
];

#[test]
fn every_shipped_migration_is_unchanged() {
    let set = schema::migrations().expect("set");
    let all: Vec<_> = set.pending_after(0).collect();
    for (version, name, digest) in FROZEN {
        let m = all
            .iter()
            .find(|m| m.version == version)
            .unwrap_or_else(|| panic!("migration {version} is gone"));
        assert_eq!(m.name, name, "migration {version} was renamed");
        assert_eq!(
            m.checksum(),
            digest,
            "migration {version} ({name}) was edited"
        );
    }
}

#[test]
fn the_set_holds_exactly_the_frozen_migrations() {
    // A new migration is added here deliberately, with its digest, in the PR
    // that adds it. Forgetting to is the failure this assertion names.
    let set = schema::migrations().expect("set");
    let expected: Vec<u64> = FROZEN.iter().map(|(v, _, _)| *v).collect();
    assert_eq!(set.versions(), expected);
}
