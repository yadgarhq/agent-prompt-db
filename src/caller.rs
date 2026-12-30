//! Which client leaf may call `SyncAgentPrompts` (seeds SD-AP2).
//!
//! The seeds plan, "The caller": the `-db` admits its sync only from its
//! twin's leaf, as `project-db` admits `SyncProjects` only from
//! `project-caller` (ADR-0936). mTLS proves "one of ours"; this proves "which
//! one". The seeder's own certificate-plus-principal check is the logic
//! tier's (seeds SD-AP3); the seeder never dials this store.
//!
//! The name is read with `yadgar_lifecycle::serve_tls::caller_common_name`,
//! so `agent-prompt` and this store parse a client leaf one way. Every other
//! RPC here keeps `networkPolicy.clients` as its only admission rule (#802).

use tonic::Status;

/// The ONE caller `SyncAgentPrompts` admits: the common name on
/// `agent-prompt`'s client leaf, as `platform` issues it.
pub const SYNC_CALLER: &str = "agent-prompt-caller";

/// `PERMISSION_DENIED` unless `caller` is exactly [`SYNC_CALLER`]. Checked
/// before the request is read and before any connection is taken.
pub fn admit(caller: Option<&str>) -> Result<(), Status> {
    if caller == Some(SYNC_CALLER) {
        return Ok(());
    }
    Err(Status::permission_denied(format!(
        "SyncAgentPrompts is callable by `agent-prompt` only: the client certificate must \
         name {SYNC_CALLER:?}, and this one names {}. Every module's leaf verifies against \
         the same authority, so verification alone admits nobody here",
        caller.map_or_else(|| "no caller".to_string(), |c| format!("{c:?}"))
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_exact_name_is_admitted() {
        assert!(admit(Some(SYNC_CALLER)).is_ok());
        for other in [
            None,
            Some(""),
            Some("seeder-caller"),
            Some("Agent-Prompt-Caller"),
        ] {
            let err = admit(other).expect_err("refused");
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{other:?}");
        }
    }
}
