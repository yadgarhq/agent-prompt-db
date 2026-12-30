//! `agent-prompt-db` — the only writer of the agent-prompt store (D4).
//!
//! It holds no business rules. Its job is the boundary: one call is one
//! transaction (D5), identity and scope are enforced here, and the logic service
//! `agent-prompt` reaches this store only over gRPC — never by opening a
//! connection of its own.
//!
//! Stage AP2 of `plans/the-agent-prompt-module.md` built boot, TLS and the
//! schema. AP3 serves create, get, resolve and list. AP4 serves update,
//! delete, the two history reads and `LookupWrite`. Seeds SD-AP2
//! (`plans/the-seeds-module.md`) adds `origin`, `seed_key`, the sync sentinel,
//! `SyncAgentPrompts` and the ADR-1618 ladder over seeded rows. AP8 erases
//! tombstones after `retention.tombstoneDays` through the shared `yadgar-sweep`
//! crate.

#![forbid(unsafe_code)]

pub mod boot;
pub mod bounds;
pub mod caller;
pub mod history;
pub mod lookup;
pub mod reach;
pub mod read;
pub mod resolve;
pub mod rotate;
pub mod rows;
pub mod schema;
pub mod service;
pub mod setting;
pub mod status;
pub mod sweep;
pub mod sync;
pub mod txn;
pub mod write;

/// Generated from the vendored contract (D16, D70).
///
/// The module tree MIRRORS the protobuf package path, and has to: generated
/// cross-package references are emitted as `super::super::common::v1::Meta`, so
/// a flattened tree fails to compile with an error that points at generated code
/// rather than at this file.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod agentprompt {
            pub mod v1 {
                tonic::include_proto!("yadgar.agentprompt.v1");
            }
        }
    }
}
