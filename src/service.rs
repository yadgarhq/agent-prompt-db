//! `AgentPromptDbService`: the RPC surface and its instrumentation.
//!
//! STAGE AP3 (`plans/the-agent-prompt-module.md`) serves create, get, resolve
//! and list. Update, delete, the two history reads and `LookupWrite` answer
//! `UNIMPLEMENTED` until AP4. Every handler starts a `Call` (D67), so a stub is
//! observed like the RPC that replaces it.
//!
//! Every served handler reads the caller's deadline (`Deadline::of`) BEFORE it
//! consumes the request: the deadline bounds the pool acquire (ADR-1019).
//!
//! NO CALLER GATE, IN ANY AP STAGE (#802, AP2 review 2026-12-27).
//! `networkPolicy.clients` (`[agent-prompt]`) is this store's only admission
//! rule; the seeder's certificate-plus-principal check sits at the logic tier
//! (seeds SD-AP3).

use sqlx::MySqlPool;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::agentprompt::v1::agent_prompt_db_service_server::AgentPromptDbService;
use crate::pb::yadgar::agentprompt::v1::*;
use crate::pb::yadgar::common::v1::Scope;

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it.
pub const SERVICE: &str = "agent-prompt-db";

pub struct AgentPromptDb {
    pub(crate) pool: MySqlPool,
}

impl AgentPromptDb {
    pub fn new(pool: MySqlPool) -> Self {
        Self { pool }
    }

    /// The pool every RPC runs its one transaction on (D5), from AP3 on.
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }
}

/// Copy the scope fields a record needs, before the request is consumed.
///
/// Empty strings when the scope is absent: telemetry must never be the thing
/// that fails a request (D67).
fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What a handler records on success: the response and how many rows it
/// carries.
fn envelope<T: prost::Message + std::fmt::Debug>(response: &T, rows: u32) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows,
        ..Default::default()
    }
}

/// [`envelope`] for a one-row answer.
fn one<T: prost::Message + std::fmt::Debug>(response: &T) -> Outcome {
    envelope(response, 1)
}

/// The stub's answer: `UNIMPLEMENTED`, naming the RPC and the stage that
/// serves it.
pub fn not_yet<T>(rpc: &str, stage: &str) -> Result<T, Status> {
    Err(Status::unimplemented(format!(
        "{rpc} is not served yet: agent-prompt-db serves it from stage {stage}"
    )))
}

#[tonic::async_trait]
impl AgentPromptDbService for AgentPromptDb {
    async fn create_agent_prompt(
        &self,
        request: Request<CreateAgentPromptRequest>,
    ) -> Result<Response<CreateAgentPromptResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "CreateAgentPrompt",
            Kind::Write,
            tel_scope(&req.scope),
        );
        call.run(
            async move { self.create(req, deadline).await },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn get_agent_prompt(
        &self,
        request: Request<GetAgentPromptRequest>,
    ) -> Result<Response<GetAgentPromptResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "GetAgentPrompt", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.get(req, deadline).await },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn resolve_agent_prompts(
        &self,
        request: Request<ResolveAgentPromptsRequest>,
    ) -> Result<Response<ResolveAgentPromptsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ResolveAgentPrompts",
            Kind::Read,
            tel_scope(&req.scope),
        );
        call.run(
            async move { self.resolve(req, deadline).await },
            |r| envelope(r, r.resolutions.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn list_agent_prompts(
        &self,
        request: Request<ListAgentPromptsRequest>,
    ) -> Result<Response<ListAgentPromptsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ListAgentPrompts",
            Kind::Read,
            tel_scope(&req.scope),
        );
        call.run(
            async move { self.list(req, deadline).await },
            |r| envelope(r, r.prompts.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn update_agent_prompt(
        &self,
        request: Request<UpdateAgentPromptRequest>,
    ) -> Result<Response<UpdateAgentPromptResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "UpdateAgentPrompt",
            Kind::Write,
            tel_scope(&req.scope),
        );
        call.run(
            async move { not_yet("UpdateAgentPrompt", "AP4") },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn delete_agent_prompt(
        &self,
        request: Request<DeleteAgentPromptRequest>,
    ) -> Result<Response<DeleteAgentPromptResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "DeleteAgentPrompt",
            Kind::Write,
            tel_scope(&req.scope),
        );
        call.run(
            async move { not_yet("DeleteAgentPrompt", "AP4") },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn list_agent_prompt_versions(
        &self,
        request: Request<ListAgentPromptVersionsRequest>,
    ) -> Result<Response<ListAgentPromptVersionsResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ListAgentPromptVersions",
            Kind::Read,
            tel_scope(&req.scope),
        );
        call.run(
            async move { not_yet("ListAgentPromptVersions", "AP4") },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn get_agent_prompt_version(
        &self,
        request: Request<GetAgentPromptVersionRequest>,
    ) -> Result<Response<GetAgentPromptVersionResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "GetAgentPromptVersion",
            Kind::Read,
            tel_scope(&req.scope),
        );
        call.run(
            async move { not_yet("GetAgentPromptVersion", "AP4") },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn lookup_write(
        &self,
        request: Request<LookupWriteRequest>,
    ) -> Result<Response<LookupWriteResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(SERVICE, "LookupWrite", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { not_yet("LookupWrite", "AP4") },
            one,
            status_name,
        )
        .await
        .map(Response::new)
    }
}
