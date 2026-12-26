//! Every RPC of `AgentPromptDbService` answers `UNIMPLEMENTED` (stage AP2,
//! criterion 7). AP3 and AP4 replace the stubs one by one.
//!
//! The server under test is the generated `AgentPromptDbServiceServer` around
//! `AgentPromptDb`, the same pair `main` serves, on a real socket. The client
//! names each method by its full gRPC path, so the test also holds the paths
//! to the vendored proto (`yadgar.agentprompt.v1`, PROTO_VERSION).
//!
//! The pool is lazy and never connects: no stub reads the store.

use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::agent_prompt_db_service_server::AgentPromptDbServiceServer;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::service::AgentPromptDb;

const PACKAGE_SERVICE: &str = "/yadgar.agentprompt.v1.AgentPromptDbService";

/// Serve the stubs on a fresh loopback port and return a channel to them.
async fn serve() -> Channel {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .connect_lazy("mysql://unused@127.0.0.1:1/unused")
        .expect("a lazy pool never connects");
    tokio::spawn(
        Server::builder()
            .add_service(AgentPromptDbServiceServer::new(AgentPromptDb::new(pool)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    Endpoint::from_shared(format!("http://{addr}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect")
}

/// Call `method` with `request` and return the status code it answered.
async fn call<Req, Resp>(channel: &Channel, method: &str, request: Req) -> (Code, String)
where
    Req: prost::Message + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::try_from(format!("{PACKAGE_SERVICE}/{method}")).expect("path");
    let answer = grpc
        .unary::<Req, Resp, _>(Request::new(request), path, ProstCodec::default())
        .await;
    match answer {
        Ok(_) => (Code::Ok, String::new()),
        Err(status) => (status.code(), status.message().to_string()),
    }
}

#[tokio::test]
async fn all_nine_rpcs_answer_unimplemented() {
    let ch = serve().await;
    let answers = [
        (
            "CreateAgentPrompt",
            call::<_, CreateAgentPromptResponse>(
                &ch,
                "CreateAgentPrompt",
                CreateAgentPromptRequest::default(),
            )
            .await,
        ),
        (
            "GetAgentPrompt",
            call::<_, GetAgentPromptResponse>(
                &ch,
                "GetAgentPrompt",
                GetAgentPromptRequest::default(),
            )
            .await,
        ),
        (
            "ResolveAgentPrompts",
            call::<_, ResolveAgentPromptsResponse>(
                &ch,
                "ResolveAgentPrompts",
                ResolveAgentPromptsRequest::default(),
            )
            .await,
        ),
        (
            "ListAgentPrompts",
            call::<_, ListAgentPromptsResponse>(
                &ch,
                "ListAgentPrompts",
                ListAgentPromptsRequest::default(),
            )
            .await,
        ),
        (
            "UpdateAgentPrompt",
            call::<_, UpdateAgentPromptResponse>(
                &ch,
                "UpdateAgentPrompt",
                UpdateAgentPromptRequest::default(),
            )
            .await,
        ),
        (
            "DeleteAgentPrompt",
            call::<_, DeleteAgentPromptResponse>(
                &ch,
                "DeleteAgentPrompt",
                DeleteAgentPromptRequest::default(),
            )
            .await,
        ),
        (
            "ListAgentPromptVersions",
            call::<_, ListAgentPromptVersionsResponse>(
                &ch,
                "ListAgentPromptVersions",
                ListAgentPromptVersionsRequest::default(),
            )
            .await,
        ),
        (
            "GetAgentPromptVersion",
            call::<_, GetAgentPromptVersionResponse>(
                &ch,
                "GetAgentPromptVersion",
                GetAgentPromptVersionRequest::default(),
            )
            .await,
        ),
        (
            "LookupWrite",
            call::<_, LookupWriteResponse>(&ch, "LookupWrite", LookupWriteRequest::default()).await,
        ),
    ];
    for (method, (code, message)) in answers {
        assert_eq!(code, Code::Unimplemented, "{method}: {message}");
        assert!(
            message.contains(method) && message.contains("AP"),
            "{method}: the refusal names the method and the stage that serves it: {message}"
        );
    }
}

/// A method the proto does not declare is refused by the generated router,
/// also as `UNIMPLEMENTED`: the stubs above are the nine declared ones, and
/// the router knows no other.
#[tokio::test]
async fn an_undeclared_method_is_unimplemented_too() {
    let ch = serve().await;
    let (code, _) =
        call::<_, GetAgentPromptResponse>(&ch, "Probe", GetAgentPromptRequest::default()).await;
    assert_eq!(code, Code::Unimplemented);
}
