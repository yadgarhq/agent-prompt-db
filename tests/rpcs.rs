//! Every declared RPC is served from AP4 on: no stub is left. The five RPCs
//! AP4 serves refuse a request with no scope as `INVALID_ARGUMENT`, before any
//! read, where AP2 and AP3 answered `UNIMPLEMENTED`. The suites
//! `tests/create.rs` to `tests/lookup.rs` cover what each one does.
//!
//! The server under test is the generated `AgentPromptDbServiceServer` around
//! `AgentPromptDb`, the same pair `main` serves, on a real socket. The client
//! names each method by its full gRPC path, so the test also holds the paths
//! to the vendored proto (`yadgar.agentprompt.v1`, PROTO_VERSION).
//!
//! The pool is lazy and never connects: every refusal here comes first.

use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::agent_prompt_db_service_server::AgentPromptDbServiceServer;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::service::AgentPromptDb;

const PACKAGE_SERVICE: &str = "/yadgar.agentprompt.v1.AgentPromptDbService";

/// Serve the service on a fresh loopback port and return a channel to them.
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
async fn the_five_ap4_rpcs_are_served_and_refuse_a_request_with_no_scope() {
    let ch = serve().await;
    let answers = [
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
        assert_eq!(code, Code::InvalidArgument, "{method}: {message}");
        assert!(
            message.contains("scope"),
            "{method}: the refusal names the missing scope: {message}"
        );
    }
}

/// A method the proto does not declare is refused by the generated router,
/// also as `UNIMPLEMENTED`: the router knows only the nine declared ones.
#[tokio::test]
async fn an_undeclared_method_is_unimplemented_too() {
    let ch = serve().await;
    let (code, _) =
        call::<_, GetAgentPromptResponse>(&ch, "Probe", GetAgentPromptRequest::default()).await;
    assert_eq!(code, Code::Unimplemented);
}
