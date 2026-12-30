//! `SyncAgentPrompts` admits `agent-prompt`'s leaf only (seeds SD-AP2,
//! criterion 14), over REAL handshakes.
//!
//! The handler reads the caller's name off the client certificate the
//! listener verified, through `boot::server`, the one function `main` builds
//! its server with, under `required`. Every leaf comes from ONE authority and
//! verifies; only the common name differs. Copied in shape from project-db's
//! `tests/sync_caller.rs`, the precedent for a `-db` sync gate (ADR-0936).

mod support;
use support::*;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::Code;
use yadgar_agent_prompt_db::boot;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::agent_prompt_db_service_server::AgentPromptDbServiceServer;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::{
    SyncAgentPromptsRequest, SyncAgentPromptsResponse,
};
use yadgar_agent_prompt_db::pb::yadgar::common::v1::Scope;
use yadgar_agent_prompt_db::service::AgentPromptDb;

const SERVED_NAME: &str = "localhost";
const PATH: &str = "/yadgar.agentprompt.v1.AgentPromptDbService/SyncAgentPrompts";

/// The chart's shipped `server.limits`, read through `boot::limits`.
fn limits() -> boot::ServerLimits {
    boot::limits(|key| {
        match key {
            "LISTEN_MAX_CONCURRENT_STREAMS" => Some("256"),
            "LISTEN_KEEPALIVE_INTERVAL_SECS" => Some("30"),
            "LISTEN_KEEPALIVE_TIMEOUT_SECS" => Some("10"),
            "LISTEN_MAX_HEADER_LIST_BYTES" => Some("16384"),
            "LISTEN_MAX_CONNECTION_AGE_SECS" => Some("1800"),
            _ => None,
        }
        .map(str::to_string)
    })
    .expect("the chart's shipped limits are in range")
}

/// One authority, its serving leaf, and named client leaves.
struct Pki {
    issuer: CertifiedIssuer<'static, KeyPair>,
    cert_pem: String,
    key_pem: String,
}

impl Pki {
    fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params
            .distinguished_name
            .push(DnType::CommonName, "sync-caller test authority");
        let issuer = CertifiedIssuer::self_signed(params, key).unwrap();

        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![SERVED_NAME.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let cert = params.signed_by(&key, &issuer).unwrap();
        Self {
            issuer,
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }

    /// A client leaf as `platform` issues one: `commonName: <module>-caller`.
    fn client(&self, common_name: &str) -> Identity {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![common_name.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        Identity::from_pem(cert.pem(), key.serialize_pem())
    }
}

/// A PEM file removed on drop, named per test.
struct TempPem(PathBuf);

impl TempPem {
    fn new(test: &str, what: &str, body: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "apdb-sync-caller-{}-{test}-{what}.pem",
            std::process::id()
        ));
        std::fs::write(&path, body).unwrap();
        Self(path)
    }
}

impl Drop for TempPem {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Serve the real service over `db` through `boot::server`, under `required`.
async fn serve(test: &str, pki: &Pki, db: AgentPromptDb) -> (u16, [TempPem; 3]) {
    let cert = TempPem::new(test, "cert", &pki.cert_pem);
    let key = TempPem::new(test, "key", &pki.key_pem);
    let ca = TempPem::new(test, "ca", &pki.issuer.pem());
    let (c, k, a) = (
        cert.0.display().to_string(),
        key.0.display().to_string(),
        ca.0.display().to_string(),
    );
    let tls = boot::listener(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("1".to_string()),
        "LISTEN_TLS_CERT_FILE" => Some(c.clone()),
        "LISTEN_TLS_KEY_FILE" => Some(k.clone()),
        "LISTEN_TLS_CLIENT_AUTH" => Some("required".to_string()),
        "LISTEN_TLS_CLIENT_CA_FILE" => Some(a.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();

    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let router = boot::server(Some(&tls), &limits())
        .unwrap()
        .add_service(AgentPromptDbServiceServer::new(db));
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (port, [cert, key, ca])
}

/// Dial as the holder of `identity` and send one `SyncAgentPrompts`.
async fn sync_over_tls(
    port: u16,
    pki: &Pki,
    identity: Identity,
    req: SyncAgentPromptsRequest,
) -> Result<SyncAgentPromptsResponse, tonic::Status> {
    let channel: Channel = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(10))
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(pki.issuer.pem()))
                .domain_name(SERVED_NAME)
                .identity(identity),
        )
        .unwrap()
        .connect()
        .await
        .expect("the handshake completes");
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.unwrap();
    grpc.unary(
        tonic::Request::new(req),
        PathAndQuery::from_static(PATH),
        tonic_prost::ProstCodec::default(),
    )
    .await
    .map(tonic::Response::into_inner)
}

fn one() -> SyncAgentPromptsRequest {
    sync_req(GOVERNED, vec![p("governed/org/pattern/review", "c")], false)
}

/// `agent-prompt`'s leaf reaches the store and the sync applies.
#[tokio::test]
async fn agent_prompt_s_leaf_is_admitted_and_the_sync_applies() {
    let w = World::fresh("agent_prompt_db_sync_caller_admitted").await;
    let pki = Pki::new();
    let (port, _files) = serve("admitted", &pki, AgentPromptDb::new(w.pool.clone())).await;
    let r = sync_over_tls(port, &pki, pki.client("agent-prompt-caller"), one())
        .await
        .expect("agent-prompt-caller is admitted");
    assert_eq!(counts(&r), (1, 0, 0, 0, 0, 1));
}

/// Every OTHER verifying leaf is refused `PERMISSION_DENIED`, the seeder's
/// included: the seeder calls `agent-prompt`, never this store. Nothing is
/// written.
#[tokio::test]
async fn every_other_verifying_leaf_is_refused_and_nothing_is_written() {
    let w = World::fresh("agent_prompt_db_sync_caller_refused").await;
    let pki = Pki::new();
    let (port, _files) = serve("refused", &pki, AgentPromptDb::new(w.pool.clone())).await;
    for name in [
        "seeder-caller",
        "gateway-caller",
        "agent-prompt-db-caller",
        "Agent-Prompt-Caller",
    ] {
        let err = sync_over_tls(port, &pki, pki.client(name), one())
            .await
            .expect_err(name);
        assert_eq!(err.code(), Code::PermissionDenied, "{name}: {err:?}");
        assert!(err.message().contains(name), "{name}: {}", err.message());
    }
    assert_eq!(w.prompt_rows().await, 0);
}

/// ADR-1888: the right leaf is not enough. A scope whose `user_id` is not U0
/// (a real user, an empty id, no scope at all, a near-miss) is refused
/// `PERMISSION_DENIED` before any write, and the leaf alone still reads as
/// admitted on the U0 case above.
#[tokio::test]
async fn the_right_leaf_with_a_scope_other_than_u0_is_refused_and_nothing_is_written() {
    let w = World::fresh("agent_prompt_db_sync_caller_scope_refused").await;
    let pki = Pki::new();
    let (port, _files) = serve("scope-refused", &pki, AgentPromptDb::new(w.pool.clone())).await;
    let others: [(&str, Option<Scope>); 5] = [
        (
            "a real user",
            scope_of("yadgar:user:0192f0a0-0000-7000-8000-000000000042"),
        ),
        ("the old seeder principal", scope_of("yadgar:system:seeder")),
        ("an empty user id", scope_of("")),
        ("a near-miss of U0", scope_of(&format!("{U0} "))),
        ("no scope", None),
    ];
    for (what, scope) in others {
        let mut req = one();
        req.scope = scope;
        let err = sync_over_tls(port, &pki, pki.client("agent-prompt-caller"), req)
            .await
            .expect_err(what);
        assert_eq!(err.code(), Code::PermissionDenied, "{what}: {err:?}");
    }
    assert_eq!(w.prompt_rows().await, 0);
}

/// ADR-1888: the U0 scope does not rescue a wrong leaf.
#[tokio::test]
async fn a_wrong_leaf_with_the_u0_scope_is_refused_and_nothing_is_written() {
    let w = World::fresh("agent_prompt_db_sync_caller_wrong_leaf_u0").await;
    let pki = Pki::new();
    let (port, _files) = serve("wrong-leaf-u0", &pki, AgentPromptDb::new(w.pool.clone())).await;
    for name in ["seeder-caller", "gateway-caller"] {
        let err = sync_over_tls(port, &pki, pki.client(name), one())
            .await
            .expect_err(name);
        assert_eq!(err.code(), Code::PermissionDenied, "{name}: {err:?}");
    }
    assert_eq!(w.prompt_rows().await, 0);
}

/// A scope carrying only `user_id`.
fn scope_of(user_id: &str) -> Option<Scope> {
    Some(Scope {
        user_id: user_id.into(),
        request_id: "r1".into(),
        ..Default::default()
    })
}

/// The check runs before any connection is taken: a pool that points nowhere
/// still answers `PERMISSION_DENIED`, and a call with no certificate at all
/// (no TLS) is refused the same way.
#[tokio::test]
async fn the_check_runs_before_the_store() {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy("mysql://nobody:nothing@127.0.0.1:1/nowhere")
        .unwrap();
    let db = AgentPromptDb::new(pool);
    let err = db
        .sync_as(Some("seeder-caller"), one(), yadgar_dial::Deadline::none())
        .await
        .expect_err("refused");
    assert_eq!(err.code(), Code::PermissionDenied);
    let err = db
        .sync_as(None, one(), yadgar_dial::Deadline::none())
        .await
        .expect_err("no caller");
    assert_eq!(err.code(), Code::PermissionDenied);
}
