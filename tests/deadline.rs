//! ADR-1019: the caller's deadline bounds the pool acquire, and a handler
//! dropped at that deadline leaves the pool clean. Modelled on tag-db's
//! `tests/deadline.rs` (task-db v0.11.58's before it).

mod support;

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use sqlx::Row as _;
use support::*;
use tonic::{Code, Request, Status};
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::agent_prompt_db_service_server::AgentPromptDbService as _;
use yadgar_agent_prompt_db::pb::yadgar::agentprompt::v1::*;
use yadgar_agent_prompt_db::txn::acquire;
use yadgar_dial::Deadline;

/// An acquire ceiling of 10 s, a caller that sends `grpc-timeout` 1 s, and an
/// answer within 1 s plus margin.
const CEILING: Duration = Duration::from_secs(10);
const CALLER: Duration = Duration::from_secs(1);
const WITHIN: Duration = Duration::from_secs(2);

fn with_deadline<T>(message: T, timeout: Option<Duration>) -> Request<T> {
    let mut request = Request::new(message);
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    request
}

/// Every RPC AP3 serves, so each acquire site is driven.
async fn every_rpc(w: &World, timeout: Option<Duration>) -> Vec<(&'static str, Status, Duration)> {
    let mut seen = Vec::new();
    macro_rules! run {
        ($name:literal, $call:expr) => {{
            let started = Instant::now();
            let status = $call
                .await
                .expect_err(concat!($name, " answered with the pool held"));
            seen.push(($name, status, started.elapsed()));
        }};
    }
    run!(
        "CreateAgentPrompt",
        w.db.create_agent_prompt(with_deadline(create_req(PATTERN, "late", "c"), timeout))
    );
    run!(
        "GetAgentPrompt",
        w.db.get_agent_prompt(with_deadline(
            GetAgentPromptRequest {
                scope: s1(),
                id: "yadgar:agent-prompt:00000000-0000-7000-8000-000000000000".into(),
            },
            timeout
        ))
    );
    run!(
        "ResolveAgentPrompts",
        w.db.resolve_agent_prompts(with_deadline(
            ResolveAgentPromptsRequest {
                scope: s1(),
                kind: PATTERN,
                names: vec!["x".into()],
            },
            timeout
        ))
    );
    run!(
        "ListAgentPrompts",
        w.db.list_agent_prompts(with_deadline(
            ListAgentPromptsRequest {
                scope: s1(),
                ..Default::default()
            },
            timeout
        ))
    );
    seen
}

#[tokio::test]
async fn an_exhausted_pool_answers_deadline_exceeded_inside_the_callers_deadline() {
    let w = World::exhaustible("agent_prompt_db_deadline_exhausted", CEILING).await;
    let _only = w.pool.acquire().await.expect("hold the only connection");
    for (rpc, status, elapsed) in every_rpc(&w, Some(CALLER)).await {
        assert_eq!(
            status.code(),
            Code::DeadlineExceeded,
            "{rpc} answered {status:?} instead of DEADLINE_EXCEEDED"
        );
        assert!(
            elapsed < WITHIN,
            "{rpc} took {elapsed:?}: the acquire waited toward its {CEILING:?} ceiling"
        );
    }
    drop(_only);
    assert_eq!(w.prompt_rows().await, 0, "no row was written");
}

#[tokio::test]
async fn without_a_deadline_the_acquire_still_fails_at_its_own_ceiling() {
    let ceiling = Duration::from_millis(400);
    let w = World::exhaustible("agent_prompt_db_deadline_none", ceiling).await;
    let _only = w.pool.acquire().await.expect("hold the only connection");
    for (rpc, status, elapsed) in every_rpc(&w, None).await {
        assert_eq!(status.code(), Code::Unavailable, "{rpc}: {status:?}");
        assert!(elapsed >= ceiling, "{rpc} gave up after {elapsed:?}");
    }
}

#[tokio::test]
async fn a_deadline_already_spent_answers_without_touching_the_pool() {
    let w = World::exhaustible("agent_prompt_db_deadline_spent", CEILING).await;
    let started = Instant::now();
    let Err(err) = acquire(&w.pool, Deadline::after(Duration::from_millis(10))).await else {
        panic!("a 10ms budget is inside the 50ms margin, and the acquire went ahead");
    };
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(started.elapsed() < Duration::from_millis(50));
}

/// How many times the dropped-`BEGIN` test tries to catch `BEGIN` on the wire.
const ATTEMPTS: usize = 50;

async fn in_transaction(w: &World) -> u64 {
    let mut conn = w.pool.acquire().await.expect("acquire");
    sqlx::query("SELECT @@in_transaction AS t")
        .fetch_one(&mut *conn)
        .await
        .expect("select")
        .get::<u64, _>("t")
}

#[tokio::test]
async fn a_begin_dropped_on_the_wire_leaves_the_next_borrower_outside_any_transaction() {
    let w = World::exhaustible("agent_prompt_db_deadline_begin_drop", CEILING).await;
    assert_eq!(in_transaction(&w).await, 0, "the fixture starts clean");

    // ONE POLL writes `BEGIN` and reads whatever has arrived. A fast engine
    // can answer before that poll returns, and then there is nothing on the
    // wire to drop. Such an attempt is rolled back and tried again.
    let mut pending = None;
    for _ in 0..ATTEMPTS {
        let mut held = acquire(&w.pool, Deadline::none()).await.expect("acquire");
        let answered = {
            let mut begin = pin!(held.begin());
            match poll_fn(|cx| Poll::Ready(begin.as_mut().poll(cx))).await {
                Poll::Pending => None,
                Poll::Ready(tx) => Some(tx.expect("begin").rollback().await),
            }
        };
        match answered {
            None => {
                pending = Some(held);
                break;
            }
            Some(rolled_back) => rolled_back.expect("rollback"),
        }
    }
    let held = pending.unwrap_or_else(|| {
        panic!("BEGIN answered inside one poll {ATTEMPTS} times; the drop tests nothing")
    });
    drop(held);
    assert_eq!(
        in_transaction(&w).await,
        0,
        "the connection went back to the pool inside the dropped handler's transaction"
    );
}
