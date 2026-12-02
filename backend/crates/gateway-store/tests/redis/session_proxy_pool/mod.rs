//! 在真实 Redis 的独立连接间验证会话抢占、出口复用、续期与过期凭证隔离

use std::time::Duration;

use futures::future::join_all;
use redis::{Client, Script, aio::ConnectionManager};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

const ACQUIRE: &str = include_str!("../../../src/redis/session_proxy_pool/acquire.lua");
const MAINTAIN: &str = include_str!("../../../src/redis/session_proxy_pool/maintain.lua");
const OCCUPANCY: &str = include_str!("../../../src/redis/session_proxy_pool/occupancy.lua");

#[derive(Clone)]
struct ClientPool {
    connection: ConnectionManager,
    prefix: String,
}

#[derive(Clone, Copy)]
struct Policy<'a> {
    candidates: &'a [&'a str],
    fixed: Option<&'a str>,
    endpoint_generation: u8,
    limit: u32,
    active_ms: u64,
    idle_ms: u64,
}

impl ClientPool {
    async fn pair() -> Option<(Self, Self)> {
        let client = Client::open(crate::support::test_env("CPR_TEST_REDIS_URL")?).unwrap();
        let (a, b) = tokio::try_join!(
            client.get_connection_manager(),
            client.get_connection_manager()
        )
        .unwrap();
        let prefix = format!("cpr-test:{{{}}}", Uuid::new_v4());
        Some((
            Self {
                connection: a,
                prefix: prefix.clone(),
            },
            Self {
                connection: b,
                prefix,
            },
        ))
    }

    async fn claim(&self, session: &str, token: &str, p: Policy<'_>) -> (String, String) {
        self.claim_expected(session, token, p, "").await
    }

    async fn claim_expected(
        &self,
        session: &str,
        token: &str,
        p: Policy<'_>,
        expected: &str,
    ) -> (String, String) {
        let candidates = if let Some(id) = p.fixed {
            vec![id]
        } else {
            p.candidates.to_vec()
        };
        let mut original: Option<String> = None;
        for _ in 0..2 {
            let ids: Vec<_> = candidates
                .iter()
                .copied()
                .chain(original.as_deref())
                .collect();
            let script = Script::new(ACQUIRE);
            let mut call = script.prepare_invoke();
            call.key(format!("{}:binding:{session}", self.prefix))
                .key(format!("{}:active:{session}", self.prefix));
            for id in &ids {
                call.key(format!("{}:proxy:{id}", self.prefix));
            }
            call.arg(session)
                .arg(token)
                .arg(p.active_ms)
                .arg(p.idle_ms)
                .arg(p.limit)
                .arg(p.fixed.unwrap_or_default())
                .arg(candidates.len());
            for id in &ids {
                let endpoint: [u8; 32] =
                    Sha256::digest(format!("{id}:{}", p.endpoint_generation)).into();
                call.arg(*id).arg(endpoint.as_slice());
            }
            call.arg(expected);
            let reply: (String, String) = call
                .invoke_async(&mut self.connection.clone())
                .await
                .unwrap();
            if reply.0 != "original" {
                return reply;
            }
            original = Some(reply.1);
        }
        panic!("unchanged bound proxy should be found on a second claim");
    }

    async fn maintain(
        &self,
        session: &str,
        token: &str,
        wire: &str,
        renew_ms: Option<u64>,
    ) -> bool {
        let script = Script::new(MAINTAIN);
        let mut call = script.prepare_invoke();
        call.key(format!("{}:binding:{session}", self.prefix))
            .key(format!("{}:active:{session}", self.prefix));
        if let Some(id) = wire.strip_prefix("p:") {
            call.key(format!("{}:proxy:{id}", self.prefix));
        }
        call.arg(session)
            .arg(token)
            .arg(wire)
            .arg(if renew_ms.is_some() {
                "renew"
            } else {
                "release"
            })
            .arg(renew_ms.unwrap_or(0));
        call.invoke_async(&mut self.connection.clone())
            .await
            .unwrap()
    }

    async fn count(&self, proxy: &str) -> u64 {
        let counts: Vec<u64> = Script::new(OCCUPANCY)
            .key(format!("{}:proxy:{proxy}", self.prefix))
            .invoke_async(&mut self.connection.clone())
            .await
            .unwrap();
        counts[0]
    }

    async fn await_empty(&self, proxy: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.count(proxy).await != 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expired sessions must free proxy capacity without traffic");
    }
}

fn policy() -> Policy<'static> {
    Policy {
        candidates: &["A"],
        fixed: None,
        endpoint_generation: 1,
        limit: 1,
        active_ms: 10_000,
        idle_ms: 5_000,
    }
}

#[tokio::test]
async fn independent_gateways_share_one_budget_and_full_pool_records_sticky_direct() {
    let Some((a, b)) = ClientPool::pair().await else {
        return;
    };
    let p = Policy {
        limit: 10,
        idle_ms: 0,
        ..policy()
    };
    let sessions: Vec<_> = (0..24)
        .map(|n| format!("account-{}-session-{n}", n % 2))
        .collect();
    let claims = join_all(sessions.iter().enumerate().map(|(n, s)| {
        if n % 2 == 0 {
            a.claim(s, "run", p)
        } else {
            b.claim(s, "run", p)
        }
    }))
    .await;
    assert_eq!(
        claims
            .iter()
            .filter(|(outcome, route)| outcome == "ok" && route == "p:A")
            .count(),
        10
    );
    assert_eq!(
        claims
            .iter()
            .filter(|(outcome, route)| outcome == "ok" && route == "direct")
            .count(),
        14
    );
    assert_eq!(b.count("A").await, 10);
    assert_eq!(
        a.claim(
            "fixed-other",
            "req",
            Policy {
                fixed: Some("A"),
                ..p
            }
        )
        .await
        .0,
        "full"
    );
    let winner = claims.iter().position(|r| r.1 == "p:A").unwrap();
    let direct = claims.iter().position(|r| r.1 == "direct").unwrap();
    assert!(b.maintain(&sessions[winner], "run", "p:A", None).await);
    let sticky = Policy {
        idle_ms: 5_000,
        ..p
    };
    assert_eq!(
        a.claim(&sessions[direct], "parallel", sticky).await.1,
        "direct"
    );
    assert!(a.maintain(&sessions[direct], "run", "direct", None).await);
    assert!(
        b.maintain(&sessions[direct], "parallel", "direct", None)
            .await
    );
    assert_eq!(
        a.claim(&sessions[direct], "after-idle", sticky).await.1,
        "direct"
    );
    assert_eq!(
        b.claim(
            &sessions[direct],
            "forced",
            Policy {
                fixed: Some("A"),
                ..p
            }
        )
        .await
        .0,
        "conflict"
    );
    assert_eq!(
        a.claim(
            "new-fixed",
            "req",
            Policy {
                fixed: Some("A"),
                ..p
            }
        )
        .await
        .1,
        "p:A"
    );
}

#[tokio::test]
async fn concurrent_reuse_survives_removed_members_and_lower_limits_without_moving() {
    let Some((a, b)) = ClientPool::pair().await else {
        return;
    };
    let p = Policy {
        limit: 2,
        idle_ms: 0,
        ..policy()
    };
    let (left, right) = tokio::join!(
        a.claim("same", "first", p),
        b.claim(
            "same",
            "second",
            Policy {
                candidates: &["B"],
                ..p
            }
        )
    );
    assert_eq!(left, right);
    let wire = &left.1;
    let proxy = wire.strip_prefix("p:").unwrap();
    let fixed = Policy {
        fixed: Some(proxy),
        ..p
    };
    assert_eq!(a.count(proxy).await, 1);
    assert_eq!(a.claim("other-account", "third", fixed).await.1, *wire);
    let lowered = Policy { limit: 1, ..fixed };
    assert_eq!(b.claim("same", "resumed", lowered).await.1, *wire);
    assert_eq!(b.claim("fresh", "blocked", lowered).await.0, "full");
    assert!(a.maintain("same", "first", wire, None).await);
    assert!(a.maintain("same", "second", wire, None).await);
    assert_eq!(b.count(proxy).await, 2);
    assert!(b.maintain("other-account", "third", wire, None).await);
    assert_eq!(a.claim("fresh", "still-full", lowered).await.0, "full");
    assert!(b.maintain("same", "resumed", wire, None).await);
    assert_eq!(a.claim("fresh", "allowed", lowered).await.1, *wire);
}

#[tokio::test]
async fn running_tokens_outlive_idle_retention_and_old_tokens_cannot_touch_reacquisition() {
    let Some((a, b)) = ClientPool::pair().await else {
        return;
    };
    let p = Policy {
        active_ms: 650,
        idle_ms: 150,
        ..policy()
    };
    assert_eq!(a.claim("sticky", "old", p).await.1, "p:A");
    assert!(b.maintain("sticky", "old", "p:A", Some(5_000)).await);
    tokio::time::sleep(Duration::from_millis(950)).await;
    assert_eq!(a.count("A").await, 1);
    assert_eq!(
        b.claim(
            "other",
            "blocked",
            Policy {
                fixed: Some("A"),
                ..p
            }
        )
        .await
        .0,
        "full"
    );
    assert!(a.maintain("sticky", "old", "p:A", None).await);
    assert_eq!(a.count("A").await, 1);
    a.await_empty("A").await;
    assert_eq!(b.claim("sticky", "new", policy()).await.1, "p:A");
    assert!(!a.maintain("sticky", "old", "p:A", Some(20_000)).await);
    assert!(!a.maintain("sticky", "old", "p:A", None).await);
    assert_eq!(b.count("A").await, 1);
    let crashed = Policy {
        candidates: &["B"],
        active_ms: 80,
        idle_ms: 100,
        ..p
    };
    assert_eq!(a.claim("crashed-process", "orphan", crashed).await.1, "p:B");
    b.await_empty("B").await;
    assert!(
        !a.maintain("crashed-process", "orphan", "p:B", Some(1_000))
            .await
    );
}

#[tokio::test]
async fn an_original_outside_the_new_shortlist_is_returned_without_touching_its_idle_deadline() {
    let Some((a, b)) = ClientPool::pair().await else {
        return;
    };
    let p = Policy {
        candidates: &["nearest", "second"],
        ..policy()
    };
    assert_eq!(a.claim("bound", "first", p).await.1, "p:nearest");
    assert_eq!(b.claim("another", "second", p).await.1, "p:second");
    assert!(a.maintain("bound", "first", "p:nearest", None).await);
    let key = format!("{}:binding:bound", a.prefix);
    let active = format!("{}:active:bound", a.prefix);
    let mut connection = b.connection;
    let before: i64 = redis::cmd("PTTL")
        .arg(&key)
        .query_async(&mut connection)
        .await
        .unwrap();
    let outcome: (String, String) = Script::new(ACQUIRE)
        .key(&key)
        .key(&active)
        .arg("bound")
        .arg("rejected")
        .arg(20_000)
        .arg(60_000)
        .arg(1)
        .arg("")
        .arg(0)
        .arg("")
        .invoke_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(outcome, ("original".to_owned(), "nearest".to_owned()));
    let after: i64 = redis::cmd("PTTL")
        .arg(&key)
        .query_async(&mut connection)
        .await
        .unwrap();
    let live: u64 = redis::cmd("ZCARD")
        .arg(&active)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!((1..=before).contains(&after));
    assert_eq!(live, 0);
}

#[tokio::test]
async fn native_continuation_only_touches_an_existing_matching_exit() {
    let Some((a, b)) = ClientPool::pair().await else {
        return;
    };
    let off = Policy {
        candidates: &["B"],
        idle_ms: 0,
        ..policy()
    };
    assert_eq!(
        b.claim_expected("session", "expired", off, "p:A").await.0,
        "conflict"
    );
    assert_eq!(b.count("B").await, 0);
    assert_eq!(a.claim("session", "owner", off).await.1, "p:B");
    assert_eq!(
        b.claim_expected("session", "wrong", off, "p:A").await.0,
        "conflict"
    );
    assert_eq!(
        b.claim_expected("session", "right", off, "p:B").await.1,
        "p:B"
    );
    assert!(a.maintain("session", "owner", "p:B", None).await);
    assert_eq!(a.count("B").await, 1);
    assert!(b.maintain("session", "right", "p:B", None).await);
    assert_eq!(a.count("B").await, 0, "a rejected delta must not extend B");
    let direct = Policy {
        candidates: &[],
        ..off
    };
    assert_eq!(a.claim("direct", "owner", direct).await.1, "direct");
    assert_eq!(
        b.claim_expected("direct", "ok", off, "direct").await.1,
        "direct"
    );
    assert_eq!(
        b.claim_expected("absent", "no", direct, "direct").await.0,
        "conflict"
    );
}

#[tokio::test]
async fn changed_endpoint_rejects_without_renewing_then_rebinds_after_idle_expiry() {
    let Some((a, b)) = ClientPool::pair().await else {
        return;
    };
    let old = Policy {
        idle_ms: 1_300,
        ..policy()
    };
    assert_eq!(a.claim("session", "old", old).await.1, "p:A");
    assert!(a.maintain("session", "old", "p:A", None).await);
    let changed = Policy {
        fixed: Some("A"),
        endpoint_generation: 2,
        idle_ms: 60_000,
        ..old
    };
    assert_eq!(
        b.claim("session", "rejected", changed).await.0,
        "unavailable"
    );
    assert!(!b.maintain("session", "rejected", "p:A", Some(60_000)).await);
    assert_eq!(a.claim("another", "blocked", changed).await.0, "full");
    a.await_empty("A").await;
    assert_eq!(b.claim("session", "new", changed).await.1, "p:A");
    assert!(b.maintain("session", "new", "p:A", None).await);
}
