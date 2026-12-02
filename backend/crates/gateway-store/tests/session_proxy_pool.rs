//! 验证管理端保存的代理策略、推理出口分配和跨账号实时占用

use std::time::Duration;

use gateway_admin::{
    model::{
        MutationActor, MutationContext,
        proxies::{NewProxy, ProxyRecord, ProxyTestResult, UpdateProxy},
        session_proxy_pool::{
            SessionProxyBindingStrategy::{self, AccountFirst, SessionFirst},
            SessionProxyMemberMode,
        },
    },
    ports::{proxy::ProxyStore, session_proxy_pool::SessionProxyPoolStore},
};
use gateway_core::{
    account::{
        CredentialRevision, NewProviderAccount, OutboundProxy, PlaintextCredential,
        ProviderAccount, ProviderAccountId,
    },
    lifecycle::CancellationToken,
    provider_ports::{
        SessionProxyAssignment, SessionProxyError, SessionProxyPoolPort, SessionProxyRoute,
    },
    routing::ProviderKind,
};
use gateway_store::{StoreBundle, StoreConfig};
use serde_json::json;
use url::Url;

use crate::{
    postgres::TestDatabase,
    support::{config_connection, test_env},
};

pub(super) async fn isolated_store(label: &str) -> Option<(TestDatabase, StoreBundle)> {
    let redis = Url::parse(&test_env("CPR_TEST_REDIS_URL")?).unwrap();
    let mut pg = Url::parse(&test_env("CPR_TEST_DATABASE_URL")?).unwrap();
    let db = TestDatabase::create(label).await?;
    let schema: String = sqlx::query_scalar("select current_schema()::text")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    pg.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let mut config: StoreConfig = serde_json::from_value(json!({
        "database": config_connection(pg), "redis": config_connection(redis),
    }))
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    config.resolve_and_validate(dir.path()).unwrap();
    let bundle = gateway_store::initialize(config).await.unwrap();
    Some((db, bundle))
}

pub(super) fn context() -> MutationContext {
    MutationContext {
        actor: MutationActor::System,
        request_id: "session_proxy_routing".into(),
    }
}

pub(super) async fn healthy_proxy(proxies: &dyn ProxyStore, name: &str) -> ProxyRecord {
    proxies
        .create(
            NewProxy {
                name: name.into(),
                proxy: OutboundProxy::parse(&format!("http://{name}.example.invalid:8080"))
                    .unwrap(),
                auto_location: false,
                location: None,
                test: Some(ProxyTestResult {
                    success: true,
                    latency_ms: 10,
                    location: Default::default(),
                    exit_ip: None,
                    exit_ipv4: None,
                    exit_ipv6: None,
                    message: String::new(),
                }),
            },
            &context(),
        )
        .await
        .unwrap()
        .record
}

pub(super) async fn account(
    bundle: &StoreBundle,
    name: &str,
    fixed: Option<&ProxyRecord>,
) -> ProviderAccount {
    let accounts = bundle.provider_ports().accounts();
    let id = ProviderAccountId::new(name).unwrap();
    accounts
        .create_account(NewProviderAccount {
            account: ProviderAccount::new(
                id.clone(),
                ProviderKind::new("openai").unwrap(),
                name.into(),
                None,
                "api_key".into(),
                CredentialRevision::new(1).unwrap(),
                None,
            )
            .with_outbound_proxy(fixed.map(|p| p.proxy.clone())),
            credential: PlaintextCredential::new(Default::default()),
            model_access: None,
        })
        .await
        .unwrap();
    accounts
        .get_account(&id)
        .await
        .unwrap()
        .expect("persisted account")
}

pub(super) async fn save_policy(
    policy: &dyn SessionProxyPoolStore,
    member: &str,
    strategy: SessionProxyBindingStrategy,
    enabled: bool,
) {
    let mut next = policy.load().await.unwrap().settings;
    next.enabled = enabled;
    next.member_mode = SessionProxyMemberMode::Selected;
    next.member_ids = vec![member.to_owned()];
    next.binding_strategy = strategy;
    next.max_sessions_per_proxy = 2;
    next.idle_ttl_minutes = 1;
    policy.replace(&next, &context()).await.unwrap();
}

fn edit_proxy(proxy: &ProxyRecord) -> UpdateProxy {
    UpdateProxy {
        id: proxy.id.clone(),
        name: proxy.name.clone(),
        revision: proxy.revision,
        enabled: None,
        proxy: None,
        auto_location: None,
        location: None,
        test: None,
        max_websocket_connections: None,
    }
}

pub(super) fn assert_proxy(route: &SessionProxyRoute, expected: &ProxyRecord) {
    let SessionProxyRoute::Proxy { id, proxy, .. } = route else {
        panic!("expected proxy {}, got direct", expected.id);
    };
    assert_eq!(id, &expected.id);
    assert_eq!(proxy, &expected.proxy);
}

pub(super) async fn claim(
    pool: &dyn SessionProxyPoolPort,
    account: &ProviderAccount,
    session: &str,
) -> SessionProxyAssignment {
    pool.acquire(account, Some(session), CancellationToken::new())
        .await
        .unwrap()
        .expect("enabled pool")
}

#[tokio::test]
async fn account_first_shares_fixed_and_automatic_capacity_across_accounts() {
    let Some((db, bundle)) = isolated_store("proxy_capacity").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let policy = proxies.session_proxy_pool().expect("admin pool");
    let pool = bundle
        .provider_ports()
        .session_proxy_pool()
        .expect("provider pool");
    let member = healthy_proxy(proxies.as_ref(), "shared").await;
    let a = account(&bundle, "acct_fixed", Some(&member)).await;
    let b = account(&bundle, "acct_automatic", None).await;
    save_policy(policy, &member.id, AccountFirst, true).await;

    // 代理 ID 由数据库生成；会话也按它隔离，以便多个测试共享同一个 Redis
    let root_a = format!("{}:a", member.id);
    let root_b = format!("{}:b", member.id);
    let root_c = format!("{}:c", member.id);
    let (fixed, automatic) = tokio::join!(
        claim(pool.as_ref(), &a, &root_a),
        claim(pool.as_ref(), &b, &root_b)
    );
    assert_proxy(&fixed.route, &member);
    assert_proxy(&automatic.route, &member);
    let overlapping = claim(pool.as_ref(), &b, &root_a).await;
    assert_proxy(&overlapping.route, &member);

    assert_eq!(
        policy
            .load()
            .await
            .unwrap()
            .occupancy
            .expect("Redis occupancy")
            .get(&member.id),
        Some(&2)
    );
    assert_eq!(
        pool.acquire(&a, Some(&root_c), CancellationToken::new())
            .await
            .err(),
        Some(SessionProxyError::Full)
    );
    let overflow = claim(pool.as_ref(), &b, &root_c).await;
    assert!(matches!(overflow.route, SessionProxyRoute::Direct));

    for assignment in [fixed, automatic, overlapping, overflow] {
        assignment.guard.release().await.unwrap();
    }
    assert_eq!(
        policy
            .load()
            .await
            .unwrap()
            .occupancy
            .expect("idle occupancy")
            .get(&member.id),
        Some(&2)
    );
    drop((pool, proxies, bundle));
    db.close().await;
}

#[tokio::test]
async fn all_mode_assigns_a_new_129th_proxy_after_the_first_128_are_full() {
    let Some((db, bundle)) = isolated_store("pool_129").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let policy = proxies.session_proxy_pool().unwrap();
    let pool = bundle.provider_ports().session_proxy_pool().unwrap();
    let account = account(&bundle, "acct_pool_129", None).await;
    let prefix = uuid::Uuid::new_v4().simple().to_string();
    // 前 128 个出口都比最后加入的出口快，新增出口必须从实际候选的第 129 位获配
    sqlx::query(
        "insert into outbound_proxies(id,name,proxy_url,last_test_at,last_test_success,last_test_latency_ms)
         select $1::text || '-' || i, 'Proxy ' || i, 'http://pool' || i || '.example.invalid:8080', now(), true, 1
         from generate_series(1,128) as i",
    )
    .bind(&prefix)
    .execute(&db.pool)
    .await
    .unwrap();
    let mut settings = policy.load().await.unwrap().settings;
    settings.enabled = true;
    settings.member_mode = SessionProxyMemberMode::All;
    settings.max_sessions_per_proxy = 1;
    policy.replace(&settings, &context()).await.unwrap();

    let session = |index| format!("{prefix}:session:{index}");
    let first = claim(pool.as_ref(), &account, &session(1)).await;
    assert!(matches!(first.route, SessionProxyRoute::Proxy { .. }));
    let original_pin = first.route.pin();
    first.guard.release().await.unwrap();
    for i in 2..=128 {
        let assigned = claim(pool.as_ref(), &account, &session(i)).await;
        assert!(matches!(assigned.route, SessionProxyRoute::Proxy { .. }));
        assigned.guard.release().await.unwrap();
    }
    assert!(matches!(
        fresh_route(pool.as_ref(), &account).await.unwrap(),
        Some(SessionProxyRoute::Direct)
    ));

    let added = healthy_proxy(proxies.as_ref(), "added-129").await;
    let next = claim(pool.as_ref(), &account, &session(129)).await;
    assert_proxy(&next.route, &added);
    next.guard.release().await.unwrap();
    let overflow = claim(pool.as_ref(), &account, &session(130)).await;
    assert!(matches!(overflow.route, SessionProxyRoute::Direct));
    overflow.guard.release().await.unwrap();
    let repeat = claim(pool.as_ref(), &account, &session(1)).await;
    assert_eq!(repeat.route.pin(), original_pin);
    repeat.guard.release().await.unwrap();
    let occupancy = policy
        .load()
        .await
        .unwrap()
        .occupancy
        .expect("Redis occupancy");
    assert_eq!(occupancy.len(), 129);
    assert!(occupancy.values().all(|slots| *slots == 1));
    drop((pool, proxies, bundle));
    db.close().await;
}

// 每次使用独立的临时占位，选路结果只反映当前策略，不会续用上一次探测的绑定
async fn fresh_route(
    pool: &dyn SessionProxyPoolPort,
    account: &ProviderAccount,
) -> Result<Option<SessionProxyRoute>, SessionProxyError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let Some(assignment) = pool
            .acquire(account, None, CancellationToken::new())
            .await?
        else {
            return Ok(None);
        };
        assignment
            .guard
            .release()
            .await
            .expect("release one-shot assignment");
        Ok(Some(assignment.route))
    })
    .await
    .expect("next request must observe the committed change before snapshot expiry")
}

#[tokio::test]
async fn policy_updates_change_new_routes_and_disabled_fixed_proxy_is_unavailable() {
    let Some((db, bundle)) = isolated_store("proxy_policy").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let policy = proxies.session_proxy_pool().expect("admin pool");
    let pool = bundle
        .provider_ports()
        .session_proxy_pool()
        .expect("provider pool");
    let fixed = healthy_proxy(proxies.as_ref(), "fixed").await;
    let automatic = healthy_proxy(proxies.as_ref(), "automatic").await;
    let a = account(&bundle, "acct_policy", Some(&fixed)).await;
    save_policy(policy, &automatic.id, SessionFirst, true).await;
    assert_proxy(
        &fresh_route(pool.as_ref(), &a)
            .await
            .unwrap()
            .expect("enabled pool"),
        &automatic,
    );

    save_policy(policy, &automatic.id, AccountFirst, true).await;
    assert_proxy(
        &fresh_route(pool.as_ref(), &a)
            .await
            .unwrap()
            .expect("enabled pool"),
        &fixed,
    );
    proxies
        .update(
            UpdateProxy {
                enabled: Some(false),
                ..edit_proxy(&fixed)
            },
            &context(),
        )
        .await
        .unwrap();
    assert!(matches!(
        fresh_route(pool.as_ref(), &a).await,
        Err(SessionProxyError::Unavailable)
    ));

    save_policy(policy, &automatic.id, AccountFirst, false).await;
    assert!(fresh_route(pool.as_ref(), &a).await.unwrap().is_none());
    drop((pool, proxies, bundle));
    db.close().await;
}

#[tokio::test]
async fn retained_session_rejects_a_replaced_endpoint_and_preserves_capacity_by_proxy_id() {
    let Some((db, bundle)) = isolated_store("proxy_endpoint").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let policy = proxies.session_proxy_pool().expect("admin pool");
    let pool = bundle
        .provider_ports()
        .session_proxy_pool()
        .expect("provider pool");
    let original = healthy_proxy(proxies.as_ref(), "original").await;
    let fixed = account(&bundle, "acct_endpoint_fixed", Some(&original)).await;
    let automatic = account(&bundle, "acct_endpoint_automatic", None).await;
    save_policy(policy, &original.id, AccountFirst, true).await;
    let root = format!("{}:retained", original.id);
    let first = claim(pool.as_ref(), &fixed, &root).await;
    assert_proxy(&first.route, &original);
    let pin = first.route.pin();
    first.guard.release().await.unwrap();

    let renamed = proxies
        .update(
            UpdateProxy {
                name: "Renamed".into(),
                max_websocket_connections: Some(7),
                ..edit_proxy(&original)
            },
            &context(),
        )
        .await
        .unwrap()
        .record;
    let mut health = renamed.last_test.clone().expect("existing health sample");
    health.latency_ms = 75;
    let retested = proxies
        .record_test(&renamed.id, renamed.revision, health, &context())
        .await
        .unwrap()
        .record;
    let reused = claim(pool.as_ref(), &fixed, &root).await;
    assert_proxy(&reused.route, &retested);
    assert_eq!(reused.route.pin(), pin);
    reused.guard.release().await.unwrap();

    let changed = proxies
        .update(
            UpdateProxy {
                proxy: Some(
                    OutboundProxy::parse("http://replacement.example.invalid:8080").unwrap(),
                ),
                ..edit_proxy(&retested)
            },
            &context(),
        )
        .await
        .unwrap()
        .record;
    assert_eq!(changed.id, original.id);
    // 新地址要重新探测：自动分配需回查原出口，固定分配直接命中当前 ID
    for account in [&automatic, &fixed] {
        assert_eq!(
            pool.acquire(account, Some(&root), CancellationToken::new())
                .await
                .err(),
            Some(SessionProxyError::Unavailable)
        );
    }
    let fresh = format!("{}:new", changed.id);
    let new_session = claim(pool.as_ref(), &fixed, &fresh).await;
    assert_proxy(&new_session.route, &changed);
    assert_ne!(new_session.route.pin(), pin);
    assert_eq!(
        policy
            .load()
            .await
            .unwrap()
            .occupancy
            .expect("Redis occupancy")
            .get(&changed.id),
        Some(&2)
    );
    assert_eq!(
        pool.acquire(&fixed, None, CancellationToken::new())
            .await
            .err(),
        Some(SessionProxyError::Full)
    );
    new_session.guard.release().await.unwrap();
    drop((pool, proxies, bundle));
    db.close().await;
}
