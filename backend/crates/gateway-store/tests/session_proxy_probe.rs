//! 验证会话池成员的后台复测、写回竞争和探测后的实际分配

use crate::session_proxy_pool::{
    account, assert_proxy, claim, context, healthy_proxy, isolated_store, save_policy,
};
use gateway_admin::model::{
    proxies::{NewProxy, ProxyTestResult},
    session_proxy_pool::{SessionProxyBindingStrategy::SessionFirst, SessionProxyMemberMode},
};
use gateway_admin::ports::proxy::{ProbeRoute, ProxyProbe};
use gateway_core::task::{WorkerContribution, WorkerCycleContext, WorkerRunnable};
use gateway_core::{
    account::OutboundProxy, lifecycle::CancellationToken, provider_ports::SessionProxyRoute,
};
use gateway_store::StoreBundle;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Notify;

fn sample(latency_ms: u64, message: &str) -> ProxyTestResult {
    ProxyTestResult {
        success: true,
        latency_ms,
        location: Default::default(),
        exit_ip: None,
        exit_ipv4: None,
        exit_ipv6: None,
        message: message.into(),
    }
}
struct DelayedProbe {
    delayed: OutboundProxy,
    delay_once: AtomicBool,
    calls: AtomicUsize,
    started: Notify,
    proceed: Notify,
}
impl DelayedProbe {
    fn new(delayed: OutboundProxy) -> Arc<Self> {
        Arc::new(Self {
            delayed,
            delay_once: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            proceed: Notify::new(),
        })
    }
}
#[async_trait::async_trait]
impl ProxyProbe for DelayedProbe {
    async fn test(&self, route: ProbeRoute<'_>, detect_location: bool) -> ProxyTestResult {
        let ProbeRoute::Proxy(endpoint) = route else {
            panic!("expected pool member")
        };
        assert!(!detect_location);
        self.calls.fetch_add(1, Ordering::SeqCst);
        if endpoint == &self.delayed && self.delay_once.swap(false, Ordering::SeqCst) {
            self.started.notify_one();
            self.proceed.notified().await;
        }
        sample(83, "background sample")
    }
}

async fn run_cycle(bundle: &StoreBundle, probe: Arc<dyn ProxyProbe>) {
    let WorkerContribution::Registration(worker) =
        bundle.session_proxy_probe_worker(probe).unwrap()
    else {
        panic!("probe worker missing")
    };
    let WorkerRunnable::Scheduled { task, .. } = worker.runnable else {
        panic!("expected a scheduled worker")
    };
    task.run_cycle(WorkerCycleContext::new(
        worker.id,
        None,
        CancellationToken::new(),
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn refreshes_only_due_members_and_preserves_a_newer_manual_sample() {
    let Some((db, bundle)) = isolated_store("proxy_pool_probe").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let member = healthy_proxy(proxies.as_ref(), "tested-member").await;
    let outsider = healthy_proxy(proxies.as_ref(), "outside-pool").await;
    save_policy(
        proxies.session_proxy_pool().unwrap(),
        &member.id,
        SessionFirst,
        true,
    )
    .await;
    let probe = DelayedProbe::new(member.proxy.clone());
    let cycle = || run_cycle(&bundle, probe.clone());
    cycle().await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
    let make_due = || {
        sqlx::query(
            "update outbound_proxies set last_test_at=now()-interval '15 minutes' where id=any($1)",
        )
        .bind(vec![member.id.clone(), outsider.id.clone()])
        .execute(&db.pool)
    };
    make_due().await.unwrap();
    let manual = async {
        probe.started.notified().await;
        proxies
            .record_test(
                &member.id,
                member.revision,
                sample(5, "manual sample"),
                &context(),
            )
            .await
            .unwrap();
        probe.proceed.notify_one();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(cycle(), manual);
    })
    .await
    .expect("background probe and manual test finished");
    assert_eq!(
        proxies
            .get(&member.id)
            .await
            .unwrap()
            .last_test
            .unwrap()
            .latency_ms,
        5
    );
    make_due().await.unwrap();
    cycle().await;
    assert_eq!(
        proxies
            .get(&member.id)
            .await
            .unwrap()
            .last_test
            .unwrap()
            .latency_ms,
        83
    );
    assert_eq!(
        proxies
            .get(&outsider.id)
            .await
            .unwrap()
            .last_test
            .unwrap()
            .latency_ms,
        10
    );
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    drop((proxies, bundle));
    db.close().await;
}

#[tokio::test]
async fn all_mode_probes_new_proxies_before_routing_and_rechecks_membership_on_save() {
    let Some((db, bundle)) = isolated_store("pool_probe_all").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let policy = proxies.session_proxy_pool().unwrap();
    let pool = bundle.provider_ports().session_proxy_pool().unwrap();
    let set_mode = |mode| async move {
        let mut settings = policy.load().await.unwrap().settings;
        settings.enabled = true;
        settings.member_mode = mode;
        policy.replace(&settings, &context()).await.unwrap();
    };
    set_mode(SessionProxyMemberMode::All).await;
    let member = proxies
        .create(
            NewProxy {
                name: "untested".into(),
                proxy: OutboundProxy::parse("http://untested.example.invalid:8080").unwrap(),
                auto_location: false,
                location: None,
                test: None,
            },
            &context(),
        )
        .await
        .unwrap()
        .record;
    let account = account(&bundle, "acct_probe_all", None).await;
    let old_session = format!("{}:before-probe", member.id);
    let initial = claim(pool.as_ref(), &account, &old_session).await;
    assert!(matches!(initial.route, SessionProxyRoute::Direct));
    initial.guard.release().await.unwrap();

    let probe = DelayedProbe::new(member.proxy.clone());
    let change_while_probing = async {
        probe.started.notified().await;
        set_mode(SessionProxyMemberMode::Selected).await;
        probe.proceed.notify_one();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run_cycle(&bundle, probe.clone()), change_while_probing);
    })
    .await
    .expect("probe finished after switching to an empty manual selection");
    assert!(proxies.get(&member.id).await.unwrap().last_test.is_none());

    set_mode(SessionProxyMemberMode::All).await;
    run_cycle(&bundle, probe.clone()).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    let fresh = claim(
        pool.as_ref(),
        &account,
        &format!("{}:after-probe", member.id),
    )
    .await;
    assert_proxy(&fresh.route, &member);
    fresh.guard.release().await.unwrap();
    let existing = claim(pool.as_ref(), &account, &old_session).await;
    assert!(matches!(existing.route, SessionProxyRoute::Direct));
    existing.guard.release().await.unwrap();
    drop((pool, proxies, bundle));
    db.close().await;
}

#[tokio::test]
async fn sweeps_all_due_batches_once_and_defers_midcycle_additions() {
    let Some((db, bundle)) = isolated_store("pool_probe_batches").await else {
        return;
    };
    let proxies = bundle.admin_ports().proxies();
    let policy = proxies.session_proxy_pool().unwrap();
    let mut settings = policy.load().await.unwrap().settings;
    settings.enabled = true;
    policy.replace(&settings, &context()).await.unwrap();
    sqlx::query(
        "insert into outbound_proxies(id, name, proxy_url)
         select 'batch_' || i, 'Batch ' || i, 'http://probe' || i || '.example.invalid:8080'
         from generate_series(1, 35) as i",
    )
    .execute(&db.pool)
    .await
    .unwrap();

    let probe =
        DelayedProbe::new(OutboundProxy::parse("http://probe1.example.invalid:8080").unwrap());
    let edit_during_probe = async {
        probe.started.notified().await;
        sqlx::query(
            "update outbound_proxies set proxy_url='http://changed.example.invalid:8080',
                 revision=revision+1 where id='batch_1'",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        sqlx::query(
            "insert into outbound_proxies(id, name, proxy_url)
             values ('zz_late', 'Late', 'http://late.example.invalid:8080')",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        probe.proceed.notify_one();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run_cycle(&bundle, probe.clone()), edit_during_probe);
    })
    .await
    .expect("pending proxy edits and both probe batches finished");
    let untested = || {
        sqlx::query_scalar::<_, String>(
            "select id from outbound_proxies where last_test_success is distinct from true order by id",
        )
        .fetch_all(&db.pool)
    };
    assert_eq!(probe.calls.load(Ordering::SeqCst), 35);
    assert_eq!(untested().await.unwrap(), ["batch_1", "zz_late"]);

    run_cycle(&bundle, probe.clone()).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 37);
    assert!(untested().await.unwrap().is_empty());
    drop((proxies, bundle));
    db.close().await;
}
