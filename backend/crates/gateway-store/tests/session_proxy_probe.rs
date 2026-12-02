//! 慢探测不能覆盖更新的手测结果，配置以外的代理不参加复测。

use crate::session_proxy_pool::{context, healthy_proxy, isolated_store, save_policy};
use gateway_admin::model::{
    proxies::ProxyTestResult, session_proxy_pool::SessionProxyBindingStrategy::SessionFirst,
};
use gateway_admin::ports::proxy::{ProbeRoute, ProxyProbe};
use gateway_core::task::{WorkerContribution, WorkerCycleContext, WorkerRunnable};
use gateway_core::{account::OutboundProxy, lifecycle::CancellationToken};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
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
    expected: OutboundProxy,
    calls: AtomicUsize,
    started: Notify,
    proceed: Notify,
}
#[async_trait::async_trait]
impl ProxyProbe for DelayedProbe {
    async fn test(&self, route: ProbeRoute<'_>, detect_location: bool) -> ProxyTestResult {
        let ProbeRoute::Proxy(endpoint) = route else {
            panic!("expected pool member")
        };
        assert_eq!(endpoint, &self.expected);
        assert!(!detect_location);
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.started.notify_one();
            self.proceed.notified().await;
        }
        sample(83, "background sample")
    }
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
    let probe = Arc::new(DelayedProbe {
        expected: member.proxy.clone(),
        calls: AtomicUsize::new(0),
        started: Notify::new(),
        proceed: Notify::new(),
    });
    let WorkerContribution::Registration(worker) =
        bundle.session_proxy_probe_worker(probe.clone()).unwrap()
    else {
        panic!("probe worker missing")
    };
    let WorkerRunnable::Scheduled { task, .. } = worker.runnable else {
        panic!("expected a scheduled worker")
    };
    let cycle = || {
        task.run_cycle(WorkerCycleContext::new(
            worker.id.clone(),
            None,
            CancellationToken::new(),
        ))
    };
    cycle().await.unwrap();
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
        tokio::join!(async { cycle().await.unwrap() }, manual);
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
    cycle().await.unwrap();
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
