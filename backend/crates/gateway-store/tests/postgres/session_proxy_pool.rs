//! 验证会话代理池的全局配置、成员资格、版本冲突、出口投影及删除同步

use super::{TestDatabase, provider_accounts::account};
use async_trait::async_trait;
use gateway_admin::{
    model::{
        MutationActor, MutationContext, proxies::NewProxy,
        session_proxy_pool::SessionProxyBindingStrategy,
    },
    ports::{
        proxy::ProxyStore,
        session_proxy_pool::SessionProxyPoolUsage,
        store::{AdminStoreErrorKind, AdminStoreResult},
    },
};
use gateway_core::account::OutboundProxy;
use gateway_store::postgres::{
    PgProviderAccountRepository, PgProxyRepository, PgSessionProxyPoolRepository,
    ProviderAccountRepository,
};
use std::collections::BTreeMap;
use std::sync::Arc;

struct Usage;
#[async_trait]
impl SessionProxyPoolUsage for Usage {
    async fn occupied(&self, ids: &[String]) -> AdminStoreResult<BTreeMap<String, u64>> {
        Ok(ids.iter().map(|id| (id.clone(), 8)).collect())
    }
}

#[tokio::test]
async fn session_members_are_shared_revision_checked_and_never_expose_credentials() {
    let Some(db) = TestDatabase::create("session_proxy_admin").await else {
        return;
    };
    let repo = PgProxyRepository::new(db.pool.clone()).with_session_proxy_usage(Arc::new(Usage));
    let policy = repo.session_proxy_pool().unwrap();
    let routes = PgSessionProxyPoolRepository::new(db.pool.clone());
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "pool_settings_test".into(),
    };
    let mut settings = policy.load().await.unwrap().settings;
    assert!(!settings.enabled);
    assert_eq!(
        (settings.max_sessions_per_proxy, settings.idle_ttl_minutes),
        (10, 30)
    );
    let create = |name: &str, url: &str| NewProxy {
        name: name.to_owned(),
        proxy: OutboundProxy::parse(url).unwrap(),
        auto_location: false,
        location: None,
        test: None,
    };
    let member = repo
        .create(
            create("Pool member", "http://test:user-secret@work.example:8080"),
            &context,
        )
        .await
        .unwrap()
        .record;
    let exclusive = repo
        .create(
            create("Exclusive", "http://exclusive.example:8080"),
            &context,
        )
        .await
        .unwrap()
        .record;
    sqlx::query("insert into managed_ipv6_leases(request_id,controller_id,name,state,proxy_id) values ('exclusive_pool_case','c','Exclusive','active',$1)").bind(&exclusive.id).execute(&db.pool).await.unwrap();
    let mut input = account("acct_pool", "upstream_pool");
    input.outbound_proxy = Some(member.proxy.clone());
    PgProviderAccountRepository::new(db.pool.clone())
        .insert_provider_account(input)
        .await
        .unwrap();
    settings.enabled = true;
    settings.binding_strategy = SessionProxyBindingStrategy::AccountFirst;
    settings.member_ids = vec![member.id.clone()];
    settings.max_sessions_per_proxy = 5;
    policy.replace(&settings, &context).await.unwrap();
    assert_eq!(
        policy
            .replace(&settings, &context)
            .await
            .unwrap_err()
            .kind(),
        AdminStoreErrorKind::StaleRevision
    );
    let overview = policy.load().await.unwrap();
    assert_eq!(overview.occupancy.as_ref().unwrap()[&member.id], 8);
    assert_eq!(overview.members.len(), 1);
    assert!(overview.members[0].last_test_success.is_none());
    assert!(
        !serde_json::to_string(&overview)
            .unwrap()
            .contains("user-secret")
    );
    let unknown = PgProxyRepository::new(db.pool.clone());
    assert!(
        unknown
            .session_proxy_pool()
            .unwrap()
            .load()
            .await
            .unwrap()
            .occupancy
            .is_none()
    );
    let mut invalid = overview.settings.clone();
    invalid.member_ids = vec![exclusive.id];
    assert_eq!(
        policy.replace(&invalid, &context).await.unwrap_err().kind(),
        AdminStoreErrorKind::Invalid
    );
    assert_eq!(policy.load().await.unwrap().settings, overview.settings);
    sqlx::query("update outbound_proxies set enabled=false where id=$1")
        .bind(&member.id)
        .execute(&db.pool)
        .await
        .unwrap();
    let runtime = routes.load_runtime_snapshot().await.unwrap();
    assert_eq!(runtime.fixed_by_account.get("acct_pool"), Some(&member.id));
    assert!(!runtime.routes[&member.id].enabled);
    assert!(runtime.routes[&member.id].member);
    assert_eq!(runtime.routes[&member.id].proxy, member.proxy);
    repo.delete(&member.id, member.revision, &context)
        .await
        .unwrap();
    let after = policy.load().await.unwrap();
    assert!(after.settings.member_ids.is_empty());
    assert!(after.settings.revision > overview.settings.revision);
    assert_eq!(
        policy
            .replace(&overview.settings, &context)
            .await
            .unwrap_err()
            .kind(),
        AdminStoreErrorKind::StaleRevision
    );
    db.close().await;
}
