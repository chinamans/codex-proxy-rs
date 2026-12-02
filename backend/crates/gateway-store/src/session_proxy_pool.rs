//! PostgreSQL 提供策略和可选出口；跨账号、跨进程的会话名额只由 Redis 裁决。

use crate::{
    postgres::{
        PgSessionProxyPoolRepository, SessionProxyPoolRuntimeRoute, SessionProxyPoolRuntimeSnapshot,
    },
    redis::session_proxy_pool::{PoolAcquisition, PoolRoute, RedisSessionProxyPool},
};
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use gateway_admin::{
    model::session_proxy_pool::SessionProxyBindingStrategy,
    ports::{
        session_proxy_pool::SessionProxyPoolUsage,
        store::{AdminStoreError, AdminStoreErrorKind, AdminStoreResult},
    },
};
use gateway_core::{
    account::ProviderAccount,
    lifecycle::CancellationToken,
    provider_ports::{
        SessionProxyAssignment, SessionProxyError, SessionProxyPin, SessionProxyPoolPort,
        SessionProxyRoute,
    },
};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

const SNAPSHOT_LIFETIME: Duration = Duration::from_secs(15);
const HEALTH_LIFETIME: chrono::Duration = chrono::Duration::minutes(10);
struct CachedRoutes {
    version: i64,
    refreshed: Instant,
    snapshot: Arc<SessionProxyPoolRuntimeSnapshot>,
}

pub(crate) struct SessionProxyCoordinator {
    pg: sqlx::PgPool,
    routes: PgSessionProxyPoolRepository,
    slots: RedisSessionProxyPool,
    cache: RwLock<Option<CachedRoutes>>,
}

impl SessionProxyCoordinator {
    pub(crate) fn new(pg: sqlx::PgPool, slots: RedisSessionProxyPool) -> Self {
        Self {
            routes: PgSessionProxyPoolRepository::new(pg.clone()),
            pg,
            slots,
            cache: RwLock::new(None),
        }
    }

    async fn snapshot(
        &self,
    ) -> Result<Option<Arc<SessionProxyPoolRuntimeSnapshot>>, SessionProxyError> {
        // 读两个单行主键即可感知跨节点的保存、停用或账号改绑。健康样本单独按短周期刷新。
        let (enabled, version): (bool, i64) = sqlx::query_as("select s.enabled, r.config_revision from session_proxy_pool_settings s cross join runtime_settings r where s.singleton and r.id=1")
            .fetch_one(&self.pg).await.map_err(|_| SessionProxyError::Unavailable)?;
        if !enabled {
            return Ok(None);
        }
        let current = |state: &Option<CachedRoutes>| {
            state
                .as_ref()
                .filter(|v| v.version == version && v.refreshed.elapsed() < SNAPSHOT_LIFETIME)
                .map(|v| Arc::clone(&v.snapshot))
        };
        if let Some(snapshot) = current(&*self.cache.read().await) {
            return Ok(Some(snapshot));
        }
        let mut cache = self.cache.write().await;
        if let Some(snapshot) = current(&cache) {
            return Ok(Some(snapshot));
        }
        let snapshot = Arc::new(
            self.routes
                .load_runtime_snapshot()
                .await
                .map_err(|_| SessionProxyError::Unavailable)?,
        );
        if !snapshot.settings.enabled {
            return Ok(None);
        }
        *cache = Some(CachedRoutes {
            version,
            refreshed: Instant::now(),
            snapshot: Arc::clone(&snapshot),
        });
        Ok(Some(snapshot))
    }
}

fn healthy(route: &SessionProxyPoolRuntimeRoute, now: DateTime<Utc>) -> bool {
    route.enabled
        && route.member
        && !route.managed_ipv6
        && route.last_test_success == Some(true)
        && route.last_test_latency_ms.is_some()
        && route.last_test_at.is_some_and(|at| {
            at >= now - HEALTH_LIFETIME && at <= now + chrono::Duration::seconds(5)
        })
}

impl SessionProxyPoolPort for SessionProxyCoordinator {
    fn acquire<'a>(
        &'a self,
        account: &'a ProviderAccount,
        session: Option<&'a str>,
        cancellation: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<SessionProxyAssignment>, SessionProxyError>> {
        Box::pin(self.claim(account, session, None, cancellation))
    }

    fn retain<'a>(
        &'a self,
        account: &'a ProviderAccount,
        session: &'a str,
        expected: &'a SessionProxyPin,
        cancellation: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionProxyAssignment, SessionProxyError>> {
        Box::pin(async move {
            self.claim(account, Some(session), Some(expected), cancellation)
                .await?
                .ok_or(SessionProxyError::Conflict)
        })
    }
}

impl SessionProxyCoordinator {
    async fn claim(
        &self,
        account: &ProviderAccount,
        session: Option<&str>,
        expected: Option<&SessionProxyPin>,
        cancellation: CancellationToken,
    ) -> Result<Option<SessionProxyAssignment>, SessionProxyError> {
        let Some(snap) = self.snapshot().await? else {
            return Ok(None);
        };
        let fixed = (snap.settings.binding_strategy == SessionProxyBindingStrategy::AccountFirst)
            .then(|| {
                snap.fixed_by_account
                    .get(account.id().as_str())
                    .map(String::as_str)
            })
            .flatten();
        if let Some(id) = fixed
            && !snap.routes.get(id).is_some_and(|p| p.enabled)
        {
            return Err(SessionProxyError::Unavailable);
        }
        let expected = match expected {
            Some(SessionProxyPin::Direct) if fixed.is_some() => {
                return Err(SessionProxyError::Conflict);
            }
            Some(SessionProxyPin::Direct) => Some(PoolRoute::Direct),
            Some(pin @ SessionProxyPin::Proxy { id, .. }) => {
                let valid = fixed.is_none_or(|fixed| fixed == id)
                    && snap.routes.get(id).is_some_and(|route| {
                        route.enabled
                            && (!route.managed_ipv6 || fixed == Some(id.as_str()))
                            && pin.matches_proxy(id, &route.proxy)
                    });
                if !valid {
                    return Err(SessionProxyError::Conflict);
                }
                Some(PoolRoute::Proxy(id.clone()))
            }
            None => None,
        };
        let now = Utc::now();
        let candidates = if let Some(exit) = &expected {
            match exit {
                PoolRoute::Proxy(id) => vec![id.clone()],
                PoolRoute::Direct => Vec::new(),
            }
        } else if fixed.is_none() {
            let mut sorted: Vec<_> = snap.routes.values().filter(|p| healthy(p, now)).collect();
            sorted.sort_unstable_by(|a, b| {
                (a.last_test_latency_ms, &a.id).cmp(&(b.last_test_latency_ms, &b.id))
            });
            sorted.into_iter().map(|p| p.id.clone()).collect()
        } else {
            Vec::new()
        };
        let endpoint = |id: &str| {
            snap.routes
                .get(id)
                .filter(|p| p.enabled && (!p.managed_ipv6 || fixed == Some(id)))
                .map(|p| &p.endpoint_fingerprint)
        };
        // Provider 给的是按 Client Key 脱敏后的根会话；Provider 之间也不能共享同一条绑定。
        let scoped = session.map(|root| format!("{}:{root}", account.provider().as_str()));
        let slot = self
            .slots
            .acquire(
                scoped.as_deref(),
                &candidates,
                fixed,
                expected.as_ref(),
                snap.settings.max_sessions_per_proxy,
                Duration::from_secs(60 * u64::from(snap.settings.idle_ttl_minutes)),
                cancellation,
                endpoint,
            )
            .await
            .map_err(|_| SessionProxyError::Unavailable)?;
        let (route, guard) = match slot {
            PoolAcquisition::Full => return Err(SessionProxyError::Full),
            PoolAcquisition::Conflict => return Err(SessionProxyError::Conflict),
            PoolAcquisition::Unavailable => return Err(SessionProxyError::Unavailable),
            PoolAcquisition::Acquired { route, guard } => (route, guard),
        };
        let route = match route {
            PoolRoute::Direct => SessionProxyRoute::Direct,
            PoolRoute::Proxy(id) => {
                let stored = snap.routes.get(&id).ok_or(SessionProxyError::Unavailable)?;
                SessionProxyRoute::Proxy {
                    id,
                    proxy: stored.proxy.clone(),
                    location: stored.location.clone(),
                }
            }
        };
        Ok(Some(SessionProxyAssignment { route, guard }))
    }
}

#[async_trait::async_trait]
impl SessionProxyPoolUsage for SessionProxyCoordinator {
    async fn occupied(&self, ids: &[String]) -> AdminStoreResult<BTreeMap<String, u64>> {
        self.slots.occupancy(ids).await.map_err(|e| {
            AdminStoreError::new(
                AdminStoreErrorKind::Unavailable,
                "session proxy occupancy",
                "storage unavailable",
            )
            .with_source(e)
        })
    }
}
