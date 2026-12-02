//! 一条推理执行的会话出口凭证，续期、释放和取消只影响本条执行

use std::time::Duration;

use futures::future::BoxFuture;
use gateway_core::{
    lifecycle::{CancellationToken, Deadline, RequestLeaseKind},
    provider_ports::{ProviderLeaseGuard, ProviderStoreError},
};
use redis::Script;

use super::{PoolRoute, RedisSessionProxyPool};
use crate::{StoreResult, lease_renewal::LeaseRenewal, provider_unavailable, redis_unavailable};

const MAINTAIN: &str = include_str!("maintain.lua");

#[derive(Clone)]
struct ActiveToken {
    pool: RedisSessionProxyPool,
    member: String,
    token: String,
    route: String,
    proxy_key: Option<String>,
}

impl ActiveToken {
    async fn update(&self, renew: Option<Duration>) -> StoreResult<bool> {
        let script = Script::new(MAINTAIN);
        let mut call = script.prepare_invoke();
        call.key(self.pool.binding_key(&self.member))
            .key(self.pool.tokens_key(&self.member));
        if let Some(key) = &self.proxy_key {
            call.key(key);
        }
        let ttl_ms = renew.map_or(0, |ttl| {
            u64::try_from(ttl.as_millis()).expect("bounded request lease duration")
        });
        call.arg(&self.member)
            .arg(&self.token)
            .arg(&self.route)
            .arg(if renew.is_some() { "renew" } else { "release" })
            .arg(ttl_ms);
        call.invoke_async(&mut self.pool.connection.clone())
            .await
            .map_err(|e| redis_unavailable("maintain session proxy execution", e))
    }
}

pub(super) struct SessionProxyGuard {
    renewal: Option<LeaseRenewal>,
    token: Option<ActiveToken>,
}

impl SessionProxyGuard {
    pub(super) fn new(
        pool: RedisSessionProxyPool,
        member: String,
        token: String,
        route: &PoolRoute,
        cancellation: CancellationToken,
    ) -> StoreResult<Self> {
        let (route, proxy_key) = match route {
            PoolRoute::Direct => ("direct".to_owned(), None),
            PoolRoute::Proxy(id) => (format!("p:{id}"), Some(pool.proxy_key(id)?)),
        };
        let active = ActiveToken {
            pool,
            member,
            token,
            route,
            proxy_key,
        };
        let renewable = active.clone();
        let renewal = LeaseRenewal::spawn(
            Deadline::default(),
            Some((cancellation, RequestLeaseKind::Credential)),
            move |ttl| {
                let token = renewable.clone();
                Box::pin(async move { token.update(Some(ttl)).await })
            },
        );
        Ok(Self {
            renewal: Some(renewal),
            token: Some(active),
        })
    }
}

impl ProviderLeaseGuard for SessionProxyGuard {
    fn release(mut self: Box<Self>) -> BoxFuture<'static, Result<(), ProviderStoreError>> {
        Box::pin(async move {
            drop(self.renewal.take());
            if let Some(token) = &self.token {
                token
                    .update(None)
                    .await
                    .map_err(|e| provider_unavailable("release session proxy execution", e))?;
            }
            self.token = None;
            Ok(())
        })
    }
}

impl Drop for SessionProxyGuard {
    fn drop(&mut self) {
        drop(self.renewal.take());
        if let Some(active) = self.token.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            drop(runtime.spawn(async move {
                let _ = active.update(None).await;
            }));
        }
    }
}
