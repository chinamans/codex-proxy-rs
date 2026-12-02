//! 会话出口和实际执行占位的 Redis 原子认领、续期与回收

mod guard;

use std::{collections::BTreeMap, time::Duration};

use gateway_core::{
    lifecycle::{CancellationToken, REQUEST_LEASE_TTL},
    provider_ports::ProviderLeaseGuard,
};
use redis::{Script, aio::ConnectionManager};
use uuid::Uuid;

use super::{namespace, resource_fingerprint};
use crate::{StoreError, StoreResult, redis_unavailable};

const ACQUIRE: &str = include_str!("acquire.lua");
const OCCUPANCY: &str = include_str!("occupancy.lua");

#[derive(Clone)]
pub(crate) struct RedisSessionProxyPool {
    connection: ConnectionManager,
    prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PoolRoute {
    Proxy(String),
    Direct,
}

pub(crate) enum PoolAcquisition {
    Acquired {
        route: PoolRoute,
        guard: Box<dyn ProviderLeaseGuard>,
    },
    Full,
    Conflict,
    Unavailable,
}

fn invalid(message: &'static str) -> StoreError {
    StoreError::InvalidData {
        entity: "session proxy pool",
        message: message.to_owned(),
        source: None,
    }
}

impl PoolRoute {
    fn from_wire(wire: &str) -> StoreResult<Self> {
        if wire == "direct" {
            return Ok(Self::Direct);
        }
        wire.strip_prefix("p:")
            .filter(|id| !id.is_empty())
            .map(|id| Self::Proxy(id.to_owned()))
            .ok_or_else(|| invalid("invalid bound route"))
    }
}

impl RedisSessionProxyPool {
    pub(crate) fn new(connection: ConnectionManager, key_namespace: &str) -> StoreResult<Self> {
        Ok(Self {
            connection,
            prefix: format!("{}:{{session-proxy-v1}}", namespace(key_namespace)?),
        })
    }

    fn session_id(stable: &str) -> StoreResult<String> {
        resource_fingerprint("session proxy identity", stable)
    }

    fn binding_key(&self, member: &str) -> String {
        format!("{}:binding:{member}", self.prefix)
    }
    fn tokens_key(&self, member: &str) -> String {
        format!("{}:active:{member}", self.prefix)
    }
    fn proxy_key(&self, id: &str) -> StoreResult<String> {
        let fingerprint = resource_fingerprint("session proxy", id)?;
        Ok(format!("{}:proxy:{fingerprint}", self.prefix))
    }

    /// 候选由调用方按优先级排序；固定代理不在自动候选中也可认领同一份名额
    #[expect(
        clippy::too_many_arguments,
        reason = "固定出口、候选和可复用校验来自同一份运行快照"
    )]
    pub(crate) async fn acquire<'snapshot>(
        &self,
        session: Option<&str>,
        candidates: &[String],
        fixed: Option<&str>,
        expected: Option<&PoolRoute>,
        max_sessions: u32,
        idle_ttl: Duration,
        cancellation: CancellationToken,
        endpoint: impl Fn(&str) -> Option<&'snapshot [u8; 32]> + Send,
    ) -> StoreResult<PoolAcquisition> {
        if max_sessions == 0 {
            return Err(invalid("zero proxy session limit"));
        }
        let idle_ms: u64 = idle_ttl
            .as_millis()
            .try_into()
            .map_err(|_| invalid("invalid idle lifetime"))?;
        if !(1..=super::MAX_REDIS_EXACT_INTEGER / 2).contains(&idle_ms) {
            return Err(invalid("invalid idle lifetime"));
        }
        let member = match session {
            Some(session) => Self::session_id(session)?,
            None => format!("once-{}", Uuid::new_v4().simple()),
        };
        let token = Uuid::new_v4().simple().to_string();
        let active_ms =
            u64::try_from(REQUEST_LEASE_TTL.as_millis()).expect("bounded request lease duration");
        let candidates: Vec<_> = if let Some(id) = fixed {
            let Some(fingerprint) = endpoint(id) else {
                return Ok(PoolAcquisition::Unavailable);
            };
            vec![(id, fingerprint)]
        } else {
            candidates
                .iter()
                .filter_map(|id| endpoint(id).map(|fp| (id.as_str(), fp)))
                .collect()
        };
        let selectable = candidates.len();
        let expected_wire = expected.map(|exit| match exit {
            PoolRoute::Direct => "direct".to_owned(),
            PoolRoute::Proxy(id) => format!("p:{id}"),
        });
        let mut original: Option<(String, &[u8; 32])> = None;
        // 原出口可能不再是健康的新候选；仅补充其 Redis key，绝不将它加回候选队列
        for _ in 0..4 {
            let script = Script::new(ACQUIRE);
            let mut call = script.prepare_invoke();
            call.key(self.binding_key(&member))
                .key(self.tokens_key(&member));
            let routes = || {
                candidates
                    .iter()
                    .copied()
                    .chain(original.as_ref().map(|(id, fp)| (id.as_str(), *fp)))
            };
            for (id, _) in routes() {
                call.key(self.proxy_key(id)?);
            }
            call.arg(&member)
                .arg(&token)
                .arg(active_ms)
                .arg(if session.is_some() { idle_ms } else { 0 })
                .arg(max_sessions)
                .arg(fixed.unwrap_or_default())
                .arg(selectable);
            for (id, fingerprint) in routes() {
                call.arg(id).arg(fingerprint.as_slice());
            }
            call.arg(expected_wire.as_deref().unwrap_or_default());
            let (status, wire): (String, String) = call
                .invoke_async(&mut self.connection.clone())
                .await
                .map_err(|e| redis_unavailable("acquire session proxy", e))?;
            match status.as_str() {
                "full" => return Ok(PoolAcquisition::Full),
                "conflict" => return Ok(PoolAcquisition::Conflict),
                "unavailable" => return Ok(PoolAcquisition::Unavailable),
                "original" => {
                    let Some(fingerprint) = endpoint(&wire) else {
                        return Ok(PoolAcquisition::Unavailable);
                    };
                    original = Some((wire, fingerprint));
                }
                "ok" => {
                    let route = PoolRoute::from_wire(&wire)?;
                    let guard = guard::SessionProxyGuard::new(
                        self.clone(),
                        member,
                        token,
                        &route,
                        cancellation,
                    )?;
                    return Ok(PoolAcquisition::Acquired {
                        route,
                        guard: Box::new(guard),
                    });
                }
                _ => return Err(invalid("unexpected allocation reply")),
            }
        }
        Err(invalid(
            "session proxy changed repeatedly during acquisition",
        ))
    }

    /// 路由满额与空闲绑定一起计数；读数不对会话续期
    pub(crate) async fn occupancy(
        &self,
        proxy_ids: &[String],
    ) -> StoreResult<BTreeMap<String, u64>> {
        let mut counts = BTreeMap::new();
        for chunk in proxy_ids.chunks(128) {
            let script = Script::new(OCCUPANCY);
            let mut call = script.prepare_invoke();
            for id in chunk {
                call.key(self.proxy_key(id)?);
            }
            let batch: Vec<u64> = call
                .invoke_async(&mut self.connection.clone())
                .await
                .map_err(|e| redis_unavailable("read session proxy occupancy", e))?;
            if batch.len() != chunk.len() {
                return Err(invalid("invalid occupancy reply"));
            }
            counts.extend(chunk.iter().cloned().zip(batch));
        }
        Ok(counts)
    }
}
