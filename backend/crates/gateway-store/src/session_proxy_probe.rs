//! 会话代理池后台复测；请求只读最近的健康样本，不在选号期间逐个拨号。

use crate::{StoreResult, scheduled_worker, worker_definition_error};
use chrono::{DateTime, Utc};
use futures::{StreamExt as _, TryStreamExt as _, future::BoxFuture, stream};
use gateway_admin::ports::proxy::{ProbeRoute, ProxyProbe};
use gateway_core::{
    account::OutboundProxy,
    task::{
        ScheduledTask, WorkerContribution, WorkerCycleContext, WorkerId, WorkerKind,
        WorkerTaskError,
    },
};
use sqlx::PgPool;
use std::{sync::Arc, time::Duration};

const DUE: &str = "select p.id,p.proxy_url,p.revision,p.last_test_at from outbound_proxies p join session_proxy_pool_members m on m.proxy_id=p.id where p.enabled and exists(select 1 from session_proxy_pool_settings where singleton and enabled) and not exists(select 1 from managed_ipv6_leases l where l.proxy_id=p.id) and (p.last_test_at is null or p.last_test_at < now() - interval '3 minutes') order by p.last_test_at nulls first,p.id limit 32";
// 成员资格、配置版本和样本版本均要重验，慢探测不能覆盖刚保存的地址或手测结果。
const SAVE: &str = "update outbound_proxies p set last_test_at=now(),last_test_success=$4,last_test_latency_ms=$5,last_test_ip=$6,last_test_ipv4=$7,last_test_ipv6=$8,last_test_message=$9 where p.id=$1 and p.revision=$2 and p.last_test_at is not distinct from $3 and p.enabled and exists(select 1 from session_proxy_pool_members m join session_proxy_pool_settings s on s.singleton and s.enabled where m.proxy_id=p.id) and not exists(select 1 from managed_ipv6_leases l where l.proxy_id=p.id)";

struct PoolProbeTask {
    pool: PgPool,
    probe: Arc<dyn ProxyProbe>,
}

pub(crate) fn worker(pool: PgPool, probe: Arc<dyn ProxyProbe>) -> StoreResult<WorkerContribution> {
    let id = WorkerId::try_new(WorkerKind::QuotaCatalogHealth, "session_proxy_pool")
        .map_err(worker_definition_error)?;
    Ok(WorkerContribution::Registration(scheduled_worker(
        id,
        Duration::from_secs(30),
        Box::new(PoolProbeTask { pool, probe }),
    )?))
}

impl ScheduledTask for PoolProbeTask {
    fn run_cycle(&self, context: WorkerCycleContext) -> BoxFuture<'_, Result<(), WorkerTaskError>> {
        Box::pin(async move {
            let cycle = async {
                let due = sqlx::query_as::<_, (String, String, i64, Option<DateTime<Utc>>)>(DUE)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|e| {
                        WorkerTaskError::safe("read due session proxies").with_source(e)
                    })?;
                stream::iter(due)
                    .map(|(id, url, revision, stamp)| async move {
                        let proxy = OutboundProxy::parse(&url)
                            .map_err(|_| WorkerTaskError::safe("invalid session proxy"))?;
                        let result = self.probe.test(ProbeRoute::Proxy(&proxy), false).await;
                        sqlx::query(SAVE)
                            .bind(id)
                            .bind(revision)
                            .bind(stamp)
                            .bind(result.success)
                            .bind(i64::try_from(result.latency_ms).unwrap_or(i64::MAX))
                            .bind(result.exit_ip.map(|v| v.to_string()))
                            .bind(result.exit_ipv4.map(|v| v.to_string()))
                            .bind(result.exit_ipv6.map(|v| v.to_string()))
                            .bind(result.message)
                            .execute(&self.pool)
                            .await
                            .map_err(|e| {
                                WorkerTaskError::safe("save session proxy health").with_source(e)
                            })?;
                        Ok::<(), WorkerTaskError>(())
                    })
                    .buffer_unordered(8)
                    .try_collect::<Vec<_>>()
                    .await?;
                Ok(())
            };
            tokio::select! { biased; _ = context.cancellation().cancelled() => Ok(()), result = cycle => result }
        })
    }
}
