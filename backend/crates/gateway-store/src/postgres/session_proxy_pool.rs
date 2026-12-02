//! 会话代理池的持久设置与请求调度投影，认证只保留在内部路由中

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use gateway_admin::{
    model::{
        MutationContext, Revision as AdminRevision,
        audit::MutationAuditOperation,
        session_proxy_pool::{
            SessionProxyBindingStrategy, SessionProxyMemberMode, SessionProxyMemberStatus,
            SessionProxyPoolOverview, SessionProxyPoolSettings,
        },
    },
    ports::{
        session_proxy_pool::SessionProxyPoolStore,
        store::{AdminStoreError, AdminStoreErrorKind, AdminStoreResult},
    },
};
use gateway_core::account::{OutboundProxy, RequestLocation};
use gateway_core::provider_ports::SessionProxyPin;
use sqlx::{PgPool, Postgres, Row as _, Transaction};

use super::{
    PgProxyRepository, append_admin_audit_event_in_transaction,
    bump_config_revision_in_transaction, proxies::effective_location_from_row,
};
use crate::{StoreError, StoreResult, admin_revision, mutation_audit, postgres_unavailable};

const ENTITY: &str = "session proxy pool";

#[derive(Clone)]
pub struct PgSessionProxyPoolRepository {
    pool: PgPool,
}

#[derive(Debug, Clone)]
pub struct SessionProxyPoolRuntimeSnapshot {
    pub settings: SessionProxyPoolSettings,
    pub routes: BTreeMap<String, SessionProxyPoolRuntimeRoute>,
    /// 停用代理仍保留绑定 ID，不能与没有指定代理的账号混用
    pub fixed_by_account: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct SessionProxyPoolRuntimeRoute {
    pub id: String,
    pub enabled: bool,
    pub member: bool,
    pub managed_ipv6: bool,
    pub proxy: OutboundProxy,
    pub(crate) endpoint_fingerprint: [u8; 32],
    pub location: Option<RequestLocation>,
    pub revision: i64,
    pub last_test_at: Option<DateTime<Utc>>,
    pub last_test_success: Option<bool>,
    pub last_test_latency_ms: Option<u64>,
}

fn db(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    postgres_unavailable(ENTITY, error)
}
fn bad_data() -> StoreError {
    StoreError::InvalidData {
        entity: ENTITY,
        message: "invalid session proxy settings".to_owned(),
        source: None,
    }
}
fn unavailable(error: impl std::error::Error + Send + Sync + 'static) -> AdminStoreError {
    AdminStoreError::new(
        AdminStoreErrorKind::Unavailable,
        ENTITY,
        "storage unavailable",
    )
    .with_source(error)
}
fn admin_error(kind: AdminStoreErrorKind, message: &'static str) -> AdminStoreError {
    AdminStoreError::new(kind, ENTITY, message)
}
async fn read_transaction(pool: &PgPool) -> StoreResult<Transaction<'_, Postgres>> {
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("set transaction isolation level repeatable read, read only")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    Ok(tx)
}
async fn settings(tx: &mut Transaction<'_, Postgres>) -> StoreResult<SessionProxyPoolSettings> {
    let row = sqlx::query("select s.*, array(select proxy_id from session_proxy_pool_members order by proxy_id) as member_ids from session_proxy_pool_settings s where singleton")
        .fetch_one(&mut **tx).await.map_err(db)?;
    Ok(SessionProxyPoolSettings {
        revision: u64::try_from(row.try_get::<i64, _>("revision").map_err(db)?).map_err(db)?,
        enabled: row.try_get("enabled").map_err(db)?,
        binding_strategy: match row.try_get::<&str, _>("binding_strategy").map_err(db)? {
            "account_first" => SessionProxyBindingStrategy::AccountFirst,
            "session_first" => SessionProxyBindingStrategy::SessionFirst,
            _ => return Err(bad_data()),
        },
        max_sessions_per_proxy: u32::try_from(
            row.try_get::<i32, _>("max_sessions_per_proxy")
                .map_err(db)?,
        )
        .map_err(db)?,
        idle_ttl_minutes: u32::try_from(row.try_get::<i32, _>("idle_ttl_minutes").map_err(db)?)
            .map_err(db)?,
        member_mode: match row.try_get::<&str, _>("member_mode").map_err(db)? {
            "all" => SessionProxyMemberMode::All,
            "selected" => SessionProxyMemberMode::Selected,
            _ => return Err(bad_data()),
        },
        member_ids: row.try_get("member_ids").map_err(db)?,
    })
}
impl PgSessionProxyPoolRepository {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// 路由和账号绑定取自同一个快照，移出池但仍有会话的出口可继续按 ID 解析
    pub async fn load_runtime_snapshot(&self) -> StoreResult<SessionProxyPoolRuntimeSnapshot> {
        let mut tx = read_transaction(&self.pool).await?;
        let settings = settings(&mut tx).await?;
        let mut routes = BTreeMap::new();
        let mut fixed_by_account = BTreeMap::new();
        if settings.enabled {
            let rows = sqlx::query(
                "select p.id, p.enabled, p.proxy_url, p.max_websocket_connections, p.revision,
                        p.last_test_at, p.last_test_success, p.last_test_latency_ms,
                        p.auto_location, p.location_country, p.location_region, p.location_city,
                        p.location_timezone, p.detected_location_json, m.proxy_id is not null as member,
                        exists (select 1 from managed_ipv6_leases l where l.proxy_id = p.id) as managed_ipv6
                 from outbound_proxies p left join session_proxy_pool_effective_members m on m.proxy_id = p.id",
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(db)?;
            for row in rows {
                let id: String = row.try_get("id").map_err(db)?;
                let proxy = OutboundProxy::parse(row.try_get("proxy_url").map_err(db)?)
                    .map_err(db)?
                    .with_max_websocket_connections(
                        u32::try_from(
                            row.try_get::<i64, _>("max_websocket_connections")
                                .map_err(db)?,
                        )
                        .map_err(db)?,
                    );
                // 认证信息也可能选择出口，只将规范连接 URL 的摘要交给 Redis
                let endpoint_fingerprint = SessionProxyPin::dial_digest(&proxy);
                let route = SessionProxyPoolRuntimeRoute {
                    id: id.clone(),
                    enabled: row.try_get("enabled").map_err(db)?,
                    member: row.try_get("member").map_err(db)?,
                    managed_ipv6: row.try_get("managed_ipv6").map_err(db)?,
                    proxy,
                    endpoint_fingerprint,
                    location: effective_location_from_row(&row)?,
                    revision: row.try_get("revision").map_err(db)?,
                    last_test_at: row.try_get("last_test_at").map_err(db)?,
                    last_test_success: row.try_get("last_test_success").map_err(db)?,
                    last_test_latency_ms: row
                        .try_get::<Option<i64>, _>("last_test_latency_ms")
                        .map_err(db)?
                        .map(u64::try_from)
                        .transpose()
                        .map_err(db)?,
                };
                routes.insert(id, route);
            }
            let rows = sqlx::query_as::<_, (String, String)>("select id,outbound_proxy_id from provider_accounts where outbound_proxy_id is not null").fetch_all(&mut *tx).await.map_err(db)?;
            fixed_by_account.extend(rows);
        }
        tx.commit().await.map_err(db)?;
        Ok(SessionProxyPoolRuntimeSnapshot {
            settings,
            routes,
            fixed_by_account,
        })
    }
}

#[async_trait]
impl SessionProxyPoolStore for PgProxyRepository {
    async fn load(&self) -> AdminStoreResult<SessionProxyPoolOverview> {
        let mut tx = read_transaction(&self.pool).await.map_err(unavailable)?;
        let settings = settings(&mut tx).await.map_err(unavailable)?;
        let rows = sqlx::query(
            "select p.id, p.name, p.enabled, p.last_test_at, p.last_test_success, p.last_test_latency_ms
             from session_proxy_pool_effective_members m join outbound_proxies p on p.id = m.proxy_id
             order by p.name, p.id",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(unavailable)?;
        let mut members = Vec::with_capacity(rows.len());
        for row in rows {
            members.push(SessionProxyMemberStatus {
                id: row.try_get("id").map_err(unavailable)?,
                name: row.try_get("name").map_err(unavailable)?,
                enabled: row.try_get("enabled").map_err(unavailable)?,
                last_test_at: row.try_get("last_test_at").map_err(unavailable)?,
                last_test_success: row.try_get("last_test_success").map_err(unavailable)?,
                last_test_latency_ms: row
                    .try_get::<Option<i64>, _>("last_test_latency_ms")
                    .map_err(unavailable)?
                    .map(u64::try_from)
                    .transpose()
                    .map_err(unavailable)?,
            });
        }
        tx.commit().await.map_err(unavailable)?;
        let occupancy = match &self.session_proxy_usage {
            Some(usage) => {
                let ids: Vec<_> = members.iter().map(|member| member.id.clone()).collect();
                usage.occupied(&ids).await.ok()
            }
            None => None,
        };
        Ok(SessionProxyPoolOverview {
            settings,
            members,
            occupancy,
        })
    }

    async fn replace(
        &self,
        next: &SessionProxyPoolSettings,
        context: &MutationContext,
    ) -> AdminStoreResult<AdminRevision> {
        next.validate()
            .map_err(|_| admin_error(AdminStoreErrorKind::Invalid, "invalid settings"))?;
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        // 代理删除与配置变更遵循同一控制面锁序，失败时版本与审计一起回滚
        let revision = bump_config_revision_in_transaction(&mut tx)
            .await
            .map_err(unavailable)?;
        let old = settings(&mut tx).await.map_err(unavailable)?;
        if old.revision != next.revision {
            return Err(admin_error(
                AdminStoreErrorKind::StaleRevision,
                "settings changed",
            ));
        }
        let mut ids = next.member_ids.clone();
        ids.sort();
        let eligible = sqlx::query_scalar::<_,String>("select p.id from outbound_proxies p where p.id=any($1::text[]) and (p.enabled or p.id=any($2::text[])) and not exists(select 1 from managed_ipv6_leases l where l.proxy_id=p.id) order by p.id for key share")
            .bind(&ids).bind(&old.member_ids).fetch_all(&mut *tx).await.map_err(unavailable)?;
        if eligible.len() != ids.len() {
            return Err(admin_error(
                AdminStoreErrorKind::Invalid,
                "selected proxy is missing, disabled or exclusive",
            ));
        }
        let strategy = match next.binding_strategy {
            SessionProxyBindingStrategy::AccountFirst => "account_first",
            SessionProxyBindingStrategy::SessionFirst => "session_first",
        };
        let member_mode = match next.member_mode {
            SessionProxyMemberMode::All => "all",
            SessionProxyMemberMode::Selected => "selected",
        };
        let changed = sqlx::query(
            "update session_proxy_pool_settings
             set enabled=$1, binding_strategy=$2, max_sessions_per_proxy=$3, idle_ttl_minutes=$4,
                 member_mode=$5, revision=revision+1
             where singleton and revision=$6",
        )
        .bind(next.enabled)
        .bind(strategy)
        .bind(i32::try_from(next.max_sessions_per_proxy).map_err(unavailable)?)
        .bind(i32::try_from(next.idle_ttl_minutes).map_err(unavailable)?)
        .bind(member_mode)
        .bind(i64::try_from(next.revision).map_err(unavailable)?)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(admin_error(
                AdminStoreErrorKind::StaleRevision,
                "settings changed",
            ));
        }
        sqlx::query("delete from session_proxy_pool_members where not (proxy_id=any($1::text[]))")
            .bind(&ids)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        sqlx::query("insert into session_proxy_pool_members(proxy_id) select unnest($1::text[]) on conflict do nothing").bind(&ids).execute(&mut *tx).await.map_err(unavailable)?;
        let fields = [
            (old.enabled != next.enabled, "enabled"),
            (
                old.binding_strategy != next.binding_strategy,
                "bindingStrategy",
            ),
            (
                old.max_sessions_per_proxy != next.max_sessions_per_proxy,
                "maxSessionsPerProxy",
            ),
            (
                old.idle_ttl_minutes != next.idle_ttl_minutes,
                "idleTtlMinutes",
            ),
            (old.member_mode != next.member_mode, "memberMode"),
            (old.member_ids != ids, "memberIds"),
        ]
        .into_iter()
        .filter(|(changed, _)| *changed)
        .map(|(_, field)| field.to_owned())
        .collect();
        append_admin_audit_event_in_transaction(
            &mut tx,
            mutation_audit(
                context,
                MutationAuditOperation::SessionProxyPoolReplace,
                "global",
                fields,
            ),
            revision,
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        admin_revision(revision)
    }
}
