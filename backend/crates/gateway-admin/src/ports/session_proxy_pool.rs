//! 会话代理池的持久配置、成员观测与跨节点实时名额查询

use std::collections::BTreeMap;

use super::store::AdminStoreResult;
use crate::model::{
    MutationContext, Revision,
    session_proxy_pool::{SessionProxyPoolOverview, SessionProxyPoolSettings},
};
use async_trait::async_trait;

#[async_trait]
pub trait SessionProxyPoolUsage: Send + Sync {
    async fn occupied(&self, proxy_ids: &[String]) -> AdminStoreResult<BTreeMap<String, u64>>;
}

#[async_trait]
pub trait SessionProxyPoolStore: Send + Sync {
    async fn load(&self) -> AdminStoreResult<SessionProxyPoolOverview>;
    async fn replace(
        &self,
        settings: &SessionProxyPoolSettings,
        context: &MutationContext,
    ) -> AdminStoreResult<Revision>;
}
