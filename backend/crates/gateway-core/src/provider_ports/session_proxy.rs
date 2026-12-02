//! 推理执行的会话出口与占位，独立于账号亲和及账号请求并发

use super::ProviderLeaseGuard;
use crate::{
    account::{OutboundProxy, ProviderAccount, RequestLocation},
    lifecycle::CancellationToken,
};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone)]
pub enum SessionProxyRoute {
    Direct,
    Proxy {
        id: String,
        proxy: OutboundProxy,
        location: Option<RequestLocation>,
    },
}

/// 本地连接的出口证明只保存资源 ID 和拨号配置的摘要，不携带代理地址或认证信息。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionProxyPin {
    Direct,
    Proxy { id: String, digest: [u8; 32] },
}

impl SessionProxyPin {
    #[must_use]
    pub fn matches_proxy(&self, id: &str, proxy: &OutboundProxy) -> bool {
        matches!(self, Self::Proxy { id: expected, digest } if expected == id && *digest == Self::dial_digest(proxy))
    }

    /// 连接地址和认证共同标识出口，容量和位置等管理配置不影响摘要
    #[must_use]
    pub fn dial_digest(proxy: &OutboundProxy) -> [u8; 32] {
        Sha256::digest(proxy.expose_url().as_bytes()).into()
    }
}

impl SessionProxyRoute {
    #[must_use]
    pub fn pin(&self) -> SessionProxyPin {
        match self {
            Self::Direct => SessionProxyPin::Direct,
            Self::Proxy { id, proxy, .. } => SessionProxyPin::Proxy {
                id: id.clone(),
                digest: SessionProxyPin::dial_digest(proxy),
            },
        }
    }
}

pub struct SessionProxyAssignment {
    pub route: SessionProxyRoute,
    pub guard: Box<dyn ProviderLeaseGuard>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SessionProxyError {
    #[error("The assigned proxy has reached its session limit.")]
    Full,
    #[error("The existing session exit is incompatible with the selected account.")]
    Conflict,
    #[error("The session exit is unavailable.")]
    Unavailable,
}

pub trait SessionProxyPoolPort: Send + Sync {
    /// 只有客户端作用域的真实会话身份可持久续期；无身份的执行在结束时释放占位
    fn acquire<'a>(
        &'a self,
        account: &'a ProviderAccount,
        session: Option<&'a str>,
        cancellation: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<SessionProxyAssignment>, SessionProxyError>>;

    /// 仅续用仍属于此会话的原出口；缺失或不匹配时不认领、不续期任何名额。
    fn retain<'a>(
        &'a self,
        account: &'a ProviderAccount,
        session: &'a str,
        expected: &'a SessionProxyPin,
        cancellation: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionProxyAssignment, SessionProxyError>>;
}
