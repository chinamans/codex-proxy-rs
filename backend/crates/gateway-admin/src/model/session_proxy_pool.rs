//! 全局会话代理池的保存合同与不含代理认证的管理投影

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::AdminError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionProxyBindingStrategy {
    AccountFirst,
    SessionFirst,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionProxyMemberMode {
    All,
    // 旧管理端未发送成员模式，其名单仍按手动选择保存
    #[default]
    Selected,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionProxyPoolSettings {
    pub revision: u64,
    pub enabled: bool,
    pub binding_strategy: SessionProxyBindingStrategy,
    pub max_sessions_per_proxy: u32,
    pub idle_ttl_minutes: u32,
    #[serde(default)]
    pub member_mode: SessionProxyMemberMode,
    pub member_ids: Vec<String>,
}

impl SessionProxyPoolSettings {
    pub const MAX_MEMBERS: usize = 128;

    pub fn validate(&self) -> Result<(), AdminError> {
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(AdminError::invalid("配置版本不合法"));
        }
        if !(1..=10000).contains(&self.max_sessions_per_proxy) {
            return Err(AdminError::invalid(
                "每个代理的会话上限须在 1 到 10000 之间",
            ));
        }
        if !(1..=10080).contains(&self.idle_ttl_minutes) {
            return Err(AdminError::invalid("空闲有效期须在 1 到 10080 分钟之间"));
        }
        if self.member_mode == SessionProxyMemberMode::All && !self.member_ids.is_empty() {
            return Err(AdminError::invalid("全部代理模式不能指定手动成员"));
        }
        let mut unique = HashSet::new();
        if self.member_ids.len() > Self::MAX_MEMBERS
            || self.member_ids.iter().any(|id| {
                id.is_empty()
                    || id.len() > 128
                    || id.trim() != id
                    || id.chars().any(char::is_control)
                    || !unique.insert(id)
            })
        {
            return Err(AdminError::invalid("代理池成员不合法、重复或超过 128 项"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionProxyMemberStatus {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub last_test_at: Option<DateTime<Utc>>,
    pub last_test_success: Option<bool>,
    pub last_test_latency_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionProxyPoolOverview {
    pub settings: SessionProxyPoolSettings,
    pub members: Vec<SessionProxyMemberStatus>,
    /// 缺失表示占用数据暂不可读，不能显示为零
    pub occupancy: Option<BTreeMap<String, u64>>,
}
