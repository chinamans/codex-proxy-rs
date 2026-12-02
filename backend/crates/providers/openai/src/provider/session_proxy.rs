//! OpenAI 业务执行取得会话出口后由流持有代理名额

use super::*;

impl CodexProvider {
    pub(super) async fn assign_session_proxy(
        &self,
        lease: &mut CodexCredentialLease,
        affinity: Option<&CodexSessionAffinity>,
        context: &AttemptContext,
    ) -> Result<(), ProviderError> {
        let session = affinity
            .filter(|a| !a.is_cache_preference())
            .map(CodexSessionAffinity::persistence_hash);
        self.assign_proxy_key(lease, session, None, context).await
    }

    pub(super) async fn assign_proxy_key(
        &self,
        lease: &mut CodexCredentialLease,
        session: Option<&str>,
        expected: Option<&gateway_core::provider_ports::SessionProxyPin>,
        context: &AttemptContext,
    ) -> Result<(), ProviderError> {
        let pool = self
            .session_proxy_pool
            .as_ref()
            .filter(|_| !context.is_diagnostic_required_account());
        let Some(pool) = pool else {
            return if expected.is_some() {
                Err(continuation_replay_required_error("scope_unavailable"))
            } else {
                Ok(())
            };
        };
        use gateway_core::provider_ports::SessionProxyError;
        let claim = async {
            match expected {
                Some(expected) => pool
                    .retain(
                        lease.account(),
                        session.ok_or(SessionProxyError::Conflict)?,
                        expected,
                        context.cancellation().clone(),
                    )
                    .await
                    .map(Some),
                None => {
                    pool.acquire(lease.account(), session, context.cancellation().clone())
                        .await
                }
            }
        };
        let result = tokio::select! {
            biased;
            _ = context.cancellation().cancelled() => return Err(provider_error(ProviderErrorKind::Cancelled, UpstreamSendState::NotSent)),
            _ = context.deadline().wait() => return Err(provider_error(ProviderErrorKind::Timeout, UpstreamSendState::NotSent)),
            result = claim => result,
        };
        lease.session_proxy = result.map_err(|error| {
            if expected.is_some() && error == SessionProxyError::Conflict {
                return continuation_replay_required_error("scope_unavailable");
            }
            let (kind, code) = match error {
                SessionProxyError::Full => (
                    ProviderErrorKind::AccountCapacityUnavailable,
                    "session_proxy_full",
                ),
                SessionProxyError::Conflict => (
                    ProviderErrorKind::SessionPolicyRestricted,
                    "session_proxy_conflict",
                ),
                SessionProxyError::Unavailable => (
                    ProviderErrorKind::ProviderInfrastructureUnavailable,
                    "session_proxy_unavailable",
                ),
            };
            provider_error(kind, UpstreamSendState::NotSent)
                .with_diagnostic(
                    ProviderDiagnostic::new(error.to_string())
                        .with_classification("admission", code),
                )
                .with_client_visible_upstream_error(ClientVisibleUpstreamError::new(
                    error.to_string(),
                    Some(code.to_owned()),
                    Some("account_unavailable_error".to_owned()),
                ))
                .with_retry_prohibited()
        })?;
        Ok(())
    }
}
