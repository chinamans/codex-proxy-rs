//! 管理员共享会话代理池的版本化设置与实时名额投影

use super::{AdminAuth, AdminEnvelope, AdminError, AdminJson, wire::map_admin_service_error};
use crate::{auth::SessionState, time::TimePresenter};
use axum::{Json, Router, extract::State, routing::get};
use gateway_admin::model::session_proxy_pool::{
    SessionProxyMemberStatus, SessionProxyPoolOverview, SessionProxyPoolSettings,
};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PoolView {
    settings: SessionProxyPoolSettings,
    members: Vec<MemberView>,
    occupancy: Option<BTreeMap<String, u64>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MemberView {
    #[serde(flatten)]
    status: SessionProxyMemberStatus,
    last_test_at_display: Option<String>,
}
impl PoolView {
    fn from_overview(page: SessionProxyPoolOverview, time: TimePresenter) -> Self {
        Self {
            settings: page.settings,
            members: page
                .members
                .into_iter()
                .map(|status| MemberView {
                    last_test_at_display: status.last_test_at.as_ref().map(|at| time.datetime(at)),
                    status,
                })
                .collect(),
            occupancy: page.occupancy,
        }
    }
}

pub(super) fn router<S: SessionState + Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new().route(
        "/api/admin/settings/session-proxy-pool",
        get(load::<S>).post(save::<S>),
    )
}

async fn load<S: SessionState>(
    _: AdminAuth,
    State(state): State<S>,
) -> Result<Json<AdminEnvelope<PoolView>>, AdminError> {
    let result = state
        .admin_services()
        .proxies()
        .session_proxy_pool()
        .await
        .map_err(map_admin_service_error)?;
    Ok(Json(AdminEnvelope::ok(PoolView::from_overview(
        result,
        TimePresenter::new(state.admin_services().timezone()),
    ))))
}

async fn save<S: SessionState>(
    auth: AdminAuth,
    State(state): State<S>,
    AdminJson(settings): AdminJson<SessionProxyPoolSettings>,
) -> Result<Json<AdminEnvelope<PoolView>>, AdminError> {
    let result = state
        .admin_services()
        .proxies()
        .replace_session_proxy_pool(settings, &auth.context().mutation_context())
        .await
        .map_err(map_admin_service_error)?;
    Ok(Json(AdminEnvelope::ok(PoolView::from_overview(
        result,
        TimePresenter::new(state.admin_services().timezone()),
    ))))
}
