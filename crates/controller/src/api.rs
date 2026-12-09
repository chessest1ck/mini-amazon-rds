//! HTTP API for clusters. Handlers validate input and map store outcomes to status codes;
//! all etcd work is in `store`.
//!
//! Requests and responses use the same flat field names (`name`, `replicas`, ...).
//!
//! - POST   /clusters          {name, replicas, mode?} -> 202 ClusterView
//! - GET    /clusters                           -> 200 [ClusterView]
//! - GET    /clusters/{name}                    -> 200 ClusterView | 404
//! - PATCH  /clusters/{name}    {replicas}      -> 202 ClusterView | 400 | 404 | 409
//! - DELETE /clusters/{name}                    -> 202 ClusterView | 404
//! - POST   /clusters/{name}/backups            -> 202 {requested_at} | 404 | 409
//! - GET    /clusters/{name}/backups            -> 200 [{name, finish_time}] | 404

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::Utc;
use common::{
    BackupInfo, BackupRequest, ClusterPhase, ClusterSpec, ReplicationMode, RestoreSource,
    valid_cluster_id,
};
use etcd_client::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;

use crate::store::{self, ClusterRecord, CreateOutcome, DeleteOutcome, SetReplicasOutcome};

/// `replicas` counts standby replicas and does not include the primary. The largest
/// allowed value keeps the total at five instances (one primary plus four replicas).
pub const MAX_REPLICAS: u32 = 4;

#[derive(Clone)]
pub struct AppState {
    pub etcd: Client,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/clusters", post(create_cluster).get(list_clusters))
        .route(
            "/clusters/{name}",
            get(get_cluster).patch(scale_cluster).delete(delete_cluster),
        )
        .route(
            "/clusters/{name}/backups",
            post(request_backup).get(list_backups),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
pub struct CreateClusterRequest {
    pub name: String,
    pub replicas: u32,
    /// `async` when left out.
    pub mode: Option<ReplicationMode>,
    /// Create the cluster from another cluster's backups.
    pub restore: Option<RestoreSource>,
}

#[derive(Debug, Deserialize)]
pub struct ScaleClusterRequest {
    pub replicas: u32,
}

/// Response shape for one cluster. Field names match the create request.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ClusterView {
    pub name: String,
    pub replicas: u32,
    pub mode: ReplicationMode,
    pub restore: Option<RestoreSource>,
    pub deleting: bool,
    pub phase: Option<ClusterPhase>,
    /// The port the proxy listens on for this cluster's writes. `null` until assigned.
    pub writer_port: Option<u16>,
}

impl From<ClusterRecord> for ClusterView {
    fn from(r: ClusterRecord) -> Self {
        let ClusterSpec {
            id,
            replicas,
            mode,
            restore,
            deleting,
        } = r.spec;
        Self {
            name: id,
            replicas,
            mode,
            restore,
            deleting,
            phase: r.phase,
            writer_port: r.writer_port,
        }
    }
}

#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    NotFound,
    Conflict(String),
    Internal,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, msg) = match self {
            ApiError::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            ApiError::NotFound => (StatusCode::NOT_FOUND, "cluster not found".to_string()),
            ApiError::Conflict(m) => (StatusCode::CONFLICT, m),
            ApiError::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            ),
        };
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

impl From<store::StoreError> for ApiError {
    fn from(e: store::StoreError) -> Self {
        // Details go to the log, not to the client.
        error!("store error: {e}");
        ApiError::Internal
    }
}

fn check_name(name: &str) -> Result<(), ApiError> {
    if valid_cluster_id(name) {
        Ok(())
    } else {
        Err(ApiError::BadRequest(format!(
            "invalid cluster name {name:?}: must match ^[a-z][a-z0-9-]{{2,30}}$"
        )))
    }
}

/// The replica count rules shared by create and scale.
fn check_replicas(replicas: u32, mode: ReplicationMode) -> Result<(), ApiError> {
    if replicas > MAX_REPLICAS {
        return Err(ApiError::BadRequest(format!(
            "replicas must be between 0 and {MAX_REPLICAS} (standbys, not counting the primary)"
        )));
    }
    // With no standby there is nothing to wait for, so sync would silently act like async.
    if mode == ReplicationMode::Sync && replicas == 0 {
        return Err(ApiError::BadRequest(
            "sync mode needs at least 1 replica".to_string(),
        ));
    }
    Ok(())
}

/// Validate a create request and turn it into the spec to store.
fn new_spec(req: &CreateClusterRequest) -> Result<ClusterSpec, ApiError> {
    check_name(&req.name)?;
    let mode = req.mode.unwrap_or(ReplicationMode::Async);
    check_replicas(req.replicas, mode)?;
    if let Some(src) = &req.restore {
        check_name(&src.from_cluster)?;
        if src.from_cluster == req.name {
            return Err(ApiError::BadRequest(
                "a cluster cannot be restored from itself".to_string(),
            ));
        }
    }
    Ok(ClusterSpec {
        id: req.name.clone(),
        replicas: req.replicas,
        mode,
        restore: req.restore.clone(),
        deleting: false,
    })
}

async fn create_cluster(
    State(st): State<AppState>,
    Json(req): Json<CreateClusterRequest>,
) -> Result<Response, ApiError> {
    let spec = new_spec(&req)?;

    match store::create_cluster(&st.etcd, spec.clone()).await? {
        CreateOutcome::Created(rec) => {
            Ok((StatusCode::ACCEPTED, Json(ClusterView::from(rec))).into_response())
        }
        // Same request sent again: return what exists, so retries are safe.
        CreateOutcome::Existing(rec) if rec.spec == spec => {
            Ok((StatusCode::ACCEPTED, Json(ClusterView::from(rec))).into_response())
        }
        CreateOutcome::Existing(_) => Err(ApiError::Conflict(format!(
            "cluster {:?} already exists with a different spec",
            req.name
        ))),
    }
}

async fn list_clusters(State(st): State<AppState>) -> Result<Json<Vec<ClusterView>>, ApiError> {
    let views = store::list_clusters(&st.etcd)
        .await?
        .into_iter()
        .map(ClusterView::from)
        .collect();
    Ok(Json(views))
}

async fn get_cluster(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<ClusterView>, ApiError> {
    check_name(&name)?;
    match store::get_cluster(&st.etcd, &name).await? {
        Some(rec) => Ok(Json(ClusterView::from(rec))),
        None => Err(ApiError::NotFound),
    }
}

async fn scale_cluster(
    State(st): State<AppState>,
    Path(name): Path<String>,
    Json(req): Json<ScaleClusterRequest>,
) -> Result<Response, ApiError> {
    check_name(&name)?;
    // The mode never changes, so reading it here and writing below is safe.
    let Some(rec) = store::get_cluster(&st.etcd, &name).await? else {
        return Err(ApiError::NotFound);
    };
    check_replicas(req.replicas, rec.spec.mode)?;
    match store::set_replicas(&st.etcd, &name, req.replicas).await? {
        SetReplicasOutcome::Updated(rec) | SetReplicasOutcome::Unchanged(rec) => {
            Ok((StatusCode::ACCEPTED, Json(ClusterView::from(rec))).into_response())
        }
        SetReplicasOutcome::NotFound => Err(ApiError::NotFound),
        SetReplicasOutcome::Deleting => Err(ApiError::Conflict(format!(
            "cluster {name:?} is being deleted"
        ))),
        SetReplicasOutcome::NotReady => Err(ApiError::Conflict(
            "cluster is still being created; wait until available".to_string(),
        )),
        SetReplicasOutcome::Conflict => Err(ApiError::Conflict(
            "cluster changed while scaling; retry".to_string(),
        )),
    }
}

async fn delete_cluster(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    check_name(&name)?;
    match store::mark_deleting(&st.etcd, &name).await? {
        DeleteOutcome::Marked(rec) | DeleteOutcome::AlreadyDeleting(rec) => {
            Ok((StatusCode::ACCEPTED, Json(ClusterView::from(rec))).into_response())
        }
        DeleteOutcome::NotFound => Err(ApiError::NotFound),
        DeleteOutcome::Conflict => Err(ApiError::Conflict(
            "cluster changed while deleting; retry".to_string(),
        )),
    }
}

async fn request_backup(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    check_name(&name)?;
    let Some(rec) = store::get_cluster(&st.etcd, &name).await? else {
        return Err(ApiError::NotFound);
    };
    if rec.spec.deleting {
        return Err(ApiError::Conflict(format!("cluster {name:?} is being deleted")));
    }
    let request = BackupRequest { requested_at: Utc::now() };
    store::put_backup_request(&st.etcd, &name, &request).await?;
    Ok((StatusCode::ACCEPTED, Json(request)).into_response())
}

async fn list_backups(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Vec<BackupInfo>>, ApiError> {
    check_name(&name)?;
    if store::get_cluster(&st.etcd, &name).await?.is_none() {
        return Err(ApiError::NotFound);
    }
    Ok(Json(store::list_backups(&st.etcd, &name).await?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(body: serde_json::Value) -> CreateClusterRequest {
        serde_json::from_value(body).unwrap()
    }

    #[test]
    fn mode_defaults_to_async() {
        let spec = new_spec(&request(json!({"name": "orders", "replicas": 2}))).unwrap();
        assert_eq!(spec.mode, ReplicationMode::Async);
    }

    #[test]
    fn sync_mode_is_accepted() {
        let body = json!({"name": "orders", "replicas": 2, "mode": "sync"});
        let spec = new_spec(&request(body)).unwrap();
        assert_eq!(spec.mode, ReplicationMode::Sync);
    }

    #[test]
    fn sync_mode_without_replicas_is_rejected() {
        let body = json!({"name": "orders", "replicas": 0, "mode": "sync"});
        assert!(matches!(
            new_spec(&request(body)),
            Err(ApiError::BadRequest(_))
        ));
    }

    #[test]
    fn scale_validation_matches_create() {
        assert!(check_replicas(MAX_REPLICAS, ReplicationMode::Async).is_ok());
        assert!(check_replicas(0, ReplicationMode::Async).is_ok());
        assert!(matches!(
            check_replicas(MAX_REPLICAS + 1, ReplicationMode::Async),
            Err(ApiError::BadRequest(_))
        ));
        assert!(matches!(
            check_replicas(0, ReplicationMode::Sync),
            Err(ApiError::BadRequest(_))
        ));
        assert!(check_replicas(1, ReplicationMode::Sync).is_ok());
    }

    #[test]
    fn unknown_mode_does_not_parse() {
        let body = json!({"name": "orders", "replicas": 2, "mode": "quorum"});
        assert!(serde_json::from_value::<CreateClusterRequest>(body).is_err());
    }

    #[test]
    fn restore_source_is_stored_in_the_spec() {
        let body = json!({"name": "copy", "replicas": 1,
            "restore": {"from_cluster": "orders", "target_time": "2026-12-09T10:00:00Z"}});
        let spec = new_spec(&request(body)).unwrap();
        let src = spec.restore.unwrap();
        assert_eq!(src.from_cluster, "orders");
        assert!(src.target_time.is_some());
        let body = json!({"name": "copy", "replicas": 1, "restore": {"from_cluster": "orders"}});
        assert_eq!(new_spec(&request(body)).unwrap().restore.unwrap().target_time, None);
    }

    #[test]
    fn restore_from_itself_or_a_bad_name_is_rejected() {
        for from in ["copy", "Bad_Name"] {
            let body = json!({"name": "copy", "replicas": 1, "restore": {"from_cluster": from}});
            assert!(matches!(new_spec(&request(body)), Err(ApiError::BadRequest(_))), "{from}");
        }
    }
}
