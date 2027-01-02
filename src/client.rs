use crate::error::{Result, SdkError};
use crate::hosted_worker_identity::HostedWorkloadIdentity;
use crate::pb::{
    engine_service_client::EngineServiceClient,
    execution_engine_service_client::ExecutionEngineServiceClient,
    worker_coordinator_service_client::WorkerCoordinatorServiceClient, AppendBatchRequest,
    AppendBatchResponse, AppendRequest, BeginActivationRequest, BeginActivationResponse,
    CheckpointRequest, CheckpointType, CommitApprovalWaitRequest, CommitApprovalWaitResponse,
    CompleteActivationRequest, CompleteActivationResponse, CompleteJobRequest, CompleteJobResponse,
    DurableStepCheckpoint, EventStreamMessage, FailActivationRequest, FailActivationResponse,
    FindByStepKeyRequest, GetEntityStateRequest, GetEntityStateResponse, PollJobRequest,
    PollJobResponse, PutEntityStateRequest, PutEntityStateResponse, Record, RegisterService,
    RegisterWorkerSessionRequest, RegisterWorkerSessionResponse, RenewJobLeaseRequest,
    RenewJobLeaseResponse, ReportWorkerCapacityRequest, ReportWorkerCapacityResponse,
    RuntimeMessage, ServiceMessage, SuspendActivationRequest, SuspendActivationResponse,
    WriteActivationsRequest, WriteActivationsResponse,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::time::Instant;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::Code;
use tonic::{Request, Status};
use tracing::{debug, error, warn};

const EXTERNAL_DISCOVERY_PATH: &str = "/api/v1/worker-discovery";
const EXTERNAL_TOKEN_PATH: &str = "/api/v1/worker-token";
const AUTH_PROFILE_BOOTSTRAP_MTLS: &str = "bootstrap-mtls";
const AUTH_PROFILE_TOKEN_AUTH: &str = "token-auth";

/// The `authorization` value a worker sends, shared by all its connections so
/// a refresh reaches every one of them.
pub(crate) type SharedBearer = Arc<RwLock<Option<MetadataValue<tonic::metadata::Ascii>>>>;

#[derive(Clone, Debug)]
struct BearerInterceptor {
    token: SharedBearer,
}

impl tonic::service::Interceptor for BearerInterceptor {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        if let Some(token) = self.token.read().unwrap_or_else(|p| p.into_inner()).clone() {
            request.metadata_mut().insert("authorization", token);
        }
        Ok(request)
    }
}

type AuthenticatedChannel = InterceptedService<Channel, BearerInterceptor>;

/// Run a request through the interceptor every worker channel uses.
#[cfg(test)]
pub(crate) fn authorize_request_for_test(token: &SharedBearer) -> Request<()> {
    use tonic::service::Interceptor;
    BearerInterceptor {
        token: token.clone(),
    }
    .call(Request::new(()))
    .unwrap()
}

#[derive(Clone, Debug, Deserialize)]
struct ExternalWorkerAuthority {
    project_id: String,
    environment_id: String,
    deployment_id: String,
    worker_pool_id: String,
    #[serde(default)]
    runtime_endpoint: String,
    #[serde(default)]
    protocol: String,
    #[serde(default = "default_external_worker_auth_profile")]
    auth_profile: String,
    #[serde(default)]
    identity_endpoint: String,
}

fn default_external_worker_auth_profile() -> String {
    AUTH_PROFILE_TOKEN_AUTH.to_string()
}

fn external_worker_ca_bundle() -> Result<Option<Vec<u8>>> {
    crate::external_worker_identity::server_ca_pem()
}

/// How long the other side may take to answer a TLS handshake. tonic's
/// `connect_timeout` ends once TCP connects, so without this a connection that
/// goes silent during the handshake waits until the kernel gives up on it,
/// about 16 minutes on Linux.
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How many more connections one connect may open after a TLS handshake times
/// out.
const TLS_HANDSHAKE_RETRIES: usize = 2;

/// Turn on TLS for an `https` endpoint, or with `tls` when given, and limit
/// its handshake. The limit also applies when the channel reconnects.
fn configure_channel_tls(
    endpoint: Endpoint,
    tls: Option<ClientTlsConfig>,
    handshake_timeout: Duration,
) -> std::result::Result<Endpoint, tonic::transport::Error> {
    let tls = match tls {
        Some(tls) => Some(tls),
        None if endpoint.uri().scheme_str() == Some("https") => {
            Some(ClientTlsConfig::new().with_webpki_roots())
        }
        None => None,
    };
    match tls {
        Some(tls) => endpoint.tls_config(tls.timeout(handshake_timeout)),
        None => Ok(endpoint),
    }
}

/// Connect, opening a new connection when a TLS handshake times out. Safe to
/// repeat: no request goes out before the handshake is done. Other failures
/// return at once, for the caller's own reconnect to handle.
async fn connect_channel(
    endpoint: &Endpoint,
    handshake_retries: &mut usize,
) -> std::result::Result<Channel, tonic::transport::Error> {
    loop {
        match endpoint.connect().await {
            Err(error) if *handshake_retries > 0 && is_tls_handshake_timeout(&error) => {
                *handshake_retries -= 1;
                warn!(
                    "TLS handshake with {} timed out; opening a new connection",
                    endpoint.uri()
                );
            }
            result => return result,
        }
    }
}

/// tonic keeps the type of its handshake timeout private, so this goes by the
/// message. The connect tests fail if a tonic upgrade changes it.
fn is_tls_handshake_timeout(error: &tonic::transport::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if cause.to_string().contains("TLS handshake timeout") {
            return true;
        }
        source = cause.source();
    }
    false
}

impl ExternalWorkerAuthority {
    fn apply_to_metadata(&self, metadata: &mut HashMap<String, String>) {
        metadata.insert("project_id".to_string(), self.project_id.clone());
        metadata.insert("environment_id".to_string(), self.environment_id.clone());
        metadata.insert("deployment_id".to_string(), self.deployment_id.clone());
        metadata.insert("worker_pool_id".to_string(), self.worker_pool_id.clone());
    }
}

#[derive(Debug, Serialize)]
struct ExternalWorkerTokenRequest<'a> {
    project_id: &'a str,
    environment_id: &'a str,
    deployment_id: &'a str,
    worker_pool_id: &'a str,
}

impl<'a> From<&'a ExternalWorkerAuthority> for ExternalWorkerTokenRequest<'a> {
    fn from(authority: &'a ExternalWorkerAuthority) -> Self {
        Self {
            project_id: &authority.project_id,
            environment_id: &authority.environment_id,
            deployment_id: &authority.deployment_id,
            worker_pool_id: &authority.worker_pool_id,
        }
    }
}

#[derive(Clone, Deserialize)]
struct ExternalWorkerTokenResponse {
    workload_token: String,
    expires_at: chrono::DateTime<chrono::Utc>,
}

crate::redact::redacted_debug!(ExternalWorkerTokenResponse { expires_at } secret { workload_token });

#[derive(Clone)]
struct ExternalWorkerBootstrap {
    control_plane_url: String,
    credential: String,
    authority: ExternalWorkerAuthority,
}

crate::redact::redacted_debug!(ExternalWorkerBootstrap { control_plane_url, authority } secret { credential });

/// Where a self-hosted worker's service key comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceKeySource {
    /// `AGNT5_API_KEY_FILE` names a file that holds the key.
    File,
    /// `AGNT5_API_KEY` holds the key itself. Hosts such as Railway and Render
    /// set variables from their dashboards but don't mount files, so this is
    /// the setting a worker there gets.
    Env,
}

/// Settings that point a worker at a runtime directly. `agnt5 dev` sets them
/// and also passes `AGNT5_API_KEY` for its own use, so an inline key turns on
/// discovery only when none of these is set, as in the Go SDK.
const DIRECT_ROUTING_ENV: [&str; 4] = [
    "AGNT5_COORDINATOR_ENDPOINT",
    "AGNT5_ENGINE_URL",
    "AGNT5_PROJECT_ID",
    "AGNT5_DEPLOYMENT_ID",
];

/// How a worker proves who it is to the runtime.
#[derive(Debug, PartialEq, Eq)]
enum WorkerAuth {
    /// Self-hosted: discovery, then a runtime token traded for the service key.
    ServiceKey(ServiceKeySource),
    /// AGNT5-hosted: the pod's Kubernetes identity, traded at the workload
    /// broker. The runtime endpoint is the one the worker was configured with.
    Hosted(HostedWorkloadIdentity),
    /// Local development: no token.
    Unauthenticated,
}

impl WorkerAuth {
    /// A key file wins, so a self-hosted worker that happens to run in a pod
    /// with workload identity keeps its own project-bound authority. An
    /// inline key comes after workload identity: a hosted worker may carry
    /// `AGNT5_API_KEY` to call AGNT5 APIs, and that mustn't change how it
    /// connects.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let set = |name: &str| lookup(name).is_some_and(|value| !value.trim().is_empty());
        if set("AGNT5_API_KEY_FILE") {
            return Self::ServiceKey(ServiceKeySource::File);
        }
        if let Some(identity) = HostedWorkloadIdentity::from_lookup(&lookup) {
            return Self::Hosted(identity);
        }
        if set("AGNT5_API_KEY") && !DIRECT_ROUTING_ENV.iter().any(|name| set(name)) {
            return Self::ServiceKey(ServiceKeySource::Env);
        }
        Self::Unauthenticated
    }

    fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }
}

pub(crate) fn remote_worker_bootstrap_enabled() -> bool {
    matches!(WorkerAuth::from_env(), WorkerAuth::ServiceKey(_))
}

/// What a runtime connection needs to authenticate: where to connect, the
/// bearer to send, and, for self-hosted workers, discovery's authority.
struct ConnectionAuth {
    endpoint: String,
    interceptor: BearerInterceptor,
    tls: Option<ClientTlsConfig>,
    authoritative_worker_id: Option<String>,
    external_worker_authority: Option<ExternalWorkerAuthority>,
    /// The bearer comes from the pod's workload identity, so it may still be
    /// empty while the broker is unavailable.
    workload_identity: bool,
}

/// Whether this worker has a way to get a runtime token.
pub(crate) fn worker_has_credential() -> bool {
    WorkerAuth::from_env() != WorkerAuth::Unauthenticated
}

async fn connection_auth(endpoint: String) -> Result<ConnectionAuth> {
    let auth = resolve_connection_auth(endpoint).await?;
    if worker_has_credential() {
        crate::telemetry_auth::use_runtime_token(&auth.endpoint, &auth.interceptor.token);
    }
    Ok(auth)
}

async fn resolve_connection_auth(endpoint: String) -> Result<ConnectionAuth> {
    match WorkerAuth::from_env() {
        WorkerAuth::ServiceKey(source) => {
            let (endpoint, interceptor, tls, worker_id, authority) =
                external_worker_bootstrap(source).await?;
            Ok(ConnectionAuth {
                endpoint,
                interceptor,
                tls,
                authoritative_worker_id: worker_id,
                external_worker_authority: Some(authority),
                workload_identity: false,
            })
        }
        WorkerAuth::Hosted(identity) => Ok(ConnectionAuth {
            endpoint,
            interceptor: BearerInterceptor {
                token: crate::hosted_worker_identity::authorization(identity).await,
            },
            tls: None,
            authoritative_worker_id: None,
            external_worker_authority: None,
            workload_identity: true,
        }),
        WorkerAuth::Unauthenticated => Ok(ConnectionAuth {
            endpoint,
            interceptor: BearerInterceptor {
                token: Arc::new(RwLock::new(None)),
            },
            tls: None,
            authoritative_worker_id: None,
            external_worker_authority: None,
            workload_identity: false,
        }),
    }
}

/// The runtime token for calls made outside the authenticated channels. Only
/// hosted workers have one there; self-hosted pull workers don't make them.
async fn hosted_worker_authorization() -> Option<MetadataValue<tonic::metadata::Ascii>> {
    let WorkerAuth::Hosted(identity) = WorkerAuth::from_env() else {
        return None;
    };
    let token = crate::hosted_worker_identity::authorization(identity).await;
    let value = token.read().unwrap_or_else(|p| p.into_inner()).clone();
    value
}

/// Reads a self-hosted worker's service key from where `source` says it is.
fn read_service_key(source: ServiceKeySource) -> Result<String> {
    let credential = match source {
        ServiceKeySource::File => {
            let key_path =
                std::env::var("AGNT5_API_KEY_FILE").map_err(|_| SdkError::Connection {
                    message: "AGNT5_API_KEY_FILE is required for external workers".to_string(),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                })?;
            std::fs::read_to_string(&key_path).map_err(|error| SdkError::Connection {
                message: format!("read external worker credential {}: {}", key_path, error),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })?
        }
        ServiceKeySource::Env => std::env::var("AGNT5_API_KEY").unwrap_or_default(),
    };
    let credential = credential.trim().to_string();
    if credential.is_empty() {
        let message = match source {
            ServiceKeySource::File => "external worker credential file is empty",
            ServiceKeySource::Env => "AGNT5_API_KEY is empty",
        };
        return Err(SdkError::Connection {
            message: message.to_string(),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        });
    }
    Ok(credential)
}

async fn external_worker_bootstrap(
    source: ServiceKeySource,
) -> Result<(
    String,
    BearerInterceptor,
    Option<ClientTlsConfig>,
    Option<String>,
    ExternalWorkerAuthority,
)> {
    let control_plane_url = std::env::var("AGNT5_CONTROL_PLANE_URL")
        .unwrap_or_else(|_| "https://api.agnt5.com".to_string())
        .trim_end_matches('/')
        .to_string();
    crate::external_worker_identity::validate_identity_endpoint(&control_plane_url)?;
    let credential = read_service_key(source)?;
    let environment = std::env::var("AGNT5_ENVIRONMENT").unwrap_or_default();
    let ca_bundle = external_worker_ca_bundle()?;
    let http = crate::external_worker_identity::bootstrap_http_client()?;
    let rollout = crate::external_worker_identity::RolloutReadiness::from_env()?;
    // Bootstrap mTLS takes its key from a file only, as the Go SDK does.
    if rollout.ready && source == ServiceKeySource::Env {
        return Err(SdkError::Connection {
            message: "mTLS readiness requires AGNT5_API_KEY_FILE; set the key there instead of in AGNT5_API_KEY".to_string(),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        });
    }
    let response = http
        .post(format!("{}{}", control_plane_url, EXTERNAL_DISCOVERY_PATH))
        .header("X-API-KEY", &credential)
        .json(&serde_json::json!({
            "environment": environment,
            "supported_auth_profiles": rollout.profiles(),
            "mtls_ready": rollout.ready,
            "current_auth_profile": rollout.current_profile()
        }))
        .send()
        .await
        .map_err(|error| SdkError::Connection {
            message: format!("external worker discovery failed: {}", error),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        })?;
    if !response.status().is_success() {
        return Err(SdkError::Connection {
            message: format!("external worker discovery returned {}", response.status()),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        });
    }
    let authority: ExternalWorkerAuthority =
        response
            .json()
            .await
            .map_err(|error| SdkError::Connection {
                message: format!("decode external worker discovery response: {}", error),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })?;
    if authority.protocol != "pull.v1" || authority.runtime_endpoint.trim().is_empty() {
        return Err(SdkError::Connection {
            message: "external worker discovery returned an unsupported target".to_string(),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        });
    }
    rollout.accept(&authority.auth_profile)?;
    match authority.auth_profile.as_str() {
        AUTH_PROFILE_BOOTSTRAP_MTLS => {
            if authority.identity_endpoint.trim().is_empty() {
                return Err(SdkError::Connection {
                    message:
                        "worker discovery selected bootstrap-mtls without an identity endpoint"
                            .to_string(),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                });
            }
            let identity_authority = crate::external_worker_identity::Authority {
                project_id: authority.project_id.clone(),
                environment_id: authority.environment_id.clone(),
                deployment_id: authority.deployment_id.clone(),
                worker_pool_id: authority.worker_pool_id.clone(),
                runtime_endpoint: authority.runtime_endpoint.clone(),
                protocol: authority.protocol.clone(),
            };
            let identity = crate::external_worker_identity::connection_identity(
                control_plane_url,
                authority.identity_endpoint.clone(),
                credential,
                identity_authority,
            )
            .await?;
            eprintln!("[INFO] worker authenticated with bootstrap mTLS");
            return Ok((
                identity.endpoint,
                BearerInterceptor {
                    token: identity.authorization,
                },
                Some(identity.tls),
                Some(identity.worker_id),
                authority,
            ));
        }
        AUTH_PROFILE_TOKEN_AUTH => {}
        profile => {
            return Err(SdkError::Connection {
                message: format!(
                    "worker discovery selected unsupported authentication profile {profile:?}"
                ),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            });
        }
    }
    let bootstrap = ExternalWorkerBootstrap {
        control_plane_url,
        credential,
        authority,
    };
    let initial = exchange_external_worker_token(&http, &bootstrap).await?;
    let token = bearer_metadata(&initial.token)?;
    let shared = Arc::new(RwLock::new(Some(token)));
    let refresh_bootstrap = bootstrap.clone();
    spawn_token_refresh(
        "External worker",
        shared.clone(),
        Some(initial.expires_at),
        Duration::from_secs(5),
        move || {
            let http = http.clone();
            let bootstrap = refresh_bootstrap.clone();
            async move { exchange_external_worker_token(&http, &bootstrap).await }
        },
    );

    eprintln!("[INFO] worker authenticated with token auth");
    eprintln!(
        "[INFO] discovered runtime endpoint ({})",
        bootstrap.authority.runtime_endpoint
    );
    let mut runtime_tls = ClientTlsConfig::new().with_webpki_roots();
    if let Some(pem) = ca_bundle {
        runtime_tls = runtime_tls.ca_certificate(Certificate::from_pem(pem));
    }
    Ok((
        bootstrap.authority.runtime_endpoint.clone(),
        BearerInterceptor { token: shared },
        Some(runtime_tls),
        None,
        bootstrap.authority,
    ))
}

async fn exchange_external_worker_token(
    http: &reqwest::Client,
    bootstrap: &ExternalWorkerBootstrap,
) -> Result<TokenGrant> {
    let response = http
        .post(format!(
            "{}{}",
            bootstrap.control_plane_url, EXTERNAL_TOKEN_PATH
        ))
        .header("X-API-KEY", &bootstrap.credential)
        .json(&ExternalWorkerTokenRequest::from(&bootstrap.authority))
        .send()
        .await
        .map_err(|error| SdkError::Connection {
            message: format!("external worker token exchange failed: {}", error),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        })?;
    if !response.status().is_success() {
        return Err(SdkError::Connection {
            message: format!(
                "external worker token exchange returned {}",
                response.status()
            ),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        });
    }
    let response: ExternalWorkerTokenResponse =
        response
            .json()
            .await
            .map_err(|error| SdkError::Connection {
                message: format!("decode external worker token response: {}", error),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })?;
    Ok(TokenGrant {
        token: response.workload_token,
        expires_at: response.expires_at,
    })
}

pub(crate) fn bearer_metadata(token: &str) -> Result<MetadataValue<tonic::metadata::Ascii>> {
    let mut value: MetadataValue<tonic::metadata::Ascii> = format!("Bearer {}", token)
        .parse()
        .map_err(|error| SdkError::Connection {
            message: format!("invalid external worker token metadata: {}", error),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        })?;
    // A sensitive value prints as `Sensitive` in Debug, which keeps the token
    // out of the clients and interceptors that hold it.
    value.set_sensitive(true);
    Ok(value)
}

/// A runtime token and when it stops working.
pub(crate) struct TokenGrant {
    pub(crate) token: String,
    pub(crate) expires_at: chrono::DateTime<chrono::Utc>,
}

// Hand-written so a token never reaches a log through `{:?}`.
impl std::fmt::Debug for TokenGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenGrant")
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Keep `token` current: fetch a new one a minute before `expires_at`, and
/// after a failed fetch (or with no expiry yet) try again after `retry_after`.
/// A failed fetch keeps the token that is there.
pub(crate) fn spawn_token_refresh<F, Fut>(
    label: &'static str,
    token: SharedBearer,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    retry_after: Duration,
    mut fetch: F,
) -> tokio::task::JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<TokenGrant>> + Send,
{
    tokio::spawn(async move {
        let mut expires_at = expires_at;
        loop {
            let delay = match expires_at {
                Some(expires_at) => {
                    (expires_at - chrono::Utc::now() - chrono::Duration::seconds(60))
                        .to_std()
                        .unwrap_or(Duration::from_secs(1))
                }
                None => retry_after,
            };
            tokio::time::sleep(delay).await;
            let refreshed = fetch()
                .await
                .and_then(|grant| Ok((bearer_metadata(&grant.token)?, grant.expires_at)));
            match refreshed {
                Ok((value, next_expiry)) => {
                    *token.write().unwrap_or_else(|p| p.into_inner()) = Some(value);
                    expires_at = Some(next_expiry);
                }
                Err(error) => {
                    warn!("{} token refresh failed: {}; retrying", label, error);
                    expires_at = None;
                }
            }
        }
    })
}

pub const DURABLE_ACTIVATION_V1_CAPABILITY: &str = "durable_activation_v1";
pub const DURABLE_SUSPENSION_V1_CAPABILITY: &str = "durable_suspension_v1";
/// The worker understands the runtime's tool policy: the begin outcomes
/// APPROVAL_REQUIRED and DENIED, CommitApprovalWait, and a TOOL begin's
/// `requires_confirmation`. It says nothing about whether a run is under the
/// policy; the runtime's dispatch metadata does. A language binding opts in
/// with `WorkerConfig::tool_policy_v1`, since only a binding that handles the
/// outcomes may claim it; it is advertised only with durable activation,
/// since the outcomes arrive only through BeginActivation.
pub const TOOL_POLICY_V1_CAPABILITY: &str = "tool_policy_v1";
/// The worker resumes a paused run by reading earlier work back from the
/// runtime, so a pause need not carry the results of steps the runtime has
/// already recorded. A language binding opts in with
/// `WorkerConfig::resume_state_by_reference_v1`, since only a binding that
/// leaves those results out of the pause may claim it; it is advertised only
/// with durable activation, since recorded steps replay only through
/// BeginActivation.
pub const RESUME_STATE_BY_REFERENCE_V1_CAPABILITY: &str = "resume_state_by_reference_v1";
/// A step that asks a person a question, or waits for a signal, can run again
/// after the pause and still get the answer to its own question. The runtime
/// then lets the step go on after the pause, where it otherwise refuses it. A
/// language binding opts in with `WorkerConfig::step_scoped_questions_v1`; it
/// is advertised only with durable activation, since the runtime knows about a
/// step only through its recorded start.
pub const STEP_SCOPED_QUESTIONS_V1_CAPABILITY: &str = "step_scoped_questions_v1";
/// The runtime returns the evidence recorded with a step's outcome when it
/// answers a later begin for that step, and keeps that evidence out of run
/// events. A language binding opts in with
/// `WorkerConfig::activation_replay_evidence_v1`; it is advertised only with
/// durable activation, and not when `AGNT5_STEP_STATE_RECOVERY=off`. A binding
/// may record evidence it wants back only when the dispatch carries this name
/// as `"true"`: other runtimes store the evidence but show it in run events.
/// It must also ignore evidence it gets back without that: a decision carries
/// whatever the runtime sent, also when this wasn't negotiated or is off.
pub const ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY: &str = "activation_replay_evidence_v1";
/// The worker can fail an attempt on the runtime's word: it raises the error of
/// [`ActivationDecision::InjectedFault`] in place of running the call's code.
/// To a worker without it the runtime never answers so, and ends such a call
/// as an unknown outcome. A language binding opts in with
/// `WorkerConfig::injected_faults_v1`; it is advertised only with durable
/// activation, since the answer arrives only through BeginActivation.
///
/// [`ActivationDecision::InjectedFault`]: crate::runtime_adapter::ActivationDecision::InjectedFault
pub const INJECTED_FAULTS_V1_CAPABILITY: &str = "injected_faults_v1";
/// Lets a non-streaming pull job carry its lifecycle records inside
/// `CompleteJob` instead of appending them one RPC at a time. Always optional;
/// `AGNT5_PULL_COMPLETION_LIFECYCLE=disabled` stops advertising it.
pub const PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY: &str = "pull_completion_lifecycle_v1";
/// Enables authoritative slot feedback in `PollJobResponse.slot_scaling`.
/// Optional so new workers preserve local scaling against older runtimes.
pub const SERVER_SLOT_SCALING_V1_CAPABILITY: &str = "server_slot_scaling_v1";
/// Asks the runtime to end this worker's parked poll early to carry the runs
/// whose leases it revoked, in `PollJobResponse.revoked_runs`. Optional: a
/// worker without it learns of a revoked lease at its next renewal.
pub const LEASE_REVOCATIONS_V1_CAPABILITY: &str = "lease_revocations_v1";
/// The worker names its run on every read and write of saved state, so the
/// runtime can keep a development environment's apart from production's.
pub const SAVED_DATA_ENVIRONMENT_V1_CAPABILITY: &str = "saved_data_environment_v1";
/// Lets a worker record an ordinary step with one `WriteActivations` write
/// instead of `BeginActivation` and then `CompleteActivation`. Optional:
/// `AGNT5_ACTIVATION_WRITES=classic` stops advertising it, and a runtime
/// without it leaves the worker on the classic calls.
pub const ACTIVATION_WRITES_V1_CAPABILITY: &str = "activation_writes_v1";
/// The worker commits `run.started` for each assignment before user code runs,
/// so a runtime that negotiated it can expect the start soon after the grant.
/// Optional: a runtime without it gets the start with the run's result, and
/// `AGNT5_RUN_STARTED_ON_RECEIPT=disabled` stops advertising it.
pub(crate) const RUN_STARTED_ON_RECEIPT_CAPABILITY: &str = "run_started_on_receipt_v1";
/// Dispatch metadata key saying why this worker can't use the durable steps
/// its runtime offers, and how to fix it. A language SDK refuses steps and
/// pauses with this text: run without a record, they would run again after a
/// restart. Absent when durable steps are in use, and when the runtime offers
/// none, where an SDK keeps its older checkpoints. The worker sets it; a value
/// from the run's own metadata is removed.
pub const DURABLE_ACTIVATION_UNAVAILABLE_METADATA: &str = "durable_activation_unavailable";

fn pull_completion_lifecycle_enabled() -> bool {
    !std::env::var("AGNT5_PULL_COMPLETION_LIFECYCLE")
        .map(|value| value.trim().eq_ignore_ascii_case("disabled"))
        .unwrap_or(false)
}

pub fn worker_protocol_capabilities() -> (Vec<String>, Vec<String>) {
    protocol_capabilities_for(
        std::env::var("AGNT5_DURABLE_ACTIVATION_MODE")
            .ok()
            .as_deref(),
        pull_completion_lifecycle_enabled(),
        crate::activation_writes::activation_writes_disabled(),
    )
}

fn protocol_capabilities_for(
    durable_activation_mode: Option<&str>,
    pull_completion_lifecycle: bool,
    activation_writes_disabled: bool,
) -> (Vec<String>, Vec<String>) {
    let (mut supported, required) = match durable_activation_mode
        .unwrap_or("preferred")
        .to_ascii_lowercase()
        .as_str()
    {
        "disabled" => (Vec::new(), Vec::new()),
        "required" => (
            vec![
                DURABLE_ACTIVATION_V1_CAPABILITY.to_string(),
                DURABLE_SUSPENSION_V1_CAPABILITY.to_string(),
            ],
            vec![DURABLE_ACTIVATION_V1_CAPABILITY.to_string()],
        ),
        _ => (
            vec![
                DURABLE_ACTIVATION_V1_CAPABILITY.to_string(),
                DURABLE_SUSPENSION_V1_CAPABILITY.to_string(),
            ],
            Vec::new(),
        ),
    };
    // A step write is a step's begin and outcome in one, so it is offered
    // only alongside durable activation.
    let durable = supported
        .iter()
        .any(|capability| capability == DURABLE_ACTIVATION_V1_CAPABILITY);
    if pull_completion_lifecycle {
        supported.push(PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string());
    }
    supported.push(SERVER_SLOT_SCALING_V1_CAPABILITY.to_string());
    supported.push(LEASE_REVOCATIONS_V1_CAPABILITY.to_string());
    supported.push(SAVED_DATA_ENVIRONMENT_V1_CAPABILITY.to_string());
    if durable && !activation_writes_disabled {
        supported.push(ACTIVATION_WRITES_V1_CAPABILITY.to_string());
    }
    (supported, required)
}

pub(crate) fn validate_protocol_capabilities(
    worker_supported: &[String],
    worker_required: &[String],
    runtime_supported: &[String],
    runtime_required: &[String],
) -> Result<()> {
    if let Some(required) = worker_required
        .iter()
        .find(|required| !runtime_supported.contains(required))
    {
        return Err(SdkError::Activation {
            message: format!("runtime did not negotiate required protocol capability: {required}"),
            code: crate::error::ErrorCode::DurabilityUnavailable,
            activation_id: None,
            attempt: None,
        });
    }
    if let Some(required) = runtime_required
        .iter()
        .find(|required| !worker_supported.contains(required))
    {
        return Err(SdkError::Activation {
            message: format!("runtime requires unsupported worker protocol capability: {required}"),
            code: crate::error::ErrorCode::DurabilityUnavailable,
            activation_id: None,
            attempt: None,
        });
    }
    if worker_supported
        .iter()
        .any(|capability| capability == DURABLE_ACTIVATION_V1_CAPABILITY)
        && !worker_required
            .iter()
            .any(|capability| capability == DURABLE_ACTIVATION_V1_CAPABILITY)
        && !runtime_supported
            .iter()
            .any(|capability| capability == DURABLE_ACTIVATION_V1_CAPABILITY)
    {
        eprintln!(
            "[WARN] agnt5 durable activation degraded: runtime did not advertise durable_activation_v1; legacy checkpoints remain enabled"
        );
    }
    Ok(())
}

fn negotiated_protocol_capabilities(
    worker_supported: &[String],
    runtime_supported: &[String],
) -> Vec<String> {
    worker_supported
        .iter()
        .filter(|capability| runtime_supported.contains(capability))
        .fold(Vec::new(), |mut negotiated, capability| {
            if !negotiated.contains(capability) {
                negotiated.push(capability.clone());
            }
            negotiated
        })
}

fn activation_status(operation: &str, status: tonic::Status) -> SdkError {
    crate::runtime_adapter::activation_status_error(operation, status)
}

/// Worker slots share one replaceable connection. Each RPC takes a snapshot
/// when it starts, so an in-flight call can finish while new calls move on.
#[derive(Debug, Clone)]
pub struct WorkerCoordinatorClient {
    transport: Arc<WorkerTransport>,
    negotiated_protocol_capabilities: Arc<RwLock<Vec<String>>>,
    /// The runtime offers durable steps and this worker didn't accept them.
    durable_activation_withheld: Arc<AtomicBool>,
    authoritative_worker_id: Option<String>,
    external_worker_authority: Option<ExternalWorkerAuthority>,
    identity_authorization: Option<Arc<RwLock<Option<MetadataValue<tonic::metadata::Ascii>>>>>,
    /// An AGNT5-hosted worker's bearer, which is empty until the workload
    /// broker first answers.
    workload_authorization: Option<SharedBearer>,
}

async fn wait_for_identity_rotation(
    authorization: Option<&Arc<RwLock<Option<MetadataValue<tonic::metadata::Ascii>>>>>,
) {
    let Some(authorization) = authorization else {
        return std::future::pending().await;
    };
    loop {
        if authorization
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_none()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

const WORKER_COORDINATOR_RPC_TIMEOUT: Duration = Duration::from_secs(45);
const WORKER_COORDINATOR_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PARKED_POLL_CLIENT_GRACE: Duration = Duration::from_secs(5);
const MAX_PARKED_POLL_WAIT_MS: i64 = 30_000;
const INITIAL_POLL_RECONNECT_DELAY: Duration = Duration::from_secs(3);
const MAX_POLL_RECONNECT_DELAY: Duration = Duration::from_secs(30);

fn poll_job_deadline(req: &PollJobRequest) -> Duration {
    let wait_ms = req.wait_ms.clamp(0, MAX_PARKED_POLL_WAIT_MS) as u64;
    Duration::from_millis(wait_ms).saturating_add(PARKED_POLL_CLIENT_GRACE)
}

// An open TCP connection can stop delivering replies. Cover both the
// coordinator and the engine pool so a recovered poll can also write events.
// The Go SDK pings as often. A proxy may close a connection that pings more
// often than it allows.
fn worker_keepalive(endpoint: Endpoint) -> Endpoint {
    endpoint
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
}

#[derive(Debug)]
struct WorkerTransport {
    endpoint: Endpoint,
    interceptor: BearerInterceptor,
    state: RwLock<PollState>,
}

#[derive(Debug, Clone)]
struct PollState {
    channel: Arc<Channel>,
    ready: bool,
    reconnect_at: Option<Instant>,
    reconnect_delay: Duration,
}

impl WorkerTransport {
    fn new(endpoint: Endpoint, interceptor: BearerInterceptor, channel: Channel) -> Self {
        Self {
            endpoint,
            interceptor,
            state: RwLock::new(PollState {
                channel: Arc::new(channel),
                ready: true,
                reconnect_at: None,
                reconnect_delay: INITIAL_POLL_RECONNECT_DELAY,
            }),
        }
    }

    fn snapshot(&self) -> PollState {
        self.state.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn engine(&self, channel: &Channel) -> EngineServiceClient<AuthenticatedChannel> {
        EngineServiceClient::with_interceptor(channel.clone(), self.interceptor.clone())
    }

    /// `deadline_used` says the poll lasted as long as its own deadline.
    fn observe(&self, channel: &Arc<Channel>, error: Option<&Status>, deadline_used: bool) {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        // Several slots can time out together. Only the first replaces the
        // channel. Late replies still carry valid jobs but describe the old link.
        if !Arc::ptr_eq(channel, &state.channel) {
            return;
        }
        let code = error.map(Status::code);
        let missed_deadline = matches!(code, Some(Code::DeadlineExceeded | Code::Cancelled));
        // Any other error, such as an ended session or an expired token, came
        // back over a connection that works.
        state.ready = !missed_deadline && code != Some(Code::Unavailable);
        if code == Some(Code::Unavailable) || (missed_deadline && !deadline_used) {
            // A proxy can keep answering on a connection pinned to a failed
            // upstream. Share one timer across slots so a fleet-wide outage
            // doesn't cause a new connection on every retry. A timeout that
            // comes back early belongs here too: only a poll that lasted its
            // whole deadline limits how often it can reconnect.
            let now = Instant::now();
            let delay = state.reconnect_delay;
            if now < *state.reconnect_at.get_or_insert(now + delay) {
                return;
            }
            state.reconnect_delay = (delay * 2).min(MAX_POLL_RECONNECT_DELAY);
            state.reconnect_at = Some(now + state.reconnect_delay);
        } else {
            state.reconnect_at = None;
            state.reconnect_delay = INITIAL_POLL_RECONNECT_DELAY;
            if !missed_deadline {
                return;
            }
        }
        // A proxy can reject every RPC on this connection. Renewals and
        // completions must follow the poller onto the replacement.
        state.channel = Arc::new(self.endpoint.connect_lazy());
    }
}

/// Keep a refused completion apart from a runtime that couldn't take it, so
/// the caller knows whether sending it again can help.
fn complete_job_error(e: tonic::Status) -> SdkError {
    // The runtime refused the request itself, for example a result
    // over the journal record limit. Keep that apart from a lost
    // connection so the caller stops resending it.
    if e.code() == tonic::Code::InvalidArgument {
        return SdkError::InvalidArgument {
            message: e.message().to_string(),
            argument: None,
        };
    }
    // A segment is sealed while its partition changes leader.
    if e.message() == "segment sealed" {
        return SdkError::Connection {
            message: format!("CompleteJob failed: {e}"),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: Some(Box::new(e)),
        };
    }
    engine_append_status_error("CompleteJob", e)
}

impl WorkerCoordinatorClient {
    fn engine_client(&self) -> EngineServiceClient<AuthenticatedChannel> {
        self.transport.engine(&self.transport.snapshot().channel)
    }

    /// Create a new client connected to the Worker Coordinator
    pub async fn connect(endpoint: String) -> Result<Self> {
        Self::connect_with_handshake_timeout(endpoint, TLS_HANDSHAKE_TIMEOUT).await
    }

    async fn connect_with_handshake_timeout(
        endpoint: String,
        handshake_timeout: Duration,
    ) -> Result<Self> {
        let ConnectionAuth {
            endpoint,
            interceptor,
            tls,
            authoritative_worker_id,
            external_worker_authority,
            workload_identity,
        } = connection_auth(endpoint).await?;
        debug!("Connecting to Worker Coordinator at {}", endpoint);

        let channel = Channel::from_shared(endpoint.clone()).map_err(|e| SdkError::Connection {
            message: format!("Invalid endpoint {}: {}", endpoint, e),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: None,
        })?;
        let channel = configure_channel_tls(channel, tls, handshake_timeout).map_err(|e| {
            SdkError::Connection {
                message: format!("Invalid worker TLS configuration: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?;
        let endpoint_config = worker_keepalive(channel)
            .connect_timeout(WORKER_COORDINATOR_CONNECT_TIMEOUT)
            .timeout(WORKER_COORDINATOR_RPC_TIMEOUT)
            .http2_adaptive_window(true);
        let mut handshake_retries = TLS_HANDSHAKE_RETRIES;
        let channel = connect_channel(&endpoint_config, &mut handshake_retries)
            .await
            .map_err(|e| {
                // Expected during reconnection — debug level to avoid noisy logs
                debug!("Connection to {} failed: {:?}", endpoint, e);
                e
            })?;

        let identity_authorization = authoritative_worker_id
            .as_ref()
            .map(|_| interceptor.token.clone());
        let workload_authorization = workload_identity.then(|| interceptor.token.clone());
        Ok(Self {
            transport: Arc::new(WorkerTransport::new(endpoint_config, interceptor, channel)),
            negotiated_protocol_capabilities: Arc::new(RwLock::new(Vec::new())),
            durable_activation_withheld: Arc::new(AtomicBool::new(false)),
            authoritative_worker_id,
            external_worker_authority,
            identity_authorization,
            workload_authorization,
        })
    }

    /// Whether this is an AGNT5-hosted worker still waiting for its first
    /// runtime token. The runtime refuses its calls until the token arrives,
    /// which is a wait, not a reason to give up.
    pub(crate) fn awaiting_workload_token(&self) -> bool {
        self.workload_authorization.as_ref().is_some_and(|token| {
            token
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_none()
        })
    }

    /// Rotation invalidates the old certificate-bound token. Pull workers have
    /// no dispatch stream to close, so observe that invalidation explicitly.
    pub(crate) async fn wait_for_identity_rotation(&self) {
        wait_for_identity_rotation(self.identity_authorization.as_ref()).await;
    }

    /// Apply the project-bound authority returned by external worker discovery.
    /// Discovery is authoritative, so these values intentionally replace any
    /// same-named metadata supplied before the connection was established.
    pub(crate) fn apply_external_worker_authority(&self, metadata: &mut HashMap<String, String>) {
        let Some(authority) = &self.external_worker_authority else {
            return;
        };
        authority.apply_to_metadata(metadata);
    }

    pub(crate) fn is_external_worker(&self) -> bool {
        self.external_worker_authority.is_some()
    }

    /// Use the server-assigned ID for certificate-bound customer workers.
    pub(crate) fn effective_worker_id<'a>(&'a self, configured: &'a str) -> &'a str {
        self.authoritative_worker_id
            .as_deref()
            .unwrap_or(configured)
    }

    pub(crate) fn retain_negotiated_protocol_capabilities(
        &self,
        worker_supported: &[String],
        runtime_supported: &[String],
    ) {
        let negotiated = negotiated_protocol_capabilities(worker_supported, runtime_supported);
        let mut capabilities = self
            .negotiated_protocol_capabilities
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *capabilities = negotiated;
        let durable = |capabilities: &[String]| {
            capabilities
                .iter()
                .any(|capability| capability == DURABLE_ACTIVATION_V1_CAPABILITY)
        };
        self.durable_activation_withheld.store(
            durable(runtime_supported) && !durable(worker_supported),
            Ordering::Release,
        );
    }

    /// Whether the runtime offers durable steps that this worker's own
    /// settings keep it from using. Clones share the same session state.
    pub(crate) fn durable_activation_withheld(&self) -> bool {
        self.durable_activation_withheld.load(Ordering::Acquire)
    }

    /// Return whether this worker session actually negotiated a protocol
    /// capability with the runtime. Clones share the same session state.
    pub fn negotiated_protocol_capability(&self, capability: &str) -> bool {
        self.negotiated_protocol_capabilities
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .any(|negotiated| negotiated == capability)
    }

    /// Create a worker stream with immediate registration (based on working pattern)
    pub async fn create_worker_stream_with_registration(
        &mut self,
        worker_id: String,
        registration: RegisterService,
    ) -> Result<(
        flume::Sender<ServiceMessage>,
        flume::Receiver<RuntimeMessage>,
    )> {
        let worker_id = self.effective_worker_id(&worker_id).to_string();
        let worker_supported_protocols = registration.supported_protocol_capabilities.clone();
        let worker_required_protocols = registration.required_protocol_capabilities.clone();
        // Create the registration message first
        let registration_message = ServiceMessage {
            worker_id: worker_id.clone(),
            metadata: HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::RegisterService(
                registration,
            )),
        };

        // Create bounded channels for ongoing communication (reasonable default capacity)
        let (outgoing_tx, outgoing_rx) = flume::bounded::<ServiceMessage>(1000);
        let (runtime_msg_tx, runtime_msg_rx) = flume::bounded::<RuntimeMessage>(1000);

        // Create stream that yields registration immediately, then handles ongoing messages
        let outgoing_stream = async_stream::stream! {
            // First, yield the registration message immediately
            yield registration_message;

            // Then, handle ongoing messages from the channel
            loop {
                match outgoing_rx.recv_async().await {
                    Ok(msg) => {
                        yield msg;
                    },
                    Err(_) => {
                        break;
                    }
                }
            }
        };

        // Expose the worker ID as gRPC metadata so L7 proxies can route
        // reconnects consistently before reading the protobuf stream body.
        let worker_id_header = tonic::metadata::MetadataValue::try_from(worker_id.as_str())
            .map_err(|e| SdkError::Connection {
                message: format!("Invalid worker_id for routing metadata: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })?;
        let mut request = tonic::Request::new(outgoing_stream);
        request
            .metadata_mut()
            .insert("x-agnt5-worker-id", worker_id_header);

        // Establish the gRPC stream
        let mut response_stream = WorkerCoordinatorServiceClient::with_interceptor(
            (*self.transport.snapshot().channel).clone(),
            self.transport.interceptor.clone(),
        )
        .worker_stream(request)
        .await
        .map_err(|e| {
            debug!("Failed to create gRPC worker stream: {}", e);
            SdkError::Connection {
                message: format!("gRPC stream failed: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?
        .into_inner();

        let registration_response =
            tokio::time::timeout(Duration::from_secs(10), response_stream.message())
                .await
                .map_err(|_| {
                    error!("Timeout waiting for registration response");
                    SdkError::Connection {
                        message: "Registration timeout - no response from runtime".to_string(),
                        code: crate::error::ErrorCode::ConnectionTimeout,
                        source: None,
                    }
                })?
                .map_err(|e| {
                    debug!("Failed to receive registration response: {}", e);
                    SdkError::Connection {
                        message: format!("Stream error: {}", e),
                        code: crate::error::ErrorCode::ConnectionFailed,
                        source: None,
                    }
                })?;

        // Process registration response. Note: the runtime no longer
        // emits redirect NACKs (any serving coordinator accepts any
        // worker), so we only need to handle ack=true and outright
        // failures here.
        if let Some(runtime_message) = registration_response {
            match &runtime_message.message_data {
                Some(crate::pb::runtime_message::MessageData::RegisterServiceResponse(resp)) => {
                    if !resp.ack {
                        error!("Registration failed: {}", resp.error);
                        return Err(SdkError::Connection {
                            message: format!("Registration failed: {}", resp.error),
                            code: crate::error::ErrorCode::ConnectionFailed,
                            source: None,
                        });
                    }
                    validate_protocol_capabilities(
                        &worker_supported_protocols,
                        &worker_required_protocols,
                        &resp.supported_protocol_capabilities,
                        &resp.required_protocol_capabilities,
                    )?;
                    self.retain_negotiated_protocol_capabilities(
                        &worker_supported_protocols,
                        &resp.supported_protocol_capabilities,
                    );
                }
                _ => {
                    error!("Unexpected response type to registration");
                    return Err(SdkError::Connection {
                        message: "Unexpected response to registration".to_string(),
                        code: crate::error::ErrorCode::InvalidMessage,
                        source: None,
                    });
                }
            }
        } else {
            error!("No registration response received");
            return Err(SdkError::Connection {
                message: "No registration response received".to_string(),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            });
        }

        // Spawn simple task to forward stream messages to runtime channel
        tokio::spawn(async move {
            while let Some(message_result) =
                tokio_stream::StreamExt::next(&mut response_stream).await
            {
                match message_result {
                    Ok(runtime_message) => {
                        if runtime_msg_tx.send_async(runtime_message).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        debug!("Stream closed: {}", e);
                        break;
                    }
                }
            }
        });

        Ok((outgoing_tx, runtime_msg_rx))
    }

    /// Open an EventStream for sending ephemeral events (SSE-only: tokens, progress, logs, spans).
    ///
    /// Returns a sender for EventStreamMessage. Events sent through this channel are published
    /// to Centrifuge/Redis for real-time SSE delivery without journal persistence.
    /// Drop the sender to close the stream.
    pub async fn create_event_stream(
        &mut self,
        worker_id: String,
    ) -> Result<flume::Sender<EventStreamMessage>> {
        let (tx, rx) = flume::bounded::<EventStreamMessage>(1000);

        let stream = async_stream::stream! {
            loop {
                match rx.recv_async().await {
                    Ok(msg) => yield msg,
                    Err(_) => break, // Sender dropped, close stream
                }
            }
        };

        // EventStream now lives on EngineService (moved from WorkerCoordinatorService).
        let mut client = self.engine_client();
        tokio::spawn(async move {
            match client.event_stream(stream).await {
                Ok(response) => {
                    let ack = response.into_inner();
                    debug!(
                        "EventStream closed: success={} events_received={}",
                        ack.success, ack.events_received
                    );
                }
                Err(e) => {
                    debug!("EventStream error: {}", e);
                }
            }
        });

        debug!("EventStream opened for worker {}", worker_id);
        Ok(tx)
    }

    /// Send a step checkpoint and check for memoized result
    ///
    /// This method sends a checkpoint for a workflow step and checks if the step
    /// result is already memoized. If memoized, returns the cached output.
    ///
    /// # Arguments
    ///
    /// * `tenant_id` - Tenant the run belongs to (required for engine lookups)
    /// * `run_id` - The workflow run ID
    /// * `step_key` - Unique key for this step (e.g., "step:greet:0")
    /// * `step_name` - Human-readable step name
    /// * `step_type` - Type of step (e.g., "function", "activity", "llm_call")
    /// * `checkpoint_type` - Type of checkpoint (started, completed, failed)
    /// * `payload` - Checkpoint payload (input for started, output for completed)
    /// * `error_message` - Error message (for failed checkpoints)
    /// * `error_type` - Error type (for failed checkpoints)
    /// * `latency_ms` - Step execution latency in milliseconds
    ///
    /// # Returns
    ///
    /// `CheckpointResult` containing memoization status and cached output if available
    pub async fn checkpoint(
        &mut self,
        tenant_id: String,
        run_id: String,
        step_key: String,
        step_name: String,
        step_type: String,
        checkpoint_type: CheckpointType,
        payload: Option<Vec<u8>>,
        error_message: Option<String>,
        error_type: Option<String>,
        latency_ms: Option<i64>,
    ) -> Result<CheckpointResult> {
        debug!(
            "Sending checkpoint: tenant_id={}, run_id={}, step_key={}, type={:?}",
            tenant_id, run_id, step_key, checkpoint_type
        );

        let checkpoint = DurableStepCheckpoint {
            run_id,
            step_key,
            step_name,
            step_type,
            r#type: checkpoint_type.into(),
            payload: payload.unwrap_or_default(),
            error_message: error_message.unwrap_or_default(),
            error_type: error_type.unwrap_or_default(),
            tokens_in: 0,
            tokens_out: 0,
            cost_usd: 0.0,
            latency_ms: latency_ms.unwrap_or(0),
            model_provider: String::new(),
            model_version: String::new(),
        };

        let request = CheckpointRequest {
            checkpoint: Some(checkpoint),
            project_id: tenant_id,
        };

        // Checkpoint moved from WorkerCoordinatorService → EngineService.
        let response = self
            .engine_client()
            .checkpoint(request)
            .await
            .map_err(|e| {
                debug!("Checkpoint RPC failed: {}", e);
                SdkError::Connection {
                    message: format!("Checkpoint failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?
            .into_inner();

        Ok(CheckpointResult {
            success: response.success,
            error_message: if response.error_message.is_empty() {
                None
            } else {
                Some(response.error_message)
            },
            memoized: response.memoized,
            cached_output: if response.cached_output.is_empty() {
                None
            } else {
                Some(response.cached_output)
            },
        })
    }

    /// Check if a step result is memoized without sending a full checkpoint.
    ///
    /// Uses `EngineService.FindByStepKey` as the canonical memoization lookup
    /// (replaces the legacy `WorkerCoordinatorService.GetMemoizedStep` RPC,
    /// which has been removed).
    ///
    /// # Arguments
    ///
    /// * `tenant_id` - The tenant that owns the run (required by the engine's
    ///   `(tenant_id, run_id)` cache key).
    /// * `run_id` - The workflow run ID.
    /// * `step_key` - Unique key for this step.
    ///
    /// # Returns
    ///
    /// `Some(output)` if the step is memoized, `None` otherwise. Returns the
    /// record's `data` field (the completed step's journal payload).
    pub async fn get_memoized_step(
        &mut self,
        tenant_id: String,
        run_id: String,
        step_key: String,
    ) -> Result<Option<Vec<u8>>> {
        debug!(
            "Checking memoization: tenant_id={}, run_id={}, step_key={}",
            tenant_id, run_id, step_key
        );

        let request = FindByStepKeyRequest {
            project_id: tenant_id,
            run_id,
            step_key,
        };

        let response = self
            .engine_client()
            .find_by_step_key(request)
            .await
            .map_err(|e| {
                debug!("FindByStepKey RPC failed: {}", e);
                SdkError::Connection {
                    message: format!("FindByStepKey failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?
            .into_inner();

        if response.found {
            if let Some(record) = response.record {
                if !record.data.is_empty() {
                    return Ok(Some(record.data));
                }
            }
        }
        Ok(None)
    }

    /// Register a parked-poll worker session with the Engine.
    pub async fn register_worker_session(
        &mut self,
        mut req: RegisterWorkerSessionRequest,
    ) -> Result<RegisterWorkerSessionResponse> {
        req.worker_id = self.effective_worker_id(&req.worker_id).to_string();
        let response = self
            .engine_client()
            .register_worker_session(req)
            .await
            .map_err(|e| {
                debug!("RegisterWorkerSession RPC failed: {}", e);
                SdkError::Connection {
                    message: format!("RegisterWorkerSession failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?
            .into_inner();

        Ok(response)
    }

    /// Park one worker slot until a job is available or the Engine times out.
    pub async fn poll_job(&mut self, mut req: PollJobRequest) -> Result<PollJobResponse> {
        req.worker_id = self.effective_worker_id(&req.worker_id).to_string();
        let timeout = poll_job_deadline(&req);
        let mut request = tonic::Request::new(req);
        request.set_timeout(timeout);
        let channel = self.transport.snapshot().channel;
        let mut client = self.transport.engine(&channel);
        let started = Instant::now();
        // Bound the whole RPC, including time waiting for a connection and the
        // response body. The deadline sent with the request starts only once
        // connected, so allow for connecting on top of it: a slow connect must
        // not cut an idle poll short. Only a successful empty response means
        // the queue is idle.
        let limit = timeout + WORKER_COORDINATOR_CONNECT_TIMEOUT + TLS_HANDSHAKE_TIMEOUT;
        let result = tokio::time::timeout(limit, client.poll_job(request))
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("poll response timed out")));
        let deadline_used = started.elapsed() >= timeout;
        self.transport
            .observe(&channel, result.as_ref().err(), deadline_used);
        result
            .map(tonic::Response::into_inner)
            .map_err(|e| SdkError::Connection {
                message: format!("PollJob failed: {e}"),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: Some(Box::new(e)),
            })
    }

    /// Read entity state through the same unary Engine service used by parked
    /// polling. This is request-scoped and does not require a worker stream.
    pub async fn get_entity_state(
        &mut self,
        req: GetEntityStateRequest,
    ) -> Result<GetEntityStateResponse> {
        self.engine_client()
            .get_entity_state(req)
            .await
            .map(|response| response.into_inner())
            .map_err(|error| SdkError::Connection {
                message: format!("GetEntityState failed: {error}"),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })
    }

    /// Persist entity state through a unary, lease-fenced Engine request.
    pub async fn put_entity_state(
        &mut self,
        req: PutEntityStateRequest,
    ) -> Result<PutEntityStateResponse> {
        self.engine_client()
            .put_entity_state(req)
            .await
            .map(|response| response.into_inner())
            .map_err(|error| SdkError::Connection {
                message: format!("PutEntityState failed: {error}"),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })
    }

    /// Renew an active push or pull execution lease.
    pub async fn renew_job_lease(
        &mut self,
        mut req: RenewJobLeaseRequest,
    ) -> Result<RenewJobLeaseResponse> {
        req.worker_id = self.effective_worker_id(&req.worker_id).to_string();
        let response = self
            .engine_client()
            .renew_job_lease(req)
            .await
            .map_err(|e| {
                debug!("RenewJobLease RPC failed: {}", e);
                SdkError::Connection {
                    message: format!("RenewJobLease failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?
            .into_inner();

        Ok(response)
    }

    /// Report current parked-poll capacity and active slot usage.
    pub async fn report_worker_capacity(
        &mut self,
        mut req: ReportWorkerCapacityRequest,
    ) -> Result<ReportWorkerCapacityResponse> {
        req.worker_id = self.effective_worker_id(&req.worker_id).to_string();
        let PollState { channel, ready, .. } = self.transport.snapshot();
        let mut request = Request::new(req);
        request.metadata_mut().insert(
            "agnt5-poll-ready",
            MetadataValue::from_static(if ready { "true" } else { "false" }),
        );
        let response = self
            .transport
            .engine(&channel)
            .report_worker_capacity(request)
            .await
            .map_err(|e| {
                debug!("ReportWorkerCapacity RPC failed: {}", e);
                SdkError::Connection {
                    message: format!("ReportWorkerCapacity failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?
            .into_inner();

        Ok(response)
    }

    /// Report the result of a polled job back to the engine.
    /// Updates job_queue, run status, journal, and batch counters.
    ///
    /// CompleteJob now lives on EngineService (moved from WorkerCoordinatorService).
    pub async fn complete_job(
        &mut self,
        mut req: CompleteJobRequest,
    ) -> Result<CompleteJobResponse> {
        req.worker_id = self.effective_worker_id(&req.worker_id).to_string();
        let response = self
            .engine_client()
            .complete_job(req)
            .await
            .map_err(|e| {
                error!("CompleteJob RPC failed: {}", e);
                complete_job_error(e)
            })?
            .into_inner();

        Ok(response)
    }

    /// Append journal records through the Engine RPC on the worker's own
    /// channel. Used when a held lifecycle bundle cannot ride in `CompleteJob`
    /// (over the cap, the capability was lost, or the job suspended instead).
    pub async fn append_records(&mut self, records: Vec<Record>) -> Result<()> {
        self.append_records_counted(records).await.map(|_| ())
    }

    /// How many of the records were written. The runtime answers without an
    /// error, and doesn't write, when a record comes after its run's outcome.
    pub(crate) async fn append_records_counted(&mut self, records: Vec<Record>) -> Result<i32> {
        if records.is_empty() {
            return Ok(0);
        }
        let expected = records.len();
        let response = self
            .engine_client()
            .append_batch(AppendBatchRequest { records })
            .await
            .map_err(|status| engine_append_status_error("Engine AppendBatch", status))?
            .into_inner();
        validate_append_batch_response(&response, expected)
    }

    /// Suspend a polled job through the Engine RPC. Pull workers do not keep a
    /// bidirectional dispatch stream, so they cannot return this typed result
    /// through WorkerStream like push workers do.
    pub async fn suspend_activation(
        &mut self,
        req: SuspendActivationRequest,
    ) -> Result<SuspendActivationResponse> {
        self.engine_client()
            .suspend_activation(req)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| activation_status("SuspendActivation", status))
    }
}

/// Open an EventStream on the Execution Engine for sending ephemeral events (SSE-only).
///
/// Same pattern as WC's create_event_stream but routes to EE, which is the single
/// SSE publisher. Drop the sender to close the stream.
pub async fn create_ee_event_stream(
    ee_client: &mut ExecutionEngineServiceClient<Channel>,
    worker_id: String,
) -> Result<flume::Sender<EventStreamMessage>> {
    let (tx, rx) = flume::bounded::<EventStreamMessage>(1000);

    let stream = async_stream::stream! {
        loop {
            match rx.recv_async().await {
                Ok(msg) => yield msg,
                Err(_) => break, // Sender dropped, close stream
            }
        }
    };

    // The worker channel to the execution engine is shared with older
    // callers and carries no interceptor, so authenticate this call itself.
    let mut request = Request::new(stream);
    if let Some(authorization) = hosted_worker_authorization().await {
        request
            .metadata_mut()
            .insert("authorization", authorization);
    }
    let mut client = ee_client.clone();
    tokio::spawn(async move {
        match client.event_stream(request).await {
            Ok(response) => {
                let ack = response.into_inner();
                debug!(
                    "EE EventStream closed: success={} events_received={}",
                    ack.success, ack.events_received
                );
            }
            Err(e) => {
                debug!("EE EventStream error: {}", e);
            }
        }
    });

    debug!("EE EventStream opened for worker {}", worker_id);
    Ok(tx)
}

// =============================================================================
// Engine Client — routes events to the AGNT5 Rust engine (Append/AppendBatch)
// =============================================================================

/// Pool size for engine gRPC connections.
/// Each connection is an independent h2 session, distributing load to avoid
/// the h2 PoisonError that occurs when 100+ concurrent requests share one connection.
const ENGINE_POOL_SIZE: usize = 8;
const ENGINE_RPC_RETRY_ATTEMPTS: usize = 20;
const ENGINE_ACTIVATION_RPC_ATTEMPTS: usize = 6;
/// How long an activation command or an instance request is sent again while the
/// runtime can't be reached. A leader change takes 20 to 30 seconds. This can be
/// longer than what is left of the run's lease, which is what ends the call
/// then: the worker gives the run up when its lease runs out, and the runtime
/// refuses a command under a lease that is over.
const ENGINE_ACTIVATION_RETRY_FOR: Duration = Duration::from_secs(45);
/// The longest wait between two sends, before up to half more or less, so the
/// runs of a worker that failed together don't come back together.
const ENGINE_ACTIVATION_MAX_RETRY_DELAY: Duration = Duration::from_millis(1_500);
const ENGINE_RPC_RETRY_DELAY: Duration = Duration::from_millis(100);
/// How long publishing one batch of live events is retried, tries and pauses
/// together. A step waits on this before it is recorded, so it has to end well
/// inside the step's lease: 60 seconds by default, of which half can be used up
/// when the lease is next renewed. The first try keeps the connection's own
/// limit, so a slow runtime is given as long as before.
const ENGINE_EVENT_STREAM_RETRY_FOR: Duration = Duration::from_secs(10);

pub(crate) fn is_retryable_engine_status(status: &tonic::Status) -> bool {
    let message = status.message().to_ascii_lowercase();
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
            | tonic::Code::Unknown
    ) || is_retryable_engine_message(&message)
}

/// Whether the runtime couldn't take a step's result yet, because the run's
/// latest lease renewal still waits for its replicas, as just after a partition
/// changed leader. The runtime reads the lease before it writes the result, and
/// a repeat is harmless anyway. It sends this as an internal error, which is
/// otherwise final, so the code and the whole text have to match.
pub(crate) fn lease_record_is_settling(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Internal
        && status.details().is_empty()
        && status.message()
            == "storage error: lease authority has an uncommitted journal transition"
}

/// The error for a failed Append or AppendBatch. A status the engine retries
/// (the runtime unreachable, overloaded or mid-handoff) is a connection
/// error; any other status is the runtime refusing the records, which a
/// retry won't change.
pub(crate) fn engine_append_status_error(operation: &str, status: tonic::Status) -> SdkError {
    if is_retryable_engine_status(&status) {
        SdkError::Connection {
            message: format!("{operation} failed: {status}"),
            code: crate::error::ErrorCode::ConnectionFailed,
            source: Some(Box::new(status)),
        }
    } else {
        SdkError::Rejected {
            operation: operation.to_string(),
            code: crate::error::rejection_code(&status),
            status: Box::new(status),
        }
    }
}

fn is_retryable_engine_message(message: &str) -> bool {
    message.contains("upstream connect error")
        || message.contains("disconnect/reset before headers")
        || message.contains("connection termination")
        || message.contains("connection refused")
        || message.contains("broken pipe")
        || message.contains("h2 protocol error")
        || message.contains("timeout expired")
        || message.contains("no sequencer available")
        || message.contains("this node is not the sequencer")
        || message.contains("stale epoch")
        || message.contains("future epoch")
        || message.contains("epoch ahead")
        || message.contains("not partition owner")
        || message.contains("partition not writable")
        || message.contains("quorum not reached")
        // The leader checks this before it writes, but it can have written on
        // an earlier try of the same call, as with "quorum not reached".
        || message.contains("write quorum unavailable before local append")
        || message.contains("no connected peers for quorum replication")
        || message.contains("not connected for catch-up")
        || message.contains("catch-up failed")
}

fn validate_append_batch_records(records: &[Record]) -> Result<()> {
    let Some(first) = records.first() else {
        return Ok(());
    };
    if records
        .iter()
        .skip(1)
        .any(|record| record.run_id != first.run_id)
    {
        return Err(SdkError::InvalidArgument {
            message: "AppendBatch records must share one run_id so the request cannot span journal partitions".to_string(),
            argument: Some("records".to_string()),
        });
    }
    Ok(())
}

fn validate_append_batch_response(response: &AppendBatchResponse, expected: usize) -> Result<i32> {
    if response.offsets.len() != expected {
        return Err(SdkError::Internal(format!(
            "Engine AppendBatch response cardinality mismatch: expected {expected}, offsets={}",
            response.offsets.len()
        )));
    }
    if response.written_count < 0 || response.written_count as usize > expected {
        return Err(SdkError::Internal(format!(
            "Engine AppendBatch written_count out of range: expected 0..={expected}, got {}",
            response.written_count
        )));
    }
    Ok(response.written_count)
}

fn engine_retry_delay(attempt: usize) -> Duration {
    ENGINE_RPC_RETRY_DELAY * (attempt + 1) as u32
}

async fn sleep_engine_retry(attempt: usize) {
    tokio::time::sleep(engine_retry_delay(attempt)).await;
}

/// The begin outcome as a metric label. Outcomes 7 and 8 come from the
/// runtime's tool policy: a call held for approval, or refused. Outcome 9 is an
/// attempt that a fault takes.
pub fn begin_outcome_label(outcome: i32) -> &'static str {
    use crate::pb::BeginActivationOutcome as Outcome;
    match Outcome::try_from(outcome) {
        Ok(Outcome::Execute) => "execute",
        Ok(Outcome::Replay) => "replay",
        Ok(Outcome::Wait) => "wait",
        Ok(Outcome::Conflict) => "conflict",
        Ok(Outcome::Cancelled) => "cancelled",
        Ok(Outcome::UnknownOutcome) => "unknown_outcome",
        Ok(Outcome::ApprovalRequired) => "approval_required",
        Ok(Outcome::Denied) => "denied",
        Ok(Outcome::InjectedFault) => "injected_fault",
        _ => "unknown",
    }
}

fn activation_status_is_temporary(status: &tonic::Status) -> bool {
    // A status with typed details is the runtime's own answer.
    status.details().is_empty() && is_retryable_engine_status(status)
}

fn activation_retry_delay(attempt: usize) -> Duration {
    engine_retry_delay(attempt)
        .min(ENGINE_ACTIVATION_MAX_RETRY_DELAY)
        .mul_f64(rand::rng().random_range(0.5..=1.5))
}

/// Whether the runtime ended a write on a sealed segment, as while a partition
/// changes leader. That doesn't say nothing was written: the runtime tries more
/// than once within a call, and an earlier try can have written the record. Only
/// for a request whose repeat is harmless, so not for plain events. The runtime
/// sends this as a failed precondition with nothing but this text, and every
/// other failed precondition is final, so both have to match exactly.
pub(crate) fn segment_is_sealed(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status.details().is_empty()
        && status.message() == "segment sealed"
}

/// Whether an activation command or instance request goes again after `delay`.
/// It does when the runtime can't be reached, when the partition is changing
/// leader, and when the runtime can't tell whether the command was recorded: a
/// repeat gets the recorded answer, or records it. The first few sends don't
/// count against the time, because one that hangs can use it all up.
fn should_retry_activation_status(
    status: &tonic::Status,
    attempt: usize,
    give_up_at: tokio::time::Instant,
    delay: Duration,
) -> bool {
    (activation_status_is_temporary(status)
        || segment_is_sealed(status)
        || lease_record_is_settling(status)
        || crate::runtime_adapter::write_outcome_is_unknown(status))
        && (attempt + 1 < ENGINE_ACTIVATION_RPC_ATTEMPTS
            || tokio::time::Instant::now() + delay < give_up_at)
}

/// The error for an activation command whose attempt lost its run while the
/// runtime couldn't be reached. `STALE_AUTHORITY` is what the runtime would
/// answer, and what a language SDK ends an attempt on without failing its run.
fn attempt_lost_its_run(operation: &str, run_id: &str) -> SdkError {
    SdkError::Activation {
        message: format!(
            "{operation} stopped: this worker no longer holds run `{run_id}`; \
             the command may have been recorded"
        ),
        code: crate::error::ErrorCode::StaleAuthority,
        activation_id: None,
        attempt: None,
    }
}

/// Client for communicating with the AGNT5 Engine.
///
/// Uses a pool of N independent gRPC connections with round-robin selection.
/// This prevents the h2 PoisonError that occurs when many concurrent checkpoint
/// events are routed through a single HTTP/2 connection.
#[derive(Debug, Clone)]
pub struct EngineClient {
    clients: Vec<EngineServiceClient<AuthenticatedChannel>>,
    next: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    authoritative_worker_id: Option<String>,
    identity_authorization: Option<Arc<RwLock<Option<MetadataValue<tonic::metadata::Ascii>>>>>,
    endpoint: String,
}

/// One `WriteActivations` attempt on a connection taken from an
/// [`EngineClient`]'s pool.
pub(crate) struct WriteActivationsCaller {
    client: EngineServiceClient<AuthenticatedChannel>,
}

impl WriteActivationsCaller {
    pub(crate) async fn call(
        mut self,
        request: WriteActivationsRequest,
    ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
        let run_id = request
            .runs
            .first()
            .map(|run| run.run_id.clone())
            .unwrap_or_default();
        let mut timer = crate::core_metrics::RpcTimer::new(&run_id, "write");
        let result = self.client.write_activations(request).await;
        timer.outcome(if result.is_ok() { "success" } else { "error" });
        result.map(tonic::Response::into_inner)
    }
}

impl EngineClient {
    /// Connect to the engine at the given endpoint with a pool of connections.
    pub async fn connect(endpoint: &str) -> Result<Self> {
        Self::connect_with_handshake_timeout(endpoint, TLS_HANDSHAKE_TIMEOUT).await
    }

    async fn connect_with_handshake_timeout(
        endpoint: &str,
        handshake_timeout: Duration,
    ) -> Result<Self> {
        let ConnectionAuth {
            endpoint,
            interceptor,
            tls,
            authoritative_worker_id,
            ..
        } = connection_auth(endpoint.to_string()).await?;
        debug!(
            "Connecting to Engine at {} (pool_size={})",
            endpoint, ENGINE_POOL_SIZE
        );

        let uri = if endpoint.contains("://") {
            endpoint.clone()
        } else {
            format!("http://{}", endpoint)
        };

        let mut clients = Vec::with_capacity(ENGINE_POOL_SIZE);
        // The whole pool shares the retries, so a silent endpoint can't cost a
        // full set of timeouts for each of its connections.
        let mut handshake_retries = TLS_HANDSHAKE_RETRIES;
        for i in 0..ENGINE_POOL_SIZE {
            let channel = Channel::from_shared(uri.clone()).map_err(|e| SdkError::Connection {
                message: format!("Invalid engine endpoint {}: {}", endpoint, e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })?;
            let channel =
                configure_channel_tls(channel, tls.clone(), handshake_timeout).map_err(|e| {
                    SdkError::Connection {
                        message: format!("Invalid worker TLS configuration: {}", e),
                        code: crate::error::ErrorCode::ConnectionFailed,
                        source: None,
                    }
                })?;
            let channel = worker_keepalive(channel)
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(30))
                .http2_adaptive_window(true);
            let channel = connect_channel(&channel, &mut handshake_retries)
                .await
                .map_err(|e| {
                    debug!("Engine connection {} to {} failed: {:?}", i, endpoint, e);
                    SdkError::Connection {
                        message: format!("Engine connection failed: {}", e),
                        code: crate::error::ErrorCode::ConnectionFailed,
                        source: None,
                    }
                })?;
            clients.push(EngineServiceClient::with_interceptor(
                channel,
                interceptor.clone(),
            ));
        }

        debug!(
            "Engine client pool connected ({} connections)",
            ENGINE_POOL_SIZE
        );
        Ok(Self {
            clients,
            next: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            identity_authorization: authoritative_worker_id
                .as_ref()
                .map(|_| interceptor.token.clone()),
            authoritative_worker_id,
            endpoint,
        })
    }

    /// Get the next client from the pool (round-robin).
    async fn next_client(&mut self) -> Result<&mut EngineServiceClient<AuthenticatedChannel>> {
        // Bindings can retain an engine client across worker reconnections.
        // A renewed certificate needs a new TLS pool; never reuse the old
        // channel or attach its successor's token to the old certificate.
        if self
            .identity_authorization
            .as_ref()
            .is_some_and(|token| token.read().unwrap_or_else(|p| p.into_inner()).is_none())
        {
            *self = Self::connect(&self.endpoint).await?;
        }
        let idx = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % self.clients.len();
        Ok(&mut self.clients[idx])
    }

    /// Send one activation command until the runtime answers it.
    ///
    /// The exact command goes again after a temporary failure, for
    /// [`ENGINE_ACTIVATION_RETRY_FOR`] and at least
    /// [`ENGINE_ACTIVATION_RPC_ATTEMPTS`] times, and only while this worker
    /// holds the run. That is safe for each of them, also when the first answer
    /// was lost after the runtime recorded the command:
    ///
    /// - A begin finds the step active under the same session and lease, and
    ///   answers the attempt and fence it gave out first.
    /// - A completion or failure finds the same settlement and answers its
    ///   first receipt.
    /// - A suspension finds the same timer and keeps its first deadline.
    /// - An approval wait is named after its requests, and a repeat answers the
    ///   first commit, whose expiry stands.
    ///
    /// When another attempt has gone on with the step since, each of them is
    /// refused and writes nothing.
    async fn activation_call<Req, Resp, Call>(
        &mut self,
        operation: &'static str,
        run_id: &str,
        request: Req,
        call: Call,
    ) -> Result<Resp>
    where
        Req: Clone,
        Call: for<'a> Fn(
            &'a mut EngineServiceClient<AuthenticatedChannel>,
            Req,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = std::result::Result<tonic::Response<Resp>, tonic::Status>,
                    > + Send
                    + 'a,
            >,
        >,
    {
        self.call_while_held(operation, run_id, request, activation_status, call)
            .await
    }

    /// Send `request` until the runtime answers it, the run is lost or the
    /// time is up. Only for a request whose repeat gets the first answer. That
    /// includes the requests about a run's agent instance: each only reads, or
    /// is named after the run and the step. `to_error` types a final refusal
    /// from the operation's name and the runtime's status.
    async fn call_while_held<Req, Resp, Call>(
        &mut self,
        operation: &'static str,
        run_id: &str,
        request: Req,
        to_error: impl FnOnce(&'static str, tonic::Status) -> SdkError,
        call: Call,
    ) -> Result<Resp>
    where
        Req: Clone,
        Call: for<'a> Fn(
            &'a mut EngineServiceClient<AuthenticatedChannel>,
            Req,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = std::result::Result<tonic::Response<Resp>, tonic::Status>,
                    > + Send
                    + 'a,
            >,
        >,
    {
        let give_up_at = tokio::time::Instant::now() + ENGINE_ACTIVATION_RETRY_FOR;
        let lost = crate::worker::run_is_lost(run_id);
        tokio::pin!(lost);
        let mut attempt = 0;
        loop {
            let send = async {
                // A renewed certificate needs a new connection, which can fail
                // for the same outage.
                let client = self
                    .next_client()
                    .await
                    .map_err(|error| tonic::Status::unavailable(error.to_string()))?;
                call(client, request.clone()).await
            };
            let status = tokio::select! {
                biased;
                answer = send => match answer {
                    Ok(response) => return Ok(response.into_inner()),
                    Err(status) => status,
                },
                () = &mut lost => return Err(attempt_lost_its_run(operation, run_id)),
            };
            let delay = activation_retry_delay(attempt);
            if !should_retry_activation_status(&status, attempt, give_up_at, delay) {
                return Err(to_error(operation, status));
            }
            debug!(
                attempt = attempt + 1,
                status = %status,
                operation,
                "request hit a transient gRPC status; sending the exact request again"
            );
            attempt += 1;
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                () = &mut lost => return Err(attempt_lost_its_run(operation, run_id)),
            }
        }
    }

    /// Admit one logical activation and return the journal-authoritative decision.
    pub async fn begin_activation(
        &mut self,
        request: BeginActivationRequest,
    ) -> Result<BeginActivationResponse> {
        let run_id = request.run_id.clone();
        let mut timer = crate::core_metrics::RpcTimer::new(&run_id, "begin");
        let result = self
            .activation_call("BeginActivation", &run_id, request, |client, request| {
                Box::pin(async move { client.begin_activation(request).await })
            })
            .await;
        timer.outcome(match &result {
            Ok(response) => begin_outcome_label(response.outcome),
            Err(_) => "error",
        });
        result
    }

    /// Commit one fenced activation completion and wait for its durability acknowledgement.
    pub async fn complete_activation(
        &mut self,
        request: CompleteActivationRequest,
    ) -> Result<CompleteActivationResponse> {
        let run_id = request.run_id.clone();
        let mut timer = crate::core_metrics::RpcTimer::new(&run_id, "complete");
        let result = self
            .activation_call("CompleteActivation", &run_id, request, |client, request| {
                Box::pin(async move { client.complete_activation(request).await })
            })
            .await;
        timer.outcome(match &result {
            Ok(response) if !response.accepted => "unknown",
            Ok(response) if response.replayed => "replay",
            Ok(_) => "success",
            Err(_) => "error",
        });
        result
    }

    /// Commit one fenced activation failure and wait for its durability acknowledgement.
    pub async fn fail_activation(
        &mut self,
        request: FailActivationRequest,
    ) -> Result<FailActivationResponse> {
        let run_id = request.run_id.clone();
        let mut timer = crate::core_metrics::RpcTimer::new(&run_id, "fail");
        let result = self
            .activation_call("FailActivation", &run_id, request, |client, request| {
                Box::pin(async move { client.fail_activation(request).await })
            })
            .await;
        timer.outcome(match &result {
            Ok(response) if !response.accepted => "unknown",
            Ok(_) => "success",
            Err(_) => "error",
        });
        result
    }

    /// One `WriteActivations` attempt, with no retry. The step write queue
    /// retries itself, so it sees every attempt whose outcome is unknown: an
    /// attempt can write and lose its answer, and a retry inside this client
    /// that then met a runtime without the RPC would hide that.
    pub async fn write_activations_once(
        &mut self,
        request: WriteActivationsRequest,
    ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
        self.write_activations_caller().await?.call(request).await
    }

    /// A connection that sends one `WriteActivations` attempt without
    /// borrowing this client, so the step write queue can hold the client
    /// behind a lock and still have several calls in flight.
    pub(crate) async fn write_activations_caller(
        &mut self,
    ) -> std::result::Result<WriteActivationsCaller, tonic::Status> {
        let client = self
            .next_client()
            .await
            .map_err(|error| tonic::Status::unavailable(error.to_string()))?
            .clone();
        Ok(WriteActivationsCaller { client })
    }

    /// Atomically park one fenced activation and its parent run until a
    /// durable timer generation is ready.
    pub async fn suspend_activation(
        &mut self,
        request: SuspendActivationRequest,
    ) -> Result<SuspendActivationResponse> {
        let run_id = request.run_id.clone();
        self.activation_call("SuspendActivation", &run_id, request, |client, request| {
            Box::pin(async move { client.suspend_activation(request).await })
        })
        .await
    }

    /// Set a timer on the agent instance that owns `request.run_id`.
    ///
    /// The runtime names the timer from the run and the step, so retrying
    /// the exact request after a lost answer returns the timer it first set
    /// instead of setting a second one.
    pub async fn set_instance_timer(
        &mut self,
        request: crate::pb::SetInstanceTimerRequest,
    ) -> Result<crate::pb::InstanceTimer> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "SetInstanceTimer",
            &run_id,
            request,
            crate::instance_timers::instance_timer_status_error,
            |client, request| Box::pin(async move { client.set_instance_timer(request).await }),
        )
        .await
    }

    /// Cancel the timer with `request.key` on the agent instance that owns
    /// `request.run_id`. Retrying the exact request after a lost answer
    /// returns what the first cancel found, and the runtime keeps one cancel
    /// per step, so a retry while it catches up writes nothing more.
    pub async fn cancel_instance_timer(
        &mut self,
        request: crate::pb::CancelInstanceTimerRequest,
    ) -> Result<crate::pb::CancelInstanceTimerResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "CancelInstanceTimer",
            &run_id,
            request,
            crate::instance_timers::instance_timer_status_error,
            |client, request| Box::pin(async move { client.cancel_instance_timer(request).await }),
        )
        .await
    }

    /// Set a cron on the agent instance that owns `request.run_id`, or
    /// replace the one with `request.key`. The runtime keeps one set per
    /// step, so retrying the exact request after a lost answer returns what
    /// the first set decided, refusals included.
    pub async fn set_instance_cron(
        &mut self,
        request: crate::pb::SetInstanceCronRequest,
    ) -> Result<crate::pb::SetInstanceCronResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "SetInstanceCron",
            &run_id,
            request,
            crate::instance_crons::instance_cron_status_error,
            |client, request| Box::pin(async move { client.set_instance_cron(request).await }),
        )
        .await
    }

    /// Cancel the cron with `request.key` on the agent instance that owns
    /// `request.run_id`. Retrying the exact request after a lost answer
    /// returns what the first cancel found.
    pub async fn cancel_instance_cron(
        &mut self,
        request: crate::pb::CancelInstanceCronRequest,
    ) -> Result<crate::pb::CancelInstanceCronResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "CancelInstanceCron",
            &run_id,
            request,
            crate::instance_crons::instance_cron_status_error,
            |client, request| Box::pin(async move { client.cancel_instance_cron(request).await }),
        )
        .await
    }

    /// List the active crons of the agent instance that owns
    /// `request.run_id`. It only reads, so a retry is always safe.
    pub async fn list_instance_crons(
        &mut self,
        request: crate::pb::ListInstanceCronsRequest,
    ) -> Result<crate::pb::ListInstanceCronsResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "ListInstanceCrons",
            &run_id,
            request,
            crate::instance_crons::instance_cron_status_error,
            |client, request| Box::pin(async move { client.list_instance_crons(request).await }),
        )
        .await
    }

    /// Send a message from the agent instance that owns `request.run_id`.
    ///
    /// The runtime names the message from the run and the step, so retrying
    /// the exact request after a lost answer returns the message it first
    /// recorded instead of recording a second one.
    pub async fn send_instance_message(
        &mut self,
        request: crate::pb::SendInstanceMessageRequest,
    ) -> Result<crate::pb::SendInstanceMessageResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "SendInstanceMessage",
            &run_id,
            request,
            |_, status| crate::instance_messages::instance_message_status_error(status),
            |client, request| Box::pin(async move { client.send_instance_message(request).await }),
        )
        .await
    }

    /// Change a value of the agent instance that owns `request.run_id`.
    ///
    /// The runtime names the change from the run and `request.step_key`, so
    /// retrying the exact request after a lost answer returns the first
    /// result instead of changing the value twice. A conflict or refusal is
    /// the answer's outcome, not an error.
    pub async fn change_instance_state(
        &mut self,
        request: crate::pb::ChangeInstanceStateRequest,
    ) -> Result<crate::pb::ChangeInstanceStateResponse> {
        let (run_id, key) = (request.run_id.clone(), request.key.clone());
        self.call_while_held(
            "ChangeInstanceState",
            &run_id,
            request,
            |operation, status| {
                crate::instance_state::instance_state_status_error(
                    operation,
                    &run_id,
                    // Clearing ephemeral values names no key.
                    (!key.is_empty()).then_some(key.as_str()),
                    status,
                )
            },
            |client, request| Box::pin(async move { client.change_instance_state(request).await }),
        )
        .await
    }

    /// Read the state of the agent instance that owns `request.run_id`. A
    /// node that hasn't applied the run's own changes yet answers
    /// UNAVAILABLE, and the same read is sent again.
    pub async fn read_instance_state(
        &mut self,
        request: crate::pb::ReadInstanceStateRequest,
    ) -> Result<crate::pb::ReadInstanceStateResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "ReadInstanceState",
            &run_id,
            request,
            |operation, status| {
                crate::instance_state::instance_state_status_error(operation, &run_id, None, status)
            },
            |client, request| Box::pin(async move { client.read_instance_state(request).await }),
        )
        .await
    }

    /// Keep a run's reads that no change has carried. Keeping the same reads
    /// again changes nothing, so the exact request can be retried.
    pub async fn keep_instance_state_reads(
        &mut self,
        request: crate::pb::KeepInstanceStateReadsRequest,
    ) -> Result<crate::pb::KeepInstanceStateReadsResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "KeepInstanceStateReads",
            &run_id,
            request,
            |operation, status| {
                crate::instance_state::instance_state_status_error(operation, &run_id, None, status)
            },
            |client, request| {
                Box::pin(async move { client.keep_instance_state_reads(request).await })
            },
        )
        .await
    }

    /// The change log of the agent instance that owns `request.run_id`.
    pub async fn instance_state_history(
        &mut self,
        request: crate::pb::InstanceStateHistoryRequest,
    ) -> Result<crate::pb::InstanceStateHistoryResponse> {
        let run_id = request.run_id.clone();
        self.call_while_held(
            "InstanceStateHistory",
            &run_id,
            request,
            |operation, status| {
                crate::instance_state::instance_state_status_error(operation, &run_id, None, status)
            },
            |client, request| Box::pin(async move { client.instance_state_history(request).await }),
        )
        .await
    }

    /// Make the run wait for the approval requests this attempt got from
    /// BeginActivation. The runtime commits the requests, the wait and the
    /// run's pause together; the same request ids always name the same wait,
    /// so a retry after a lost reply replays the first commit.
    pub async fn commit_approval_wait(
        &mut self,
        request: CommitApprovalWaitRequest,
    ) -> Result<CommitApprovalWaitResponse> {
        let run_id = request.run_id.clone();
        let mut timer = crate::core_metrics::RpcTimer::new(&run_id, "commit_approval_wait");
        let result: Result<CommitApprovalWaitResponse> = self
            .activation_call("CommitApprovalWait", &run_id, request, |client, request| {
                Box::pin(async move { client.commit_approval_wait(request).await })
            })
            .await;
        timer.outcome(match &result {
            Ok(response) if response.replayed => "replay",
            Ok(_) => "success",
            Err(_) => "error",
        });
        result
    }

    /// Append a single record to the engine.
    pub async fn append(&mut self, record: Record) -> Result<(u64, i64)> {
        for attempt in 0..ENGINE_RPC_RETRY_ATTEMPTS {
            match self
                .next_client()
                .await?
                .append(AppendRequest {
                    record: Some(record.clone()),
                })
                .await
            {
                Ok(response) => {
                    let response = response.into_inner();
                    return Ok((response.offset, response.timestamp_ns));
                }
                Err(status)
                    if attempt + 1 < ENGINE_RPC_RETRY_ATTEMPTS
                        && is_retryable_engine_status(&status) =>
                {
                    debug!(
                        attempt = attempt + 1,
                        max = ENGINE_RPC_RETRY_ATTEMPTS,
                        "Engine Append hit retryable gRPC status: {}",
                        status
                    );
                    sleep_engine_retry(attempt).await;
                }
                Err(status) => {
                    debug!("Engine Append failed: {}", status);
                    return Err(engine_append_status_error("Engine Append", status));
                }
            }
        }

        unreachable!("engine append retry loop always returns")
    }

    /// Append a batch of records to the engine.
    pub async fn append_batch(&mut self, records: Vec<Record>) -> Result<i32> {
        validate_append_batch_records(&records)?;
        let expected = records.len();
        for attempt in 0..ENGINE_RPC_RETRY_ATTEMPTS {
            match self
                .next_client()
                .await?
                .append_batch(AppendBatchRequest {
                    records: records.clone(),
                })
                .await
            {
                Ok(response) => {
                    let response = response.into_inner();
                    return validate_append_batch_response(&response, expected);
                }
                Err(status)
                    if attempt + 1 < ENGINE_RPC_RETRY_ATTEMPTS
                        && is_retryable_engine_status(&status) =>
                {
                    debug!(
                        attempt = attempt + 1,
                        max = ENGINE_RPC_RETRY_ATTEMPTS,
                        "Engine AppendBatch hit retryable gRPC status: {}",
                        status
                    );
                    sleep_engine_retry(attempt).await;
                }
                Err(status) => {
                    debug!("Engine AppendBatch failed: {}", status);
                    return Err(engine_append_status_error("Engine AppendBatch", status));
                }
            }
        }

        unreachable!("engine append batch retry loop always returns")
    }

    /// Publish a bounded batch of ephemeral events and wait until the runtime
    /// acknowledges every frame. Closing each batch supplies the ordering
    /// barrier needed before a durable terminal event is appended.
    ///
    /// A temporary failure is retried for up to ten seconds with the whole
    /// batch, because the runtime doesn't say how much of it arrived. A viewer
    /// can then see a line twice. A refusal is returned at once.
    pub async fn stream_events(&mut self, mut events: Vec<EventStreamMessage>) -> Result<i64> {
        self.stream_kept_events(&mut events).await
    }

    /// [`stream_events`](Self::stream_events) for a caller that can need the
    /// events again.
    pub(crate) async fn stream_kept_events(
        &mut self,
        events: &mut [EventStreamMessage],
    ) -> Result<i64> {
        if events.is_empty() {
            return Ok(0);
        }
        if let Some(worker_id) = &self.authoritative_worker_id {
            for event in events.iter_mut() {
                event.worker_id.clone_from(worker_id);
            }
        }
        let expected = events.len() as i64;
        let retry_until = tokio::time::Instant::now() + ENGINE_EVENT_STREAM_RETRY_FOR;
        let mut attempt = 0;
        let response = loop {
            let client = self.next_client().await?;
            let publish = client.event_stream(tokio_stream::iter(events.to_vec()));
            let outcome = if attempt == 0 {
                publish.await
            } else {
                tokio::time::timeout_at(retry_until, publish)
                    .await
                    .unwrap_or_else(|_| {
                        Err(tonic::Status::deadline_exceeded(
                            "the runtime did not acknowledge the events in time",
                        ))
                    })
            };
            match outcome {
                Ok(response) => break response.into_inner(),
                Err(status)
                    if is_retryable_engine_status(&status)
                        && tokio::time::Instant::now() + engine_retry_delay(attempt)
                            < retry_until =>
                {
                    debug!(
                        attempt = attempt + 1,
                        "Engine EventStream hit retryable gRPC status: {}", status
                    );
                    sleep_engine_retry(attempt).await;
                    attempt += 1;
                }
                Err(status) => {
                    return Err(SdkError::Connection {
                        message: format!("Engine EventStream failed: {status}"),
                        code: crate::error::ErrorCode::ConnectionFailed,
                        source: None,
                    })
                }
            }
        };
        if !response.success || response.events_received != expected {
            return Err(SdkError::Connection {
                message: format!(
                    "Engine EventStream acknowledged {} events, want {}",
                    response.events_received, expected
                ),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            });
        }
        Ok(response.events_received)
    }
}

/// Build an engine `Record` from SDK event fields.
pub fn build_engine_record(
    tenant_id: String,
    run_id: String,
    event_type: String,
    data: Vec<u8>,
    timestamp_ns: i64,
    step_key: String,
    correlation_id: String,
    parent_event_id: String,
    metadata: HashMap<String, String>,
) -> Record {
    Record {
        offset: 0, // Assigned by engine
        project_id: tenant_id,
        run_id,
        event_type,
        data,
        timestamp_ns,
        step_key,
        correlation_id,
        parent_event_id,
        metadata,
        data_type: "json".to_string(),
        data_checksum: vec![],
        data_compressed: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_record_preserves_caller_metadata() {
        let metadata = HashMap::from([("dev_source_sha256".into(), "caller-value".into())]);
        for event_type in ["run.started", "run.completed"] {
            let record = build_engine_record(
                String::new(),
                String::new(),
                event_type.into(),
                Vec::new(),
                0,
                String::new(),
                String::new(),
                String::new(),
                metadata.clone(),
            );
            assert_eq!(record.metadata, metadata);
        }
    }

    #[test]
    fn bearer_token_is_hidden_from_debug_output() {
        let secret = "runtime-jwt-SECRET";
        let token: SharedBearer = Arc::new(RwLock::new(Some(bearer_metadata(secret).unwrap())));
        let interceptor = BearerInterceptor {
            token: token.clone(),
        };
        let shown = format!("{interceptor:?} {token:?}");
        assert!(!shown.contains(secret), "bearer token printed: {shown}");
        // The header still carries the token.
        let request = authorize_request_for_test(&token);
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            &format!("Bearer {secret}")
        );
    }

    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    }

    #[test]
    fn worker_auth_prefers_the_service_key_over_workload_identity() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[
                ("AGNT5_API_KEY_FILE", "/etc/agnt5/key"),
                ("AGNT5_WORKLOAD_BROKER_URL", "http://broker"),
                ("AGNT5_WORKLOAD_TOKEN_FILE", "/run/agnt5-workload/token"),
            ])),
            WorkerAuth::ServiceKey(ServiceKeySource::File)
        );
    }

    #[test]
    fn worker_auth_uses_an_inline_key_when_nothing_routes_the_worker_directly() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[
                ("AGNT5_API_KEY", "agnt5_sk_test"),
                ("AGNT5_ENVIRONMENT", "production"),
            ])),
            WorkerAuth::ServiceKey(ServiceKeySource::Env)
        );
    }

    #[test]
    fn worker_auth_prefers_the_key_file_over_an_inline_key() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[
                ("AGNT5_API_KEY_FILE", "/etc/agnt5/key"),
                ("AGNT5_API_KEY", "agnt5_sk_test"),
            ])),
            WorkerAuth::ServiceKey(ServiceKeySource::File)
        );
    }

    #[test]
    fn worker_auth_ignores_an_inline_key_when_the_worker_is_routed_directly() {
        // `agnt5 dev` passes AGNT5_API_KEY alongside the endpoints it sets.
        for routing in [
            "AGNT5_COORDINATOR_ENDPOINT",
            "AGNT5_ENGINE_URL",
            "AGNT5_PROJECT_ID",
            "AGNT5_DEPLOYMENT_ID",
        ] {
            let lookup = move |name: &str| match name {
                "AGNT5_API_KEY" => Some("agnt5_sk_test".to_string()),
                name if name == routing => Some("http://localhost:34183".to_string()),
                _ => None,
            };
            assert_eq!(
                WorkerAuth::from_lookup(lookup),
                WorkerAuth::Unauthenticated,
                "{routing}"
            );
        }
    }

    #[test]
    fn worker_auth_prefers_workload_identity_over_an_inline_key() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[
                ("AGNT5_API_KEY", "agnt5_sk_test"),
                ("AGNT5_WORKLOAD_BROKER_URL", "http://broker"),
                ("AGNT5_WORKLOAD_TOKEN_FILE", "/run/agnt5-workload/token"),
            ])),
            WorkerAuth::Hosted(HostedWorkloadIdentity {
                broker_url: "http://broker".into(),
                token_file: "/run/agnt5-workload/token".into(),
            })
        );
    }

    #[test]
    fn worker_auth_ignores_a_blank_inline_key() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[("AGNT5_API_KEY", "  ")])),
            WorkerAuth::Unauthenticated
        );
    }

    #[test]
    fn worker_auth_uses_workload_identity_for_hosted_workers() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[
                ("AGNT5_API_KEY_FILE", " "),
                ("AGNT5_WORKLOAD_BROKER_URL", "http://broker"),
                ("AGNT5_WORKLOAD_TOKEN_FILE", "/run/agnt5-workload/token"),
            ])),
            WorkerAuth::Hosted(HostedWorkloadIdentity {
                broker_url: "http://broker".into(),
                token_file: "/run/agnt5-workload/token".into(),
            })
        );
    }

    #[test]
    fn worker_auth_sends_no_token_without_a_key_or_a_complete_workload_identity() {
        assert_eq!(
            WorkerAuth::from_lookup(env(&[])),
            WorkerAuth::Unauthenticated
        );
        assert_eq!(
            WorkerAuth::from_lookup(env(&[("AGNT5_WORKLOAD_BROKER_URL", "http://broker")])),
            WorkerAuth::Unauthenticated
        );
    }

    fn coordinator_client(workload_authorization: Option<SharedBearer>) -> WorkerCoordinatorClient {
        let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor = BearerInterceptor {
            token: Arc::new(RwLock::new(None)),
        };
        WorkerCoordinatorClient {
            transport: Arc::new(WorkerTransport::new(
                Channel::from_static("http://127.0.0.1:1"),
                interceptor,
                channel,
            )),
            negotiated_protocol_capabilities: Arc::new(RwLock::new(Vec::new())),
            durable_activation_withheld: Arc::new(AtomicBool::new(false)),
            authoritative_worker_id: None,
            external_worker_authority: None,
            identity_authorization: None,
            workload_authorization,
        }
    }

    /// Connects in memory, after `delay`, and hands the other end to `serve`.
    /// Paused time would run ahead of a real socket.
    #[derive(Clone)]
    struct MemoryConnector<F> {
        delay: Duration,
        serve: F,
    }

    impl<F> tonic::codegen::Service<http::Uri> for MemoryConnector<F>
    where
        F: Fn(tokio::io::DuplexStream) + Clone + Send + 'static,
    {
        type Response = hyper_util::rt::TokioIo<tokio::io::DuplexStream>;
        type Error = std::io::Error;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Uri) -> Self::Future {
            let Self { delay, serve } = self.clone();
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                let (client, server) = tokio::io::duplex(64 * 1024);
                serve(server);
                Ok(hyper_util::rt::TokioIo::new(client))
            })
        }
    }

    /// Polls for the usual 30 seconds over a connection that takes `delay` to
    /// open. Returns the outcome, how long it took and whether the client
    /// moved to another connection.
    async fn poll_after_connecting_for(
        delay: Duration,
        serve: fn(tokio::io::DuplexStream),
    ) -> (Result<PollJobResponse>, Duration, bool) {
        let mut client = coordinator_client(None);
        let endpoint = Channel::from_static("http://127.0.0.1:1");
        let channel = endpoint.connect_with_connector_lazy(MemoryConnector { delay, serve });
        client.transport = Arc::new(WorkerTransport::new(
            endpoint,
            client.transport.interceptor.clone(),
            channel,
        ));
        let before = client.transport.snapshot().channel;
        let started = Instant::now();
        let outcome = client
            .poll_job(PollJobRequest {
                wait_ms: MAX_PARKED_POLL_WAIT_MS,
                ..Default::default()
            })
            .await;
        let replaced = !Arc::ptr_eq(&before, &client.transport.snapshot().channel);
        (outcome, started.elapsed(), replaced)
    }

    /// Answers every poll with an empty queue, after the wait it asks for.
    #[derive(Clone)]
    struct IdleRuntime;

    impl tonic::server::NamedService for IdleRuntime {
        const NAME: &'static str = "api.v1.EngineService";
    }

    impl tonic::server::UnaryService<PollJobRequest> for IdleRuntime {
        type Response = PollJobResponse;
        type Future = tonic::codegen::BoxFuture<tonic::Response<PollJobResponse>, Status>;

        fn call(&mut self, request: Request<PollJobRequest>) -> Self::Future {
            Box::pin(async move {
                let wait = request.into_inner().wait_ms as u64;
                tokio::time::sleep(Duration::from_millis(wait)).await;
                Ok(tonic::Response::new(PollJobResponse::default()))
            })
        }
    }

    impl tonic::codegen::Service<http::Request<tonic::body::Body>> for IdleRuntime {
        type Response = http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.unary(IdleRuntime, request).await)
            })
        }
    }

    fn serve_idle_runtime(connection: tokio::io::DuplexStream) {
        let incoming = async_stream::stream! {
            yield Ok::<_, std::io::Error>(connection);
            std::future::pending::<()>().await;
        };
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(IdleRuntime)
                .serve_with_incoming(incoming),
        );
    }

    /// Keeps the connection open and never answers on it.
    fn serve_nothing(connection: tokio::io::DuplexStream) {
        tokio::spawn(async move {
            let _open = connection;
            std::future::pending::<()>().await;
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_connect_does_not_cut_an_idle_poll_short() {
        // Almost all that connecting and the TLS handshake may take together.
        let connecting = Duration::from_secs(19);
        let (outcome, took, replaced) =
            poll_after_connecting_for(connecting, serve_idle_runtime).await;
        assert!(outcome
            .expect("an empty queue is not an error")
            .job
            .is_none());
        assert_eq!(took.as_secs(), 19 + 30);
        assert!(!replaced);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_connection_still_ends_the_poll_at_its_own_deadline() {
        let (outcome, took, replaced) =
            poll_after_connecting_for(Duration::ZERO, serve_nothing).await;
        outcome.expect_err("nothing answered");
        assert_eq!(took.as_secs(), 30 + PARKED_POLL_CLIENT_GRACE.as_secs());
        assert!(replaced);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_connection_is_pinged_every_30_seconds_and_closed_10_after_no_reply() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const PREFACE: usize = 24;
        const PING: u8 = 6;
        const SETTINGS: [u8; 9] = [0, 0, 0, 4, 0, 0, 0, 0, 0];
        const PING_REPLY: [u8; 9] = [0, 0, 8, PING, 1, 0, 0, 0, 0];

        let (connections, mut connected) = tokio::sync::mpsc::unbounded_channel();
        let _channel = worker_keepalive(Channel::from_static("http://127.0.0.1:1"))
            .connect_with_connector(MemoryConnector {
                delay: Duration::ZERO,
                serve: move |connection| connections.send(connection).unwrap(),
            })
            .await
            .unwrap();
        let started = Instant::now();
        let mut connection = connected.recv().await.unwrap();
        connection.write_all(&SETTINGS).await.unwrap();
        connection.read_exact(&mut [0; PREFACE]).await.unwrap();
        // Answer the first ping only.
        let mut pings = Vec::new();
        let mut header = [0; 9];
        while connection.read_exact(&mut header).await.is_ok() {
            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
            let mut payload = vec![0; length as usize];
            connection.read_exact(&mut payload).await.unwrap();
            if header[3] == PING {
                pings.push(started.elapsed().as_secs());
                if pings.len() == 1 {
                    connection.write_all(&PING_REPLY).await.unwrap();
                    connection.write_all(&payload).await.unwrap();
                }
            }
        }
        assert_eq!(pings, [30, 60]);
        assert_eq!(started.elapsed().as_secs(), 70);
    }

    #[tokio::test]
    async fn silent_poll_is_not_an_empty_queue_and_the_next_slot_reconnects() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint =
            Channel::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let mut client = coordinator_client(None);
        client.transport = Arc::new(WorkerTransport::new(
            endpoint.clone(),
            client.transport.interceptor.clone(),
            endpoint.connect_lazy(),
        ));
        let mut other = client.clone();
        // Leave the socket open without delivering the assignment. With a
        // zero server wait the only time allowed is the client grace period.
        let attempt = tokio::spawn(async move { client.poll_job(PollJobRequest::default()).await });
        let _stale = tokio::time::timeout(NEVER_THIS_LONG, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let result = tokio::time::timeout(NEVER_THIS_LONG, attempt)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
        assert!(!other.transport.snapshot().ready);
        let retry = tokio::spawn(async move { other.poll_job(PollJobRequest::default()).await });
        let _fresh = tokio::time::timeout(NEVER_THIS_LONG, listener.accept())
            .await
            .unwrap()
            .unwrap();
        retry.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_unavailability_reconnects_once_per_backoff_across_slots() {
        let client = coordinator_client(None);
        let other = client.clone();
        let unavailable = Status::unavailable("no healthy upstream");
        for seconds in [3, 6, 12, 24, 30, 30] {
            let channel = client.transport.snapshot().channel;
            client
                .transport
                .observe(&channel, Some(&unavailable), false);
            assert!(!other.transport.snapshot().ready);
            tokio::time::advance(Duration::from_secs(seconds - 1)).await;
            other.transport.observe(&channel, Some(&unavailable), false);
            assert!(Arc::ptr_eq(&channel, &client.transport.snapshot().channel));
            tokio::time::advance(Duration::from_secs(1)).await;
            client
                .transport
                .observe(&channel, Some(&unavailable), false);
            let replacement = other.transport.snapshot().channel;
            assert!(!Arc::ptr_eq(&channel, &replacement));
            other.transport.observe(&channel, None, false);
            assert!(!client.transport.snapshot().ready);
            assert!(Arc::ptr_eq(
                &replacement,
                &client.transport.snapshot().channel
            ));
        }

        let channel = client.transport.snapshot().channel;
        client.transport.observe(&channel, None, false);
        assert!(other.transport.snapshot().ready);
        other.transport.observe(&channel, Some(&unavailable), false);
        tokio::time::advance(Duration::from_secs(3)).await;
        client
            .transport
            .observe(&channel, Some(&unavailable), false);
        assert!(!Arc::ptr_eq(&channel, &other.transport.snapshot().channel));
    }

    #[tokio::test(start_paused = true)]
    async fn transient_unavailability_does_not_replace_a_recovered_channel() {
        let client = coordinator_client(None);
        let channel = client.transport.snapshot().channel;
        let unavailable = Status::unavailable("coordinator is shutting down");
        client
            .transport
            .observe(&channel, Some(&unavailable), false);
        client.transport.observe(&channel, None, false);
        tokio::time::advance(Duration::from_secs(10)).await;
        client
            .transport
            .observe(&channel, Some(&unavailable), false);
        assert!(Arc::ptr_eq(&channel, &client.transport.snapshot().channel));
        client
            .transport
            .observe(&channel, Some(&Status::deadline_exceeded("timeout")), true);
        assert!(!Arc::ptr_eq(&channel, &client.transport.snapshot().channel));
    }

    #[tokio::test(start_paused = true)]
    async fn timeouts_that_come_back_early_share_the_unavailable_backoff() {
        for code in [Code::Cancelled, Code::DeadlineExceeded] {
            let client = coordinator_client(None);
            let early = Status::new(code, "upstream request timeout");
            let mut replaced = 0;
            // Ten slots, each polling again every 50 ms for a minute.
            for _ in 0..60 * 20 {
                let channel = client.transport.snapshot().channel;
                for _ in 0..10 {
                    client.transport.observe(&channel, Some(&early), false);
                }
                if !Arc::ptr_eq(&channel, &client.transport.snapshot().channel) {
                    replaced += 1;
                }
                tokio::time::advance(Duration::from_millis(50)).await;
            }
            assert_eq!(replaced, 4, "after 3, 9, 21 and 45 seconds: {code:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_early_timeout_does_not_restart_the_unavailable_backoff() {
        let client = coordinator_client(None);
        let channel = client.transport.snapshot().channel;
        let unavailable = Status::unavailable("no healthy upstream");
        let early = Status::cancelled("upstream request timeout");
        client
            .transport
            .observe(&channel, Some(&unavailable), false);
        tokio::time::advance(INITIAL_POLL_RECONNECT_DELAY / 2).await;
        client.transport.observe(&channel, Some(&early), false);
        assert!(Arc::ptr_eq(&channel, &client.transport.snapshot().channel));
        tokio::time::advance(INITIAL_POLL_RECONNECT_DELAY / 2).await;
        client
            .transport
            .observe(&channel, Some(&unavailable), false);
        assert!(!Arc::ptr_eq(&channel, &client.transport.snapshot().channel));
    }

    #[tokio::test]
    async fn only_a_poll_that_got_no_answer_reports_the_connection_as_not_ready() {
        let client = coordinator_client(None);
        let channel = client.transport.snapshot().channel;
        for (code, ready) in [
            (Code::Unavailable, false),
            (Code::PermissionDenied, true),
            (Code::Cancelled, false),
            (Code::Unauthenticated, true),
            (Code::DeadlineExceeded, false),
            (Code::FailedPrecondition, true),
        ] {
            client
                .transport
                .observe(&channel, Some(&Status::new(code, "refused")), false);
            assert_eq!(client.transport.snapshot().ready, ready, "{code:?}");
        }
        assert!(Arc::ptr_eq(&channel, &client.transport.snapshot().channel));
    }

    #[tokio::test]
    async fn poll_timeout_replaces_one_shared_channel_until_a_reply_arrives() {
        let client = coordinator_client(None);
        let other = client.clone();
        let original = client.transport.snapshot().channel;
        client
            .transport
            .observe(&original, Some(&Status::cancelled("Timeout expired")), true);
        let replacement = other.transport.snapshot().channel;
        assert!(!Arc::ptr_eq(&original, &replacement));
        other.transport.observe(
            &original,
            Some(&Status::deadline_exceeded("late timeout")),
            true,
        );
        other.transport.observe(&original, None, false);
        assert!(!client.transport.snapshot().ready);
        assert!(Arc::ptr_eq(
            &replacement,
            &client.transport.snapshot().channel
        ));
        other.transport.observe(&replacement, None, false);
        assert!(client.transport.snapshot().ready);
        assert!(Arc::ptr_eq(
            &replacement,
            &client.transport.snapshot().channel
        ));
    }

    #[tokio::test]
    async fn durable_steps_are_withheld_only_when_the_runtime_offers_them() {
        let durable = vec![DURABLE_ACTIVATION_V1_CAPABILITY.to_string()];
        let client = coordinator_client(None);
        assert!(!client.durable_activation_withheld(), "not registered yet");
        for (worker, runtime, withheld) in [
            (vec![], durable.clone(), true),
            (vec![], vec![], false),
            (durable.clone(), vec![], false),
            (vec![], durable.clone(), true),
            (durable.clone(), durable.clone(), false),
        ] {
            client.retain_negotiated_protocol_capabilities(&worker, &runtime);
            assert_eq!(
                client.clone().durable_activation_withheld(),
                withheld,
                "worker {worker:?}, runtime {runtime:?}"
            );
        }
    }

    #[tokio::test]
    async fn only_a_hosted_worker_without_a_token_awaits_one() {
        assert!(!coordinator_client(None).awaiting_workload_token());

        let token: SharedBearer = Arc::new(RwLock::new(None));
        let hosted = coordinator_client(Some(token.clone()));
        assert!(hosted.awaiting_workload_token());
        *token.write().unwrap() = Some(bearer_metadata("runtime-jwt").unwrap());
        assert!(!hosted.awaiting_workload_token());
    }

    #[test]
    fn interceptor_attaches_the_current_bearer_and_nothing_without_one() {
        let token: SharedBearer = Arc::new(RwLock::new(None));
        assert!(authorize_request_for_test(&token)
            .metadata()
            .get("authorization")
            .is_none());
        *token.write().unwrap() = Some(bearer_metadata("runtime-jwt").unwrap());
        assert_eq!(
            authorize_request_for_test(&token)
                .metadata()
                .get("authorization")
                .unwrap(),
            "Bearer runtime-jwt"
        );
    }

    #[tokio::test]
    async fn identity_rotation_wakes_connection_loop_only_after_invalidation() {
        let token = Arc::new(RwLock::new(Some(bearer_metadata("first").unwrap())));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), wait_for_identity_rotation(None))
                .await
                .is_err()
        );
        assert!(tokio::time::timeout(
            Duration::from_millis(10),
            wait_for_identity_rotation(Some(&token))
        )
        .await
        .is_err());
        // Refresh on the same certificate must not restart a worker.
        *token.write().unwrap() = Some(bearer_metadata("refreshed").unwrap());
        assert!(tokio::time::timeout(
            Duration::from_millis(10),
            wait_for_identity_rotation(Some(&token))
        )
        .await
        .is_err());
        let rotated = wait_for_identity_rotation(Some(&token));
        tokio::pin!(rotated);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut rotated)
                .await
                .is_err()
        );
        *token.write().unwrap() = None;
        tokio::time::timeout(Duration::from_secs(1), rotated)
            .await
            .unwrap();
    }

    /// Runs only as the child of the test below, which sets the environment of
    /// a hosted worker.
    #[tokio::test]
    async fn telemetry_token_child_connects_and_exports() {
        use otlp_tonic::service::Interceptor as _;

        if std::env::var_os("AGNT5_TEST_TELEMETRY_TOKEN_CHILD").is_none() {
            return;
        }
        let mut telemetry =
            crate::telemetry_auth::TelemetryAuth::new("https://grpc.example.com:443");
        connection_auth("https://grpc.example.com".to_string())
            .await
            .unwrap();
        let request = telemetry.call(otlp_tonic::Request::new(())).unwrap();
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer from-the-broker"
        );
    }

    #[tokio::test]
    async fn connecting_gives_telemetry_the_runtime_token() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker = format!("http://{}", listener.local_addr().unwrap());
        let answer = serde_json::json!({
            "token": "from-the-broker",
            "expires_at": chrono::Utc::now() + chrono::Duration::minutes(10),
        })
        .to_string();
        tokio::spawn(async move {
            let app = axum::Router::new().fallback(move || {
                let answer = answer.clone();
                async move { ([("content-type", "application/json")], answer) }
            });
            axum::serve(listener, app).await.unwrap();
        });
        let token_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(token_file.path(), "pod-token").unwrap();
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "client::tests::telemetry_token_child_connects_and_exports",
            ])
            .env_remove("AGNT5_API_KEY_FILE")
            .env("AGNT5_TEST_TELEMETRY_TOKEN_CHILD", "1")
            .env("AGNT5_WORKLOAD_BROKER_URL", broker)
            .env("AGNT5_WORKLOAD_TOKEN_FILE", token_file.path())
            .output()
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "child failed or ran no test:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test]
    async fn https_channel_enables_tls_without_an_explicit_client_config() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            drop(socket);
        });

        let endpoint = Channel::from_shared(format!("https://{address}"))
            .expect("test endpoint should be valid");
        let error = configure_channel_tls(endpoint, None, TLS_HANDSHAKE_TIMEOUT)
            .expect("default HTTPS TLS configuration should be valid")
            .connect_timeout(Duration::from_secs(1))
            .connect()
            .await
            .expect_err("the test listener intentionally does not speak TLS");

        accept.await.unwrap();
        let error = format!("{error:?}");
        assert!(
            !error.contains("HttpsUriWithoutTlsSupport"),
            "HTTPS channel attempted to connect without TLS: {error}"
        );
    }

    const SHORT_HANDSHAKE: Duration = Duration::from_millis(200);
    /// Far more than every attempt together needs, far less than the kernel
    /// takes to drop a silent connection.
    const NEVER_THIS_LONG: Duration = Duration::from_secs(10);

    /// Accepts connections and never answers them. Returns its URL and how
    /// many connections it has accepted.
    async fn silent_listener() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepted.clone();
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(listener.accept().await.unwrap());
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
        (url, accepted)
    }

    #[tokio::test]
    async fn engine_connect_gives_up_on_a_silent_tls_handshake() {
        let (url, accepted) = silent_listener().await;
        tokio::time::timeout(
            NEVER_THIS_LONG,
            EngineClient::connect_with_handshake_timeout(&url, SHORT_HANDSHAKE),
        )
        .await
        .expect("connect must not outlast its handshake timeouts")
        .expect_err("the listener never answers");
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1 + TLS_HANDSHAKE_RETRIES,
            "one try and its retries for the whole pool"
        );
    }

    #[tokio::test]
    async fn coordinator_connect_gives_up_on_a_silent_tls_handshake() {
        let (url, accepted) = silent_listener().await;
        tokio::time::timeout(
            NEVER_THIS_LONG,
            WorkerCoordinatorClient::connect_with_handshake_timeout(url, SHORT_HANDSHAKE),
        )
        .await
        .expect("connect must not outlast its handshake timeouts")
        .expect_err("the listener never answers");
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1 + TLS_HANDSHAKE_RETRIES
        );
    }

    #[tokio::test]
    async fn a_failed_handshake_that_did_not_time_out_is_not_retried() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepted.clone();
        tokio::spawn(async move {
            loop {
                drop(listener.accept().await.unwrap());
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
        // A long limit, so only the closed connection can end the handshake.
        EngineClient::connect_with_handshake_timeout(&url, NEVER_THIS_LONG)
            .await
            .expect_err("the listener closes every connection");
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A TLS server's configuration and the client configuration that trusts it.
    fn test_tls() -> (tonic::transport::ServerTlsConfig, ClientTlsConfig) {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let certificate = certified.cert.pem();
        let identity = tonic::transport::Identity::from_pem(
            certificate.clone(),
            certified.signing_key.serialize_pem(),
        );
        (
            tonic::transport::ServerTlsConfig::new().identity(identity),
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(certificate))
                .domain_name("localhost"),
        )
    }

    /// Serve gRPC over TLS on one accepted connection until told to stop.
    fn serve_connection(
        socket: tokio::net::TcpStream,
        tls: tonic::transport::ServerTlsConfig,
    ) -> tokio::sync::oneshot::Sender<()> {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let incoming = async_stream::stream! {
                yield Ok::<_, std::io::Error>(socket);
                std::future::pending::<()>().await;
            };
            tonic::transport::Server::builder()
                .tls_config(tls)
                .unwrap()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        stop
    }

    fn short_handshake_endpoint(
        listener: &tokio::net::TcpListener,
        tls: ClientTlsConfig,
    ) -> Endpoint {
        let url = format!("https://{}", listener.local_addr().unwrap());
        configure_channel_tls(
            Channel::from_shared(url).unwrap(),
            Some(tls),
            Duration::from_secs(1),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_new_connection_replaces_one_that_stalled_in_its_handshake() {
        let (server_tls, client_tls) = test_tls();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = short_handshake_endpoint(&listener, client_tls);
        let server = tokio::spawn(async move {
            let (silent, _) = listener.accept().await.unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            (silent, serve_connection(socket, server_tls))
        });

        let mut retries = TLS_HANDSHAKE_RETRIES;
        tokio::time::timeout(NEVER_THIS_LONG, connect_channel(&endpoint, &mut retries))
            .await
            .expect("connect must not outlast its handshake timeouts")
            .expect("the second connection answers");
        assert_eq!(retries, TLS_HANDSHAKE_RETRIES - 1);
        drop(server.await.unwrap());
    }

    #[tokio::test]
    async fn a_reconnect_gives_up_on_a_silent_tls_handshake() {
        let (server_tls, client_tls) = test_tls();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = short_handshake_endpoint(&listener, client_tls);
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            (listener, serve_connection(socket, server_tls))
        });
        let channel = connect_channel(&endpoint, &mut 0).await.unwrap();
        let (listener, stop) = server.await.unwrap();
        let mut client = EngineServiceClient::new(channel);
        let status = client
            .begin_activation(BeginActivationRequest::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented, "{status:?}");

        // Close the working connection. The kernel still accepts the next one
        // for the listener, but nothing answers it.
        stop.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let status = tokio::time::timeout(
            NEVER_THIS_LONG,
            client.begin_activation(BeginActivationRequest::default()),
        )
        .await
        .expect("the reconnect must not outlast its handshake timeout")
        .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert!(
            is_retryable_engine_status(&status),
            "nothing was sent, so the call may be made again"
        );
        drop(listener);
    }

    #[test]
    fn external_worker_token_request_contains_only_immutable_authority() {
        let authority = ExternalWorkerAuthority {
            project_id: "project-1".into(),
            environment_id: "environment-1".into(),
            deployment_id: "deployment-1".into(),
            worker_pool_id: "pool-1".into(),
            runtime_endpoint: "https://runtime.example".into(),
            protocol: "pull.v1".into(),
            auth_profile: AUTH_PROFILE_TOKEN_AUTH.into(),
            identity_endpoint: String::new(),
        };

        let value = serde_json::to_value(ExternalWorkerTokenRequest::from(&authority)).unwrap();

        assert_eq!(
            value,
            serde_json::json!({
                "project_id": "project-1",
                "environment_id": "environment-1",
                "deployment_id": "deployment-1",
                "worker_pool_id": "pool-1"
            })
        );
    }

    #[test]
    fn external_worker_authority_overrides_preconfigured_routing_metadata() {
        let authority = ExternalWorkerAuthority {
            project_id: "discovered-project".into(),
            environment_id: "discovered-environment".into(),
            deployment_id: "discovered-deployment".into(),
            worker_pool_id: "discovered-pool".into(),
            runtime_endpoint: "https://runtime.example".into(),
            protocol: "pull.v1".into(),
            auth_profile: AUTH_PROFILE_TOKEN_AUTH.into(),
            identity_endpoint: String::new(),
        };
        let mut metadata = HashMap::from([
            ("project_id".to_string(), "configured-project".to_string()),
            (
                "deployment_id".to_string(),
                "configured-deployment".to_string(),
            ),
        ]);

        authority.apply_to_metadata(&mut metadata);

        assert_eq!(metadata.get("project_id").unwrap(), "discovered-project");
        assert_eq!(
            metadata.get("environment_id").unwrap(),
            "discovered-environment"
        );
        assert_eq!(
            metadata.get("deployment_id").unwrap(),
            "discovered-deployment"
        );
        assert_eq!(metadata.get("worker_pool_id").unwrap(), "discovered-pool");
    }

    #[test]
    fn engine_append_rejection_is_not_a_connection_error() {
        use crate::error::ErrorCode;
        for (status, code) in [
            (
                tonic::Status::invalid_argument("bad record"),
                ErrorCode::InvalidInput,
            ),
            (
                tonic::Status::failed_precondition("run_not_active"),
                ErrorCode::InvalidState,
            ),
            (
                tonic::Status::permission_denied("wrong project"),
                ErrorCode::InvalidConfiguration,
            ),
            (tonic::Status::not_found("no run"), ErrorCode::InvalidState),
            (
                tonic::Status::already_exists("duplicate"),
                ErrorCode::InvalidState,
            ),
            (
                tonic::Status::out_of_range("offset"),
                ErrorCode::InvalidInput,
            ),
        ] {
            let grpc_code = status.code();
            let error = engine_append_status_error("Engine Append", status);
            let message = error.to_string();
            assert!(
                message.starts_with(&format!(
                    "Engine Append rejected by the runtime ({grpc_code:?}): "
                )),
                "{message}"
            );
            assert!(!message.contains("Connection error"), "{message}");
            assert_eq!(error.code(), code);
            assert!(!error.is_retryable());
        }
    }

    #[test]
    fn engine_append_transport_failure_stays_a_connection_error() {
        for status in [
            tonic::Status::unavailable("runtime unavailable"),
            tonic::Status::deadline_exceeded("timeout expired"),
            tonic::Status::unknown("connection reset by peer"),
            // A partition handoff is transient even under this code.
            tonic::Status::failed_precondition("stale epoch on forward: 162 < 163"),
        ] {
            let error = engine_append_status_error("Engine Append", status);
            assert!(matches!(error, SdkError::Connection { .. }), "{error:?}");
            assert!(error
                .to_string()
                .starts_with("Connection error: Engine Append failed:"));
        }
    }

    #[test]
    fn retryable_engine_status_includes_partition_handoff_errors() {
        let status = tonic::Status::internal(
            "Engine AppendBatch failed: no sequencer available after retry",
        );
        assert!(is_retryable_engine_status(&status));

        let status = tonic::Status::failed_precondition("stale epoch on forward: 162 < 163");
        assert!(is_retryable_engine_status(&status));

        let status = tonic::Status::internal(
            "write quorum unavailable before local append: 0/1 healthy peer connections",
        );
        assert!(is_retryable_engine_status(&status));
        let error = engine_append_status_error("Engine AppendBatch", status);
        assert!(matches!(error, SdkError::Connection { .. }), "{error}");
    }

    #[test]
    fn a_completion_during_a_leader_change_is_not_a_refusal() {
        for status in [
            tonic::Status::unavailable("partition not writable"),
            tonic::Status::internal("not partition owner"),
            tonic::Status::failed_precondition("segment sealed"),
            tonic::Status::failed_precondition("stale epoch on forward: 162 < 163"),
        ] {
            let error = complete_job_error(status);
            assert!(matches!(error, SdkError::Connection { .. }), "{error}");
        }
        for status in [
            tonic::Status::failed_precondition("lease fence mismatch for run run-1: released"),
            tonic::Status::already_exists("the run has another outcome"),
            tonic::Status::permission_denied("worker session does not own this lease"),
        ] {
            let error = complete_job_error(status);
            assert!(matches!(error, SdkError::Rejected { .. }), "{error}");
        }
    }

    #[test]
    fn retryable_engine_status_does_not_retry_plain_internal_errors() {
        let status = tonic::Status::internal("serialization failed");
        assert!(!is_retryable_engine_status(&status));
    }

    #[test]
    fn activation_rpc_retry_is_bounded_to_transient_statuses() {
        let now = tokio::time::Instant::now();
        let soon = now + Duration::from_secs(10);
        let retries = |status: &tonic::Status, attempt, give_up_at| {
            should_retry_activation_status(status, attempt, give_up_at, Duration::from_millis(1))
        };
        let lagging_replica =
            tonic::Status::unavailable("activation actv1_test is not yet visible on this replica");
        assert!(retries(&lagging_replica, 0, soon));
        assert!(retries(&lagging_replica, 100, soon));
        assert!(retries(&lagging_replica, 0, now));
        assert!(!retries(
            &lagging_replica,
            ENGINE_ACTIVATION_RPC_ATTEMPTS - 1,
            now
        ));

        let conflict = tonic::Status::already_exists("payload conflict");
        assert!(!retries(&conflict, 0, soon));

        let typed_conflict = tonic::Status::with_details(
            tonic::Code::Unavailable,
            "typed activation outcome",
            bytes::Bytes::from_static(b"activation-error-detail"),
        );
        assert!(!retries(&typed_conflict, 0, soon));
    }

    #[tokio::test]
    async fn retired_engine_identity_reconnects_before_using_cached_channels() {
        let mut client = EngineClient {
            // If stale clients are selected, the empty pool makes this fail.
            clients: Vec::new(),
            next: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            authoritative_worker_id: Some("worker".into()),
            identity_authorization: Some(Arc::new(RwLock::new(None))),
            endpoint: "invalid endpoint".into(),
        };
        let error = client.next_client().await.unwrap_err();
        assert!(error.to_string().contains("Invalid engine endpoint"));
        assert_eq!(client.next.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn append_batch_rejects_multi_run_before_retry_or_rpc() {
        let mut client = EngineClient {
            clients: Vec::new(),
            next: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            authoritative_worker_id: None,
            identity_authorization: None,
            endpoint: "http://127.0.0.1:1".into(),
        };
        let records = vec![
            Record {
                run_id: "run-a".into(),
                event_type: "step.started".into(),
                ..Default::default()
            },
            Record {
                run_id: "run-b".into(),
                event_type: "step.completed".into(),
                ..Default::default()
            },
        ];

        let error = client.append_batch(records).await.unwrap_err();

        assert!(matches!(error, SdkError::InvalidArgument { .. }));
        assert_eq!(
            client.next.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "preflight rejection must happen before the retry loop selects a connection"
        );
    }

    #[test]
    fn append_batch_rejects_malformed_response_counts() {
        for response in [
            AppendBatchResponse {
                offsets: vec![1],
                written_count: 1,
            },
            AppendBatchResponse {
                offsets: vec![1, 2],
                written_count: -1,
            },
            AppendBatchResponse {
                offsets: vec![1, 2],
                written_count: 3,
            },
        ] {
            let error = validate_append_batch_response(&response, 2).unwrap_err();
            assert!(matches!(error, SdkError::Internal(_)));
        }
    }

    #[test]
    fn begin_outcomes_7_and_8_decode_with_their_receipts() {
        use crate::pb::{
            ActivationApprovalReceipt, ActivationPolicyReceipt, BeginActivationOutcome,
        };
        let held = BeginActivationResponse {
            outcome: BeginActivationOutcome::ApprovalRequired as i32,
            activation_id: "act-1".into(),
            approval: Some(ActivationApprovalReceipt {
                request_id: "req-1".into(),
            }),
            ..Default::default()
        };
        let decoded = <BeginActivationResponse as prost::Message>::decode(
            prost::Message::encode_to_vec(&held).as_slice(),
        )
        .unwrap();
        assert_eq!(
            BeginActivationOutcome::try_from(decoded.outcome),
            Ok(BeginActivationOutcome::ApprovalRequired)
        );
        assert_eq!(decoded.approval.unwrap().request_id, "req-1");
        assert!(decoded.fence_token.is_empty());
        assert_eq!(begin_outcome_label(decoded.outcome), "approval_required");

        let denied = BeginActivationResponse {
            outcome: BeginActivationOutcome::Denied as i32,
            policy: Some(ActivationPolicyReceipt {
                result: br#"{"error":"rejected"}"#.to_vec(),
                reason: "rejected".into(),
            }),
            ..Default::default()
        };
        let decoded = <BeginActivationResponse as prost::Message>::decode(
            prost::Message::encode_to_vec(&denied).as_slice(),
        )
        .unwrap();
        let policy = decoded.policy.unwrap();
        assert_eq!(policy.result, br#"{"error":"rejected"}"#);
        assert_eq!(policy.reason, "rejected");
        assert_eq!(begin_outcome_label(decoded.outcome), "denied");
        assert_eq!(begin_outcome_label(1), "execute");
        assert_eq!(begin_outcome_label(99), "unknown");
    }

    #[test]
    fn commit_approval_wait_request_carries_the_attempts_authority_and_ids() {
        let request = CommitApprovalWaitRequest {
            project_id: "project".into(),
            run_id: "run".into(),
            worker_session_id: "session".into(),
            run_authority: b"run-authority".to_vec(),
            lease_authority: b"lease-authority".to_vec(),
            request_ids: vec!["req-1".into(), "req-2".into()],
        };
        let decoded = <CommitApprovalWaitRequest as prost::Message>::decode(
            prost::Message::encode_to_vec(&request).as_slice(),
        )
        .unwrap();
        assert_eq!(decoded, request);
        let response = CommitApprovalWaitResponse {
            wait_id: "wait-1".into(),
            accepted_journal_offset: 42,
            replayed: true,
        };
        let decoded = <CommitApprovalWaitResponse as prost::Message>::decode(
            prost::Message::encode_to_vec(&response).as_slice(),
        )
        .unwrap();
        assert_eq!(decoded, response);
    }

    #[test]
    fn protocol_capability_negotiation_fails_closed_when_required() {
        let durable = DURABLE_ACTIVATION_V1_CAPABILITY.to_string();
        let error = validate_protocol_capabilities(
            std::slice::from_ref(&durable),
            std::slice::from_ref(&durable),
            &[],
            &[],
        )
        .unwrap_err();
        assert_eq!(error.code(), crate::error::ErrorCode::DurabilityUnavailable);

        let error =
            validate_protocol_capabilities(&[], &[], &[], &["runtime_v2".into()]).unwrap_err();
        assert_eq!(error.code(), crate::error::ErrorCode::DurabilityUnavailable);

        validate_protocol_capabilities(
            std::slice::from_ref(&durable),
            std::slice::from_ref(&durable),
            std::slice::from_ref(&durable),
            &[],
        )
        .unwrap();
    }

    #[test]
    fn protocol_capability_negotiation_retains_only_the_intersection() {
        assert_eq!(
            negotiated_protocol_capabilities(
                &[
                    DURABLE_ACTIVATION_V1_CAPABILITY.into(),
                    "worker_only".into(),
                    DURABLE_ACTIVATION_V1_CAPABILITY.into(),
                ],
                &[
                    DURABLE_ACTIVATION_V1_CAPABILITY.into(),
                    "runtime_only".into(),
                ],
            ),
            vec![DURABLE_ACTIVATION_V1_CAPABILITY.to_string()]
        );
    }

    #[test]
    fn tool_policy_is_never_advertised_by_default_and_never_required() {
        // A binding opts in through WorkerConfig::tool_policy_v1; the
        // defaults never claim it.
        let (supported, required) = worker_protocol_capabilities();
        assert!(!supported.contains(&TOOL_POLICY_V1_CAPABILITY.to_string()));
        assert!(!required.contains(&TOOL_POLICY_V1_CAPABILITY.to_string()));

        // A runtime that doesn't know the policy leaves the capability out,
        // and the worker still registers.
        let worker = vec![
            DURABLE_ACTIVATION_V1_CAPABILITY.to_string(),
            TOOL_POLICY_V1_CAPABILITY.to_string(),
        ];
        let old_runtime = vec![DURABLE_ACTIVATION_V1_CAPABILITY.to_string()];
        validate_protocol_capabilities(&worker, &[], &old_runtime, &[]).unwrap();
        assert_eq!(
            negotiated_protocol_capabilities(&worker, &old_runtime),
            vec![DURABLE_ACTIVATION_V1_CAPABILITY.to_string()]
        );
        let new_runtime = worker.clone();
        assert_eq!(
            negotiated_protocol_capabilities(&worker, &new_runtime),
            worker
        );
    }

    #[test]
    fn step_writes_are_offered_only_with_durable_activation() {
        let writes = ACTIVATION_WRITES_V1_CAPABILITY.to_string();
        for mode in [None, Some("preferred"), Some("required"), Some("REQUIRED")] {
            let (supported, required) = protocol_capabilities_for(mode, true, false);
            assert!(supported.contains(&writes), "{mode:?} offers step writes");
            // Never required: a runtime without them keeps the classic calls.
            assert!(!required.contains(&writes));
            // The kill switch turns them off.
            let (supported, _) = protocol_capabilities_for(mode, true, true);
            assert!(
                !supported.contains(&writes),
                "{mode:?} with the kill switch"
            );
        }
        let (supported, required) = protocol_capabilities_for(Some("disabled"), true, false);
        assert!(
            !supported.contains(&writes),
            "no step writes without durable activation"
        );
        assert!(!supported.contains(&DURABLE_ACTIVATION_V1_CAPABILITY.to_string()));
        assert!(required.is_empty());
    }

    #[test]
    fn server_slot_scaling_is_optional_and_additive() {
        let (supported, required) = worker_protocol_capabilities();
        assert!(supported.contains(&SERVER_SLOT_SCALING_V1_CAPABILITY.to_string()));
        assert!(!required.contains(&SERVER_SLOT_SCALING_V1_CAPABILITY.to_string()));
        assert!(supported.contains(&LEASE_REVOCATIONS_V1_CAPABILITY.to_string()));
        assert!(supported.contains(&SAVED_DATA_ENVIRONMENT_V1_CAPABILITY.to_string()));
        assert!(!required.contains(&SAVED_DATA_ENVIRONMENT_V1_CAPABILITY.to_string()));
        assert!(!required.contains(&LEASE_REVOCATIONS_V1_CAPABILITY.to_string()));
        assert!(!required.contains(&ACTIVATION_WRITES_V1_CAPABILITY.to_string()));

        #[derive(Clone, PartialEq, prost::Message)]
        struct LegacyPollJobResponse {
            #[prost(message, optional, tag = "1")]
            job: Option<crate::pb::JobAssignment>,
        }

        let legacy_bytes = prost::Message::encode_to_vec(&LegacyPollJobResponse { job: None });
        let decoded_new = <PollJobResponse as prost::Message>::decode(legacy_bytes.as_slice())
            .expect("new worker must decode an old response");
        assert!(decoded_new.slot_scaling.is_none());

        let new_bytes = prost::Message::encode_to_vec(&PollJobResponse {
            job: None,
            slot_scaling: Some(crate::pb::SlotScalingHint {
                decision: crate::pb::SlotScalingDecision::ScaleUp as i32,
                suggested_delta: 2,
            }),
            revoked_runs: Vec::new(),
        });
        let decoded_legacy =
            <LegacyPollJobResponse as prost::Message>::decode(new_bytes.as_slice())
                .expect("old worker must ignore a new response field");
        assert!(decoded_legacy.job.is_none());
    }
}

/// Result of a checkpoint operation
#[derive(Debug, Clone)]
pub struct CheckpointResult {
    /// Whether the checkpoint was processed successfully
    pub success: bool,
    /// Error message if the checkpoint failed
    pub error_message: Option<String>,
    /// Whether the step was already memoized (for STEP_STARTED checkpoints)
    pub memoized: bool,
    /// Cached output if memoized
    pub cached_output: Option<Vec<u8>>,
}

#[cfg(test)]
#[path = "client_activation_retry_tests.rs"]
mod activation_retry_tests;

#[cfg(test)]
#[path = "client_event_stream_tests.rs"]
mod event_stream_tests;
