//! The worker's runtime token on its telemetry.
//!
//! Traces, logs and metrics go to AGNT5 through the host the worker's runtime
//! calls go to, so they carry the same short-lived token. It never goes to
//! another host, such as a collector of the user's own, or over plaintext.

use crate::client::SharedBearer;
use otlp_tonic::{metadata::MetadataValue, service::Interceptor, Request, Status};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};

/// How long the first exports wait for the worker's first token. Telemetry
/// starts before the worker connects, and AGNT5 may refuse an export without
/// a token, which would lose the logs of the worker's start.
const FIRST_TOKEN_WAIT: Duration = Duration::from_secs(3);

/// The hosts the worker's runtime calls go to, and the token each one gets. A
/// worker can reach its coordinator and its engine on different hosts, and
/// connecting to one mustn't stop the telemetry that goes to the other.
type SharedRuntimeTokens = Arc<RwLock<HashMap<String, SharedBearer>>>;

fn shared() -> SharedRuntimeTokens {
    static SHARED: OnceLock<SharedRuntimeTokens> = OnceLock::new();
    SHARED.get_or_init(SharedRuntimeTokens::default).clone()
}

/// Called on every runtime connection, so telemetry uses the token of the
/// newest one to its host, whose refresh is running.
pub(crate) fn use_runtime_token(runtime_endpoint: &str, token: &SharedBearer) {
    set(&shared(), runtime_endpoint, token);
}

fn set(shared: &SharedRuntimeTokens, runtime_endpoint: &str, token: &SharedBearer) {
    let Some(host) = host(runtime_endpoint) else {
        return;
    };
    shared
        .write()
        .unwrap_or_else(|p| p.into_inner())
        .insert(host, token.clone());
}

/// Hostnames ignore case. The port may differ: AGNT5 serves the runtime and
/// telemetry on several ports of one host.
fn host(endpoint: &str) -> Option<String> {
    let endpoint = endpoint.trim();
    let uri = if endpoint.contains("://") {
        endpoint.parse::<http::Uri>()
    } else {
        format!("http://{endpoint}").parse()
    };
    Some(uri.ok()?.host()?.to_ascii_lowercase())
}

/// Adds the token to each export.
#[derive(Clone)]
pub(crate) struct TelemetryAuth {
    /// The collector's host, when it is reached over TLS.
    collector: Option<String>,
    runtime: SharedRuntimeTokens,
    /// Until when an export waits for a first token. None for a worker that
    /// has no way to get one.
    wait_until: Option<Instant>,
}

impl TelemetryAuth {
    pub(crate) fn new(otel_endpoint: &str) -> Self {
        let wait = crate::client::worker_has_credential().then_some(FIRST_TOKEN_WAIT);
        Self::with(otel_endpoint, shared(), wait)
    }

    fn with(otel_endpoint: &str, runtime: SharedRuntimeTokens, wait: Option<Duration>) -> Self {
        let https = otel_endpoint
            .trim()
            .get(..8)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"));
        Self {
            collector: https.then(|| host(otel_endpoint)).flatten(),
            runtime,
            wait_until: wait.map(|wait| Instant::now() + wait),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_runtime(
        otel_endpoint: &str,
        runtime_endpoint: &str,
        token: &SharedBearer,
    ) -> Self {
        let runtime = SharedRuntimeTokens::default();
        set(&runtime, runtime_endpoint, token);
        Self::with(otel_endpoint, runtime, None)
    }

    /// The token for this collector, or None if it isn't a runtime host.
    fn token(&self, collector: &str) -> Option<MetadataValue<otlp_tonic::metadata::Ascii>> {
        loop {
            let (connected, token) = {
                let runtime = self.runtime.read().unwrap_or_else(|p| p.into_inner());
                (!runtime.is_empty(), runtime.get(collector).cloned())
            };
            if connected && token.is_none() {
                return None;
            }
            if let Some(token) = token {
                let token = token.read().unwrap_or_else(|p| p.into_inner());
                if let Some(token) = token.as_ref() {
                    // The exporter's tonic is an older version than ours.
                    let mut token = MetadataValue::try_from(token.as_bytes()).ok()?;
                    token.set_sensitive(true);
                    return Some(token);
                }
            }
            if !self.wait_until.is_some_and(|until| Instant::now() < until) {
                return None;
            }
            // Exports run on the OpenTelemetry SDK's own threads, not on the
            // runtime that fetches the token.
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Interceptor for TelemetryAuth {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let Some(collector) = &self.collector else {
            return Ok(request);
        };
        // One set in OTEL_EXPORTER_OTLP_HEADERS is the user's choice.
        if !request.metadata().contains_key("authorization") {
            if let Some(token) = self.token(collector) {
                request.metadata_mut().insert("authorization", token);
            }
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EDGE: &str = "https://grpc.example.com:443";

    fn bearer(value: &str) -> SharedBearer {
        Arc::new(RwLock::new(Some(value.parse().unwrap())))
    }

    fn sent(otel_endpoint: &str, runtime_endpoint: &str) -> Option<String> {
        let runtime = SharedRuntimeTokens::default();
        set(&runtime, runtime_endpoint, &bearer("Bearer runtime"));
        authorization(&mut TelemetryAuth::with(otel_endpoint, runtime, None))
    }

    fn authorization(auth: &mut TelemetryAuth) -> Option<String> {
        let request = auth.call(Request::new(())).unwrap();
        let value = request.metadata().get("authorization")?;
        assert!(value.is_sensitive(), "the token would show in debug output");
        Some(value.to_str().unwrap().to_string())
    }

    #[test]
    fn the_token_goes_only_to_the_runtimes_host_over_tls() {
        for (otel_endpoint, runtime_endpoint, sends) in [
            (EDGE, EDGE, true),
            (EDGE, "https://grpc.example.com", true),
            (EDGE, "http://grpc.example.com:3418", true),
            (EDGE, "grpc.example.com:3418", true),
            ("HTTPS://GRPC.example.com", EDGE, true),
            ("http://grpc.example.com:443", EDGE, false),
            ("grpc.example.com:443", EDGE, false),
            ("https://otel.example.org", EDGE, false),
            ("https://example.com", EDGE, false),
            ("https://grpc.example.com.example.org", EDGE, false),
            ("https://grpc.example.com@example.org", EDGE, false),
            (EDGE, "https://mtls-grpc.example.com", false),
        ] {
            assert_eq!(
                sent(otel_endpoint, runtime_endpoint).is_some(),
                sends,
                "collector {otel_endpoint}, runtime {runtime_endpoint}"
            );
        }
        assert_eq!(sent(EDGE, EDGE).as_deref(), Some("Bearer runtime"));
    }

    #[test]
    fn an_authorization_header_the_user_set_stays() {
        let runtime = SharedRuntimeTokens::default();
        set(&runtime, EDGE, &bearer("Bearer runtime"));
        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert("authorization", "Basic mine".parse().unwrap());
        let request = TelemetryAuth::with(EDGE, runtime, None)
            .call(request)
            .unwrap();
        let all: Vec<_> = request.metadata().get_all("authorization").iter().collect();
        assert_eq!(all, ["Basic mine"]);
    }

    #[test]
    fn each_export_carries_the_newest_token() {
        let runtime = SharedRuntimeTokens::default();
        let token = bearer("Bearer first");
        set(&runtime, EDGE, &token);
        let mut auth = TelemetryAuth::with(EDGE, runtime.clone(), None);
        assert_eq!(authorization(&mut auth).as_deref(), Some("Bearer first"));
        *token.write().unwrap() = Some("Bearer refreshed".parse().unwrap());
        assert_eq!(
            authorization(&mut auth).as_deref(),
            Some("Bearer refreshed")
        );
        set(&runtime, EDGE, &bearer("Bearer reconnected"));
        assert_eq!(
            authorization(&mut auth).as_deref(),
            Some("Bearer reconnected")
        );
    }

    #[test]
    fn connecting_to_another_runtime_host_keeps_the_collectors_token() {
        let runtime = SharedRuntimeTokens::default();
        set(&runtime, EDGE, &bearer("Bearer coordinator"));
        let mut auth = TelemetryAuth::with(EDGE, runtime.clone(), None);
        set(
            &runtime,
            "https://engine.example.com",
            &bearer("Bearer engine"),
        );
        assert_eq!(
            authorization(&mut auth).as_deref(),
            Some("Bearer coordinator")
        );
        // Each host gets its own token, never another host's.
        let mut engine = TelemetryAuth::with("https://engine.example.com", runtime.clone(), None);
        assert_eq!(authorization(&mut engine).as_deref(), Some("Bearer engine"));
        let mut other = TelemetryAuth::with("https://otel.example.org", runtime, None);
        assert_eq!(authorization(&mut other), None);
    }

    #[test]
    fn the_first_export_waits_for_the_worker_to_connect() {
        let runtime = SharedRuntimeTokens::default();
        let mut auth = TelemetryAuth::with(EDGE, runtime.clone(), Some(Duration::from_secs(30)));
        let connect = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            set(&runtime, EDGE, &bearer("Bearer late"));
        });
        assert_eq!(authorization(&mut auth).as_deref(), Some("Bearer late"));
        connect.join().unwrap();
    }

    #[test]
    fn an_export_goes_out_without_a_token_when_none_comes() {
        // A worker without a credential doesn't wait.
        let started = Instant::now();
        let mut auth = TelemetryAuth::with(EDGE, SharedRuntimeTokens::default(), None);
        assert_eq!(authorization(&mut auth), None);
        assert!(started.elapsed() < Duration::from_secs(1));

        // One with a credential waits once, not on every export.
        let wait = Duration::from_millis(100);
        let mut auth = TelemetryAuth::with(EDGE, SharedRuntimeTokens::default(), Some(wait));
        assert_eq!(authorization(&mut auth), None);
        assert!(started.elapsed() >= wait);
        let again = Instant::now();
        assert_eq!(authorization(&mut auth), None);
        assert!(again.elapsed() < wait);
    }
}
