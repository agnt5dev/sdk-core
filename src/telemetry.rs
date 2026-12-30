// OpenTelemetry telemetry module with OTLP exporter for traces, logs, and metrics
use crate::error::SdkError;
use crate::telemetry_auth::TelemetryAuth;
use opentelemetry::global::BoxedSpan;
use opentelemetry::metrics::{Counter, Gauge, Histogram};
use opentelemetry::propagation::{Extractor, TextMapCompositePropagator, TextMapPropagator};
use opentelemetry::trace::{Span, SpanKind, Status, Tracer, TracerProvider};
use opentelemetry::{baggage::BaggageExt, global, Context, KeyValue};
use opentelemetry_otlp::tonic_types::transport::ClientTlsConfig;
use opentelemetry_otlp::{LogExporter, MetricExporter, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    logs::SdkLoggerProvider,
    metrics::SdkMeterProvider,
    propagation::{BaggagePropagator, TraceContextPropagator},
    trace::SdkTracerProvider,
    Resource,
};
use std::collections::HashMap;
use std::sync::OnceLock;
use tracing_subscriber::{
    fmt::format::Writer, layer::SubscriberExt, EnvFilter, Layer as _, Registry,
};

// Global storage for legacy engine routing identity and worker resource attrs
// (set at init time).
static TENANT_ID: OnceLock<Option<String>> = OnceLock::new();
static PROJECT_ID: OnceLock<Option<String>> = OnceLock::new();
static DEPLOYMENT_ID: OnceLock<Option<String>> = OnceLock::new();
static WORKSPACE_ID: OnceLock<Option<String>> = OnceLock::new();
static AGNT5_ENVIRONMENT: OnceLock<Option<String>> = OnceLock::new();
static AGNT5_USER_ID: OnceLock<Option<String>> = OnceLock::new();
static TELEMETRY_INIT_RESULT: OnceLock<Result<(), String>> = OnceLock::new();
const PLATFORM_WORKER_SERVICE_NAME: &str = "agnt5-worker";
const PLATFORM_SERVICE_NAMESPACE: &str = "agnt5";

/// Get the configured customer-facing sub-tenant default.
///
/// Populated from the `AGNT5_TENANT_ID` env var when the worker is
/// pre-configured with a default sub-tenant for outbound calls. Returns
/// `None` when not set — most workers don't have a static sub-tenant
/// because sub-tenant arrives per request via dispatch metadata.
pub fn get_tenant_id() -> Option<&'static str> {
    TENANT_ID.get().and_then(|opt| opt.as_deref())
}

pub fn get_project_id() -> Option<&'static str> {
    PROJECT_ID.get().and_then(|opt| opt.as_deref())
}

/// Get the configured deployment_id (set from AGNT5_DEPLOYMENT_ID env var)
pub fn get_deployment_id() -> Option<&'static str> {
    DEPLOYMENT_ID.get().and_then(|opt| opt.as_deref())
}

pub fn get_workspace_id() -> Option<&'static str> {
    WORKSPACE_ID.get().and_then(|opt| opt.as_deref())
}

pub fn get_agnt5_environment() -> Option<&'static str> {
    AGNT5_ENVIRONMENT.get().and_then(|opt| opt.as_deref())
}

pub fn get_agnt5_user_id() -> Option<&'static str> {
    AGNT5_USER_ID.get().and_then(|opt| opt.as_deref())
}

// Newtype wrapper to implement Extractor trait for HashMap (avoids orphan rule)
struct HashMapExtractor<'a>(&'a HashMap<String, String>);

impl<'a> Extractor for HashMapExtractor<'a> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(|v| v.as_str())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|s| s.as_str()).collect()
    }
}

/// Custom field formatter that prioritizes agnt5.run.id in log output
struct RunFieldFormatter;

impl<'writer> tracing_subscriber::fmt::format::FormatFields<'writer> for RunFieldFormatter {
    fn format_fields<R: tracing_subscriber::field::RecordFields>(
        &self,
        writer: Writer<'writer>,
        fields: R,
    ) -> std::fmt::Result {
        use tracing::field::{Field, Visit};

        struct FieldVisitor<'a> {
            writer: Writer<'a>,
            result: std::fmt::Result,
            run_id: Option<String>,
            other_fields: Vec<(String, String)>,
        }

        impl<'a> Visit for FieldVisitor<'a> {
            fn record_str(&mut self, field: &Field, value: &str) {
                if field.name() == "agnt5.run.id" {
                    self.run_id = Some(value.to_string());
                } else {
                    self.other_fields
                        .push((field.name().to_string(), value.to_string()));
                }
            }

            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                let formatted = format!("{:?}", value);
                if field.name() == "agnt5.run.id" {
                    self.run_id = Some(formatted);
                } else {
                    self.other_fields
                        .push((field.name().to_string(), formatted));
                }
            }
        }

        let mut visitor = FieldVisitor {
            writer,
            result: Ok(()),
            run_id: None,
            other_fields: Vec::new(),
        };

        fields.record(&mut visitor);

        // Write agnt5.run.id first if present
        if let Some(run_id) = visitor.run_id {
            write!(visitor.writer, "agnt5.run.id={} ", run_id)?;
        }

        // Write other fields
        for (name, value) in visitor.other_fields {
            if !name.is_empty() {
                write!(visitor.writer, "{}={} ", name, value)?;
            }
        }

        visitor.result
    }
}

/// Initialize OpenTelemetry with OTLP exporter and structured logging
pub fn init_telemetry(service_name: &str, service_version: &str) -> Result<(), SdkError> {
    match TELEMETRY_INIT_RESULT.get_or_init(|| {
        init_telemetry_inner(service_name, service_version).map_err(|e| e.to_string())
    }) {
        Ok(()) => Ok(()),
        Err(e) => Err(SdkError::Other(anyhow::anyhow!(e.clone()))),
    }
}

#[cfg(test)]
fn otlp_endpoint(env: impl Fn(&str) -> Option<String>) -> Option<String> {
    otlp_export(env).ok()
}

/// Why telemetry is not exported.
#[derive(Debug, PartialEq, Eq)]
enum ExportOff {
    NoEndpoint,
    Disabled,
}

impl ExportOff {
    /// Logged once at startup, so a self-hosted user can see why their
    /// telemetry does not arrive.
    fn notice(&self) -> &'static str {
        match self {
            ExportOff::NoEndpoint => {
                "OTLP export is off: OTEL_EXPORTER_OTLP_ENDPOINT is not set, so logs, traces and \
                 metrics stay in this process. Set it to your collector's URL to export them."
            }
            ExportOff::Disabled => "OTLP export is off: OTEL_SDK_DISABLED is true.",
        }
    }
}

/// The OTLP collector to export logs, traces and metrics to, or why there is none.
///
/// Telemetry carries prompts, tool arguments and application logs, so it
/// leaves the worker only when `OTEL_EXPORTER_OTLP_ENDPOINT` names a collector.
/// Workers that AGNT5 runs, and `agnt5 dev`, always set it. The standard
/// `OTEL_SDK_DISABLED=true` turns export off even when an endpoint is set.
fn otlp_export(env: impl Fn(&str) -> Option<String>) -> Result<String, ExportOff> {
    let disabled =
        env("OTEL_SDK_DISABLED").is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));
    if disabled {
        return Err(ExportOff::Disabled);
    }
    env("OTEL_EXPORTER_OTLP_ENDPOINT")
        .map(|endpoint| endpoint.trim().to_string())
        .filter(|endpoint| !endpoint.is_empty())
        .ok_or(ExportOff::NoEndpoint)
}

struct OtlpExporters {
    span: SpanExporter,
    log: LogExporter,
    metric: MetricExporter,
}

fn build_otlp_exporters(otel_endpoint: &str) -> Result<OtlpExporters, SdkError> {
    // The exporter's channel does not turn TLS on by itself for an https URL;
    // without a TLS config it would send plaintext gRPC to it.
    let tls = otel_endpoint
        .get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
        .then(|| ClientTlsConfig::new().with_webpki_roots());
    otlp_exporters(otel_endpoint, tls, TelemetryAuth::new(otel_endpoint))
}

fn otlp_exporters(
    otel_endpoint: &str,
    tls: Option<ClientTlsConfig>,
    auth: TelemetryAuth,
) -> Result<OtlpExporters, SdkError> {
    use opentelemetry_otlp::WithTonicConfig;

    let mut span = SpanExporter::builder()
        .with_tonic()
        .with_interceptor(auth.clone())
        .with_endpoint(otel_endpoint);
    let mut log = LogExporter::builder()
        .with_tonic()
        .with_interceptor(auth.clone())
        .with_endpoint(otel_endpoint);
    let mut metric = MetricExporter::builder()
        .with_tonic()
        .with_interceptor(auth)
        .with_endpoint(otel_endpoint);
    if let Some(tls) = tls {
        span = span.with_tls_config(tls.clone());
        log = log.with_tls_config(tls.clone());
        metric = metric.with_tls_config(tls);
    }

    let span = span.build().map_err(|e| {
        SdkError::Other(anyhow::anyhow!(
            "Failed to create OTLP trace exporter: {}",
            e
        ))
    })?;
    let log = log.build().map_err(|e| {
        SdkError::Other(anyhow::anyhow!("Failed to create OTLP log exporter: {}", e))
    })?;
    let metric = metric.build().map_err(|e| {
        SdkError::Other(anyhow::anyhow!(
            "Failed to create OTLP metric exporter: {}",
            e
        ))
    })?;
    Ok(OtlpExporters { span, log, metric })
}

fn init_telemetry_inner(service_name: &str, service_version: &str) -> Result<(), SdkError> {
    let export = otlp_export(|name| std::env::var(name).ok());
    let otel_endpoint = export.as_ref().ok().cloned();

    tracing::debug!(
        "Initializing OpenTelemetry: endpoint={:?}, service={}",
        otel_endpoint,
        service_name
    );

    // Extract identity scopes from environment variables.
    // These are set by the control plane when deploying workers.
    //   - AGNT5_PROJECT_ID    : execution / routing scope
    //   - AGNT5_WORKSPACE_ID  : auth scope
    //   - AGNT5_DEPLOYMENT_ID : env / version scope
    //   - AGNT5_TENANT_ID     : optional default sub-tenant (customer-of-
    //     customer). Most workers don't set this — sub-tenant arrives per
    //     request via dispatch metadata.
    let deployment_id = std::env::var("AGNT5_DEPLOYMENT_ID").ok();
    let project_id = std::env::var("AGNT5_PROJECT_ID").ok();
    let workspace_id = std::env::var("AGNT5_WORKSPACE_ID").ok();
    let tenant_id = std::env::var("AGNT5_TENANT_ID").ok();
    let agnt5_environment = std::env::var("AGNT5_ENV").ok();
    let agnt5_user_id = std::env::var("AGNT5_USER_ID").ok();

    // Store globally for use in span/metric/log creation
    let _ = TENANT_ID.set(tenant_id.clone());
    let _ = PROJECT_ID.set(project_id.clone());
    let _ = DEPLOYMENT_ID.set(deployment_id.clone());
    let _ = WORKSPACE_ID.set(workspace_id.clone());
    let _ = AGNT5_ENVIRONMENT.set(agnt5_environment.clone());
    let _ = AGNT5_USER_ID.set(agnt5_user_id.clone());

    // Create resource attributes
    let mut resource_attributes = vec![KeyValue::new(
        "service.version",
        service_version.to_string(),
    )];

    if let Some(ref project_id) = project_id {
        resource_attributes.push(KeyValue::new("agnt5.project.id", project_id.clone()));
    }
    if let Some(ref workspace_id) = workspace_id {
        resource_attributes.push(KeyValue::new("agnt5.workspace.id", workspace_id.clone()));
    }
    if let Some(ref deployment_id) = deployment_id {
        resource_attributes.push(KeyValue::new("agnt5.deployment.id", deployment_id.clone()));
    }
    if let Some(ref environment) = agnt5_environment {
        resource_attributes.push(KeyValue::new("agnt5.environment", environment.clone()));
    }
    if let Some(ref user_id) = agnt5_user_id {
        resource_attributes.push(KeyValue::new("agnt5.user", user_id.clone()));
    }

    resource_attributes.push(KeyValue::new(
        "service.namespace",
        PLATFORM_SERVICE_NAMESPACE,
    ));
    resource_attributes.push(KeyValue::new("agnt5.app_name", service_name.to_string()));

    if let Ok(worker_id) = std::env::var("AGNT5_WORKER_ID") {
        if !worker_id.is_empty() {
            resource_attributes.push(KeyValue::new("agnt5.worker.id", worker_id.clone()));
            resource_attributes.push(KeyValue::new("service.instance.id", worker_id));
        }
    }

    // Create resource with service information and deployment/tenant IDs
    let resource = Resource::builder()
        .with_service_name(PLATFORM_WORKER_SERVICE_NAME.to_string())
        .with_attributes(resource_attributes)
        .build();

    // With no collector configured, providers are still installed so spans keep
    // their trace context and propagation works, but nothing is exported.
    let exporters = otel_endpoint
        .as_deref()
        .map(build_otlp_exporters)
        .transpose()?;

    let mut trace_provider_builder = SdkTracerProvider::builder().with_resource(resource.clone());
    let mut log_provider_builder = SdkLoggerProvider::builder().with_resource(resource.clone());
    let mut meter_provider_builder = SdkMeterProvider::builder().with_resource(resource);
    let log_export_enabled = exporters.is_some();
    if let Some(exporters) = exporters {
        // Wrap trace exporter with filtering to remove h2 spans
        trace_provider_builder = trace_provider_builder.with_batch_exporter(
            crate::span_filter::FilteringSpanExporter::new(exporters.span),
        );
        log_provider_builder = log_provider_builder.with_batch_exporter(exporters.log);
        meter_provider_builder = meter_provider_builder.with_periodic_exporter(exporters.metric);
    }

    // NOTE: Real-time SSE streaming events go through the unified JournalEventQueue.
    // The flush task routes SSE-only events via EventStream and boundary events via
    // WriteJournalEventsBatch — both directly to EE, bypassing the dispatch stream.

    let trace_provider = trace_provider_builder.build();
    let log_provider = log_provider_builder.build();
    let meter_provider = meter_provider_builder.build();

    // Set as global meter provider
    global::set_meter_provider(meter_provider);

    // Get tracer from provider before setting as global
    let tracer = trace_provider.tracer("agnt5-sdk-core");

    // Set as global tracer provider
    global::set_tracer_provider(trace_provider);

    // Set up composite propagation for both trace context and baggage
    let trace_propagator = TraceContextPropagator::new();
    let baggage_propagator = BaggagePropagator::new();

    // Create composite propagator that handles both trace context and baggage
    let composite_propagator = TextMapCompositePropagator::new(vec![
        Box::new(trace_propagator) as Box<dyn TextMapPropagator + Send + Sync>,
        Box::new(baggage_propagator) as Box<dyn TextMapPropagator + Send + Sync>,
    ]);

    global::set_text_map_propagator(composite_propagator);

    // Set up tracing subscriber with OpenTelemetry layers. Only the SDK's own
    // `tracing` spans become OpenTelemetry spans; see `span_export_filter`.
    let telemetry_layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(span_export_filter(
            std::env::var("AGNT5_OTEL_SPAN_FILTER").ok(),
        ));

    // Set up the OpenTelemetry logs appender only when logs are exported, so
    // trace-level application logs are not recorded for nowhere.
    let log_appender = log_export_enabled.then(|| {
        opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&log_provider)
    });

    // Check AGNT5_DEBUG for debug mode
    let debug_enabled = std::env::var("AGNT5_DEBUG")
        .map(|v| v == "1" || v.to_lowercase() == "true")
        .unwrap_or(false);

    // Console filter: controlled by RUST_LOG / AGNT5_DEBUG, keeps output clean in production.
    // opentelemetry*=warn surfaces OTLP exporter failures (unreachable collector, TLS
    // errors, etc.) that the SDK would otherwise swallow silently.
    let console_directive = std::env::var("RUST_LOG").unwrap_or_else(|_| {
        if debug_enabled {
            "agnt5=debug,agnt5_sdk_python=debug,h2=error,hyper=error,tonic=warn,tower=warn,opentelemetry=warn,opentelemetry_sdk=warn,opentelemetry_otlp=warn".to_string()
        } else {
            "agnt5=warn,agnt5_sdk_python=warn,h2=error,hyper=error,tonic=error,tower=error,opentelemetry=warn,opentelemetry_sdk=warn,opentelemetry_otlp=warn".to_string()
        }
    });
    let mut console_filter = EnvFilter::new(&console_directive);
    if std::env::var("AGNT5_CORE_METRICS_LOGS").is_ok_and(|value| value == "1") {
        // Keep correlation logs opt-in without changing the application's or
        // launcher's RUST_LOG filters (uv also interprets that variable).
        console_filter = console_filter.add_directive(
            "agnt5.core_metrics=info"
                .parse()
                .expect("static core metric log directive"),
        );
    }

    // OTLP filter: user application logs (agnt5_sdk_python, agnt5_sdk_typescript) always
    // exported at all levels, so the control plane can query them by log_source="application" + run_id.
    // Platform-internal logs stay at warn. Override with AGNT5_OTEL_LOG_FILTER.
    // Note: opentelemetry* is excluded here to avoid feedback loops (export failures
    // being logged to the exporter that's failing).
    let otel_directive = std::env::var("AGNT5_OTEL_LOG_FILTER").unwrap_or_else(|_| {
        if debug_enabled {
            "agnt5=debug,agnt5_sdk_python=trace,agnt5_sdk_typescript=trace,h2=error,hyper=error,tonic=warn,tower=warn,opentelemetry=off,opentelemetry_sdk=off,opentelemetry_otlp=off".to_string()
        } else {
            "agnt5=warn,agnt5_sdk_python=trace,agnt5_sdk_typescript=trace,h2=error,hyper=error,tonic=error,tower=error,opentelemetry=off,opentelemetry_sdk=off,opentelemetry_otlp=off".to_string()
        }
    });
    let otel_filter = EnvFilter::new(&otel_directive);

    // Create custom fmt layer with clean output (no file paths or line numbers).
    //
    // Gate ANSI on TTY + NO_COLOR so worker logs stay parseable when stdout is
    // captured — e.g. by `agnt5 dev`, Claude Code, Codex, or CI. Without this
    // guard, tracing-subscriber unconditionally colors its output (dim
    // timestamp, colored level) and every log line leaks bytes like
    // `\x1b[2m...\x1b[33m WARN\x1b[0m` into the captured stream.
    use std::io::IsTerminal;
    let use_ansi = std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none();

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_ansi(use_ansi)
        .with_target(false)
        .with_thread_ids(false)
        .with_thread_names(false)
        .with_file(false)
        .with_line_number(false)
        .fmt_fields(RunFieldFormatter)
        .with_filter(console_filter);

    let subscriber = Registry::default()
        .with(telemetry_layer)
        .with(log_appender.map(|layer| layer.with_filter(otel_filter))) // OTLP logs: all user levels, platform at warn
        .with(fmt_layer); // Filtered console output

    // Set as global default subscriber
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| SdkError::Other(anyhow::anyhow!("Failed to set tracing subscriber: {}", e)))?;

    // Initialize LogTracer to bridge log crate to tracing
    // This allows log::info!() calls to be forwarded to tracing (and thus OpenTelemetry)
    let _ = tracing_log::LogTracer::init();

    // Now that the subscriber exists, say once why nothing is exported. An
    // unset endpoint is a warning because the console shows only warnings by
    // default, and a self-hosted user who lost their telemetry needs to see it;
    // turning export off on purpose is only informational.
    match export {
        Err(ExportOff::NoEndpoint) => tracing::warn!("{}", ExportOff::NoEndpoint.notice()),
        Err(ExportOff::Disabled) => tracing::info!("{}", ExportOff::Disabled.notice()),
        Ok(_) => {}
    }
    Ok(())
}

/// Which `tracing` spans the OpenTelemetry layer turns into exported spans,
/// as an `EnvFilter` directive.
///
/// h2, hyper, tonic and tower open trace-level spans for every frame and poll
/// on the worker's gRPC connections, including the OTLP exporter's own. They
/// used to become OpenTelemetry spans and were dropped only at export time, so
/// a few runs filled the batch processor's 2048-span queue with them, and the
/// run spans ending after them were dropped whenever export fell behind.
/// Keeping them out of the layer leaves the queue to the spans worth sending.
const DEFAULT_SPAN_EXPORT_DIRECTIVE: &str = "off,agnt5=trace";

/// The filter for the OpenTelemetry span layer. `AGNT5_OTEL_SPAN_FILTER`
/// replaces the default directive, for example to look at transport spans
/// while debugging.
fn span_export_filter(directive: Option<String>) -> EnvFilter {
    EnvFilter::new(directive.unwrap_or_else(|| DEFAULT_SPAN_EXPORT_DIRECTIVE.to_string()))
}

/// Extract trace context and baggage from runtime message metadata
pub fn extract_context_from_runtime_message(metadata: &HashMap<String, String>) -> Context {
    // Wrap HashMap in our Extractor implementation
    let extractor = HashMapExtractor(metadata);

    // Extract trace context first
    let trace_propagator = TraceContextPropagator::new();
    let ctx = trace_propagator.extract(&extractor);

    // Check if we extracted valid trace context and log warning if not
    use opentelemetry::trace::TraceContextExt;
    let span = ctx.span();
    let span_context = span.span_context();
    if !span_context.is_valid() {
        tracing::warn!(
            "⚠️  Failed to extract valid trace context from metadata - will create new root trace"
        );
    }

    // Then extract baggage using the trace context
    let baggage_propagator = BaggagePropagator::new();
    let final_ctx = baggage_propagator.extract_with_context(&ctx, &extractor);

    final_ctx
}

/// Create a span for function execution with proper parent context
pub fn create_function_span(
    function_name: &str,
    service_name: &str,
    worker_id: &str,
    run_id: &str,
    parent_context: Option<Context>,
    metadata: Option<&HashMap<String, String>>,
) -> BoxedSpan {
    // Default to "function" for backwards compatibility
    create_component_span(
        function_name,
        "function",
        service_name,
        worker_id,
        run_id,
        parent_context,
        metadata,
    )
}

/// Create a span for any component type (function, workflow, agent, tool, entity)
pub fn create_component_span(
    component_name: &str,
    component_type: &str,
    service_name: &str,
    worker_id: &str,
    run_id: &str,
    parent_context: Option<Context>,
    metadata: Option<&HashMap<String, String>>,
) -> BoxedSpan {
    let tracer = global::tracer("agnt5-sdk-core");

    let mut attributes = vec![
        KeyValue::new("component.name", component_name.to_string()),
        KeyValue::new("component.type", component_type.to_string()),
        KeyValue::new("service.name", PLATFORM_WORKER_SERVICE_NAME),
        KeyValue::new("service.namespace", PLATFORM_SERVICE_NAMESPACE),
        KeyValue::new("agnt5.app_name", service_name.to_string()),
        KeyValue::new("agnt5.worker.id", worker_id.to_string()),
        KeyValue::new("service.instance.id", worker_id.to_string()),
        KeyValue::new("agnt5.run.id", run_id.to_string()),
    ];

    if let Some(pid) = get_project_id() {
        attributes.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attributes.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attributes.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }

    // Extract baggage items as span attributes if parent context exists
    if let Some(ref ctx) = parent_context {
        let baggage = ctx.baggage();
        for (key, (value, _metadata)) in baggage.iter() {
            // Add baggage items with "baggage." prefix to distinguish them
            let attr_key = format!("baggage.{}", key);
            attributes.push(KeyValue::new(attr_key.clone(), value.to_string()));
        }
    }

    if let Some(meta) = metadata {
        // Pass through all metadata as span attributes
        // This allows Python code to set custom attributes like input.data, output.data, etc.
        for (key, value) in meta.iter() {
            // Map known keys to their canonical names
            let attr_key = match key.as_str() {
                // `metadata["tenant_id"]` carries the customer-facing
                // sub-tenant. Project identity uses `metadata["project_id"]`.
                "tenant_id" => "tenant.id".to_string(),
                "customer_tenant_id" => "tenant.id".to_string(),
                "project_id" => "agnt5.project.id".to_string(),
                "workspace_id" => "agnt5.workspace.id".to_string(),
                "deployment_id" => "agnt5.deployment.id".to_string(),
                "run_id" => "agnt5.run.id".to_string(),
                "step_name" => "function.step_name".to_string(),
                "attempt" | "attempt_number" | "step_attempt" => {
                    // Try to parse as integer for step_attempt
                    if let Ok(parsed) = value.parse::<i64>() {
                        attributes.push(KeyValue::new("function.step_attempt", parsed));
                        continue;
                    }
                    "function.step_attempt".to_string()
                }
                "user_id" => "user.id".to_string(),
                "request_id" => "request.id".to_string(),
                // Pass through all other keys as-is (e.g., input.data, output.data, agent.name, tool.name)
                other => other.to_string(),
            };
            attributes.push(KeyValue::new(attr_key, value.clone()));
        }
    }

    let span_builder = tracer
        .span_builder(format!("{}.{}", component_type, component_name))
        .with_kind(SpanKind::Server)
        .with_attributes(attributes);

    // Set parent context if provided
    let span = if let Some(parent_ctx) = parent_context {
        span_builder.start_with_context(&tracer, &parent_ctx)
    } else {
        span_builder.start(&tracer)
    };

    span
}

/// Record span success
pub fn record_span_success(span: &mut BoxedSpan, output_size: usize) {
    span.set_attribute(KeyValue::new("function.status", "success"));
    span.set_attribute(KeyValue::new("function.output_size", output_size as i64));
    span.set_status(Status::Ok);
}

/// Record span error
pub fn record_span_error(span: &mut BoxedSpan, error_msg: &str) {
    span.set_attribute(KeyValue::new("function.status", "error"));
    span.set_attribute(KeyValue::new("function.error", error_msg.to_string()));
    span.set_status(Status::error(error_msg.to_string()));
}

/// Create a span for tool execution following OpenTelemetry Gen AI semantic conventions
///
/// Per the spec, tool execution spans should use:
/// - Span name: `execute_tool {tool_name}`
/// - gen_ai.operation.name: "execute_tool"
/// - gen_ai.tool.name: The tool name
/// - gen_ai.tool.call.id: Unique identifier for this tool call (optional)
/// - gen_ai.tool.description: Tool description (optional)
pub fn create_tool_execution_span(
    tool_name: &str,
    tool_call_id: Option<&str>,
    tool_description: Option<&str>,
    arguments: Option<&str>,
) -> BoxedSpan {
    let tracer = global::tracer("agnt5-sdk-core");

    // Span name format: "execute_tool {tool_name}" per OpenTelemetry spec
    let span_name = format!("execute_tool {}", tool_name);

    let mut attributes = vec![
        // Required attributes per OpenTelemetry Gen AI conventions
        KeyValue::new("gen_ai.operation.name", "execute_tool"),
        KeyValue::new("gen_ai.tool.name", tool_name.to_string()),
    ];

    if let Some(pid) = get_project_id() {
        attributes.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attributes.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attributes.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }

    // Optional attributes
    if let Some(call_id) = tool_call_id {
        attributes.push(KeyValue::new("gen_ai.tool.call.id", call_id.to_string()));
    }

    if let Some(description) = tool_description {
        attributes.push(KeyValue::new(
            "gen_ai.tool.description",
            description.to_string(),
        ));
    }

    // Capture tool arguments if provided (typically JSON string)
    if let Some(args) = arguments {
        attributes.push(tool_arguments_attribute(args));
    }

    // Tool execution is INTERNAL span kind (not CLIENT)
    let span = tracer
        .span_builder(span_name)
        .with_kind(SpanKind::Internal)
        .with_attributes(attributes)
        .start(&tracer);

    span
}

/// The start of `text`, at most `max_bytes` long. The limit can fall inside a
/// character that takes several bytes, and slicing there panics, so the cut
/// moves back to the start of that character.
#[expect(
    clippy::string_slice,
    reason = "the loop stops on a character boundary"
)]
pub(crate) fn truncate_to_bytes(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// `text` cut to `max_bytes` for a span attribute, saying how much was removed.
pub(crate) fn truncate_for_span(text: &str, max_bytes: usize) -> String {
    let kept = truncate_to_bytes(text, max_bytes);
    match text.len() - kept.len() {
        0 => text.to_string(),
        removed => format!("{kept}... [truncated {removed} bytes]"),
    }
}

fn tool_arguments_attribute(args: &str) -> KeyValue {
    KeyValue::new("gen_ai.tool.arguments", truncate_for_span(args, 2000))
}

/// Record tool execution success with result
pub fn record_tool_success(span: &mut BoxedSpan, result: Option<&str>) {
    span.set_attribute(KeyValue::new("gen_ai.tool.status", "success"));

    if let Some(res) = result {
        span.set_attribute(KeyValue::new(
            "gen_ai.tool.result",
            truncate_for_span(res, 5000),
        ));
    }

    span.set_status(Status::Ok);
}

/// Record tool execution error
pub fn record_tool_error(span: &mut BoxedSpan, error_msg: &str) {
    span.set_attribute(KeyValue::new("gen_ai.tool.status", "error"));
    span.set_attribute(KeyValue::new("gen_ai.tool.error", error_msg.to_string()));
    span.set_status(Status::error(error_msg.to_string()));
}

/// Create a span for sandbox execution
pub fn create_sandbox_span(operation: &str, backend: &str, language: Option<&str>) -> BoxedSpan {
    let tracer = global::tracer("agnt5-sdk-core");
    let span_name = format!("sandbox.{}", operation);

    let mut attributes = vec![
        KeyValue::new("sandbox.operation", operation.to_string()),
        KeyValue::new("sandbox.backend", backend.to_string()),
    ];

    if let Some(lang) = language {
        attributes.push(KeyValue::new("sandbox.language", lang.to_string()));
    }

    if let Some(pid) = get_project_id() {
        attributes.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attributes.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attributes.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }

    // Sandbox execution is INTERNAL for wasm, CLIENT for remote
    let kind = if backend == "remote" {
        SpanKind::Client
    } else {
        SpanKind::Internal
    };

    tracer
        .span_builder(span_name)
        .with_kind(kind)
        .with_attributes(attributes)
        .start(&tracer)
}

/// Record sandbox execution success
pub fn record_sandbox_success(span: &mut BoxedSpan, exit_code: i32, execution_time_ms: u64) {
    span.set_attribute(KeyValue::new("sandbox.exit_code", exit_code as i64));
    span.set_attribute(KeyValue::new(
        "sandbox.execution_time_ms",
        execution_time_ms as i64,
    ));
    span.set_status(Status::Ok);
}

/// Record sandbox execution error
pub fn record_sandbox_error(span: &mut BoxedSpan, error_msg: &str) {
    span.set_attribute(KeyValue::new("sandbox.error", error_msg.to_string()));
    span.set_status(Status::error(error_msg.to_string()));
}

/// End a span (helper function since Span trait may not be accessible)
pub fn end_span(mut span: BoxedSpan) {
    span.end();
}

/// Shutdown telemetry gracefully with timeout protection
///
/// This function shuts down telemetry and uses a 5-second timeout to prevent hanging forever.
/// Note: In OpenTelemetry 0.30+, global::shutdown_tracer_provider() was removed,
/// so this primarily serves as a clean shutdown point.
pub fn shutdown_telemetry() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    tracing::info!("Shutting down telemetry");

    // Create a channel for timeout handling
    let (tx, rx) = mpsc::channel();

    // Spawn shutdown in a separate thread to enforce timeout
    thread::spawn(move || {
        // Note: In OpenTelemetry 0.30+, global::shutdown_tracer_provider() was removed.
        // The batch span processor handles flushing automatically.

        // Signal completion
        let _ = tx.send(());
    });

    // Wait for shutdown with timeout
    match rx.recv_timeout(Duration::from_secs(5)) {
        Ok(_) => {
            tracing::info!("Telemetry shutdown completed successfully");
        }
        Err(_) => {
            eprintln!("Warning: Telemetry shutdown timed out after 5 seconds");
            eprintln!("         Some telemetry data may not have been exported");
        }
    }
}

// =============================================================================
// Metrics
// =============================================================================

/// Static counter for execution requests received by the worker
static EXECUTION_REQUESTS_COUNTER: OnceLock<Counter<u64>> = OnceLock::new();

/// Initialize the execution requests counter
/// This should be called after init_telemetry()
fn get_execution_requests_counter() -> &'static Counter<u64> {
    EXECUTION_REQUESTS_COUNTER.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .u64_counter("agnt5.worker.execution_requests")
            .with_description("Number of execution requests received by the worker")
            .with_unit("requests")
            .build()
    })
}

/// Record an execution request received by the worker
///
/// This increments the execution_requests counter with the given attributes.
/// Call this when a worker receives a new execution request (function, workflow, agent, etc.)
pub fn record_execution_request(component_name: &str, component_type: &str) {
    let counter = get_execution_requests_counter();
    let mut attrs = vec![
        KeyValue::new("component.name", component_name.to_string()),
        KeyValue::new("component.type", component_type.to_string()),
    ];

    if let Some(pid) = get_project_id() {
        attrs.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attrs.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attrs.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }

    counter.add(1, &attrs);
}

/// Record an execution request with additional attributes
pub fn record_execution_request_with_attrs(
    component_name: &str,
    component_type: &str,
    additional_attrs: &[KeyValue],
) {
    let counter = get_execution_requests_counter();
    let mut attrs = vec![
        KeyValue::new("component.name", component_name.to_string()),
        KeyValue::new("component.type", component_type.to_string()),
    ];

    if let Some(pid) = get_project_id() {
        attrs.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attrs.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attrs.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }

    attrs.extend_from_slice(additional_attrs);
    counter.add(1, &attrs);
}

/// Gauge for worker process memory snapshots.
static WORKER_MEMORY_BYTES_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();

/// Gauges for the current pull-slot lifecycle. These split the existing
/// aggregate active-slot signal into bounded worker-local phases so a saturated
/// worker can distinguish language-scheduler backlog from user-code execution
/// and terminal persistence.
static WORKER_CLAIMED_NOT_STARTED_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_EXECUTING_SLOTS_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_TERMINALIZING_SLOTS_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_CLAIM_TO_START_HISTOGRAM: OnceLock<Histogram<f64>> = OnceLock::new();
static WORKER_SLOT_RESIDENCY_HISTOGRAM: OnceLock<Histogram<f64>> = OnceLock::new();

fn get_worker_memory_bytes_gauge() -> &'static Gauge<u64> {
    WORKER_MEMORY_BYTES_GAUGE.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .u64_gauge("agnt5.worker.memory.bytes")
            .with_description(
                "Worker process memory snapshot by language, phase, component, and memory kind",
            )
            .with_unit("By")
            .build()
    })
}

fn worker_slot_attrs(mode: &'static str) -> Vec<KeyValue> {
    let mut attrs = vec![KeyValue::new("worker.mode", mode)];
    if let Some(pid) = get_project_id() {
        attrs.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attrs.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attrs.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }
    attrs
}

/// Record the current pull-slot phase counts.
///
/// Run IDs are intentionally excluded so these gauges retain bounded
/// cardinality under sustained load.
pub fn record_worker_slot_phases(
    mode: &'static str,
    claimed_not_started: u64,
    executing: u64,
    terminalizing: u64,
) {
    let meter = global::meter("agnt5-sdk-core");
    let claimed = WORKER_CLAIMED_NOT_STARTED_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.slots.claimed_not_started")
            .with_description(
                "Pull jobs claimed by the worker but not yet started by the language runtime",
            )
            .with_unit("slots")
            .build()
    });
    let executing_gauge = WORKER_EXECUTING_SLOTS_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.slots.executing")
            .with_description("Worker slots currently executing language handler code")
            .with_unit("slots")
            .build()
    });
    let terminalizing_gauge = WORKER_TERMINALIZING_SLOTS_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.slots.terminalizing")
            .with_description(
                "Worker slots waiting for terminal event flush or completion acknowledgement",
            )
            .with_unit("slots")
            .build()
    });
    let attrs = worker_slot_attrs(mode);
    claimed.record(claimed_not_started, &attrs);
    executing_gauge.record(executing, &attrs);
    terminalizing_gauge.record(terminalizing, &attrs);
}

/// Gauges for pull-slot growth: the event-loop lag the binding reports, what
/// it says, and the slot limit it allows.
static WORKER_RUNTIME_LAG_GAUGE: OnceLock<Gauge<f64>> = OnceLock::new();
static WORKER_RUNTIME_LAG_STATE_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_SLOT_LIMIT_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_SLOT_BASE_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_SLOT_CEILING_GAUGE: OnceLock<Gauge<u64>> = OnceLock::new();
static WORKER_SLOT_LIMIT_CHANGES_COUNTER: OnceLock<Counter<u64>> = OnceLock::new();

/// The pull-slot numbers the capacity reporter records on each tick.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WorkerSlotLimits {
    pub(crate) limit: u64,
    pub(crate) base: u64,
    pub(crate) ceiling: u64,
}

/// One series per lag state: 1 for the state the worker is in, 0 for the
/// others, so a dashboard sees a 0 for the states the worker left.
fn runtime_lag_state_series(
    state: crate::slot_limit::LagState,
) -> [(&'static str, u64); crate::slot_limit::LagState::ALL.len()] {
    crate::slot_limit::LagState::ALL
        .map(|candidate| (candidate.as_str(), u64::from(candidate == state)))
}

fn worker_attrs(worker_id: &str) -> Vec<KeyValue> {
    let mut attrs = worker_slot_attrs("pull");
    attrs.push(KeyValue::new("agnt5.worker.id", worker_id.to_string()));
    attrs
}

/// Record the event-loop lag behind pull-slot growth and the slot bounds it
/// moves between, labelled with the worker so a pod that stays at its base
/// can be told apart from one whose binding never reports.
pub(crate) fn record_worker_runtime_lag(
    worker_id: &str,
    average_ms: Option<f64>,
    state: crate::slot_limit::LagState,
    slots: WorkerSlotLimits,
) {
    let meter = global::meter("agnt5-sdk-core");
    let lag = WORKER_RUNTIME_LAG_GAUGE.get_or_init(|| {
        meter
            .f64_gauge("agnt5.worker.runtime_lag.average")
            .with_description("Weighted average of the event-loop lag the language binding reports")
            .with_unit("ms")
            .build()
    });
    let state_gauge = WORKER_RUNTIME_LAG_STATE_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.runtime_lag.state")
            .with_description(
                "1 for the state the event-loop lag reports put the worker in, 0 for the others",
            )
            .build()
    });
    let limit = WORKER_SLOT_LIMIT_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.slots.limit")
            .with_description("Pull slots the worker may run right now")
            .with_unit("slots")
            .build()
    });
    let base = WORKER_SLOT_BASE_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.slots.base")
            .with_description("Pull slots the worker runs before it grows, and drops back to")
            .with_unit("slots")
            .build()
    });
    let ceiling = WORKER_SLOT_CEILING_GAUGE.get_or_init(|| {
        meter
            .u64_gauge("agnt5.worker.slots.ceiling")
            .with_description("The most pull slots the worker may grow to")
            .with_unit("slots")
            .build()
    });
    let attrs = worker_attrs(worker_id);
    if let Some(average_ms) = average_ms {
        lag.record(average_ms, &attrs);
    }
    limit.record(slots.limit, &attrs);
    base.record(slots.base, &attrs);
    ceiling.record(slots.ceiling, &attrs);
    for (label, value) in runtime_lag_state_series(state) {
        let mut state_attrs = attrs.clone();
        state_attrs.push(KeyValue::new("state", label));
        state_gauge.record(value, &state_attrs);
    }
}

/// Count a change of the pull-slot limit. `reason` is `keeping_up`, `idle`,
/// `lagging`, `stale` or `reconfigured`; the last three return to the base.
pub(crate) fn record_worker_slot_limit_change(worker_id: &str, reason: &'static str) {
    let counter = WORKER_SLOT_LIMIT_CHANGES_COUNTER.get_or_init(|| {
        global::meter("agnt5-sdk-core")
            .u64_counter("agnt5.worker.slots.limit_changes")
            .with_description("Changes of the pull-slot limit, by reason")
            .build()
    });
    let mut attrs = worker_attrs(worker_id);
    attrs.push(KeyValue::new("reason", reason));
    counter.add(1, &attrs);
}

/// Record how long a claimed pull job waited for the language runtime to begin
/// processing it.
pub fn record_worker_claim_to_start(mode: &'static str, duration_secs: f64) {
    let histogram = WORKER_CLAIM_TO_START_HISTOGRAM.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .f64_histogram("agnt5.worker.slot.claim_to_start.duration.seconds")
            .with_description("Time from pull-job claim to language runtime execution start")
            .with_unit("s")
            .with_boundaries(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ])
            .build()
    });
    histogram.record(duration_secs, &worker_slot_attrs(mode));
}

/// Record the full time a pull job occupied a worker slot, including terminal
/// persistence and CompleteJob acknowledgement.
pub fn record_worker_slot_residency(mode: &'static str, duration_secs: f64) {
    let histogram = WORKER_SLOT_RESIDENCY_HISTOGRAM.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .f64_histogram("agnt5.worker.slot.residency.duration.seconds")
            .with_description("Time from pull-job claim until the worker slot is released")
            .with_unit("s")
            .with_boundaries(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
            ])
            .build()
    });
    histogram.record(duration_secs, &worker_slot_attrs(mode));
}

/// Record one worker process memory sample.
///
/// `kind` is a bounded memory source such as `rss`, `heap_used`, or
/// `cgroup_current`. Do not include run IDs here; memory metrics need stable
/// labels so they remain queryable during sustained load and leak hunts.
pub fn record_worker_memory_bytes(
    language: &str,
    phase: &str,
    component_name: &str,
    component_type: &str,
    kind: &str,
    value: u64,
) {
    let gauge = get_worker_memory_bytes_gauge();
    let mut attrs = vec![
        KeyValue::new("sdk.language", language.to_string()),
        KeyValue::new("worker.execution.phase", phase.to_string()),
        KeyValue::new("component.name", component_name.to_string()),
        KeyValue::new("component.type", component_type.to_string()),
        KeyValue::new("worker.memory.kind", kind.to_string()),
    ];

    if let Some(pid) = get_project_id() {
        attrs.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attrs.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attrs.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }

    gauge.record(value, &attrs);
}

/// Counter for bounded execution-lease renewal outcomes. Run and lease IDs
/// are intentionally excluded to keep metric cardinality stable.
static LEASE_RENEWAL_COUNTER: OnceLock<Counter<u64>> = OnceLock::new();

pub fn record_lease_renewal(mode: &'static str, outcome: &'static str) {
    let counter = LEASE_RENEWAL_COUNTER.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .u64_counter("agnt5.worker.lease_renewals")
            .with_description("Execution lease renewal attempts by mode and bounded outcome")
            .with_unit("attempts")
            .build()
    });
    counter.add(
        1,
        &[
            KeyValue::new("worker.mode", mode),
            KeyValue::new("outcome", outcome),
        ],
    );
}

// =============================================================================
// Reconnection Metrics
// =============================================================================

/// Histogram for time from disconnect to successful reconnect (client-perceived)
static RECONNECTION_DURATION_HISTOGRAM: OnceLock<Histogram<f64>> = OnceLock::new();

/// Counter for total reconnection attempts (success + failure)
static RECONNECTION_ATTEMPTS_COUNTER: OnceLock<Counter<u64>> = OnceLock::new();

/// Gauge for current connection state (0=disconnected, 1=connecting, 2=connected)
static CONNECTION_STATE_GAUGE: OnceLock<Gauge<i64>> = OnceLock::new();

fn get_reconnection_duration_histogram() -> &'static Histogram<f64> {
    RECONNECTION_DURATION_HISTOGRAM.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .f64_histogram("agnt5.worker.reconnection.duration.seconds")
            .with_description("Time from disconnect to successful reconnect")
            .with_unit("s")
            .with_boundaries(vec![
                0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
            ])
            .build()
    })
}

fn get_reconnection_attempts_counter() -> &'static Counter<u64> {
    RECONNECTION_ATTEMPTS_COUNTER.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .u64_counter("agnt5.worker.reconnection.attempts.total")
            .with_description("Total reconnection attempts")
            .with_unit("attempts")
            .build()
    })
}

fn get_connection_state_gauge() -> &'static Gauge<i64> {
    CONNECTION_STATE_GAUGE.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .i64_gauge("agnt5.worker.connection.state")
            .with_description(
                "Current connection state (0=disconnected, 1=connecting, 2=connected)",
            )
            .build()
    })
}

/// Build common attributes for reconnection metrics
fn reconnection_attrs() -> Vec<KeyValue> {
    let mut attrs = Vec::new();
    if let Some(pid) = get_project_id() {
        attrs.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attrs.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attrs.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }
    attrs
}

/// Record the duration of a successful reconnection
pub fn record_reconnection_duration(duration_secs: f64) {
    let histogram = get_reconnection_duration_histogram();
    histogram.record(duration_secs, &reconnection_attrs());
}

/// Record a reconnection attempt (success or failure)
pub fn record_reconnection_attempt(success: bool) {
    let counter = get_reconnection_attempts_counter();
    let mut attrs = reconnection_attrs();
    attrs.push(KeyValue::new("success", success));
    counter.add(1, &attrs);
}

/// Update the current connection state gauge
/// 0 = disconnected, 1 = connecting, 2 = connected
pub fn update_connection_state(state: i64) {
    let gauge = get_connection_state_gauge();
    gauge.record(state, &reconnection_attrs());
}

// =============================================================================
// Checkpoint Metrics
// =============================================================================

/// Histogram for checkpoint round-trip duration (worker → EE → DB → worker)
static CHECKPOINT_DURATION_HISTOGRAM: OnceLock<Histogram<f64>> = OnceLock::new();

/// Counter for checkpoint events emitted
static CHECKPOINT_TOTAL_COUNTER: OnceLock<Counter<u64>> = OnceLock::new();

fn get_checkpoint_duration_histogram() -> &'static Histogram<f64> {
    CHECKPOINT_DURATION_HISTOGRAM.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .f64_histogram("agnt5.worker.checkpoint.duration.seconds")
            .with_description(
                "Round-trip duration of checkpoint gRPC calls from worker to platform",
            )
            .with_unit("s")
            .with_boundaries(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            ])
            .build()
    })
}

fn get_checkpoint_total_counter() -> &'static Counter<u64> {
    CHECKPOINT_TOTAL_COUNTER.get_or_init(|| {
        let meter = global::meter("agnt5-sdk-core");
        meter
            .u64_counter("agnt5.worker.checkpoint.total")
            .with_description("Total checkpoint events emitted by the worker")
            .with_unit("events")
            .build()
    })
}

/// Record a checkpoint round-trip duration and increment counter
pub fn record_checkpoint(
    event_type: &str,
    duration_secs: f64,
    success: bool,
    experiment_id: Option<&str>,
) {
    let mut attrs = vec![
        KeyValue::new("checkpoint.type", event_type.to_string()),
        KeyValue::new("success", success),
    ];

    if let Some(pid) = get_project_id() {
        attrs.push(KeyValue::new("agnt5.project.id", pid.to_string()));
    }
    if let Some(wid) = get_workspace_id() {
        attrs.push(KeyValue::new("agnt5.workspace.id", wid.to_string()));
    }
    if let Some(did) = get_deployment_id() {
        attrs.push(KeyValue::new("agnt5.deployment.id", did.to_string()));
    }
    if let Some(eid) = experiment_id {
        attrs.push(KeyValue::new("experiment.id", eid.to_string()));
    }

    get_checkpoint_duration_histogram().record(duration_secs, &attrs);
    get_checkpoint_total_counter().add(1, &attrs);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs only as the child of the test below. The growth instruments are
    /// built once per process from the global meter provider, so the test
    /// needs a process whose provider is in memory from the start.
    #[test]
    fn slot_limit_metrics_child_records_what_dashboards_read() {
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        if std::env::var_os("AGNT5_TEST_SLOT_METRICS_CHILD").is_none() {
            return;
        }
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        global::set_meter_provider(provider.clone());

        record_worker_runtime_lag(
            "worker-7",
            Some(12.5),
            crate::slot_limit::LagState::Lagging,
            WorkerSlotLimits {
                limit: 20,
                base: 16,
                ceiling: 64,
            },
        );
        record_worker_slot_limit_change("worker-7", "stale");
        provider.force_flush().unwrap();

        let has = |attrs: Vec<&KeyValue>, key: &str, value: &str| {
            attrs
                .iter()
                .any(|kv| kv.key.as_str() == key && kv.value.as_str() == value)
        };
        let mut u64_gauges: HashMap<String, Vec<(u64, Vec<KeyValue>)>> = HashMap::new();
        let mut changes = Vec::new();
        let mut lag = None;
        for resource in exporter.get_finished_metrics().unwrap() {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    match metric.data() {
                        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
                            for point in gauge.data_points() {
                                u64_gauges
                                    .entry(metric.name().to_string())
                                    .or_default()
                                    .push((point.value(), point.attributes().cloned().collect()));
                            }
                        }
                        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                            for point in sum.data_points() {
                                changes.push((
                                    point.value(),
                                    point.attributes().cloned().collect::<Vec<_>>(),
                                ));
                            }
                        }
                        AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
                            lag = gauge.data_points().next().map(|point| point.value());
                        }
                        _ => {}
                    }
                }
            }
        }
        assert_eq!(lag, Some(12.5));
        for (name, value) in [
            ("agnt5.worker.slots.limit", 20),
            ("agnt5.worker.slots.base", 16),
            ("agnt5.worker.slots.ceiling", 64),
        ] {
            let points = &u64_gauges[name];
            assert_eq!(points.len(), 1, "{name}");
            assert_eq!(points[0].0, value, "{name}");
            assert!(
                has(points[0].1.iter().collect(), "agnt5.worker.id", "worker-7"),
                "{name}"
            );
        }
        // One series per state: 1 for the state the worker is in, 0 for the
        // rest.
        let mut states: Vec<(String, u64)> = u64_gauges["agnt5.worker.runtime_lag.state"]
            .iter()
            .map(|(value, attrs)| {
                let state = attrs
                    .iter()
                    .find(|kv| kv.key.as_str() == "state")
                    .unwrap()
                    .value
                    .as_str()
                    .to_string();
                (state, *value)
            })
            .collect();
        states.sort();
        assert_eq!(
            states,
            vec![
                ("keeping_up".to_string(), 0),
                ("lagging".to_string(), 1),
                ("never_reported".to_string(), 0),
                ("stale".to_string(), 0),
            ]
        );
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].0, 1);
        assert!(has(changes[0].1.iter().collect(), "reason", "stale"));
        assert!(has(
            changes[0].1.iter().collect(),
            "agnt5.worker.id",
            "worker-7"
        ));
    }

    #[test]
    fn slot_limit_metrics_carry_the_worker_bounds_and_one_hot_state() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "telemetry::tests::slot_limit_metrics_child_records_what_dashboards_read",
            ])
            .env("AGNT5_TEST_SLOT_METRICS_CHILD", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "child failed or ran no test:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn only_sdk_spans_reach_the_span_exporter() {
        use opentelemetry_sdk::trace::InMemorySpanExporter;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let layer = tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("test"))
            .with_filter(span_export_filter(None));
        let subscriber = Registry::default().with(layer);

        tracing::subscriber::with_default(subscriber, || {
            // What h2, hyper and tonic open for each frame and poll on a
            // worker connection.
            for _ in 0..3 {
                tracing::trace_span!(target: "h2::codec::framed_write", "FramedWrite::buffer")
                    .in_scope(|| {});
                tracing::trace_span!(target: "h2::proto::connection", "Connection").in_scope(|| {});
                tracing::trace_span!(target: "hyper_util::client::legacy", "connect")
                    .in_scope(|| {});
                tracing::debug_span!(target: "tonic::transport", "poll_ready").in_scope(|| {});
                tracing::debug_span!(target: "tower::buffer::worker", "worker").in_scope(|| {});
            }
            // The language bindings' execution spans.
            tracing::info_span!(target: "agnt5_sdk_python::worker", "python_component_execution")
                .in_scope(|| {
                    tracing::trace_span!(target: "h2::proto::streams", "pop_frame").in_scope(|| {});
                });
            tracing::info_span!(target: "agnt5_sdk_core::worker", "core_span").in_scope(|| {});
        });

        let mut names: Vec<String> = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .map(|span| span.name.to_string())
            .collect();
        names.sort();
        assert_eq!(names, vec!["core_span", "python_component_execution"]);
    }

    #[test]
    fn span_filter_can_be_overridden() {
        use opentelemetry_sdk::trace::InMemorySpanExporter;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let layer = tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("test"))
            .with_filter(span_export_filter(Some("h2=trace".to_string())));
        let subscriber = Registry::default().with(layer);

        tracing::subscriber::with_default(subscriber, || {
            tracing::trace_span!(target: "h2::proto::connection", "Connection").in_scope(|| {});
            tracing::info_span!(target: "agnt5_sdk_core::worker", "core_span").in_scope(|| {});
        });

        let names: Vec<String> = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .map(|span| span.name.to_string())
            .collect();
        assert_eq!(names, vec!["Connection"]);
    }

    fn env_of(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| vars.get(name).cloned()
    }

    #[test]
    fn no_exporter_without_a_configured_endpoint() {
        assert_eq!(otlp_endpoint(env_of(&[])), None);
        assert_eq!(
            otlp_endpoint(env_of(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "  ")])),
            None
        );
    }

    #[test]
    fn export_off_says_why() {
        assert_eq!(otlp_export(env_of(&[])), Err(ExportOff::NoEndpoint));
        assert_eq!(
            otlp_export(env_of(&[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4317"),
                ("OTEL_SDK_DISABLED", "true"),
            ])),
            Err(ExportOff::Disabled)
        );
        assert!(ExportOff::NoEndpoint
            .notice()
            .contains("OTEL_EXPORTER_OTLP_ENDPOINT is not set"));
        assert!(ExportOff::Disabled.notice().contains("OTEL_SDK_DISABLED"));
    }

    #[test]
    fn configured_endpoint_is_used() {
        assert_eq!(
            otlp_endpoint(env_of(&[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://collector:4317"
            )])),
            Some("http://collector:4317".to_string())
        );
    }

    #[test]
    fn otel_sdk_disabled_turns_export_off() {
        for value in ["true", "TRUE", "True"] {
            assert_eq!(
                otlp_endpoint(env_of(&[
                    ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4317"),
                    ("OTEL_SDK_DISABLED", value),
                ])),
                None,
                "OTEL_SDK_DISABLED={value}"
            );
        }
        // The OpenTelemetry spec treats anything other than "true" as false.
        assert!(otlp_endpoint(env_of(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4317"),
            ("OTEL_SDK_DISABLED", "false"),
        ]))
        .is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn https_endpoint_exports_over_tls() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "https://localhost:{}",
            listener.local_addr().unwrap().port()
        );

        let exporters = build_otlp_exporters(&endpoint).unwrap();
        let processor =
            opentelemetry_sdk::trace::BatchSpanProcessor::builder(exporters.span).build();
        let provider = SdkTracerProvider::builder()
            .with_span_processor(processor)
            .build();
        provider.tracer("test").start("tls-probe").end();
        let flusher = tokio::task::spawn_blocking(move || {
            let _ = provider.force_flush();
            provider
        });

        // A TLS client opens with a handshake record (content type 0x16); a
        // plaintext gRPC client opens with the HTTP/2 preface ("PRI * ...").
        let first_byte = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut byte = [0u8; 1];
            socket.read_exact(&mut byte).await.map(|_| byte[0])
        })
        .await;
        drop(flusher);

        match first_byte {
            Ok(Ok(byte)) => assert_eq!(byte, 0x16, "exporter did not start a TLS handshake"),
            other => panic!("exporter never connected to the https endpoint: {other:?}"),
        }
    }

    /// Traces, logs and metrics each reach the collector with the token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_signal_carries_the_runtime_token() {
        use opentelemetry::logs::{LogRecord as _, Logger as _, LoggerProvider as _};
        use opentelemetry_sdk::metrics::PeriodicReader;
        use std::collections::BTreeMap;
        use std::sync::{Arc, Mutex, RwLock};

        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let identity = tonic::transport::Identity::from_pem(
            certified.cert.pem(),
            certified.signing_key.serialize_pem(),
        );
        let received = Arc::new(Mutex::new(BTreeMap::new()));
        let record = received.clone();
        let collector = tonic::transport::Server::builder()
            .tls_config(tonic::transport::ServerTlsConfig::new().identity(identity))
            .unwrap()
            .add_routes(tonic::service::Routes::from(axum::Router::new().fallback(
                move |request: axum::extract::Request| {
                    let authorization = request.headers().get("authorization").cloned();
                    record.lock().unwrap().insert(
                        request.uri().path().to_string(),
                        authorization.map(|value| value.to_str().unwrap().to_string()),
                    );
                    async { http::StatusCode::OK }
                },
            )));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "https://localhost:{}",
            listener.local_addr().unwrap().port()
        );
        tokio::spawn(
            collector.serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
        );

        let token = Arc::new(RwLock::new(Some("Bearer runtime".parse().unwrap())));
        let tls = ClientTlsConfig::new().ca_certificate(
            opentelemetry_otlp::tonic_types::transport::Certificate::from_pem(certified.cert.pem()),
        );
        let exporters = otlp_exporters(
            &endpoint,
            Some(tls),
            TelemetryAuth::for_runtime(&endpoint, &endpoint, &token),
        )
        .unwrap();
        let traces = SdkTracerProvider::builder()
            .with_batch_exporter(exporters.span)
            .build();
        let logs = SdkLoggerProvider::builder()
            .with_batch_exporter(exporters.log)
            .build();
        let metrics = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporters.metric).build())
            .build();
        traces.tracer("test").start("span").end();
        let logger = logs.logger("test");
        let mut log = logger.create_log_record();
        log.set_body("log".into());
        logger.emit(log);
        opentelemetry::metrics::MeterProvider::meter(&metrics, "test")
            .u64_counter("count")
            .build()
            .add(1, &[]);
        tokio::task::spawn_blocking(move || {
            let _ = traces.force_flush();
            let _ = logs.force_flush();
            let _ = metrics.force_flush();
        })
        .await
        .unwrap();

        let service = |signal: &str| {
            format!(
                "/opentelemetry.proto.collector.{}.v1.{signal}Service/Export",
                signal.to_ascii_lowercase()
            )
        };
        let want: BTreeMap<_, _> = ["Trace", "Logs", "Metrics"]
            .map(|signal| (service(signal), Some("Bearer runtime".to_string())))
            .into();
        assert_eq!(*received.lock().unwrap(), want);
    }

    #[test]
    fn long_tool_arguments_and_results_are_cut_on_a_whole_character() {
        use opentelemetry_sdk::trace::InMemorySpanExporter;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = global::BoxedTracer::new(Box::new(provider.tracer("test")));
        for character in ["é", "日", "🙂"] {
            for shift in 0..character.len() {
                let text = format!("{}{}", "x".repeat(shift), character.repeat(3_000));
                let mut span = tracer.start("tool");
                span.set_attribute(tool_arguments_attribute(&text));
                record_tool_success(&mut span, Some(&text));
                drop(span);

                let spans = exporter.get_finished_spans().unwrap();
                for (key, limit) in [
                    ("gen_ai.tool.arguments", 2000),
                    ("gen_ai.tool.result", 5000),
                ] {
                    let recorded = spans[0]
                        .attributes
                        .iter()
                        .find(|attribute| attribute.key.as_str() == key)
                        .unwrap()
                        .value
                        .as_str()
                        .into_owned();
                    let (kept, removed) = recorded.split_once("... [truncated ").unwrap();
                    assert!(text.starts_with(kept));
                    assert!(kept.len() <= limit && kept.len() + character.len() > limit);
                    assert_eq!(removed, format!("{} bytes]", text.len() - kept.len()));
                }
                exporter.reset();
            }
        }
    }

    #[tokio::test]
    async fn test_telemetry_init() {
        // `init_telemetry` constructs an OTLP exporter which uses a
        // tonic/hyper client under the hood and therefore needs a live
        // Tokio reactor — hence `#[tokio::test]`, not `#[test]`.
        assert!(init_telemetry("test-service", "1.0.0").is_ok());
    }
}
