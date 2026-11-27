//! MCP transport implementations
//!
//! This module provides transport layer abstractions for MCP communication.
//! Supported transports:
//! - Stdio: For local subprocess communication (npx, uvx, etc.)
//! - SSE: For HTTP-based servers (remote MCP servers, AGNT5 Gateway)

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, Mutex};

use crate::mcp::error::{McpError, McpResult};
use crate::mcp::types::{
    JsonRpcRequest, JsonRpcResponse, SseConfig, StdioConfig, StreamableHttpConfig,
};

/// Transport trait for MCP communication
#[async_trait]
pub trait Transport: Send + Sync {
    /// Send a request and wait for response
    async fn request(&self, req: JsonRpcRequest) -> McpResult<JsonRpcResponse>;

    /// Send a notification (no response expected)
    async fn notify(&self, req: JsonRpcRequest) -> McpResult<()>;

    /// Close the transport
    async fn close(&self) -> McpResult<()>;

    /// Check if transport is connected
    fn is_connected(&self) -> bool;
}

// ============================================================================
// Stdio Transport
// ============================================================================

/// Stdio transport for local subprocess communication
///
/// Uses newline-delimited JSON-RPC messages for MCP stdio boundaries.
pub struct StdioTransport {
    /// Child process handle
    process: Arc<Mutex<Option<Child>>>,
    /// Stdin writer
    stdin: Arc<Mutex<Option<tokio::process::ChildStdin>>>,
    /// Pending responses channel
    pending_responses: Arc<Mutex<HashMap<u64, mpsc::Sender<JsonRpcResponse>>>>,
    /// Request ID counter
    request_id: AtomicU64,
    /// Connected state
    connected: AtomicBool,
    /// Background reader task handle
    _reader_handle: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl StdioTransport {
    /// Create a new stdio transport from config
    pub async fn new(config: StdioConfig) -> McpResult<Self> {
        let mut cmd = Command::new(&config.command);
        cmd.args(&config.args);

        // `vars_os`, because `vars` panics on a variable that is not UTF-8.
        let parent_env = std::env::vars_os().filter_map(|(name, value)| {
            Some((name.into_string().ok()?, value.into_string().ok()?))
        });
        cmd.env_clear()
            .envs(stdio_child_env(&config.env, parent_env));

        // A transport dropped without `close()` must not leave the server running.
        cmd.kill_on_drop(true);

        // Set working directory if specified
        if let Some(cwd) = &config.cwd {
            cmd.current_dir(cwd);
        }

        // Configure stdio
        cmd.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());

        // Spawn the process
        let mut child = cmd.spawn().map_err(|e| {
            McpError::ProcessSpawn(format!(
                "{} {}: {}",
                config.command,
                config.args.join(" "),
                e
            ))
        })?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| McpError::Transport("Failed to get stdin handle".to_string()))?;

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| McpError::Transport("Failed to get stdout handle".to_string()))?;

        // Set once the server answers anything, so the stderr reader knows
        // whether an exit happened before the server ever came up.
        let answered = Arc::new(AtomicBool::new(false));
        if let Some(stderr) = child.stderr.take() {
            drain_stderr(stderr, config.command.clone(), Arc::clone(&answered));
        }

        let pending_responses: Arc<Mutex<HashMap<u64, mpsc::Sender<JsonRpcResponse>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_clone = Arc::clone(&pending_responses);
        let connected = Arc::new(AtomicBool::new(true));
        let connected_clone = Arc::clone(&connected);

        // Start background reader task
        let reader_handle = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            loop {
                match read_message(&mut reader).await {
                    Ok(Some(data)) => {
                        match serde_json::from_slice::<JsonRpcResponse>(&data) {
                            Ok(response) => {
                                answered.store(true, Ordering::SeqCst);
                                // Route response to waiting caller
                                if let Some(id) = extract_response_id(&response) {
                                    let mut pending = pending_clone.lock().await;
                                    if let Some(sender) = pending.remove(&id) {
                                        let _ = sender.send(response).await;
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!("Failed to parse response: {}", e);
                            }
                        }
                    }
                    Ok(None) => {
                        // EOF - process exited
                        connected_clone.store(false, Ordering::SeqCst);
                        break;
                    }
                    Err(e) => {
                        tracing::error!("Error reading from process: {}", e);
                        connected_clone.store(false, Ordering::SeqCst);
                        break;
                    }
                }
            }
        });

        Ok(Self {
            process: Arc::new(Mutex::new(Some(child))),
            stdin: Arc::new(Mutex::new(Some(stdin))),
            pending_responses,
            request_id: AtomicU64::new(1),
            connected: AtomicBool::new(true),
            _reader_handle: Arc::new(Mutex::new(Some(reader_handle))),
        })
    }

    /// Get next request ID
    fn next_id(&self) -> u64 {
        self.request_id.fetch_add(1, Ordering::SeqCst)
    }
}

#[async_trait]
impl Transport for StdioTransport {
    async fn request(&self, mut req: JsonRpcRequest) -> McpResult<JsonRpcResponse> {
        if !self.is_connected() {
            return Err(McpError::ConnectionClosed);
        }

        // Assign request ID
        let id = self.next_id();
        req.id = crate::mcp::types::JsonRpcId::Number(id);

        // Create response channel
        let (tx, mut rx) = mpsc::channel(1);
        {
            let mut pending = self.pending_responses.lock().await;
            pending.insert(id, tx);
        }

        // Send request
        let message = serde_json::to_vec(&req)?;
        {
            let mut stdin_guard = self.stdin.lock().await;
            if let Some(stdin) = stdin_guard.as_mut() {
                write_message(stdin, &message).await?;
            } else {
                return Err(McpError::ConnectionClosed);
            }
        }

        // Wait for response with timeout
        match tokio::time::timeout(std::time::Duration::from_secs(30), rx.recv()).await {
            Ok(Some(response)) => Ok(response),
            Ok(None) => Err(McpError::ConnectionClosed),
            Err(_) => {
                // Clean up pending request
                let mut pending = self.pending_responses.lock().await;
                pending.remove(&id);
                Err(McpError::Timeout)
            }
        }
    }

    async fn notify(&self, req: JsonRpcRequest) -> McpResult<()> {
        if !self.is_connected() {
            return Err(McpError::ConnectionClosed);
        }

        let message = serde_json::to_vec(&req)?;
        let mut stdin_guard = self.stdin.lock().await;
        if let Some(stdin) = stdin_guard.as_mut() {
            write_message(stdin, &message).await?;
        } else {
            return Err(McpError::ConnectionClosed);
        }

        Ok(())
    }

    async fn close(&self) -> McpResult<()> {
        self.connected.store(false, Ordering::SeqCst);

        // Close stdin
        {
            let mut stdin_guard = self.stdin.lock().await;
            *stdin_guard = None;
        }

        // Kill process
        {
            let mut process_guard = self.process.lock().await;
            if let Some(mut child) = process_guard.take() {
                let _ = child.kill().await;
            }
        }

        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
}

/// Worker variables an MCP stdio server inherits: enough to find and run
/// programs, and nothing that holds a credential. It is the list the official
/// MCP SDKs use, so a server config that works with them works here.
#[cfg(not(windows))]
const INHERITED_ENV_VARS: &[&str] = &["HOME", "LOGNAME", "PATH", "SHELL", "TERM", "USER"];
#[cfg(windows)]
const INHERITED_ENV_VARS: &[&str] = &[
    "APPDATA",
    "HOMEDRIVE",
    "HOMEPATH",
    "LOCALAPPDATA",
    "PATH",
    "PROCESSOR_ARCHITECTURE",
    "PROGRAMFILES",
    "SYSTEMDRIVE",
    "SYSTEMROOT",
    "TEMP",
    "USERNAME",
    "USERPROFILE",
];

/// The environment for an MCP stdio server.
///
/// MCP servers are often third-party programs, and the worker's environment
/// holds AGNT5 and model provider keys, so the server gets only the
/// allowlisted variables plus what its config declares. Declared values win.
fn stdio_child_env(
    declared: &HashMap<String, String>,
    parent: impl IntoIterator<Item = (String, String)>,
) -> HashMap<String, String> {
    merge_child_env(declared, parent, INHERITED_ENV_VARS, cfg!(windows))
}

/// `stdio_child_env` with the allowlist and name matching passed in, so the
/// Windows rules can be tested on any platform.
fn merge_child_env(
    declared: &HashMap<String, String>,
    parent: impl IntoIterator<Item = (String, String)>,
    allowlist: &[&str],
    names_ignore_case: bool,
) -> HashMap<String, String> {
    let same_name = |a: &str, b: &str| {
        if names_ignore_case {
            a.eq_ignore_ascii_case(b)
        } else {
            a == b
        }
    };
    let mut env: HashMap<String, String> = parent
        .into_iter()
        .filter(|(name, _)| allowlist.iter().any(|allowed| same_name(allowed, name)))
        // Windows treats `Path` and `PATH` as one variable. Keeping both
        // would leave the child's value up to map order, so a declared name
        // replaces an inherited one in any case.
        .filter(|(name, _)| !declared.keys().any(|declared| same_name(declared, name)))
        .collect();
    env.extend(declared.clone());
    env
}

/// How many of a server's last stderr lines to show when it dies early.
const STDERR_TAIL_LINES: usize = 20;

/// Read the server's stderr until it closes, logging each line at debug.
///
/// Nothing else reads the pipe; once its buffer fills, a server that logs to
/// stderr blocks on the write and stops answering requests. If the server
/// closes stderr (usually by exiting) before it ever answered, its last lines
/// are logged at warn: that is where a missing variable or a bad argument
/// shows up, and debug logs are off by default.
fn drain_stderr(stderr: tokio::process::ChildStderr, command: String, answered: Arc<AtomicBool>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        let mut tail = std::collections::VecDeque::with_capacity(STDERR_TAIL_LINES);
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    tracing::debug!(target: "agnt5::mcp", command = %command, "MCP server stderr: {}", line);
                    if tail.len() == STDERR_TAIL_LINES {
                        tail.pop_front();
                    }
                    tail.push_back(line);
                }
                Ok(None) => {
                    if !answered.load(Ordering::SeqCst) {
                        let tail: Vec<String> = tail.into_iter().collect();
                        tracing::warn!(
                            target: "agnt5::mcp",
                            command = %command,
                            "MCP server exited before answering. Last stderr lines:\n{}",
                            tail.join("\n")
                        );
                    }
                    break;
                }
                Err(e) => {
                    tracing::debug!(target: "agnt5::mcp", command = %command, "Stopped reading MCP server stderr: {}", e);
                    break;
                }
            }
        }
    });
}

/// Read a newline-delimited JSON-RPC message.
async fn read_message<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> McpResult<Option<Vec<u8>>> {
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line).await?;
    if bytes_read == 0 {
        return Ok(None);
    }

    let line = line.trim_end_matches(['\r', '\n']);
    Ok(Some(line.as_bytes().to_vec()))
}

/// Write a newline-delimited JSON-RPC message.
async fn write_message<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    message: &[u8],
) -> McpResult<()> {
    writer.write_all(message).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

/// Extract numeric ID from response
fn extract_response_id(response: &JsonRpcResponse) -> Option<u64> {
    match &response.id {
        crate::mcp::types::JsonRpcId::Number(n) => Some(*n),
        _ => None,
    }
}

// ============================================================================
// SSE Transport
// ============================================================================

/// SSE transport for HTTP-based MCP servers
///
/// Uses Server-Sent Events for receiving responses and HTTP POST for requests.
pub struct SseTransport {
    /// Server URL
    url: String,
    /// HTTP client
    client: reqwest::Client,
    /// Request ID counter
    request_id: AtomicU64,
    /// Session ID (assigned by server)
    session_id: Arc<Mutex<Option<String>>>,
    /// Connected state (shared with background SSE reader task)
    connected_shared: Arc<AtomicBool>,
    /// Pending responses
    pending_responses: Arc<Mutex<HashMap<u64, mpsc::Sender<JsonRpcResponse>>>>,
}

impl SseTransport {
    /// Create a new SSE transport from config
    pub async fn new(config: SseConfig) -> McpResult<Self> {
        let mut headers = reqwest::header::HeaderMap::new();
        for (key, value) in &config.headers {
            headers.insert(
                reqwest::header::HeaderName::from_bytes(key.as_bytes())
                    .map_err(|e| McpError::Transport(format!("Invalid header name: {}", e)))?,
                reqwest::header::HeaderValue::from_str(value)
                    .map_err(|e| McpError::Transport(format!("Invalid header value: {}", e)))?,
            );
        }

        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .map_err(|e| McpError::Transport(format!("Failed to create HTTP client: {}", e)))?;

        let transport = Self {
            url: config.url,
            client,
            request_id: AtomicU64::new(1),
            session_id: Arc::new(Mutex::new(None)),
            connected_shared: Arc::new(AtomicBool::new(false)),
            pending_responses: Arc::new(Mutex::new(HashMap::new())),
        };

        // Connect to SSE stream
        transport.connect().await?;

        Ok(transport)
    }

    /// Connect to SSE stream
    async fn connect(&self) -> McpResult<()> {
        let url = format!("{}", self.url);
        let response = self
            .client
            .get(&url)
            .header("Accept", "text/event-stream")
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(McpError::Http(format!(
                "SSE connection failed: {}",
                response.status()
            )));
        }

        let pending_clone = Arc::clone(&self.pending_responses);
        let session_clone = Arc::clone(&self.session_id);
        let connected_clone = Arc::clone(&self.connected_shared);

        // Start background SSE reader
        tokio::spawn(async move {
            use futures::StreamExt;

            let mut stream = response.bytes_stream();

            while let Some(chunk_result) = stream.next().await {
                match chunk_result {
                    Ok(chunk) => {
                        let text = String::from_utf8_lossy(&chunk);
                        for line in text.lines() {
                            if let Some(data) = line.strip_prefix("data: ") {
                                // Try to parse as JSON
                                if let Ok(value) = serde_json::from_str::<serde_json::Value>(data) {
                                    // Check for session ID
                                    if let Some(session) =
                                        value.get("session").and_then(|v| v.as_str())
                                    {
                                        let mut session_guard = session_clone.lock().await;
                                        *session_guard = Some(session.to_string());
                                    }

                                    // Check for JSON-RPC response
                                    if let Ok(response) =
                                        serde_json::from_value::<JsonRpcResponse>(value)
                                    {
                                        if let Some(id) = extract_response_id(&response) {
                                            let mut pending = pending_clone.lock().await;
                                            if let Some(sender) = pending.remove(&id) {
                                                let _ = sender.send(response).await;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!("SSE stream error: {}", e);
                        connected_clone.store(false, Ordering::SeqCst);
                        break;
                    }
                }
            }
        });

        self.connected_shared.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Get next request ID
    fn next_id(&self) -> u64 {
        self.request_id.fetch_add(1, Ordering::SeqCst)
    }
}

#[async_trait]
impl Transport for SseTransport {
    async fn request(&self, mut req: JsonRpcRequest) -> McpResult<JsonRpcResponse> {
        if !self.is_connected() {
            return Err(McpError::ConnectionClosed);
        }

        // Assign request ID
        let id = self.next_id();
        req.id = crate::mcp::types::JsonRpcId::Number(id);

        // Create response channel
        let (tx, mut rx) = mpsc::channel(1);
        {
            let mut pending = self.pending_responses.lock().await;
            pending.insert(id, tx);
        }

        // Build URL with session if available
        let mut url = self.url.clone();
        {
            let session = self.session_id.lock().await;
            if let Some(sid) = session.as_ref() {
                if url.contains('?') {
                    url = format!("{}&session={}", url, sid);
                } else {
                    url = format!("{}?session={}", url, sid);
                }
            }
        }

        // Send request via POST
        let response = self.client.post(&url).json(&req).send().await?;

        if !response.status().is_success() {
            let mut pending = self.pending_responses.lock().await;
            pending.remove(&id);
            return Err(McpError::Http(format!(
                "Request failed: {}",
                response.status()
            )));
        }

        // Wait for response via SSE or HTTP response body
        // First try to get from HTTP response (for stateless endpoints)
        let body = response.text().await?;
        if !body.is_empty() {
            if let Ok(rpc_response) = serde_json::from_str::<JsonRpcResponse>(&body) {
                let mut pending = self.pending_responses.lock().await;
                pending.remove(&id);
                return Ok(rpc_response);
            }
        }

        // Wait for response via SSE with timeout
        match tokio::time::timeout(std::time::Duration::from_secs(30), rx.recv()).await {
            Ok(Some(response)) => Ok(response),
            Ok(None) => Err(McpError::ConnectionClosed),
            Err(_) => {
                let mut pending = self.pending_responses.lock().await;
                pending.remove(&id);
                Err(McpError::Timeout)
            }
        }
    }

    async fn notify(&self, req: JsonRpcRequest) -> McpResult<()> {
        if !self.is_connected() {
            return Err(McpError::ConnectionClosed);
        }

        // Build URL with session
        let mut url = self.url.clone();
        {
            let session = self.session_id.lock().await;
            if let Some(sid) = session.as_ref() {
                if url.contains('?') {
                    url = format!("{}&session={}", url, sid);
                } else {
                    url = format!("{}?session={}", url, sid);
                }
            }
        }

        let response = self.client.post(&url).json(&req).send().await?;

        if !response.status().is_success() {
            return Err(McpError::Http(format!(
                "Notification failed: {}",
                response.status()
            )));
        }

        Ok(())
    }

    async fn close(&self) -> McpResult<()> {
        self.connected_shared.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected_shared.load(Ordering::SeqCst)
    }
}

// ============================================================================
// Streamable HTTP Transport (MCP 2025-11-25 spec)
// ============================================================================

/// Streamable HTTP transport.
///
/// The 2025-11-25 MCP spec replaces HTTP+SSE's two-endpoint design with a
/// single endpoint URL. Each client request is a POST whose response is
/// either a single `application/json` document or a `text/event-stream`
/// carrying one or more JSON-RPC messages. Servers may issue an
/// `MCP-Session-Id` on the initialize response which the client must echo
/// on every subsequent request, plus an `MCP-Protocol-Version` header
/// after negotiation.
///
/// This implementation is request/response only — it does not open the
/// optional GET stream for server-initiated messages, since DeepWiki and
/// most public MCP servers don't issue any. Add that path if/when a server
/// requires it.
pub struct StreamableHttpTransport {
    url: String,
    client: reqwest::Client,
    request_id: AtomicU64,
    /// `MCP-Session-Id` echoed back from the server, if any.
    session_id: Arc<Mutex<Option<String>>>,
    /// Connected state. Streamable HTTP has no persistent connection, but
    /// keep this for parity with the Transport trait.
    connected: AtomicBool,
}

impl StreamableHttpTransport {
    pub async fn new(config: StreamableHttpConfig) -> McpResult<Self> {
        let mut headers = reqwest::header::HeaderMap::new();
        for (key, value) in &config.headers {
            headers.insert(
                reqwest::header::HeaderName::from_bytes(key.as_bytes())
                    .map_err(|e| McpError::Transport(format!("Invalid header name: {}", e)))?,
                reqwest::header::HeaderValue::from_str(value)
                    .map_err(|e| McpError::Transport(format!("Invalid header value: {}", e)))?,
            );
        }

        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .map_err(|e| McpError::Transport(format!("Failed to create HTTP client: {}", e)))?;

        Ok(Self {
            url: config.url,
            client,
            request_id: AtomicU64::new(1),
            session_id: Arc::new(Mutex::new(None)),
            connected: AtomicBool::new(true),
        })
    }

    fn next_id(&self) -> u64 {
        self.request_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Build a POST request with the right Accept header and the session
    /// id, if we have one. Both content types are advertised so the server
    /// can pick whichever it prefers per-call.
    async fn build_post(&self, body: &JsonRpcRequest) -> McpResult<reqwest::RequestBuilder> {
        let mut req = self
            .client
            .post(&self.url)
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2025-11-25")
            .json(body);

        let session = self.session_id.lock().await;
        if let Some(sid) = session.as_ref() {
            req = req.header("MCP-Session-Id", sid);
        }
        Ok(req)
    }

    /// Capture the session id from a response if the server set one.
    async fn capture_session(&self, response: &reqwest::Response) {
        if let Some(value) = response.headers().get("mcp-session-id") {
            if let Ok(s) = value.to_str() {
                let mut guard = self.session_id.lock().await;
                *guard = Some(s.to_string());
            }
        }
    }
}

/// Find the JSON-RPC response with `id == target_id` inside an SSE response
/// body. Each `data:` line is one JSON message; we ignore notifications and
/// other-id responses.
fn parse_sse_for_response(body: &str, target_id: u64) -> Option<JsonRpcResponse> {
    for line in body.lines() {
        let payload = match line.strip_prefix("data:") {
            Some(rest) => rest.trim(),
            None => continue,
        };
        if payload.is_empty() {
            continue;
        }
        let value: serde_json::Value = match serde_json::from_str(payload) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let response: JsonRpcResponse = match serde_json::from_value(value) {
            Ok(r) => r,
            Err(_) => continue,
        };
        if extract_response_id(&response) == Some(target_id) {
            return Some(response);
        }
    }
    None
}

#[async_trait]
impl Transport for StreamableHttpTransport {
    async fn request(&self, mut req: JsonRpcRequest) -> McpResult<JsonRpcResponse> {
        if !self.is_connected() {
            return Err(McpError::ConnectionClosed);
        }

        let id = self.next_id();
        req.id = crate::mcp::types::JsonRpcId::Number(id);

        let response = self.build_post(&req).await?.send().await?;
        if !response.status().is_success() {
            return Err(McpError::Http(format!(
                "Streamable HTTP request failed: {}",
                response.status()
            )));
        }

        self.capture_session(&response).await;

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        let body = response.text().await?;

        if content_type.starts_with("application/json") {
            return serde_json::from_str(&body)
                .map_err(|e| McpError::Transport(format!("Invalid JSON response: {e}")));
        }
        if content_type.starts_with("text/event-stream") {
            return parse_sse_for_response(&body, id).ok_or_else(|| {
                McpError::Transport(format!(
                    "SSE response did not contain JSON-RPC response with id {id}"
                ))
            });
        }
        // Some servers omit content-type or send something unexpected; try
        // JSON first, then SSE, before giving up.
        if let Ok(parsed) = serde_json::from_str::<JsonRpcResponse>(&body) {
            return Ok(parsed);
        }
        if let Some(parsed) = parse_sse_for_response(&body, id) {
            return Ok(parsed);
        }
        Err(McpError::Transport(format!(
            "Unrecognized Streamable HTTP response (content-type={content_type:?})"
        )))
    }

    async fn notify(&self, req: JsonRpcRequest) -> McpResult<()> {
        if !self.is_connected() {
            return Err(McpError::ConnectionClosed);
        }
        let response = self.build_post(&req).await?.send().await?;
        if !response.status().is_success() {
            return Err(McpError::Http(format!(
                "Streamable HTTP notification failed: {}",
                response.status()
            )));
        }
        self.capture_session(&response).await;
        Ok(())
    }

    async fn close(&self) -> McpResult<()> {
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod streamable_http_tests {
    use super::parse_sse_for_response;

    #[test]
    fn parses_single_data_line_with_matching_id() {
        let body = r#"data: {"jsonrpc":"2.0","id":7,"result":{"ok":true}}

"#;
        let resp = parse_sse_for_response(body, 7).unwrap();
        assert!(resp.result.is_some());
    }

    #[test]
    fn skips_unrelated_ids_and_finds_target() {
        let body = "\
data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"x\":1}}\n\
data: {\"jsonrpc\":\"2.0\",\"id\":42,\"result\":{\"hit\":true}}\n\
data: {\"jsonrpc\":\"2.0\",\"method\":\"notification\"}\n\
\n";
        let resp = parse_sse_for_response(body, 42).unwrap();
        let result = resp.result.unwrap();
        assert_eq!(result.get("hit").and_then(|v| v.as_bool()), Some(true));
    }

    #[test]
    fn returns_none_when_no_matching_id() {
        let body = "data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n\n";
        assert!(parse_sse_for_response(body, 99).is_none());
    }

    #[test]
    fn ignores_non_data_lines_and_blank_payloads() {
        let body = "\
event: message\n\
id: 1\n\
data:\n\
data: {\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{}}\n";
        assert!(parse_sse_for_response(body, 3).is_some());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, BufReader};

    #[tokio::test]
    async fn read_message_accepts_jsonl_framing() {
        let input = br#"{"jsonrpc":"2.0","id":1,"result":{"ok":true}}"#;
        let mut data = input.to_vec();
        data.extend_from_slice(b"\r\n");
        let mut reader = BufReader::new(data.as_slice());

        let message = read_message(&mut reader).await.unwrap().unwrap();

        assert_eq!(message, input);
    }

    #[tokio::test]
    async fn write_message_emits_jsonl_without_content_length() {
        let (mut writer, mut reader) = tokio::io::duplex(128);
        let payload = br#"{"jsonrpc":"2.0","id":1,"result":{"ok":true}}"#;

        write_message(&mut writer, payload).await.unwrap();

        let mut output = vec![0; payload.len() + 1];
        reader.read_exact(&mut output).await.unwrap();
        assert_eq!(output, [payload.as_slice(), b"\n"].concat());
        assert!(!String::from_utf8_lossy(&output).contains("Content-Length"));
    }

    #[tokio::test]
    async fn stdio_transport_talks_to_strict_jsonl_process() {
        let script = r#"while IFS= read -r line; do
case "$line" in Content-Length*) exit 2;; esac
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"ok":true}}'
done"#;
        let transport = StdioTransport::new(StdioConfig::new(
            "sh",
            vec!["-c".to_string(), script.to_string()],
        ))
        .await
        .unwrap();

        let response = transport
            .request(JsonRpcRequest::new("ping", None, 0))
            .await
            .unwrap();

        let result = response.into_result().unwrap();
        assert_eq!(result["ok"], true);
        transport.close().await.unwrap();
    }

    /// Start `sh -c script` as an MCP server and send it one request.
    async fn ask(config: StdioConfig) -> (StdioTransport, serde_json::Value) {
        let transport = StdioTransport::new(config).await.unwrap();
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            transport.request(JsonRpcRequest::new("ping", None, 0)),
        )
        .await
        .expect("MCP server did not answer")
        .unwrap();
        (transport, response.into_result().unwrap())
    }

    fn sh(script: &str) -> StdioConfig {
        StdioConfig::new("sh", vec!["-c".to_string(), script.to_string()])
    }

    #[tokio::test]
    async fn stdio_server_gets_only_allowlisted_and_declared_env() {
        // A variable only the worker has, standing in for AGNT5 and provider keys.
        std::env::set_var("AGNT5_MCP_TEST_WORKER_SECRET", "worker-secret");
        let script = r#"read -r line
printf '{"jsonrpc":"2.0","id":1,"result":{"secret":"%s","declared":"%s","path":"%s"}}\n' "$AGNT5_MCP_TEST_WORKER_SECRET" "$DECLARED" "$PATH"
"#;
        let (transport, result) = ask(sh(script).with_env("DECLARED", "from-config")).await;
        transport.close().await.unwrap();

        assert_eq!(
            result["secret"], "",
            "worker-only variable reached the MCP server"
        );
        assert_eq!(result["declared"], "from-config");
        assert_eq!(result["path"], std::env::var("PATH").unwrap());
    }

    #[test]
    fn child_env_keeps_only_the_allowlist_plus_declared_values() {
        let parent = [
            ("PATH", "/usr/bin"),
            ("HOME", "/home/worker"),
            ("AGNT5_API_KEY", "agnt5-secret"),
            ("OPENAI_API_KEY", "provider-secret"),
            ("TERM", "xterm"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        let declared = HashMap::from([
            ("GITHUB_TOKEN".to_string(), "declared".to_string()),
            ("HOME".to_string(), "/srv/mcp".to_string()),
        ]);

        let env = stdio_child_env(&declared, parent);

        assert_eq!(env.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert_eq!(env.get("TERM").map(String::as_str), Some("xterm"));
        assert_eq!(
            env.get("GITHUB_TOKEN").map(String::as_str),
            Some("declared")
        );
        // A declared value wins over the inherited one.
        assert_eq!(env.get("HOME").map(String::as_str), Some("/srv/mcp"));
        assert!(!env.contains_key("AGNT5_API_KEY"));
        assert!(!env.contains_key("OPENAI_API_KEY"));
    }

    #[test]
    fn declared_env_wins_over_inherited_name_in_another_case_on_windows() {
        let parent = [("PATH".to_string(), r"C:\Windows".to_string())];
        let declared = HashMap::from([("Path".to_string(), r"C:\Tools".to_string())]);

        let env = merge_child_env(&declared, parent, &["PATH"], true);

        assert_eq!(
            env,
            HashMap::from([("Path".to_string(), r"C:\Tools".to_string())])
        );
    }

    #[test]
    fn unix_env_names_are_case_sensitive() {
        let parent = [
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("path".to_string(), "/tmp".to_string()),
        ];

        let env = merge_child_env(&HashMap::new(), parent, &["PATH"], false);

        assert_eq!(
            env,
            HashMap::from([("PATH".to_string(), "/usr/bin".to_string())])
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn server_that_exits_before_answering_logs_its_stderr_at_warn() {
        use std::io::Write;
        use std::sync::Mutex as StdMutex;

        #[derive(Clone, Default)]
        struct Captured(Arc<StdMutex<Vec<u8>>>);
        impl Write for Captured {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        // A current-thread runtime runs the transport's tasks on this thread,
        // so the thread-local subscriber sees their events.
        let _guard = tracing::subscriber::set_default(subscriber);

        let transport = StdioTransport::new(sh(
            "echo 'early line' >&2; echo 'error: GITHUB_TOKEN is not set' >&2; exit 1",
        ))
        .await
        .unwrap();
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            transport.request(JsonRpcRequest::new("initialize", None, 0)),
        )
        .await;

        let mut logged = String::new();
        for _ in 0..50 {
            logged = String::from_utf8_lossy(&captured.0.lock().unwrap()).to_string();
            if logged.contains("GITHUB_TOKEN") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            logged.contains("WARN") && logged.contains("error: GITHUB_TOKEN is not set"),
            "stderr of an MCP server that exited was not logged at warn: {logged:?}"
        );
        assert!(
            logged.contains("early line"),
            "earlier lines missing: {logged:?}"
        );
    }

    #[tokio::test]
    async fn stdio_server_that_floods_stderr_still_answers() {
        // More than a pipe buffer of stderr before the reply: if nobody reads
        // stderr, the server blocks on the write and never answers.
        let script = r#"read -r line
i=0; while [ $i -lt 2000 ]; do echo "log line $i padded to make the pipe fill up quickly" >&2; i=$((i+1)); done
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"ok":true}}'
"#;
        let (transport, result) = ask(sh(script)).await;
        transport.close().await.unwrap();
        assert_eq!(result["ok"], true);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn dropping_the_transport_kills_the_server() {
        // The server ignores stdin closing, as a misbehaving server might.
        let script = r#"read -r line
printf '{"jsonrpc":"2.0","id":1,"result":{"pid":%s}}\n' $$
trap '' HUP
while true; do sleep 1; done
"#;
        let (transport, result) = ask(sh(script)).await;
        let pid = result["pid"].as_u64().unwrap();
        drop(transport);

        let alive = |pid: u64| {
            std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .map(|stat| {
                    // State is the field after the parenthesised command name.
                    let state = stat.rsplit(')').next().unwrap_or("").trim_start();
                    !state.starts_with('Z') && !state.starts_with('X')
                })
                .unwrap_or(false)
        };
        let mut gone = false;
        for _ in 0..50 {
            if !alive(pid) {
                gone = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        if !gone {
            let _ = std::process::Command::new("kill")
                .args(["-9", &pid.to_string()])
                .status();
        }
        assert!(
            gone,
            "MCP server {pid} kept running after its transport was dropped"
        );
    }

    #[test]
    fn test_stdio_config() {
        let config = StdioConfig::new("npx", vec!["-y".to_string(), "wikipedia-mcp".to_string()])
            .with_env("FOO", "bar")
            .with_cwd("/tmp");

        assert_eq!(config.command, "npx");
        assert_eq!(config.args.len(), 2);
        assert_eq!(config.env.get("FOO"), Some(&"bar".to_string()));
        assert_eq!(config.cwd, Some("/tmp".to_string()));
    }

    #[test]
    fn test_sse_config() {
        let config = SseConfig::new("https://example.com/mcp/sse").with_api_key("test-key");

        assert_eq!(config.url, "https://example.com/mcp/sse");
        assert_eq!(
            config.headers.get("X-API-KEY"),
            Some(&"test-key".to_string())
        );
    }
}
