<p align="center">
  <a href="https://agnt5.com"><img src="https://agnt5.com/images/github/github-repo-sdk-banner.png" alt="AGNT5: the reliable platform for AI agents and workflows" width="100%"></a>
</p>

# AGNT5 SDK Core

[![crates.io](https://img.shields.io/crates/v/agnt5-sdk-core)](https://crates.io/crates/agnt5-sdk-core)
[![docs.rs](https://img.shields.io/docsrs/agnt5-sdk-core)](https://docs.rs/agnt5-sdk-core)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`agnt5-sdk-core` is the shared Rust foundation for the AGNT5 language SDKs. It
provides the runtime-facing primitives used by the Python, TypeScript, and Go
SDKs, including:

- worker registration, dispatch, and lifecycle management;
- durable workflow checkpoints and event delivery;
- language-model and embedding provider abstractions;
- built-in evaluation scorers;
- telemetry and structured logging;
- MCP client support; and
- vendor-neutral sandbox contracts.

Most application developers should use an AGNT5 language SDK rather than this
crate directly:

- [Python SDK](https://github.com/agnt5dev/sdk-python)
- [TypeScript SDK](https://github.com/agnt5dev/sdk-typescript)
- [Go SDK](https://github.com/agnt5dev/sdk-go)

Platform concepts and deployment guidance are available in the
[AGNT5 documentation](https://agnt5.com/docs).

## Installation

Add the crate to a Rust project:

```toml
[dependencies]
agnt5-sdk-core = "0.3.0"
```

The default build contains the portable SDK foundation. Optional capabilities
can be enabled with Cargo features:

```toml
[dependencies]
agnt5-sdk-core = { version = "0.3.0", features = ["libsql-memory"] }
```

| Feature | Purpose |
| --- | --- |
| `libsql-memory` | Embedded libSQL-backed vector memory |
| `wasm-sandbox` | Embedded Wasmtime sandbox execution |

## Worker assignment mode

Starting with sdk-core 0.3.0, workers default to pull assignment when `AGNT5_WORKER_MODE` is unset or empty.
Set `AGNT5_WORKER_MODE=push` explicitly to retain coordinator-push dispatch.
Python/TypeScript worker options and Go `WithWorkerMode` override the environment.
Language SDKs adopt this behavior in their coordinated minor releases.

## Worker runtime endpoint

Workers persist lifecycle events and durable checkpoints through the current
`EngineService` contract. Set `AGNT5_ENGINE_URL` when the Engine listener is
different from the worker coordinator. Otherwise, the SDK uses
`AGNT5_COORDINATOR_ENDPOINT` as a combined runtime gRPC endpoint.

The SDK does not silently fall back to the deprecated `ExecutionEngineService`
checkpoint RPC when the Engine endpoint is absent. A configuration that cannot
produce a non-empty current Engine endpoint fails worker startup with an
actionable error.

## Telemetry export

Workers export logs, traces and metrics over OTLP gRPC only when
`OTEL_EXPORTER_OTLP_ENDPOINT` names a collector. With it unset, nothing leaves
the worker, and the worker logs one warning at startup saying so. Workers that
AGNT5 runs and `agnt5 dev` set it for you.

Only the generic `OTEL_EXPORTER_OTLP_ENDPOINT` turns export on. The per-signal
variables (`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `..._LOGS_ENDPOINT`,
`..._METRICS_ENDPOINT`) don't, even when set on their own.

An `https://` endpoint is reached over TLS, verified against the Mozilla root
certificates bundled with the SDK; the operating system's certificate store is
not used. Set `OTEL_SDK_DISABLED=true` to turn export off even when an endpoint
is set.

### Model call content

A model call's span records the model, token counts, cost and duration. It
leaves out the system prompt, messages, answer and tool definitions, which can
hold personal data and credentials. These settings add them:

| Variable | Effect |
| --- | --- |
| `AGNT5_CAPTURE_CONTENT_MODE=full` | Record them. |
| `AGNT5_CAPTURE_CONTENT_MODE=redacted` | Record what the language SDK's redactor returns, and nothing if it has none. |
| `AGNT5_LLM_CAPTURE_CONTENT=true` (`on`, `1`, `yes`) | As `full`, when no mode is set. |
| `AGNT5_CAPTURE=off` (`0`, `false`, `no`) | Never record them, whatever the others say. |

A language SDK that lets its users redact spans puts an
`lm::SpanContentRedactor` in the request's `otel_context`. It runs in every mode
that records content. A streamed call's span ends when the stream opens, so it
never has the answer.

## MCP stdio servers

An MCP stdio server is often a third-party program, so it does not inherit the
worker's environment, which holds AGNT5 and model provider keys. It gets only
`HOME`, `LOGNAME`, `PATH`, `SHELL`, `TERM` and `USER` (on Windows, `APPDATA`,
`HOMEDRIVE`, `HOMEPATH`, `LOCALAPPDATA`, `PATH`, `PROCESSOR_ARCHITECTURE`,
`PROGRAMFILES`, `SYSTEMDRIVE`, `SYSTEMROOT`, `TEMP`, `USERNAME` and
`USERPROFILE`), plus the variables in the server's `env`. This is the list the
official MCP SDKs pass on.

Everything else no longer reaches the server, including:

- proxy and certificate settings: `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`,
  `SSL_CERT_FILE`, `NODE_EXTRA_CA_CERTS`;
- `TMPDIR`, `LANG` and `LC_*`;
- keys a server used to pick up implicitly, such as `GITHUB_TOKEN`.

Pass what a server needs in its `env`. To pass the whole worker environment
on purpose, as before, spread it in:

```python
client.add_stdio_server("github", "npx", ["-y", "@modelcontextprotocol/server-github"],
                        env={**os.environ, "GITHUB_TOKEN": token})
```

```typescript
client.addServer("github", {
  command: "npx",
  args: ["-y", "@modelcontextprotocol/server-github"],
  env: { ...process.env, GITHUB_TOKEN: token },
});
```

If a server exits before it answers, its last 20 stderr lines are logged at
warn under the `agnt5::mcp` target, which is usually where a missing variable
shows up.

## Repository boundaries

This repository owns the language-neutral SDK runtime contracts and their Rust
implementation. Cross-SDK conformance specifications and shared fixtures live
under [`conformance/`](conformance/) and [`test-fixtures/`](test-fixtures/).

Vendor-specific sandbox implementations are maintained separately in
[`agnt5dev/sdk-integrations`](https://github.com/agnt5dev/sdk-integrations).
Keeping those integrations outside core prevents vendor credentials, endpoints,
and protocols from becoming part of the base SDK dependency graph.

## Development

The project requires a stable Rust toolchain. Protocol Buffer tooling is built
as part of the crate, so a separate system `protoc` installation is not
required.

Run the same checks used by CI:

```bash
cargo fmt --check
cargo test --locked
cargo package --locked
```

Changes to worker, checkpoint, event, streaming, or serialization behavior
should include a corresponding conformance contract or fixture.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidance. To report a
security issue, follow [SECURITY.md](SECURITY.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
