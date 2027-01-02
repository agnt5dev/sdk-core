# Changelog

## 0.8.2 - 2027-01-02

### Added

- A pull worker can commit `run.started` as soon as it receives a run, and run user code only after the runtime has it. It does so for every attempt, resumed workflows included, with one extra durable append per attempt. The start is sent again until the runtime answers. Meanwhile the worker keeps renewing the lease, for up to a minute, and then lets it run out. The worker drops the job without running user code, with one warning that says why, if the lease has moved or ended, if the run was cancelled or already has its outcome, or if the worker isn't permitted to write to it. A start that the runtime refuses for good, for example because the run's input is too large, fails the run with the error code `RUN_START_REFUSED` and the reason, and it isn't tried again. When the worker stops, it drops a job whose start can't be on the journal yet. If the start may be there, the worker waits for the answer and runs the job if the start was saved, within its usual 25 seconds to drain, so the run doesn't lose an attempt in which its code never ran. The rest of the lifecycle still travels with `CompleteJob`, and the start isn't repeated there. It happens only when the runtime offers `run_started_on_receipt_v1`, which says it takes one `run.started` for each lease, including the lease a paused run is resumed under, and ignores a repeat. With any other runtime nothing changes. `AGNT5_RUN_STARTED_ON_RECEIPT=disabled` turns it off. Push and serverless workers are unchanged.
- `ActivationWriteQueue::for_engine` connects with its first write, so a runtime that is away then is waited for like any other.
- `ActivationWriteQueue::stop_attempt` stops the writes of an attempt that lost its run. A language SDK that can't drop a waiting `submit` calls it when the lease is lost or the run is cancelled. A write of the attempt that reaches the queue later stops too.

### Fixed

- A run no longer fails when the runtime can't record a step for a while, such as when the leader of its partition changes. With step writes on, a worker gave a step up after 20 sends, about 20 seconds, and the run failed although its finished steps were recorded. The worker now sends the step again until it is recorded, with at most about 2 seconds between sends, for as long as it holds the run. After 5 minutes it ends the attempt without reporting a failure. The attempt still counts: its lease runs out, and the run goes on if it has an attempt left and fails if it was the last.
  - The 5 minutes also end a step's wait for a call that has no answer yet, for a free call, and for the parts of a call that was too large. The call itself goes on, and the error says that the step may have been written.
  - `ActivationWriteQueue::submit` answers `ErrorCode::StaleAuthority` when it gives up, and when the queue stops before the step is recorded, instead of `ErrorCode::UnknownOutcome`. End the attempt on it without recording a failure. A step that wasn't recorded may run again in the next attempt.
  - A step is also sent again when the runtime can't take it yet because the run's lease renewal is still being copied to its replicas. Other internal errors are still final.
- A worker sends a write again when the leader of the run's partition refused it because too few replicas were reachable ("write quorum unavailable before local append"). Before, the refusal was final: a step's record could fail the run, and the events sent with it were dropped. As with the other temporary answers, an event can then be recorded twice: the leader may have written it on an earlier try of the same call. A step's record is never recorded twice.
- The events a run emitted before a step are sent for as long as the step is, when a binding records the step with the new `Worker::write_step`. Sending them gave up after about 19 seconds and failed the run. Both share the 5 minutes, and an attempt that lost its run gets `StaleAuthority` where it got `InternalError`.
  - Events that could not be sent go back to the run's queue in order, also when the worker had no connection or the caller stopped waiting. They were dropped.
  - Live-only events no longer fail a step, and a slow live stream holds it up by about half a second at most, also when the worker has no connection yet and when its background flush is sending, connecting or recording another run's events. Live-only events wait up to 10 seconds for a connection. Slower ones are still sent in order: the run's next checkpoint or job result waits for them, up to 250 ms, or 10 seconds at the run's end. Those the runtime hasn't taken by then are dropped.
  - A push worker sends a run's queued events before the run's result, and waits for its live-only events, for about 20 seconds at most in all. The result could go first, and the run's last output was then lost.
  - Live-only events that the runtime is slow to take no longer hold up other runs. The background flush sends all runs' in one call, and when the runtime hasn't taken them after 250 ms it sends each run's again on their own and goes on after another 250 ms. A viewer of another run can then see a moment of its output twice. The slow run is sent on its own until it is fast again. A run with a long queue doesn't keep other runs' events waiting.
  - The runtime can't tell a repeated event from a new one. Events it recorded just before it stopped answering are recorded twice, as before.
- `Worker::keep_instance_state_reads` and the other calls about a run's agent instance answer `StaleAuthority` for an attempt that lost its run, not `InternalError`.
- A run no longer fails when the coordinator is away for a few seconds while the worker records the start or the result of a step. The worker stopped after 6 tries, about 1.5 seconds. It now tries again for about 45 seconds, and stops at once when it loses the run or the run is cancelled; the call then ends with `STALE_AUTHORITY`. A pull worker that shuts down also stops it, once its time to finish runs is over. Sending one of these calls again is safe: the runtime answers a repeat with what it recorded first.
  - It also tries again when the runtime can't tell whether the call was recorded, as just after a partition's leader changed, and when it answers `segment sealed`, as during the change. Both failed the run at once. Neither answer says that nothing was written, but a repeat of one of these calls is harmless. Events the run emitted are not sent again on `segment sealed`, because they could be recorded twice.
  - It also tries again when the runtime can't take a model call's result yet because the run's lease renewal is still being copied to its replicas (`storage error: lease authority has an uncommitted journal transition`), as just after a leader change. Other internal errors still fail the run at once.
  - This is for `EngineClient::begin_activation`, `complete_activation`, `fail_activation`, `suspend_activation` and `commit_approval_wait`, and for the requests about a run's agent instance: its timers, crons, messages and state.

### Upgrade

- `ActivationWriteQueue::submit` can return `ErrorCode::StaleAuthority` where it returned `ErrorCode::UnknownOutcome`, and can wait up to 5 minutes where it gave up after about 20 seconds. Code that handles `UnknownOutcome` there must handle `StaleAuthority` too: end the attempt and don't record a failure.

## 0.8.1 - 2027-01-01

### Added

- The runtime can answer a begin with `ActivationDecision::InjectedFault`: the attempt has started, and the SDK must raise the error in `fault` where it would have run the call's code, or for the kind `timeout` take the call's own timeout and raise that timeout's error, then report that failure like any other. `WorkerConfig::injected_faults_v1` tells the runtime that the language SDK does this. It is off by default and sent only with durable steps, and a runtime without it changes nothing.

### Upgrade

- Code that builds `WorkerConfig` without `WorkerConfig::new` has to set `injected_faults_v1`. Code that matches every `ActivationDecision` has to handle `InjectedFault`; it must not run the call's code for it.

## 0.8.0 - 2027-01-01

### Changed

- **A model call's trace span no longer carries the system prompt, messages, answer or tool definitions unless you opt in.** It used to, unless `AGNT5_LLM_CAPTURE_CONTENT` was `false` or `0`. The model, token counts, cost, duration and number of tools are still recorded. Run events are unchanged, so the prompts and answers a run's page shows are too.
- The error and the warning for a worker with no usable artifact identity name which of those it is.

### Added

- A language SDK can get back the evidence it recorded with a step. When the runtime answers a begin with a step's recorded result, `ActivationReplayReceipt::evidence` has the evidence sent with that result; for a step that ended in a final failure, `ActivationDecision::UnknownOutcome` has it in `evidence`. SDKs use this to bring back the workflow state a finished step set when another worker takes over the run.
  - `WorkerConfig::activation_replay_evidence_v1` turns it on for a language SDK. It is off by default and sent only with durable steps.
  - A dispatch has `activation_replay_evidence_v1` set to `"true"` in its metadata only when the runtime offers this. An SDK must not record such evidence without it: other runtimes store the evidence, but show it in run events. A value in a run's own metadata is removed.
  - An SDK must also ignore `evidence` on a dispatch without it. A decision has whatever the runtime sent, also when this wasn't negotiated or is turned off.
  - A pause that the runtime refuses for its size fails without its `workflow_state_through`, as it does without its `workflow_state`, so the failure itself fits.
  - `AGNT5_STEP_STATE_RECOVERY=off` on a worker turns it off. A worker with workflows says once, when it starts, that step state can't come back, whether that is why or the runtime doesn't offer it.
  - On other runtimes nothing changes: `evidence` is empty.
- `WorkerConfig::step_scoped_questions_v1` tells the runtime that the language SDK can go on with a step that asked a person a question or waited for a signal. It is off by default and is sent only with durable steps. A language SDK that sets it must give each question its own answer when the step runs again, and must record the start of every step around the question before the run pauses. Code that builds `WorkerConfig` without `WorkerConfig::new` has to add the field.
- Telemetry that a worker sends to AGNT5 carries the worker's runtime token, so AGNT5 can tell who sent it. The token goes only to the host of the worker's runtime endpoint, and only over TLS; a collector of your own never gets it. An `authorization` value in `OTEL_EXPORTER_OTLP_HEADERS` is kept. A worker with a credential holds its first exports for up to 3 seconds while it connects.
- `lm::SpanContentRedactor` rewrites or drops what a model call's span records. A language SDK sets it for a run with `context.with_value(redactor)` on the request's `otel_context`.
- A worker that its own settings keep from using the runtime's durable steps says so on every dispatch: the `durable_activation_unavailable` metadata key has the cause and the fix. A language SDK can then refuse steps and pauses, instead of running them with nothing recorded. It is set when `AGNT5_DURABLE_ACTIVATION_MODE` is `disabled`, when the configured activation artifact isn't a SHA-256 or doesn't match the deployment, and when the worker has no deployment ID. It is absent on a runtime that offers no durable steps, and a value in a run's own metadata is removed.

### Upgrade

- Code that builds `WorkerConfig` without `WorkerConfig::new`, or `ActivationReplayReceipt` or `BeginActivationResponse` with every field listed, has to set the new field. Code that matches `ActivationDecision::UnknownOutcome` has to name `evidence` or end the pattern with `..`.
- To keep prompts and answers in your own traces, set `AGNT5_LLM_CAPTURE_CONTENT=true` (or `on`, `1`, `yes`), or `AGNT5_CAPTURE_CONTENT_MODE=full`. `AGNT5_CAPTURE_CONTENT_MODE=redacted` records only what a `SpanContentRedactor` returned, so without one it records nothing. `AGNT5_CAPTURE=off` turns content off whatever else is set. Other values of these variables leave it off; `AGNT5_LLM_CAPTURE_CONTENT` used to turn it on for any value but `false` and `0`.

### Fixed

- Claude models get `reasoning_effort`, as `output_config.effort`. It was dropped before. `none` and `minimal` are sent as `low`, Claude's lowest level. Models that don't take it (Claude before Opus 4.5, Sonnet 4.6 and Haiku 5) are called without it, with one warning.
- A model keeps its reasoning between the steps of a tool loop. Claude's thinking blocks and OpenAI's reasoning items come back in the first tool call's `provider_data`, and go back to the provider unchanged and in place when the caller sends that call's result. Before, they were dropped, so the model started each step without the reasoning behind its last call. The earlier reasoning counts as input tokens.
  - OpenAI reasoning models are asked for `reasoning.encrypted_content` when the request has tools.
  - Reasoning is left out when the reply's text or calls were changed since, when the reply used a provider-hosted tool, or when it would bring the recorded reply over 224 KiB. That counts `raw`, the provider's whole response, because an SDK may record it too.
  - When the provider refuses the reasoning, as Claude does when earlier messages changed, the request is sent once more without it, with a warning.
- A streamed Claude tool call has its arguments. They were always `{}`.
- When a run's lease ends while its attempt is still running, the runtime hands the run out again, and the same worker can get it. The two attempts no longer affect each other. The old one's end could throw away the new one's result, so the run stayed unfinished until its lease ended again. A late refusal of the old lease could cancel the new attempt, and an event the old attempt left queued could fail the new one's next save. A new attempt now stops the old one, and cancelling a run still stops all of it.
- A push worker can start new steps after a run is resumed or retried. A dispatch now always carries its own lease as `lease_authority`. When a language SDK reports that value on its events, as the TypeScript SDK does, the next dispatch could bring the previous lease back, and the runtime refused the next new step with `STALE_AUTHORITY`.
- A model call no longer fails when a long message, system prompt or tool definition containing accents, emoji or non-Latin text is cut to fit its trace span.
- A pull worker saves a run's state again on a new session when the runtime refuses the save because the worker's session has ended, as it already did for a read. Sessions end after an hour, so a save made while the worker replaced its session failed, and could fail the run. The save keeps its version and operation ID, so it is never applied twice.
- A step no longer fails because the runtime was unreachable for a moment while the step's live events, such as logs and streamed output, were being sent. Sending them is retried for up to 10 seconds after a temporary failure, as saving a run's durable events already was. The runtime doesn't say how much of a broken batch it received, so the whole batch is sent again and someone watching the run live can see a line twice. The run's saved events are not affected. A refusal, such as a lease that was lost, is still returned at once.
- Pull workers now replace a polling connection after a poll gets no answer by its deadline, or after repeated `UNAVAILABLE`, `CANCELLED` or `DEADLINE_EXCEEDED` responses. New lease renewals, journal writes, capacity reports and job completions use the recovered connection too. Workers back off between reconnects during an outage and report failed polls separately from empty queues. HTTP/2 keepalive detects lost connections on both the coordinator and engine clients.

## 0.7.5 - 2026-12-28

### Fixed

- `OpenAiEmbedder::from_env` and `EmbedderRegistry::load_from_environment` use the credential broker when a project's model keys are kept there, as chat models do. Before, they read only `OPENAI_API_KEY`, so a worker with brokered keys had no embedder and its semantic memory was off. A key in the environment is still used first.

## 0.7.4 - 2026-12-25

### Added

- A pull worker names its run when it reads saved state, as it already did when it wrote it, and `RuntimeServiceRequest` carries `run_id`. A runtime that keeps a dev session's saved state apart from production's needs this. Workers announce it as `saved_data_environment_v1`. If the worker's session has expired, the read is sent again on a new one.

- `credential_broker::run_lease` returns the signed proof that the worker holds a run, which the credential broker needs before it uses the account of the person the run acts for. The worker keeps the newest one for each run and drops it when the run ends. It is empty for a run that acts for nobody, and from a runtime that signs none.

### Upgrade

- Code that builds `JobAssignment` or `RenewJobLeaseResponse` with every field listed has to set `run_lease` or end with `..Default::default()`.
- Code that builds `GetEntityStateRequest` or `RuntimeServiceRequest` with every field listed has to set the new fields or end with `..Default::default()`.

### Fixed

- A pull worker keeps a finished run's result when the runtime can't take it for a while, for example while a partition changes leader. It sends the same result again, up to 2 seconds apart, for as long as it holds the run's lease and for at most 5 minutes; before, it dropped the result after three tries, about 9 seconds, and the run was executed again. The result also waits that long behind the run's queued events, where it waited 5 seconds. A result refused because the lease was lost or the run already has another outcome is sent once. A stopping worker still stops within 25 seconds.
- A pull worker registers a new session and sends a finished run's result again when the runtime answers "worker session does not own this project/deployment lease", which happens while the runtime node it registered on stops. Before, it repeated the old session and dropped the result after three tries, about 0.3 seconds. If another worker has the lease by then, the runtime refuses the second try and the worker stops.
- A lease renewal the runtime doesn't answer is tried again after 10 seconds, and the run stops when its lease ends. Before, one unanswered call could keep the run going up to 45 seconds past that.
- A pull worker's jobs carry on when its session expires, which happens once an hour. Each try of a completion uses the session the worker holds at that moment; before, every retry repeated the expired one, so the finished job waited out its lease and ran again. A lease renewal refused for an expired session registers a new session and renews under it; before, a worker whose slots were all busy cancelled the healthy run. A run still stops when its lease runs out without a renewal.
- A connection to the runtime that goes silent during its TLS handshake no longer blocks the worker until the kernel drops it, about 16 minutes on Linux. The handshake now times out after 10 seconds, on first connects and reconnects, and a connect opens up to two more connections before it fails.

## 0.7.3 - 2026-12-23

### Added

- `TokenUsage::web_search_requests` counts the provider-hosted web searches a model call is billed for, in streamed and complete responses. It is 0 when there were none.
  - OpenAI Responses: each distinct search action. Opening a page or finding text in one doesn't count.
  - Anthropic: the `web_search_requests` count Claude reports.
  - Google: one per grounded prompt on Gemini 2, and one per distinct reported query on Gemini 3 and newer. Google may leave uncited queries out of the response, so that count can be low.
- `ActivationUsage` and `ModelUsage` in the engine contract carry `web_search_requests`, and `ModelUsage` carries `web_search_cost_micros`, so the runtime can add search fees to a run's cost. Model call spans record a count above 0 as `agnt5.usage.web_search_requests`.

### Upgrade

- Code that builds `TokenUsage`, `ActivationUsage` or `ModelUsage` with every field listed has to set the new fields or end with `..Default::default()`.

## 0.7.2 - 2026-12-22

### Added

- Step writes. The worker advertises the optional `activation_writes_v1` capability alongside `durable_activation_v1`, so not when `AGNT5_DURABLE_ACTIVATION_MODE=disabled`. A pulled assignment whose session negotiated both, and that the runtime marked `activations_recorded: "none"`, carries `activation_writes_v1: "true"` in its metadata. With it, a language SDK can record an ordinary step (kind STEP, `DURABLE_STEPS` or `IDEMPOTENT_RETRY`) with one `WriteActivations` write after the step runs, instead of `BeginActivation` and then `CompleteActivation` or `FailActivation`. Both keys are set only from this session's negotiation and this assignment; the same keys in a run's metadata are removed, and a `durable_activation_v1` key in a run's metadata doesn't count.
  - `EngineClient::write_activations_once` sends one `WriteActivations` attempt and returns the gRPC status as it came, with no retry, so its caller knows every attempt that may have written.
  - `activation_writes::ActivationWriteQueue` is the shared transport. Every run of a worker submits to it. It sends what is waiting in calls of at most 256 writes and 1 MiB of encoded writes, a single larger write alone, with each run in at most one call at a time and at most eight calls in flight, so a run's writes keep their order and a slow partition owner holds up only the runs in its call. A write whose caller stopped waiting is dropped before it is sent. A call of more than one write refused as too large (`OUT_OF_RANGE` or `RESOURCE_EXHAUSTED`) wrote nothing and is split in half, without counting as a send; a run's second half goes only once its first half is all `WRITTEN` or `REPLAYED`. A single write refused that way comes back as an error. A write the runtime answers `RETRY`, or whose call got no answer within 30 s, goes again with the same bytes, at the head of its run, after 0.5–1.5 × 100 ms per send so far; one that never settles fails with `UNKNOWN_OUTCOME`, naming the run, the step, the attempts, the last cause and whether it may have been written. While every call slot is taken, a run whose wait is over waits for a slot without busy-looping. If the queue's driver stops, a waiting write fails with `UNKNOWN_OUTCOME` naming the run, the step and whether it may have been written.
  - When the runtime answers `UNIMPLEMENTED` or `UNSUPPORTED`, the queue answers `ActivationWriteReply::Unsupported` for the rest of that worker session, and logs one warning naming the trigger, the runtime's message (`runtime_message`), the session and the run. The reply's `maybe_written` says whether an earlier send may have landed; the caller then records the step with the classic calls and reuses its outcome only if the classic begin admits the attempt that ran or replays a recorded result. A session that registers again starts with writes on. `DECIDED` answers are logged at info.
  - `assignment_has_nothing_recorded` reads the runtime's mark from an assignment's metadata.
  - `AGNT5_ACTIVATION_WRITES=classic` stops advertising the capability and turns step writes off.
- `credential_broker::access()` gives a language SDK the credential broker's address and this worker's current credentials token, so it can send a request for a connected account through the broker. It doesn't read `AGNT5_MODEL_KEYS`. It returns `None` in a process that isn't a deployed AGNT5-hosted worker or isn't told of the broker, and an error while the token isn't available yet. `credential_broker::base_url()` gives the address alone. `BrokerAccess` leaves the token out of its debug output.
- Decisions (experimental): `LanguageModel::decide` and `OpenAiProvider::decide` ask a model typed questions about text and JSON evidence through OpenAI's `/v1/decisions`. A predicate is answered with the probability it is true, a choice with one of its options and the distribution over them, and a score with its expected level and the distribution over its levels. A question the provider refuses comes back as a refusal while the others keep their answers. Every other provider returns `UnsupportedFunctionality` with functionality `decisions`, before any call.
- `DecisionResponse::to_recorded` and `from_recorded` write and read the JSON a completed decision records, versioned `"v": 1`. `conformance/contracts/decisions-v1.json` holds the OpenAI request bodies, real OpenAI responses with the answers they read into, and the recorded shape, for every SDK to test against.
- Report the local source fingerprint at run start when provided by `agnt5 dev`.

## 0.7.1 - 2026-12-18

### Fixed

- Google models accept the `gemini/` prefix alongside `google/` for generation, streaming and context caching.

- `eval::trace::trace_score` fails an empty trace with "No trace provided for glassbox scoring", as it does a missing one. Limits such as `max_tokens`, `max_lm_calls`, `duration_under` and `no_errors` hold on an empty trace, so a scorer that received no events passed whatever the agent did. A scorer that passed only for that reason now fails.

## 0.7.0 - 2026-12-17

This ships as 0.7.0: `WorkerConfig::new` no longer fills in `max_concurrency` from the environment, which breaks code that read the field expecting it. See Upgrade.

### Added

- `Worker::runtime_lag_reporter()` returns a `RuntimeLagReporter`, exported from the crate root. A binding takes it before `run` and calls `report(Duration)` several times a second with how late its event loop ran a callback it had scheduled. It is cheap to clone and safe to use from any thread.
- A pull worker can grow past its base limit toward a ceiling while its binding reports event-loop lag under `AGNT5_RUNTIME_LAG_LIMIT_MS` (default 50 ms) and it uses the slots it has.
  - The base is the concurrency budget, `max_concurrency` set in code, else `AGNT5_MAX_CONCURRENCY`, else 100, then the smaller of that, `AGNT5_MAX_SLOTS` and 100. The ceiling is the smallest of `AGNT5_CONCURRENCY_CEILING`, `AGNT5_MAX_SLOTS` and 100.
  - Growth is off unless `AGNT5_CONCURRENCY_CEILING` is set above the base. Unset it to turn growth off.
  - It grows a step at a time, a quarter of the base (at least one slot), at most once a second, and only on three reports in a row under the lag limit taken while its running slots fill the limit. Reports from before the worker filled its limit, the report that first sees it full, any report at or over the lag limit and reports during a hold-down all start the count again. The limit is never more than one step ahead of the running slots, so an idle worker stays at its base.
  - Running slots are those whose handler has not returned. A slot waiting on the runtime to acknowledge a finished job leaves the event loop idle, so it does not count toward growth.
  - When running slots fall two steps or more below the limit, and at least four slots below it, it comes back to one step above them, never below the base.
  - Each report counts for at most twice the lag limit, so one long pause does not drop the limit.
  - When the average lag reaches the limit, or the binding goes two seconds without a report, the limit drops straight to the base and stays there for five seconds.
  - Slots above a dropped limit retire as their jobs finish. Slots above the base also stop claiming work as soon as one report is at or over the lag limit, before the average crosses it. Runs already claimed keep running, so a grown worker can hold up to its grown limit of runs through a drop while they finish.
  - Idle slots above the base poll with a one-second wait instead of 30, so a slot above a dropped limit leaves when its poll returns, without abandoning a job the runtime may have just claimed for it. The base's slots keep 30-second polls.
  - When the limit rises while every slot is busy, the worker opens slots at once, up to the new limit.
  - A reconnect starts the limit again from the base.
  - Only a binding that took a lag reporter before `run` registers the ceiling with the runtime as its session's `max_slots`. Any other worker registers its base, as before. A `max_concurrency` set in code stays a hard cap.
- Drops of the slot limit log at warn with the previous and new limit, the lag, the running slots and the reason (`lagging` or `stale`), and so does a reconnect that resets a grown limit (`reconfigured`); steps up and down log at debug. The worker counts every change in `agnt5.worker.slots.limit_changes` by `reason` (`keeping_up`, `idle`, `lagging`, `stale`, `reconfigured`), and exports `agnt5.worker.runtime_lag.average`, `agnt5.worker.runtime_lag.state` (`keeping_up`, `lagging`, `stale` or `never_reported`), `agnt5.worker.slots.limit`, `agnt5.worker.slots.base` and `agnt5.worker.slots.ceiling`. The log lines and every metric carry the worker id as `agnt5.worker.id`.
- Model calls can go through AGNT5's credential broker, so a worker holds no provider key. When `AGNT5_MODEL_KEYS=broker` and `AGNT5_CREDENTIAL_BROKER_URL` are set and the provider's key variable is not, `from_env()` points the provider at `{broker}/c/{provider}` (with `/v1` for OpenAI-style providers) and each call sends the worker's `agnt5-credentials` token where the key would go, read fresh on every call. A key in the environment still wins. This covers Anthropic, OpenAI, Google and the OpenAI-compatible providers; Azure, Bedrock, Lepton, Ollama and embeddings stay direct. Behind the broker, OpenAI chat keeps its strict schemas and file parts, and errors name the real provider.
- `WorkerConfig::resolved_max_concurrency()` returns the budget that applies: `max_concurrency`, else `AGNT5_MAX_CONCURRENCY`, else 100.
- A pull worker stops a cancelled run as soon as the runtime names it in a `PollJob` response, instead of at its next lease renewal, up to half a lease later.
  - The worker advertises the optional `lease_revocations_v1` capability, which asks the runtime to end its parked poll early to carry revoked runs. A runtime without it leaves the worker as before.
  - It stops only the attempt holding the named lease, through the same cancel hook a failed renewal uses. A revocation for an earlier attempt, a run it doesn't hold or a run already stopped is ignored, and logged at debug with the reason.
  - An assignment revoked in its own response, a run cancelled as it was granted, isn't started.
  - A parked poll that comes back in under half its wait doesn't count toward retiring an idle slot: only a poll that waited says the queue is empty.

### Changed

- **Breaking:** `WorkerConfig::new` leaves `max_concurrency` as `None` instead of copying `AGNT5_MAX_CONCURRENCY` into it. The variable is read where the budget is used: the push registration, the push pool and the pull slots. `Some` now always means the worker's code set it.
- A pull worker's capacity reports carry the slot limit that applies now, so the runtime's scale-up hints follow it.
- The `Parked polling started` line prints the base as `base_slots=` instead of `max_slots=`, and shows the ceiling with the raw `AGNT5_CONCURRENCY_CEILING` and `AGNT5_MAX_SLOTS`, why it does or does not apply, and which bound held it below the value asked for (`AGNT5_MAX_SLOTS` or the cap of 100).

### Fixed

- An Append or AppendBatch the runtime refuses, for example with `INVALID_ARGUMENT` or `FAILED_PRECONDITION`, no longer reports a connection problem. It used to read `Connection error: Engine Append failed: …`; it now reads `Engine Append rejected by the runtime (InvalidArgument): <the runtime's message>`, as the new `SdkError::Rejected` variant, whose `code()` follows the gRPC status (`InvalidInput`, `InvalidState`, `InvalidConfiguration` and so on) and which is never retryable. Statuses the engine client retries (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `CANCELLED`, `UNKNOWN`, and transient messages such as a partition handoff's stale epoch) stay `SdkError::Connection` and are retried as before. A rejected checkpoint also no longer drops the cached engine connection.
### Security

- LM provider requests no longer follow a redirect to another origin. reqwest strips `Authorization` and `Cookie` on such a redirect but copies other headers, so a Gemini endpoint or configured `base_url` answering with a 307 or 308 to another host would have sent it the `x-goog-api-key` header (Anthropic's `x-api-key` and Azure's `api-key` too). Redirects that keep the scheme, host and port are still followed, up to 10; a cross-origin one now comes back as an error carrying its 3xx status.

### Upgrade

- Code that read `WorkerConfig::max_concurrency` expecting the environment's value gets `None` now; call `resolved_max_concurrency()` instead. Code that only sets the field is unaffected. The Python and TypeScript bindings only set it, and only when the user passed a value, so they need no change.
- Log searches for `Parked polling started` that match `max_slots=` should match `base_slots=`.
- Code that matched `SdkError::Connection` to catch a refused Append or AppendBatch should match `SdkError::Rejected`; the runtime's `tonic::Status` is its `status` field and its `source()`. Bindings that only format the error need no change, and pick up the new message once they move to this release.

## 0.6.2 - 2026-12-12

### Changed

- The journal flusher sleeps until an event is queued instead of waking every `AGNT5_JOURNAL_FLUSH_INTERVAL_MS`. The first event after a quiet spell goes out at once, events that keep arriving are batched one drain per interval, and a released run's events, or those a completion waits on, go out without waiting for the interval. A send that fails is retried after a full interval, as before. A completion now wakes when its run's events leave the queue instead of sleeping in interval steps. The queue raises the signal itself, so a binding that calls `JournalEventQueue::push` directly wakes the flusher too.
- Core-metric observations are built only when the `agnt5.core_metrics` log target is enabled (`AGNT5_CORE_METRICS_LOGS=1`). The timing histograms are unchanged.

## 0.6.1 - 2026-12-12

### Added

- `WorkerConfig::resume_state_by_reference_v1`, off by default. A binding that leaves the results of runtime-recorded steps out of a pause, and reads them back from the runtime on resume, sets it to advertise the `resume_state_by_reference_v1` capability. It is advertised only with durable activation, never required, and `client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY` names it. When the runtime grants it, push and pull dispatches carry `resume_state_by_reference_v1 = "true"` in their metadata, as `durable_suspension_v1` and `tool_policy_v1` do.

### Upgrade

- `WorkerConfig` has a new public field. A binding that builds it with a struct literal needs `resume_state_by_reference_v1: false`; one that starts from `WorkerConfig::new` is unchanged.
- The runtime's timer limits reach bindings as typed errors. A set it refuses answers `ErrorCode::TimerTooFar` (due later than the longest delay), `ErrorCode::TimerLimitReached` (the instance has its pending limit pending) or `ErrorCode::TimerTooLarge` (content over the content limit), none retryable. `instance_timers::InstanceTimerRefusal::of(&error)` gives the numbers the limit's error names: `limit`, `size_bytes` and `limit_bytes`, or `due_at_ns` and `longest_delay_ms`. A runtime that predates the limits answers as before.
- Model calls can carry their cost bounds, for runs with a cost cap. `BeginActivationRequest` gains `model_bounds`, a `ModelCallBounds` with the call's `provider`, `model`, `max_output_tokens` (0 when the provider picks the limit) and `input_bytes` (UTF-8 bytes of the messages, system prompt and tool schemas). A runtime that caps a run's cost reserves the call's largest cost before it runs, and refuses a `MODEL` begin without bounds on a capped run.
- `ActivationExecutionReceipt` gains `spend`, the `ActivationSpendReceipt` the runtime returns for a model call on a capped run. When it is set, send its `max_output_tokens` to the provider, so the call can't spend more than the runtime reserved. It is `None` for other activations, for uncapped runs and from a runtime that predates the cap.
- `FailActivationRequest` gains `usage`, what a failed model call billed when the provider reported it, so a capped run counts it.
- `lm::default_max_output_tokens(provider, model)` returns the output-token limit sdk-core sends when the caller sets none: 16384 for Claude models newer than Opus 4.6, Sonnet 4.6 and Haiku 4.5, 4096 for those and older Claude models, on Anthropic and on Bedrock, and 1024 for Bedrock's other model families. It returns `None` for providers where sdk-core sends no limit, such as OpenAI and Google. Provider names match without regard to case. Use it to fill `ModelCallBounds.max_output_tokens` when the caller set no limit.
- `ActivationExecutionReceipt` has a new public field, so code that builds one with a struct literal needs `spend: None`. Code that builds `BeginActivationRequest` or `FailActivationRequest` field by field needs `model_bounds: None` or `usage: None`, or `..Default::default()`.

## 0.6.0 - 2026-12-11

### Added

- `Worker::set_instance_cron`, `Worker::cancel_instance_cron` and `Worker::list_instance_crons` set, cancel and list recurring crons by key on the agent instance a run belongs to, through the Engine's new `SetInstanceCron`, `CancelInstanceCron` and `ListInstanceCrons` RPCs. They send the run's lease authority as the timer calls do, and a retry of the same step answers what the first set or cancel decided. `instance_crons::InstanceCronInfo` is a cron as the runtime answered it, with its next occurrence and last fire in nanoseconds since the epoch.
- A set answers `InstanceCronSetOutcome`: `Set`, `Unchanged`, or a refusal with what the runtime said, `Invalid { reason }`, `LimitReached { limit }` or `TooLarge { size_bytes, limit_bytes }`. Refusals are outcomes, not errors, so a binding can record them as the step's result and refuse the same way on replay. A cancel answers `InstanceCronCancelOutcome`: `Cancelled`, `AlreadyCancelled` or `NotFound`. Both enums are `#[non_exhaustive]`.
- A runtime with instance crons off answers `ErrorCode::InstanceCronsNotEnabled`. Other refusals arrive as the new `SdkError::InstanceCron` variant, with the runtime's `tonic::Status` as its `source()`.
- `Worker::send_instance_message` sends a message from an agent instance's run, through the engine's new `SendInstanceMessage` RPC, with the run's lease authority. It answers `InstanceMessageOutcome::Sent` with the message id, `queued` status, recipient and thread once the message is recorded, or `InstanceMessageOutcome::Refused` with the runtime's code and reason; a refusal is an answer, not an error. A transient status retries the exact request, so a lost answer never records a second message.
- `ErrorCode::InstanceSendNotEnabled`, for a runtime that has instance sends off or predates them, and `SdkError::InstanceMessage` for a send that failed.
- Durable state for agent instances. `Worker::change_instance_state`, `read_instance_state`, `keep_instance_state_reads` and `instance_state_history` call the Engine's new instance-state RPCs as a run of the instance.
- Each call carries the run's lease authority, so the runtime takes it only from the attempt that holds the run.
- A transient status is retried with the exact request. The runtime names a change from the run and its step key, so a retry returns the first result.
- A conflict or a refusal is not an error: it is the change's `ChangeOutcome`, with the runtime's reason.
- A runtime that doesn't serve state for the run answers `ErrorCode::InstanceStateNotEnabled`, and a refused request is `SdkError::InstanceState`.
- The bindings' types are in the `instance_state` module. `instance_state::MAX_KEPT_READS_BYTES` is the runtime's 1 MiB cap on the kept reads one request carries, so bindings batch reads against one value.
- `StateOp`, `Expect`, `ReadSelector` and `ChangeOutcome` are `#[non_exhaustive]`: a binding builds their variants as usual, and a match on one needs a `_` arm.

### Security

- Send the Google Gemini API key in the `x-goog-api-key` header instead of the request URL. Connection and timeout errors used to print the URL, key included, into error messages, run events, spans and logs. Transport errors from every LM provider now also redact credential query parameters such as `key=`.
- Export telemetry only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Workers without it used to send logs, traces and metrics in plaintext to `grpc.agnt5.com:3418`; now they keep them in the process and log one warning at startup saying export is off. The per-signal `OTEL_EXPORTER_OTLP_*_ENDPOINT` variables don't turn export on. `OTEL_SDK_DISABLED=true` turns export off. An `https://` endpoint now uses TLS, verified against the bundled Mozilla roots; before, the exporter sent plaintext gRPC even to an https URL. Workers that AGNT5 runs and `agnt5 dev` set the endpoint and are unchanged.
- MCP stdio servers no longer inherit the worker's environment. They get only `HOME`, `LOGNAME`, `PATH`, `SHELL`, `TERM` and `USER` (the Windows equivalents on Windows) plus the variables in their config's `env`. Proxy and certificate settings (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, `SSL_CERT_FILE`, `NODE_EXTRA_CA_CERTS`), `TMPDIR`, `LANG`, `LC_*` and keys a server picked up implicitly, such as `GITHUB_TOKEN`, no longer reach it. Pass what a server needs in `env`, or pass the whole environment on purpose with `env={**os.environ, ...}` in Python or `env: { ...process.env, ... }` in TypeScript. A server that exits before answering has its last stderr lines logged at warn.
- `Debug` output of LM provider configs, AWS credentials, MCP configs, sandbox requests and auth, chat platform requests and worker tokens shows credentials, environment values and header values as `<redacted>` (or `Sensitive` for gRPC authorization metadata).

### Fixed

- MCP stdio servers are killed when their transport is dropped, and their stderr is read continuously, so a server that logs heavily no longer stops answering once the pipe fills.

### Upgrade

- `ErrorCode` gains `InstanceCronsNotEnabled` and `SdkError` gains `InstanceCron`, so an exhaustive match on either needs a new arm, as for instance state.
- `ErrorCode` gains `InstanceStateNotEnabled` and `SdkError` gains `InstanceState`, so an exhaustive match on either needs a new arm. `SdkError` is `#[non_exhaustive]`, so outside this crate its `_` arm already catches the new variant, and `code()` there says what it is.
- Python and TypeScript native bindings must adopt this core in their own patch releases. MCP stdio servers that relied on inherited environment variables need those variables passed in `env`.
- `ErrorCode` has a new variant. A binding that matches it exhaustively needs an arm for it.

## 0.5.0 - 2026-12-04

### Added

- File parts in model messages. `Message` gains `parts`, an ordered list of `ContentPart::Text` and `ContentPart::File`. `Message::user_parts` and `Message::from_parts` build a message from them, and `ContentPart::text` and `ContentPart::file` build the parts. OpenAI (Responses and Chat Completions), Anthropic and Google send images and PDFs, and audio where the model takes it (Gemini, and OpenAI's `-audio` chat models, wav and mp3 only).
- `FilePart::from_string` reads string data as the AI SDK does: base64, a base64 data URL or an http(s) URL. A data URL's media type fills an empty one; one that differs from the part's is refused with `InvalidDataContent`.
- `Message::text()` returns a message's text whether it was built from `content` or from parts. Code that reads `content` sees an empty string for a message built from parts.
- Media types are normalized before they are sent: lower case, no parameters, and `image/jpg`, `audio/mp3` and `audio/x-wav` mapped to the registered names providers accept.
- Three errors, raised before any provider call so nothing is dropped silently, none retryable: `SdkError::InvalidDataContent` for a missing or malformed media type or data that doesn't decode; `SdkError::UnsupportedFunctionality` for a file the provider, model or message role can't take, naming the `provider` and, when the model is the reason, the `model`; and `SdkError::FileTooLarge` above 20 MiB per file or 50 MiB per call, with the limit as `FileSizeLimit::PerFile` or `PerCall`.
- A media type the rules don't list, such as `text/csv` on Gemini or `image/heic` on Claude, goes to the provider, which decides, as with a model id the rules don't know. Only what a provider is known to refuse is refused before the call.
- A message whose parts hold no file is sent as plain text, in every role. Tool results, assistant tool-call turns and Bedrock read only `content`, so their text parts were sent empty.
- An empty file part is refused with `InvalidDataContent`.
- `UnsupportedFunctionality.provider` is a short provider id: `openai`, `anthropic`, `google`, `bedrock`, `azure-openai`, or the backend behind an OpenAI-compatible base URL (`groq`, `mistral`, `ollama`, ...), else `openai-compatible`. The Go SDK uses the same ids.
- Model ids are matched without regard to case when deciding which files a model takes.
- Traces show a message built from parts part by part: text as text, and a file as its media type, size and filename, never its bytes.
- Shared fixtures in `test-fixtures/lm/media_requests.json` and `media_caps.json`, the provider request shapes and capability rules the other SDKs test against.

### Upgrade

- `Message` has a new public field. Code that builds it with a struct literal must set `parts` (usually `Vec::new()`) or use a constructor. sdk-typescript's native binding does this, in `TryFrom<JsMessage> for Message`.
- `SdkError` is now `#[non_exhaustive]`, and has three new variants. A binding that matches it exhaustively needs a `_` arm, and can read `code()` there.
- `ContentPart`, `FileData` and `FilePart` are `#[non_exhaustive]`, so later releases can add a part kind, a stored-file reference or a field without breaking callers. Build a `FilePart` with `FilePart::new` or `FilePart::from_string`, not a struct literal.
- URL file data is refused with `UnsupportedFunctionality` for now; downloads come in a later release. Files are refused on Azure OpenAI, Bedrock and the OpenAI-compatible providers other than OpenAI itself.

## 0.4.0 - 2026-12-04

### Added

- `Worker::set_instance_timer` sets a timer by key, due a `std::time::Duration` after the runtime accepts it, on the agent instance a run belongs to, through the Engine's new `SetInstanceTimer` RPC, and returns it as `instance_timers::InstanceTimerInfo`. The worker adds the run's lease authority to the request, so the runtime takes the timer only from the attempt that holds the run, and a retry of the same step returns the timer it first set. A runtime without timer keys answers `ErrorCode::InstanceTimersNotEnabled`, so a binding can fall back to its older path without reading the message.
- `Worker::cancel_instance_timer` cancels an instance's timer by key and answers what it found as `InstanceTimerCancelOutcome`: `CancelledPending`, `CancelledFired` (the timer had fired and its event, not yet taken, is withdrawn), `AlreadyTaken`, `AlreadyCancelled` or `NotFound`, with the timer as it now stands. `InstanceTimerCancelOutcome` is `#[non_exhaustive]`, so a binding that matches on it needs an arm for outcomes added later. A refusal keeps the runtime's `tonic::Status` as its `source()`. A retried cancel is safe: the runtime keeps one cancel per step, so retrying it while the runtime catches up writes nothing more.
- `TriggerSpec` gains `key_field`, `mapping_provider` and `thread_field`, so a worker can register an agent's triggers with how each event finds its instance and thread: the payload field naming the user, the provider whose verified mappings resolve it, and the field grouping events into a thread. All are optional; workflow triggers leave them empty and encode as before.
- The runtime's tool policy outcomes for a durable tool call. `BeginActivation` can return `APPROVAL_REQUIRED`, with the approval request's id, when a call needs a person's approval, or `DENIED`, with the JSON result the call returns, such as `{"error":"rejected"}`. Neither starts the call. `ActivationDecision` gains `ApprovalRequired` and `Denied` for them.
- `BeginActivationRequest.requires_confirmation`. A binding sets it on a TOOL begin whose call its tool policy path holds for approval, so the runtime requires approval whatever the agent's registration says, and refuses the begin on a run the policy doesn't decide.
- `WorkerConfig::tool_policy_v1`, off by default. A binding that handles the two outcomes, `CommitApprovalWait` and `requires_confirmation` sets it, and only then does the worker advertise the `tool_policy_v1` protocol capability, and only with durable activation. The capability means the worker understands the policy, not that any run is under it. When the runtime negotiates it, each dispatch's metadata carries `tool_policy_v1: "true"`, so a language binding can tell whether its session may meet the new outcomes.
- `EngineClient::commit_approval_wait` and `ActivationAdapter::commit_approval_wait` make a run wait for the approval requests its attempt got. The runtime writes the requests and the run's pause together and releases the run's lease. A repeated commit of the same requests replays the first.

### Upgrade

- Adding public fields to `TriggerSpec` breaks code that builds it with a full struct literal, so this ships in a minor release, 0.4.0, not a patch. A binding that builds `TriggerSpec` field by field ends its literal with `..Default::default()`, or sets the three new fields.
- `ActivationDecision` has two new variants. Bindings that match it exhaustively must handle `ApprovalRequired` and `Denied` before taking this release; sdk-typescript refuses them, since it has no tool policy yet.
- `BeginActivationRequest` has a new field. A binding that builds it with a struct literal must set `requires_confirmation` or end the literal with `..Default::default()`.
- A binding keeps today's behavior unless it sets `WorkerConfig::tool_policy_v1`. `WorkerConfig` has the new field, so a struct literal of it must set the field or start from `WorkerConfig::new`.
- A binding that commits an approval wait ends the attempt with a `workflow.paused` response whose metadata carries `approval_wait_id`. A pull worker then ends the job without `CompleteJob`, as it does after a timer suspension, since the runtime already wrote the run's pause and released its lease.

## 0.3.17 - 2026-12-01

### Fixed

- Gemini answers no longer stop at 2,048 output tokens when the caller sets no `max_tokens`. The Google provider sent `maxOutputTokens: 2048` by default, and Gemini 3.x counts its thinking tokens against that limit, so ordinary answers ended with `finishReason: MAX_TOKENS`. The field is now left out when unset, so Gemini applies the model's own output limit (65,536 tokens on current models), as the OpenAI provider already does. An explicit `max_tokens` is still sent.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.17 in their own patch releases to stop Gemini answers being cut off.

## 0.3.16 - 2026-12-01

### Fixed

- Claude web search answers cite their sources. `web_search_20260209` defaults to dynamic filtering, where Claude searches from inside code execution, reads the code's output and writes an answer with no citations, so `citations` stayed empty for Claude in 0.3.15. Web search is now called directly (`allowed_callers: ["direct"]`), so the results enter Claude's context and the answer cites them. Search-heavy answers use more input tokens as a result.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.16 in their own patch releases to get Claude's citations.

## 0.3.15 - 2026-11-30

### Added

- `GenerateResponse.citations` lists the sources a provider cited, as `Citation { url, title, cited_text }`, and is empty when it cited none. Anthropic fills it from the `citations` on text blocks, including `citations_delta` events while streaming, and Gemini from `groundingMetadata.groundingChunks`, which arrives on the last chunk of a stream. Gemini's `url` is a `vertexaisearch.cloud.google.com` redirect, with the source's domain as `title`. Other providers return an empty list for now.

### Fixed

- Report the worker's CPU and memory use to the runtime. Capacity reports always sent 0 for both, so the runtime's check that stops adding slots to a worker at its CPU or memory target never fired, and a worker close to its memory limit kept taking more runs, any one of which could get the worker, and every run on it, killed. Each report now carries the container's memory working set (usage less reclaimable page cache) over its memory limit and its CPU time since the last report over its CPU quota, both read from the container's cgroup (v2, then v1). Without a cgroup or a limit, as on macOS or in an unlimited container, they stay 0, which the runtime treats as unknown.
- Claude and Gemini answers that use built-in web search keep their sources. Before, the Anthropic and Gemini parsers dropped citations, web search results and grounding metadata, and `raw` was rebuilt from what they kept, so no source URL reached the caller. `raw` is now the provider's response body unchanged for non-streaming Anthropic and Gemini calls, so it also holds the web search results and Gemini's `webSearchQueries`.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.15 in their own patch releases to report usage, and must expose `citations` before SDK users see it.

## 0.3.14 - 2026-11-20

### Fixed

- Self-hosted workers accept their service key in `AGNT5_API_KEY`, as Go workers already do. Hosts such as Railway and Render set variables from their dashboards but don't mount files, and a worker given only `AGNT5_API_KEY` used to skip discovery and connect without a token. The key turns on discovery only when `AGNT5_API_KEY_FILE` is unset, the worker has no AGNT5 workload identity, and none of `AGNT5_COORDINATOR_ENDPOINT`, `AGNT5_ENGINE_URL`, `AGNT5_PROJECT_ID` or `AGNT5_DEPLOYMENT_ID` is set, so `agnt5 dev` and workers that AGNT5 runs connect as before. `AGNT5_API_KEY_FILE` wins when both are set, and bootstrap mTLS still needs the key in a file.
- Stop dropping run spans when trace export falls behind. Every h2, hyper, tonic and tower span from the worker's own gRPC connections, including the OTLP exporter's, used to become an OpenTelemetry span and was discarded only at export, so a handful of runs filled the batch span processor's 2048-span queue with them. Whenever export was slower than that traffic, the queue stayed full and the run spans ending behind it were dropped, with the single warning `BatchSpanProcessor dropped a Span due to queue full/internal errors`. Only the SDK's own `tracing` spans (`agnt5*` targets) become OpenTelemetry spans now, and spans created through the OpenTelemetry API, such as component spans, are unchanged. Set `AGNT5_OTEL_SPAN_FILTER` to an `EnvFilter` directive to choose the spans yourself, for example `agnt5=trace,h2=trace` to look at transport spans while debugging.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.14 in their own patch releases to include these fixes.

## 0.3.13 - 2026-11-20

### Security

- Workers that AGNT5 runs send a runtime workload token on every worker call, as self-hosted workers already do. When `AGNT5_WORKLOAD_BROKER_URL` and `AGNT5_WORKLOAD_TOKEN_FILE` are both set and `AGNT5_API_KEY_FILE` is not, the worker trades the pod's identity token from `AGNT5_WORKLOAD_TOKEN_FILE` at the broker's `/internal/workload/token` endpoint for an `agnt5-runtime` token, and sends it as `authorization: Bearer` on `WorkerCoordinatorService`, `EngineService` and `ExecutionEngineService/EventStream` calls. It refreshes a minute before expiry, reading the identity file again so a rotated identity is picked up. If the broker is unreachable at startup, the worker logs a warning, connects without a token and keeps retrying. Self-hosted workers and local development are unchanged.

### Fixed

- Structured output and tools marked `strict` work with OpenAI. Before, strict mode, the default for `JsonSchemaFormat`, failed with a 400 for most schemas. For the Responses API, Azure OpenAI and `OpenAiChatProvider` on `api.openai.com`, a strict schema is now rewritten into the form strict mode accepts: every object with `properties` gets `additionalProperties: false` and lists them all in `required`, a one-entry `allOf` or a `$ref` with siblings becomes a one-entry `anyOf`, and a root `$ref` is replaced by its definition. An optional scalar with no default, or an optional property that refers back into a recursive definition, also allows `null`, so the answer can hold `null` where the caller's schema left the property out. Other OpenAI-compatible providers and non-strict formats get the schema as given.
- Give self-hosted workers durable steps and sleeps without a configured artifact identity. When `AGNT5_ACTIVATION_ARTIFACT_SHA256` is unset, derive the identity from the deployment ID instead of falling back to legacy checkpoints, where a sleep restarts after a crash. A UUID deployment ID uses the control plane's canonical form, so hosted workers derive what the control plane would configure, and a configured identity always wins.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.13 in their own patch releases to include these changes.

## 0.3.12 - 2026-11-05

### Fixed

- Keep ordinary request log streaming off the durability path. Send SSE-only log copies through a bounded best-effort channel so a missing or full log transport cannot delay activations or checkpoints. Explicit streaming requests retain their ordered event flushes, and durable records still wait for their acknowledgments.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.12 in their own patch releases to include this fix.

## 0.3.11 - 2026-11-03

### Fixed

- Batch compatible acknowledged lifecycle checkpoints waiting within one run, reducing cumulative acknowledgment round trips for concurrent work. Preserve pull-mode durability acknowledgments, queued-event ordering, and independent progress across runs.
- Settle in-flight checkpoint groups independently of caller cancellation, retain structured errors for affected waiters, and block later writes after an uncertain persistence outcome.
- Stop push lease renewal after an uncertain checkpoint failure so the lease can expire for recovery when the revoked response is suppressed.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.11 in their own patch releases to include these fixes.

## 0.3.10 - 2026-10-30

### Changed

- Lower the default pull lease from 5 minutes to 60 seconds (`AGNT5_CLAIM_TIMEOUT_MS`). A live worker renews at half the lease, so only a crashed worker's runs see the difference: another worker takes them after about a minute instead of five. Set `AGNT5_CLAIM_TIMEOUT_MS`, or `claim_timeout_ms` / `claimTimeoutMs` on the worker, to keep the old value.

### Fixed

- Fail a pull run with `RESULT_REFUSED` when the runtime refuses its result, for example a pause record over the 1 MB journal record limit. Previously the worker sent the same refused completion three times, gave up, and left the run `assigned` with the error only in the worker log, so Studio kept showing an approval nobody could answer. The failure carries the runtime's reason, keeps the lease, attempt and held lifecycle records, and is not retried, because a rerun produces the same result. A completion the runtime refuses is no longer resent; connection errors and timeouts still retry as before.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.10 in their own releases to include these changes.

## 0.3.9 - 2026-10-07

### Maintenance

- Remove an unused telemetry environment setting from the shutdown test. Runtime behavior is unchanged from 0.3.8, including fenced failure responses for escaped worker handler errors.

## 0.3.8 - 2026-10-06

### Fixed

- Return a failure response when a worker handler returns an error, including a Python `BaseException` that escapes an executor. Previously the worker logged the error and dropped the response, leaving the invocation waiting for its lease to expire. Push and pull workers now preserve the invocation identity, attempt, and lease in the failure response. Cancellation, revocation, and durable suspension keep their existing behavior.

### Upgrade

- Python and TypeScript native bindings must adopt core 0.3.8 in their own releases to include this fix.

## 0.3.7 - 2026-10-02

### Fixed

- Drop `temperature` and `top_p` (with a one-time warning) for Claude models that reject them: Opus 4.7 and later, Sonnet 5, Opus 5 and Fable, including Bedrock and Vertex ids. A Python `Agent` with default settings failed with a 400 on all of them. New or unrecognised Claude models are treated as rejecting.
- Raise the default Anthropic `max_tokens` from 1024 to 16384 for those models (4096 for older ones), since thinking counts toward it; Opus 5 answers were cut off mid-sentence. The Anthropic and Bedrock request timeout default rises from 30 s to 10 minutes to match the OpenAI provider.
- OpenAI reasoning models are now every `gpt-N` with N ≥ 5 plus the o-series, from one shared rule.
- Bedrock cross-region inference profile ids (`us.anthropic.…`, `eu.`, `apac.`, `global.`) route to their model family instead of failing as unsupported.
- Claude Haiku accepts sampling parameters only up to 4.5 (Opus and Sonnet up to 4.6).

### Added

- `ReasoningEffort::None` and `ReasoningEffort::Low`. gpt-6 accepts `none`/`low`/`medium`/`high` and rejects `minimal`; gpt-5 keeps `minimal`. Gemini maps `none` to `minimal`.

## 0.3.6 - 2026-10-01

### Fixed

- Export trace spans with the worker resource (`service.name=agnt5-worker`, `service.version`, `agnt5.*`). The span filter did not forward the provider resource to the OTLP exporter, so Python and TypeScript traces had an empty resource and never appeared in trace listing. The filter now also forwards `force_flush` and `shutdown_with_timeout`.
- Treat the gpt-6 family as OpenAI reasoning models, like gpt-5 and the o-series: no `temperature` or `top_p` in the request and `max_completion_tokens` instead of `max_tokens`. gpt-6 rejects both with a 400, so every Python call to `gpt-6-luna` failed.

## 0.3.5 - 2026-10-01

### Fixed

- Populate the parsed structured `object` for non-streaming OpenAI responses when JSON or JSON-schema output is requested. Previously only the streaming path and other providers parsed it, so Python `structured_output` and TypeScript `structuredOutput` were empty for OpenAI models. Invalid JSON is logged and leaves `object` unset; the raw text is still returned (AGNT5-1371, AGNT5-1416).

## 0.3.4 - 2026-09-25

- Add the bounded structured assertions built-in shared by native SDKs and runtime.
- Validate online recipes against parsed evidence requirements before activation.

## 0.3.3 - 2026-09-22

### Fixed

- Reconnect pull-only workers after certificate rotation, including rebuilding cached engine channels; token refresh on the same certificate does not restart the worker.

- Keep discovered project/deployment authority and pull mode on the connection instead of rewriting process environment variables; reject reuse of a cached certificate manager for a different authority.

- Propagate the certificate-assigned worker ID into pull execution, lifecycle checkpoints, and activation authority. This fixes `authority_stale` failures when opt-in mTLS workers execute tasks; bearer workers keep their configured ID.

## 0.3.2 - 2026-09-22

### Added

- Opt-in external-worker mTLS with durable authentication selection and certificate-bound workload tokens. Existing bearer workers retain their default behavior.
- Persist renewal request identity and replacement key before sending a request, so a lost response can be recovered after restart without enrolling another worker.
- Trust runtime and control-plane server certificates through system roots or `AGNT5_WORKER_SERVER_CA_FILE`, independently of the workload certificate issuer.

### Upgrade

- Commission the policy-aware control plane, recoverable renewal endpoint, and dedicated runtime mTLS listener before enabling `AGNT5_WORKER_MTLS_ENABLED=true`. Mount a private persistent `AGNT5_WORKER_SESSION_DIR`. Once selected, mTLS remains pinned across restart and cannot silently downgrade to bearer authentication.

## 0.3.1 - 2026-09-13

### Fixed

- Drain accepted pull assignments through their handler and completion acknowledgement on intentional shutdown (AGNT5-1129), within one shared 25-second budget.
- Route Unix SIGTERM through graceful shutdown, stop idle polls promptly, and retain existing lease fencing and expiry when a grant outcome is ambiguous.
- Stop pending registration and poll setup when shutdown has already been requested; cancel remaining handlers and renewal tasks if the drain deadline expires.

## 0.3.0

### Changed

- Workers now default to pull assignment when `AGNT5_WORKER_MODE` is unset or empty. Set `AGNT5_WORKER_MODE=push` to retain push dispatch. Registration reports the resolved mode consistently.

### Added

- Optional `display_parent_correlation_id` in the durable activation wire contract, allowing agent iteration display ancestry without changing activation identity or replay keys. Deploy compatible runtime readers before enabling SDK writers.
- Shared conformance contracts for worker assignment, display ancestry, and current Engine checkpoint transport.

### Verified

- A real gRPC regression test proves that worker run and step checkpoints use current `EngineService.Append` with the derived runtime endpoint. Missing or invalid current Engine configuration fails startup instead of selecting the deprecated checkpoint RPC.

### Upgrade

- This is a minor release because the worker assignment default changes. Deployments relying on implicit push must set `AGNT5_WORKER_MODE=push` before upgrading.
- Python and TypeScript consumers must adopt the new core version in their own releases; Go implements the shared contracts independently.
