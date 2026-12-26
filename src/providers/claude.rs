use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::adapter::{inspect_executable, resolve_executable, AdapterState};
use crate::error::classify_provider_failure;
use crate::lifecycle::DeliveryState;
use crate::{
    AccountCredits, AccountUsageProbeSpec, AccountUsageReport, AccountUsageSnapshot,
    AccountUsageWindow, AccountUsageWindowKind, AdapterOutput, AgentAdapter, AgentTask,
    AgentTaskActivity, AgentTaskActivityKind, AgentTaskUsage, AgentTranscriptEntry, AgentWorkflow,
    AgentWorkflowAgent, AgentWorkflowAgentState, AgentWorkflowPhase, ApprovalDecision,
    ApprovalReason, ApprovalRequest, AuthenticationProbeSpec, AutoCompactionPolicy,
    CatalogProbeSpec, CommandSpec, CompactionTrigger, ContextCompaction, ContextWindowUsage,
    HarnessAuthentication, HarnessCatalogStatus, HarnessControlGroup, HarnessControlKind,
    HarnessControlOption, HarnessModel, HarnessModelCatalog, HarnessReasoningEffort,
    InteractionRequest, LaunchContextCapabilities, McpServerConfig, PermissionMode,
    PermissionSupport, Provider, ProviderReadiness, ProviderTerminalFailure, QuestionAnswer,
    QuestionRequest, Result, RunStatus, RuntimeError, ToolCallStatus, ToolImage,
    TransportExitStatus, TurnCapabilities, TurnEvent, TurnRequest, Usage,
};

const CLAUDE_STATE_KEY: &str = "claude.native_tasks";
const MAX_NATIVE_TASKS: usize = 32;
const MAX_RETIRED_TASKS: usize = 128;
const MAX_TASK_FIELD_CHARS: usize = 4_000;
/// Agents kept per workflow; the rest are counted in `omitted_agents`.
const MAX_WORKFLOW_AGENTS: usize = 100;
/// Phases kept per workflow.
const MAX_WORKFLOW_PHASES: usize = 32;
/// Most recent script log lines kept per workflow.
const MAX_WORKFLOW_LOGS: usize = 10;
/// Bound for each workflow text field (labels, previews, log lines). Every
/// update carries the whole workflow, so these stay short.
const MAX_WORKFLOW_TEXT_CHARS: usize = 240;
/// A workflow tick that only moves counters (tokens, tool calls, latest
/// tool) is re-emitted once per this many ticks; any other change at once.
const WORKFLOW_COUNTER_TICKS: u32 = 5;
/// Background tasks named when explaining what replacing a process would stop.
const MAX_BACKGROUND_SUMMARY: usize = 5;
/// How long a retained turn waits for Claude's follow-up answer after its
/// background tasks drain. Claude starts it immediately after the task
/// notification, so this only bounds a notification it does not answer.
const FOLLOW_UP_GRACE: Duration = Duration::from_secs(3);
/// Request ID of the native interrupt the runtime sends to a retained turn.
const INTERRUPT_REQUEST_ID: &str = "temps-agent-runtime-interrupt";
const SESSION_TITLE_REQUEST_ID: &str = "temps-agent-runtime-session-title";
/// Starts the ID of every context usage request; the rest is unique to the turn
/// that asked, so an answer that arrives late is never taken for the next turn's.
const CONTEXT_USAGE_REQUEST_PREFIX: &str = "temps-agent-runtime-context-usage-";
/// Claude Code's own client titles from at most this much of the prompt.
const SESSION_TITLE_DESCRIPTION_CHARS: usize = 1000;
/// Upper bound on user messages one turn may submit, its prompt included.
const MAX_TURN_MESSAGES: usize = 32;

// This helper runs on the selected execution host. It reads Claude Code's
// existing OAuth credential without modifying it and prints only normalized
// quota metadata. The access and refresh tokens never cross stdout or argv.
const CLAUDE_ACCOUNT_USAGE_SCRIPT: &str = r#"
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const childProcess = require("node:child_process");
const crypto = require("node:crypto");

const marker = "temps_agent_runtime_account_usage";
const maxCredentialBytes = 1024 * 1024;
const maxResponseBytes = 256 * 1024;

function emit(value) {
  process.stdout.write(JSON.stringify({ type: marker, ...value }) + "\n");
}

function unavailable(reason, retryable) {
  emit({ status: "unavailable", reason, retryable });
}

function parseCredential(raw) {
  try {
    const parsed = JSON.parse(raw);
    const oauth = parsed && parsed.claudeAiOauth;
    return oauth && typeof oauth.accessToken === "string" ? oauth : null;
  } catch {
    return null;
  }
}

function fileCredential() {
  const root = process.env.CLAUDE_CONFIG_DIR || process.env.CLAUDE_HOME || path.join(os.homedir(), ".claude");
  const file = path.join(root, ".credentials.json");
  try {
    const stat = fs.statSync(file);
    if (!stat.isFile() || stat.size > maxCredentialBytes) return null;
    return parseCredential(fs.readFileSync(file, "utf8"));
  } catch {
    return null;
  }
}

function keychainCredential() {
  if (process.platform !== "darwin") return null;
  const account = os.userInfo().username;
  // Claude Code keys a non-default config directory's login by a suffix of
  // the configured value's hash, exactly as configured (NFC, not resolved):
  // a resolved form could match another profile's login. An explicit profile
  // never borrows the host's unsuffixed login either.
  const selector = process.env.CLAUDE_CONFIG_DIR || process.env.CLAUDE_HOME;
  const service = selector
    ? "Claude Code-credentials-" + crypto.createHash("sha256").update(selector.normalize("NFC")).digest("hex").slice(0, 8)
    : "Claude Code-credentials";
  const lookups = [
    ["find-generic-password", "-a", account, "-w", "-s", service],
    ["find-generic-password", "-w", "-s", service],
  ];
  for (const args of lookups) {
    try {
      const result = childProcess.spawnSync("/usr/bin/security", args, {
        encoding: "utf8",
        timeout: 2000,
        maxBuffer: maxCredentialBytes,
        stdio: ["ignore", "pipe", "ignore"],
      });
      if (result.status === 0) {
        const credential = parseCredential(result.stdout);
        if (credential) return credential;
      }
    } catch {}
  }
  return null;
}

function number(value) {
  if (typeof value !== "number" && (typeof value !== "string" || value.trim() === "")) return null;
  const parsed = typeof value === "number" ? value : Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function resetSeconds(value) {
  const numeric = number(value);
  if (numeric !== null) return Math.floor(numeric > 100000000000 ? numeric / 1000 : numeric);
  if (typeof value !== "string") return null;
  const millis = Date.parse(value);
  return Number.isFinite(millis) ? Math.floor(millis / 1000) : null;
}

function planLabel(oauth) {
  if (typeof oauth.subscriptionType !== "string" || !oauth.subscriptionType) return null;
  const subscription = oauth.subscriptionType[0].toUpperCase() + oauth.subscriptionType.slice(1);
  const tier = typeof oauth.rateLimitTier === "string" ? oauth.rateLimitTier.split("_").pop() : null;
  return tier ? `${subscription} ${tier}` : subscription;
}

function window(id, kind, label, value, durationMinutes) {
  if (!value || typeof value !== "object") return null;
  const used = number(value.utilization ?? value.percent);
  if (used === null) return null;
  return {
    id,
    ...(label ? { label } : {}),
    kind,
    used_percent: used,
    duration_minutes: durationMinutes,
    resets_at_unix_seconds: resetSeconds(value.resets_at ?? value.resetsAt),
  };
}

function normalizedWindows(body) {
  const windows = [];
  const known = [
    ["five_hour", "session", null, 300],
    ["seven_day", "weekly", null, 10080],
    ["seven_day_opus", "weekly", "Opus", 10080],
    ["seven_day_sonnet", "weekly", "Sonnet", 10080],
    ["seven_day_omelette", "weekly", "Omelette", 10080],
  ];
  for (const [id, kind, label, duration] of known) {
    const parsed = window(id, kind, label, body[id], duration);
    if (parsed) windows.push(parsed);
  }
  if (Array.isArray(body.limits)) {
    for (const limit of body.limits) {
      if (!limit || limit.kind !== "weekly_scoped") continue;
      const dimension = limit.scope && limit.scope.model ? "model" : "surface";
      const scope = limit.scope && limit.scope[dimension];
      if (!scope || typeof scope !== "object") continue;
      const nativeId = typeof scope.id === "string" && scope.id ? scope.id : null;
      const label = typeof scope.display_name === "string" && scope.display_name
        ? scope.display_name
        : nativeId;
      if (!label) continue;
      const id = `weekly_scoped:${dimension}:${nativeId || label.toLowerCase().replace(/[^a-z0-9]+/g, "_")}`;
      const parsed = window(id, "weekly", label, limit, 10080);
      if (!parsed) continue;
      const existing = windows.findIndex((candidate) => candidate.id === id);
      if (existing === -1) windows.push(parsed);
      else windows[existing] = parsed;
    }
  }
  return windows;
}

async function main() {
  // Match Claude Code on macOS: its current login lives in Keychain. A
  // leftover credentials file can contain an expired token from an old login,
  // so it is tried only if the Keychain login is missing or rejected.
  const sources = process.platform === "darwin"
    ? [keychainCredential, fileCredential]
    : [fileCredential];
  const tried = new Set();
  let oauth;
  let response;
  for (const source of sources) {
    const candidate = source();
    if (!candidate || tried.has(candidate.accessToken)) continue;
    tried.add(candidate.accessToken);
    oauth = candidate;
    try {
      response = await fetch("https://api.anthropic.com/api/oauth/usage", {
        headers: {
          Authorization: `Bearer ${oauth.accessToken}`,
          Accept: "application/json",
          "anthropic-beta": "oauth-2025-04-20",
        },
        redirect: "error",
        signal: AbortSignal.timeout(10000),
      });
    } catch {
      unavailable("The Claude account-usage endpoint could not be reached", true);
      return;
    }
    if (response.status !== 401 && response.status !== 403) break;
  }
  if (!oauth) {
    unavailable("Claude Code is not authenticated on this execution host", false);
    return;
  }
  if (response.status === 401 || response.status === 403) {
    unavailable("Claude Code authentication is expired or was rejected", false);
    return;
  }
  if (!response.ok) {
    unavailable(`The Claude account-usage endpoint returned HTTP ${response.status}`, response.status >= 500 || response.status === 429);
    return;
  }
  const declaredLength = number(response.headers.get("content-length"));
  if (declaredLength !== null && declaredLength > maxResponseBytes) {
    unavailable("The Claude account-usage response exceeded the SDK limit", false);
    return;
  }
  if (!response.body) {
    unavailable("Claude returned an empty account-usage response", true);
    return;
  }
  const reader = response.body.getReader();
  const chunks = [];
  let responseBytes = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    responseBytes += value.byteLength;
    if (responseBytes > maxResponseBytes) {
      await reader.cancel();
      unavailable("The Claude account-usage response exceeded the SDK limit", false);
      return;
    }
    chunks.push(value);
  }
  const bytes = new Uint8Array(responseBytes);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  let body;
  try {
    body = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    unavailable("Claude returned malformed account-usage data", false);
    return;
  }
  const windows = normalizedWindows(body);
  if (windows.length === 0) {
    unavailable("Claude returned no account quota windows", true);
    return;
  }
  emit({
    status: "available",
    usage: {
      provider: "claude",
      plan: planLabel(oauth),
      windows,
      credits: null,
    },
  });
}

main().catch(() => unavailable("Claude account usage could not be read", true));
"#;

fn claude_effort_label(effort: &str) -> &str {
    match effort {
        "off" => "Off",
        "low" => "Low",
        "medium" => "Medium",
        "high" => "High",
        "xhigh" => "Extra high",
        "max" => "Max",
        "ultracode" => "Ultra code",
        value => value,
    }
}

fn claude_catalog_model(
    model: &Value,
    default_resolved: Option<&str>,
    ultracode_available: bool,
) -> Option<HarnessModel> {
    let id = model.get("value")?.as_str()?;
    let label = model
        .get("displayName")
        .and_then(Value::as_str)
        .unwrap_or(id);
    let native_effort_ids = model
        .get("supportedEffortLevels")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    let default_effort = native_effort_ids
        .iter()
        .copied()
        .find(|effort| *effort == "high")
        .or_else(|| native_effort_ids.first().copied());
    let resolved = model.get("resolvedModel").and_then(Value::as_str);
    let supports_adaptive_thinking = model
        .get("supportsAdaptiveThinking")
        .and_then(Value::as_bool)
        == Some(true);
    let supports_disabled_thinking = supports_adaptive_thinking
        && !resolved.is_some_and(|model| model.contains("fable") || model.contains("mythos"));
    let mut effort_ids = Vec::with_capacity(native_effort_ids.len() + 2);
    if supports_disabled_thinking {
        effort_ids.push("off");
    }
    effort_ids.extend(native_effort_ids.iter().copied());
    if ultracode_available && native_effort_ids.contains(&"xhigh") {
        effort_ids.push("ultracode");
    }
    Some(HarnessModel {
        id: id.into(),
        label: label.into(),
        description: model
            .get("description")
            .and_then(Value::as_str)
            .filter(|description| !description.is_empty())
            .map(str::to_string),
        context_window_tokens: advertised_context_window(model),
        is_default: default_resolved.is_some() && resolved == default_resolved,
        reasoning_efforts: effort_ids
            .into_iter()
            .map(|effort| HarnessReasoningEffort {
                id: effort.into(),
                label: claude_effort_label(effort).into(),
                description: match effort {
                    "off" => Some("Disable adaptive thinking for this session.".into()),
                    "ultracode" => Some(
                        "Use xhigh effort with Claude Code's dynamic workflow orchestration for this session."
                            .into(),
                    ),
                    _ => None,
                },
                is_default: Some(effort) == default_effort,
            })
            .collect(),
        service_tiers: Vec::new(),
    })
}

fn advertised_context_window(model: &Value) -> Option<u64> {
    if let Some(tokens) = model
        .get("contextWindow")
        .or_else(|| model.get("context_window"))
        .or_else(|| model.get("contextWindowTokens"))
        .and_then(Value::as_u64)
    {
        return Some(tokens);
    }
    ["value", "resolvedModel", "displayName", "description"]
        .into_iter()
        .filter_map(|key| model.get(key).and_then(Value::as_str))
        .find_map(context_window_from_label)
}

fn context_window_from_label(value: &str) -> Option<u64> {
    let normalized = value.to_ascii_lowercase();
    if normalized.contains("[1m]") || normalized.contains("1m context") {
        Some(1_000_000)
    } else if normalized.contains("[200k]") || normalized.contains("200k context") {
        Some(200_000)
    } else {
        None
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct ClaudeNativeState {
    tasks: BTreeMap<String, AgentTask>,
    /// Recent terminal identities outlive their turn without occupying live slots.
    #[serde(default)]
    retired_tasks: VecDeque<AgentTask>,
    /// Last usage emitted per tracked or recently retired task, for enrichment dedup.
    #[serde(default)]
    task_usage: BTreeMap<String, AgentTaskUsage>,
    background_task_ids: BTreeSet<String>,
    tool_use_to_task: BTreeMap<String, String>,
    tool_names: BTreeMap<String, String>,
    /// Inputs of `Bash` calls still in flight. A background shell's result
    /// is filed under its task, apart from the call that carried the
    /// command, so the result repeats it. Only `Bash` inputs are kept: they
    /// are small, while other tools' inputs can hold whole files.
    #[serde(default)]
    bash_inputs: BTreeMap<String, Value>,
    effective_permission_mode: Option<PermissionMode>,
    permission_mode_before_plan: Option<PermissionMode>,
    result_seen: bool,
    /// This turn is an explicit `/compact` request, so compaction it reports
    /// is manual rather than automatic.
    manual_compaction_turn: bool,
    /// Trigger of the compaction Claude reported as in progress, if any.
    open_compaction: Option<CompactionTrigger>,
    /// Claude reported the open compaction succeeded; its boundary follows.
    open_compaction_succeeded: bool,
    /// This turn runs on a retained process that outlives it, so background
    /// work does not need the turn to keep stdin open.
    retained_turn: bool,
    /// Claude started a follow-up turn of its own (a task notification
    /// woke the parent agent) after this turn's first result.
    follow_up_active: bool,
    /// Every background task finished after the result; Claude normally
    /// answers each notification with a follow-up turn that may still start.
    awaiting_follow_up: bool,
    /// Lifecycle of each user message this turn submitted, keyed by the
    /// message UUID Claude echoes in `command_lifecycle` frames.
    own_commands: BTreeMap<String, String>,
    #[serde(default)]
    identified_commands: BTreeSet<String>,
    /// The CLI reports `command_lifecycle`, so turn completion can wait for
    /// this turn's own messages instead of trusting the first `result`.
    lifecycle_seen: bool,
    /// Claude acknowledged the runtime's native interrupt.
    interrupting: bool,
    #[serde(default)]
    read_now_interrupt: bool,

    /// Workflow ticks since each workflow task's snapshot was last emitted.
    #[serde(default)]
    workflow_quiet_ticks: BTreeMap<String, u32>,
    /// Workflow tasks whose counters changed since their snapshot was last
    /// emitted.
    #[serde(default)]
    workflow_unsent: BTreeSet<String>,
    /// Description to title the session from; taken when the title request
    /// is written after the turn's first frame.
    #[serde(default)]
    session_title_description: Option<String>,
    /// The host asked for this turn's context breakdown
    /// (`harness_options.context_breakdown`); cleared when the request is
    /// written after the turn's first frame.
    #[serde(default)]
    context_breakdown_wanted: bool,
    /// The context usage request this turn is waiting on.
    #[serde(default)]
    context_usage_request: Option<String>,
}

fn accept_input_receipt(previous: &str, next: &str) -> bool {
    if !matches!(
        next,
        "queued" | "started" | "completed" | "cancelled" | "discarded"
    ) {
        return false;
    }
    if matches!(previous, "completed" | "cancelled" | "discarded") {
        return previous == next;
    }
    !(previous == "started" && next == "queued")
}

impl ClaudeNativeState {
    /// Every message this turn submitted has finished (answered or cancelled).
    ///
    /// A message written but not yet reported (`pending`) is unfinished: a
    /// reply Claude was already composing can arrive before it is queued.
    fn own_commands_done(&self) -> bool {
        !self.lifecycle_seen
            || self
                .own_commands
                .values()
                .all(|state| !matches!(state.as_str(), "pending" | "queued" | "started"))
    }

    /// This turn's own exchange is over: Claude has answered every message the
    /// turn submitted and is not composing an answer of its own.
    fn answered(&self) -> bool {
        self.result_seen && !self.follow_up_active && self.own_commands_done()
    }

    /// Background work that keeps this turn open after its answer.
    ///
    /// A one-shot process dies with its turn, so all of it does. A retained
    /// process outlives the turn and is parked with whatever still runs, so
    /// only background subagents (and kinds this adapter does not know) hold
    /// the turn: their results are part of the answer. A background shell
    /// does not -- a dev server or watcher never ends, and holding the turn
    /// for it left the conversation "running" with nothing to show. When a
    /// shell ends, Claude's answer to its notification arrives while the
    /// process is parked and is resumed as a continuation.
    fn holds_turn_open(&self) -> bool {
        if !self.retained_turn {
            return !self.background_task_ids.is_empty();
        }
        self.background_task_ids
            .iter()
            .any(|id| self.tasks.get(id).is_none_or(|task| task.kind != "shell"))
    }
}

/// Generate a random RFC 4122 version 4 UUID for a submitted user message.
///
/// Claude stores it as the transcript message ID, so it must be unique; it
/// need not be unpredictable.
fn new_message_uuid() -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let mut bytes = [0_u8; 16];
    for (half, chunk) in bytes.chunks_mut(8).enumerate() {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u64(sequence);
        hasher.write_u128(now);
        hasher.write_usize(half);
        chunk.copy_from_slice(&hasher.finish().to_le_bytes());
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Encode one stream-JSON user message carrying `uuid` for lifecycle tracking.
fn user_message_frame(text: &str, uuid: Option<&str>) -> Result<Vec<u8>> {
    let mut frame = json!({
        "type": "user",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": text}]
        },
        "parent_tool_use_id": null
    });
    if let Some(uuid) = uuid {
        frame["uuid"] = Value::String(uuid.to_string());
    }
    serde_json::to_vec(&frame).map_err(|error| RuntimeError::Protocol {
        provider: Provider::Claude,
        message: format!("could not encode user message: {error}"),
    })
}

/// Claude's stop request.
///
/// `cancel_queued` (the `interrupt_cancel_queued_v1` capability) cancels the
/// messages queued behind the turn atomically with the abort, so none of them
/// starts afterwards. A CLI without that capability treats the request as a
/// plain interrupt; the turn then stops each queued message as it starts.
fn interrupt_frame() -> Option<Vec<u8>> {
    serde_json::to_vec(&json!({
        "type": "control_request",
        "request_id": INTERRUPT_REQUEST_ID,
        "request": { "subtype": "interrupt", "cancel_queued": true }
    }))
    .ok()
}

fn claude_permission_mode(value: &str) -> PermissionMode {
    match value {
        "default" | "manual" => PermissionMode::Default,
        "acceptEdits" => PermissionMode::AcceptEdits,
        "plan" => PermissionMode::Plan,
        "bypassPermissions" => PermissionMode::FullAccess,
        other => PermissionMode::Custom(other.to_string()),
    }
}

fn reported_permission_mode(value: &Value) -> Option<PermissionMode> {
    [
        "permissionMode",
        "permission_mode",
        "current_permission_mode",
    ]
    .into_iter()
    .find_map(|key| value.get(key).and_then(Value::as_str))
    .map(claude_permission_mode)
}

fn change_permission_mode(
    native: &mut ClaudeNativeState,
    output: &mut AdapterOutput,
    mode: PermissionMode,
) {
    if native.effective_permission_mode.as_ref() == Some(&mode) {
        return;
    }
    if mode == PermissionMode::Plan {
        if native.effective_permission_mode.as_ref() != Some(&PermissionMode::Plan) {
            native.permission_mode_before_plan = native.effective_permission_mode.clone();
        }
    } else if native.effective_permission_mode.as_ref() == Some(&PermissionMode::Plan) {
        native.permission_mode_before_plan = None;
    }
    native.effective_permission_mode = Some(mode.clone());
    output
        .events
        .push(TurnEvent::PermissionModeChanged { mode });
}

/// Claude Code CLI adapter using its bidirectional stream-JSON protocol.
#[derive(Debug, Clone, Default)]
pub struct Claude {
    executable: Option<PathBuf>,
}

impl Claude {
    /// Rebuild the activity recorded in a Claude transcript, such as a
    /// workflow agent's (see [`AgentWorkflow::agent_transcript_path`]), as
    /// the events a live turn would have emitted: assistant text, reasoning
    /// and tool calls with their results, bounded the same way.
    ///
    /// Tool inputs and outputs are returned as Claude recorded them, which
    /// can include secrets a tool read or printed; filter what you store or
    /// log.
    ///
    /// `transcript` is the JSONL file's contents. A transcript is written
    /// while the agent runs, so a line that is not complete JSON is skipped
    /// rather than treated as an error. Only the last `max_entries` entries
    /// are returned.
    #[must_use]
    pub fn transcript_activity(
        &self,
        transcript: &str,
        max_entries: usize,
    ) -> Vec<AgentTranscriptEntry> {
        let mut state = AdapterState::default();
        let mut entries = std::collections::VecDeque::new();
        for line in transcript.lines() {
            let Ok(frame) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if !matches!(
                frame.get("type").and_then(Value::as_str),
                Some("assistant" | "user")
            ) {
                continue;
            }
            let Ok(output) = self.parse_line(line, &mut state) else {
                continue;
            };
            let timestamp = frame
                .get("timestamp")
                .and_then(Value::as_str)
                .filter(|timestamp| timestamp.len() <= 64)
                .map(str::to_owned);
            // A live turn streams reasoning as deltas; a transcript records
            // it only as `thinking` blocks, which may be redacted to "".
            let reasoning = frame
                .pointer("/message/content")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("thinking"))
                .filter_map(|block| block.get("thinking").and_then(Value::as_str))
                .filter(|text| !text.is_empty())
                .map(|text| TurnEvent::ReasoningDelta {
                    text: text.to_owned(),
                });
            for event in reasoning.chain(output.events) {
                if !matches!(
                    event,
                    TurnEvent::TextDelta { .. }
                        | TurnEvent::ReasoningDelta { .. }
                        | TurnEvent::ToolCall { .. }
                ) {
                    continue;
                }
                if entries.len() == max_entries {
                    entries.pop_front();
                }
                if max_entries > 0 {
                    entries.push_back(AgentTranscriptEntry {
                        timestamp: timestamp.clone(),
                        event,
                    });
                }
            }
        }
        entries.into()
    }

    /// Use an executable path meaningful inside the selected transport.
    pub fn with_executable(path: impl Into<PathBuf>) -> Self {
        Self {
            executable: Some(path.into()),
        }
    }

    fn resolved(&self) -> Option<PathBuf> {
        resolve_executable(self.executable.as_ref(), "claude")
    }

    fn configured_executable(&self) -> PathBuf {
        self.executable
            .clone()
            .unwrap_or_else(|| PathBuf::from("claude"))
    }
}

fn claude_mcp_config(request: &TurnRequest) -> Result<Option<String>> {
    let context = &request.launch_context;
    if context.mcp_servers.is_empty() && !context.strict_mcp_config {
        return Ok(None);
    }

    let mut servers = serde_json::Map::new();
    for (name, server) in &context.mcp_servers {
        let value = match server {
            McpServerConfig::Stdio {
                command,
                args,
                environment_from,
            } => {
                let environment = environment_from
                    .iter()
                    .map(|(target, source)| {
                        (target.clone(), Value::String(format!("${{{source}}}")))
                    })
                    .collect::<serde_json::Map<_, _>>();
                json!({
                    "type": "stdio",
                    "command": command,
                    "args": args,
                    "env": environment,
                })
            }
            McpServerConfig::Http { url, headers_from } => {
                let headers = headers_from
                    .iter()
                    .map(|(header, source)| {
                        (header.clone(), Value::String(format!("${{{source}}}")))
                    })
                    .collect::<serde_json::Map<_, _>>();
                json!({
                    "type": "http",
                    "url": url,
                    "headers": headers,
                })
            }
        };
        servers.insert(name.clone(), value);
    }

    serde_json::to_string(&json!({ "mcpServers": servers }))
        .map(Some)
        .map_err(|error| RuntimeError::Protocol {
            provider: Provider::Claude,
            message: format!("could not encode MCP launch configuration: {error}"),
        })
}

#[async_trait]
impl AgentAdapter for Claude {
    fn provider(&self) -> Provider {
        Provider::Claude
    }

    fn supports_retained_process(&self) -> bool {
        true
    }

    fn executable(&self) -> PathBuf {
        self.configured_executable()
    }

    fn permission_support(&self) -> PermissionSupport {
        PermissionSupport {
            default: true,
            accept_edits: true,
            plan: true,
            full_access: true,
            custom: true,
            live_approvals: true,
            live_questions: true,
        }
    }

    fn launch_context_capabilities(&self) -> LaunchContextCapabilities {
        LaunchContextCapabilities {
            system_prompt_append: true,
            allowed_tools: true,
            stdio_mcp: true,
            http_mcp: true,
            strict_mcp_config: true,
        }
    }

    fn control_groups(&self) -> Vec<HarnessControlGroup> {
        vec![HarnessControlGroup {
            id: "permission_mode".into(),
            label: "Permission".into(),
            kind: HarnessControlKind::Permission,
            options: [
                (
                    "manual",
                    "Always ask",
                    "Ask before edits and commands.",
                    true,
                    false,
                ),
                (
                    "acceptEdits",
                    "Accept file edits",
                    "Allow workspace edits; keep other prompts.",
                    false,
                    false,
                ),
                (
                    "plan",
                    "Plan mode",
                    "Explore and propose changes without editing.",
                    false,
                    false,
                ),
                (
                    "auto",
                    "Auto mode",
                    "Use Claude's background safety classifier.",
                    false,
                    false,
                ),
                (
                    "bypassPermissions",
                    "Bypass",
                    "Skip Claude's permission checks; use only inside isolation.",
                    false,
                    true,
                ),
            ]
            .into_iter()
            .map(
                |(id, label, description, is_default, dangerous)| HarnessControlOption {
                    id: id.into(),
                    label: label.into(),
                    description: description.into(),
                    is_default,
                    dangerous,
                },
            )
            .collect(),
        }]
    }

    fn catalog_probe(&self) -> Option<CatalogProbeSpec> {
        let mut command = CommandSpec::new(self.configured_executable());
        command.args.extend([
            "--print".into(),
            "--output-format".into(),
            "stream-json".into(),
            "--verbose".into(),
            "--input-format".into(),
            "stream-json".into(),
            "--tools".into(),
            "".into(),
            "--setting-sources=".into(),
        ]);
        command.initial_stdin = Some(
            serde_json::to_vec(&json!({
                "type": "control_request",
                "request_id": "temps-agent-runtime-model-catalog",
                "request": { "subtype": "initialize" }
            }))
            .expect("static Claude catalog request is serializable"),
        );
        Some(CatalogProbeSpec {
            command,
            expected_response_ids: None,
        })
    }

    fn parse_catalog(&self, lines: &[String]) -> Result<HarnessModelCatalog> {
        for line in lines {
            let Ok(frame) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if frame.get("type").and_then(Value::as_str) != Some("control_response")
                || frame
                    .pointer("/response/request_id")
                    .and_then(Value::as_str)
                    != Some("temps-agent-runtime-model-catalog")
            {
                continue;
            }
            if frame.pointer("/response/subtype").and_then(Value::as_str) != Some("success") {
                return Err(RuntimeError::Protocol {
                    provider: Provider::Claude,
                    message: frame
                        .pointer("/response/error")
                        .and_then(Value::as_str)
                        .unwrap_or("Claude Code rejected model discovery")
                        .to_string(),
                });
            }
            let response =
                frame
                    .pointer("/response/response")
                    .ok_or_else(|| RuntimeError::Protocol {
                        provider: Provider::Claude,
                        message: "Claude Code initialization omitted its response body".into(),
                    })?;
            let raw_models = response
                .get("models")
                .and_then(Value::as_array)
                .ok_or_else(|| RuntimeError::Protocol {
                    provider: Provider::Claude,
                    message: "Claude Code initialization did not return a model catalog".into(),
                })?;
            let default_resolved = raw_models
                .iter()
                .find(|model| model.get("value").and_then(Value::as_str) == Some("default"))
                .and_then(|model| model.get("resolvedModel"))
                .and_then(Value::as_str);
            let commands = response
                .get("commands")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let advertises_ultracode = commands.iter().any(|command| {
                command.get("name").and_then(Value::as_str) == Some("effort")
                    && command
                        .get("argumentHint")
                        .and_then(Value::as_str)
                        .is_some_and(|hint| hint.contains("ultracode"))
            });
            let dynamic_workflows_available = commands.iter().any(|command| {
                command
                    .get("description")
                    .and_then(Value::as_str)
                    .is_some_and(|description| description.contains("dynamic workflow"))
            });
            let ultracode_available = advertises_ultracode && dynamic_workflows_available;
            let models = raw_models
                .iter()
                .filter(|model| model.get("value").and_then(Value::as_str) != Some("default"))
                .filter_map(|model| {
                    claude_catalog_model(model, default_resolved, ultracode_available)
                })
                .collect::<Vec<_>>();
            if models.is_empty() {
                return Err(RuntimeError::Protocol {
                    provider: Provider::Claude,
                    message: "Claude Code returned an empty concrete model catalog".into(),
                });
            }
            return Ok(HarnessModelCatalog {
                status: HarnessCatalogStatus::Ready,
                source: "control_initialize".into(),
                models,
                error: None,
            });
        }
        Err(RuntimeError::Protocol {
            provider: Provider::Claude,
            message: "Claude Code exited without its initialization response".into(),
        })
    }

    fn parse_account_usage(&self, lines: &[String]) -> Result<Option<AccountUsageSnapshot>> {
        Ok(lines.iter().find_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()
                .and_then(|frame| claude_account_usage(&frame))
        }))
    }

    fn account_usage_probe(&self) -> Option<AccountUsageProbeSpec> {
        let mut command = CommandSpec::new("node");
        command
            .args
            .extend(["-e".into(), CLAUDE_ACCOUNT_USAGE_SCRIPT.into()]);
        Some(AccountUsageProbeSpec {
            command,
            expected_response_ids: None,
        })
    }

    fn parse_account_usage_probe(&self, lines: &[String]) -> Result<AccountUsageReport> {
        for line in lines {
            let Ok(frame) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if frame.get("type").and_then(Value::as_str)
                != Some("temps_agent_runtime_account_usage")
            {
                continue;
            }
            return match frame.get("status").and_then(Value::as_str) {
                Some("available") => {
                    let usage =
                        frame
                            .get("usage")
                            .cloned()
                            .ok_or_else(|| RuntimeError::Protocol {
                                provider: Provider::Claude,
                                message: "Claude account-usage response omitted its snapshot"
                                    .into(),
                            })?;
                    let usage: AccountUsageSnapshot =
                        serde_json::from_value(usage).map_err(|error| RuntimeError::Protocol {
                            provider: Provider::Claude,
                            message: format!("invalid Claude account-usage snapshot: {error}"),
                        })?;
                    if usage.provider != Provider::Claude {
                        return Err(RuntimeError::Protocol {
                            provider: Provider::Claude,
                            message: "Claude account-usage response named another provider".into(),
                        });
                    }
                    Ok(AccountUsageReport::available(usage))
                }
                Some("unavailable") => {
                    let reason = frame
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("Claude account usage is unavailable")
                        .chars()
                        .take(512)
                        .collect::<String>();
                    Ok(AccountUsageReport::unavailable(
                        Provider::Claude,
                        reason,
                        frame
                            .get("retryable")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                    ))
                }
                _ => Err(RuntimeError::Protocol {
                    provider: Provider::Claude,
                    message: "Claude account-usage response has an unknown status".into(),
                }),
            };
        }
        Ok(AccountUsageReport::unavailable(
            Provider::Claude,
            "Claude account-usage helper returned no result",
            true,
        ))
    }

    fn authentication_probe(&self) -> Option<AuthenticationProbeSpec> {
        let mut command = CommandSpec::new(self.configured_executable());
        command
            .args
            .extend(["auth".into(), "status".into(), "--json".into()]);
        Some(AuthenticationProbeSpec { command })
    }

    fn parse_authentication_probe(
        &self,
        stdout: &[u8],
        stderr: &str,
        status: TransportExitStatus,
    ) -> Result<HarnessAuthentication> {
        if let Ok(value) = serde_json::from_slice::<Value>(stdout) {
            return match value.get("loggedIn").and_then(Value::as_bool) {
                Some(true) => Ok(HarnessAuthentication::authenticated("auth_status")),
                Some(false) if value.get("authMethod").and_then(Value::as_str) == Some("none") => {
                    Ok(HarnessAuthentication::required(
                        "auth_status",
                        "Claude Code is not authenticated on this execution target",
                    ))
                }
                Some(false) => Ok(HarnessAuthentication::rejected(
                    "auth_status",
                    "Claude Code credentials are configured but not usable",
                )),
                None => Err(RuntimeError::Protocol {
                    provider: Provider::Claude,
                    message: "Claude authentication status omitted `loggedIn`".into(),
                }),
            };
        }
        let diagnostic = stderr.trim();
        if !status.success
            && classify_provider_failure(diagnostic)
                == crate::ProviderProcessErrorKind::AuthenticationFailed
        {
            return Ok(HarnessAuthentication::rejected(
                "auth_status",
                if diagnostic.is_empty() {
                    "Claude Code credentials were rejected"
                } else {
                    diagnostic
                },
            ));
        }
        Err(RuntimeError::Protocol {
            provider: Provider::Claude,
            message: "Claude authentication status returned malformed JSON".into(),
        })
    }

    async fn readiness(&self) -> ProviderReadiness {
        inspect_executable(Provider::Claude, self.resolved()).await
    }

    fn prepare_turn(&self, request: &TurnRequest, state: &mut AdapterState) -> Result<()> {
        let mut native = take_native_state(state);
        native.manual_compaction_turn = is_manual_compaction_prompt(&request.prompt);
        native.session_title_description = (!request.continuation)
            .then_some(request.request_session_title.as_deref())
            .flatten()
            .map(str::trim)
            .filter(|description| !description.is_empty())
            .map(|description| {
                description
                    .chars()
                    .take(SESSION_TITLE_DESCRIPTION_CHARS)
                    .collect()
            });
        native.context_breakdown_wanted = request
            .harness_options
            .get("context_breakdown")
            .is_some_and(|value| value == "true");
        native
            .own_commands
            .insert(new_message_uuid(), "pending".to_string());
        put_native_state(state, native);
        Ok(())
    }

    fn command_for_turn(&self, request: &TurnRequest, state: &AdapterState) -> Result<CommandSpec> {
        let mut spec = self.command(request)?;
        // The prompt carries the UUID `prepare_turn` registered, so the
        // `command_lifecycle` frames for it are recognized as this turn's.
        let uuid =
            peek_native_state(state).and_then(|native| native.own_commands.keys().next().cloned());
        if let Some(uuid) = uuid {
            spec.initial_stdin = Some(user_message_frame(&request.prompt, Some(&uuid))?);
        }
        Ok(spec)
    }

    fn encode_user_message(&self, text: &str, state: &mut AdapterState) -> Result<Option<Vec<u8>>> {
        self.encode_identified_input(None, text, state)
    }
    fn encode_identified_input(
        &self,
        id: Option<&str>,
        text: &str,
        state: &mut AdapterState,
    ) -> Result<Option<Vec<u8>>> {
        let mut native = take_native_state(state);
        let outcome = if !native.retained_turn || native.answered() {
            // The result can beat Fleet's observation of ReplyFinished. Decline
            // before writing: the caller can durably queue the same identity
            // and hand off a held reply without replaying accepted input.
            // A one-shot process closes stdin once it answers, so there is no
            // channel to deliver a later message on.
            Ok(None)
        } else if id.is_some_and(|id| native.own_commands.contains_key(id)) {
            Err(RuntimeError::InvalidRequest {
                field: "message",
                message: "this input identity was already submitted to the turn".to_string(),
            })
        } else if native.own_commands.len() >= MAX_TURN_MESSAGES {
            Err(RuntimeError::InvalidRequest {
                field: "message",
                message: format!("a turn accepts at most {MAX_TURN_MESSAGES} user messages"),
            })
        } else {
            let uuid = id.map_or_else(new_message_uuid, str::to_string);
            if id.is_some() {
                native.identified_commands.insert(uuid.clone());
            }
            native
                .own_commands
                .insert(uuid.clone(), "pending".to_string());
            user_message_frame(text, Some(&uuid)).map(Some)
        };
        put_native_state(state, native);
        outcome
    }

    fn encode_input_control(
        &self,
        id: &str,
        background: bool,
        state: &mut AdapterState,
    ) -> Result<Option<Vec<u8>>> {
        let mut native = take_native_state(state);
        let pending = native
            .own_commands
            .get(id)
            .is_some_and(|s| matches!(s.as_str(), "pending" | "queued"));
        let result = if !native.retained_turn || !native.lifecycle_seen || !pending {
            Ok(None)
        } else {
            if !background {
                native.read_now_interrupt = true;
            }
            serde_json::to_vec(&json!({
                "type": "control_request",
                "request_id": format!("temps-read-now:{}:{id}", if background { "background" } else { "stop" }),
                "request": if background { json!({"subtype":"background_tasks"}) }
                    else { json!({"subtype":"interrupt", "cancel_queued":false}) }
            })).map(Some).map_err(|e| RuntimeError::Protocol { provider: Provider::Claude, message: e.to_string() })
        };
        put_native_state(state, native);
        result
    }

    fn interrupt_request(&self, state: &AdapterState) -> Option<Vec<u8>> {
        // A one-shot process is terminated with its turn; only a retained
        // process survives to unwind cooperatively.
        peek_native_state(state)
            .is_some_and(|native| native.retained_turn)
            .then(interrupt_frame)
            .flatten()
    }

    fn retained_interrupt_settled(&self, state: &AdapterState) -> Option<bool> {
        let native = peek_native_state(state)?;
        // Answered, including every message the turn submitted (an
        // interrupted one ends `cancelled`): nothing of this turn still runs.
        native.retained_turn.then(|| native.answered())
    }

    fn retained_background_work(&self, state: &AdapterState) -> bool {
        peek_native_state(state).is_some_and(|native| {
            !native.background_task_ids.is_empty()
                || native.follow_up_active
                || native.awaiting_follow_up
        })
    }

    fn retained_background_task_ids(&self, state: &AdapterState) -> Vec<String> {
        peek_native_state(state)
            .map(|native| native.background_task_ids.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn retained_follow_up_pending(&self, state: &AdapterState) -> bool {
        peek_native_state(state)
            .is_some_and(|native| native.follow_up_active || native.awaiting_follow_up)
    }

    fn retained_background_summary(&self, state: &AdapterState) -> Vec<String> {
        let Some(native) = peek_native_state(state) else {
            return Vec::new();
        };
        let mut summary: Vec<String> = native
            .background_task_ids
            .iter()
            .take(MAX_BACKGROUND_SUMMARY)
            .map(|id| match native.tasks.get(id) {
                Some(task) if !task.description.is_empty() => {
                    format!("{} {}: {}", task.kind, id, task.description)
                }
                Some(task) => format!("{} {id}", task.kind),
                None => format!("task {id}"),
            })
            .collect();
        let more = native
            .background_task_ids
            .len()
            .saturating_sub(MAX_BACKGROUND_SUMMARY);
        if more > 0 {
            summary.push(format!("{more} more"));
        }
        if summary.is_empty() && (native.follow_up_active || native.awaiting_follow_up) {
            summary.push("Claude's answer to finished background work".to_owned());
        }
        summary
    }

    fn mark_retained_turn(&self, state: &mut AdapterState) {
        let mut native = take_native_state(state);
        native.retained_turn = true;
        put_native_state(state, native);
    }

    fn retained_handoff_ready(&self, state: &AdapterState) -> bool {
        // Only between exchanges: after this turn's answer, while background
        // tasks run, and never while Claude is composing a follow-up answer
        // that would otherwise be split across two turns.
        state.terminal_failure.is_none()
            && peek_native_state(state).is_some_and(|native| {
                native.retained_turn
                    && native.answered()
                    && !native.awaiting_follow_up
                    && !native.background_task_ids.is_empty()
            })
    }

    fn inherit_retained_handoff(&self, mut previous: AdapterState, next: &mut AdapterState) {
        let previous = take_native_state(&mut previous);
        let mut native = take_native_state(next);
        // Only live work crosses the hand-off. Finished tasks stay with the
        // turn that reported them; carrying them would let a chain of
        // hand-offs fill the bounded task table and hide new subagents.
        native.retired_tasks = previous.retired_tasks;
        for (id, task) in &previous.tasks {
            if !previous.background_task_ids.contains(id) && is_terminal_task_status(&task.status) {
                native.retired_tasks.push_back(task.clone());
            }
        }
        while native.retired_tasks.len() > MAX_RETIRED_TASKS {
            native.retired_tasks.pop_front();
        }
        native.task_usage = previous
            .task_usage
            .into_iter()
            .filter(|(id, _)| {
                previous.background_task_ids.contains(id)
                    || native.retired_tasks.iter().any(|task| &task.id == id)
            })
            .collect();
        native.tasks = previous
            .tasks
            .into_iter()
            .filter(|(task_id, _)| previous.background_task_ids.contains(task_id))
            .collect();
        native.tool_use_to_task = previous
            .tool_use_to_task
            .into_iter()
            .filter(|(_, task_id)| previous.background_task_ids.contains(task_id))
            .collect();
        native.background_task_ids = previous.background_task_ids;
        // Names are dropped once a tool reports its result, so these are the
        // calls still in flight, whose results may reach the next turn.
        native.tool_names = previous.tool_names;
        native.bash_inputs = previous.bash_inputs;
        native.effective_permission_mode = previous.effective_permission_mode;
        native.permission_mode_before_plan = previous.permission_mode_before_plan;
        native.lifecycle_seen = previous.lifecycle_seen;
        put_native_state(next, native);
    }

    fn retained_completion_grace(&self, state: &AdapterState) -> Option<Duration> {
        peek_native_state(state)
            .is_some_and(|native| {
                native.retained_turn
                    && native.awaiting_follow_up
                    && !native.holds_turn_open()
                    && native.own_commands_done()
            })
            .then_some(FOLLOW_UP_GRACE)
    }

    fn turn_capabilities(&self) -> TurnCapabilities {
        TurnCapabilities {
            // Claude reports `system/status` `compacting` when it starts
            // compacting and `compact_boundary` (or a failed compact result)
            // when it ends, for automatic and manual compaction alike.
            compaction_lifecycle: true,
            live_messages: true,
            // `/compact [instructions]` is Claude Code's own command.
            manual_compaction: true,
            compaction_instructions: true,
            ..TurnCapabilities::default()
        }
    }

    fn command(&self, request: &TurnRequest) -> Result<CommandSpec> {
        let mut spec = CommandSpec::new(self.configured_executable());
        spec.args.extend([
            "--print".into(),
            "--input-format".into(),
            "stream-json".into(),
            "--output-format".into(),
            "stream-json".into(),
            "--permission-prompt-tool".into(),
            "stdio".into(),
            "--verbose".into(),
            "--include-partial-messages".into(),
        ]);
        let permission = request.harness_options.get("permission_mode").map_or_else(
            || match &request.permission_mode {
                PermissionMode::Default => "manual",
                PermissionMode::AcceptEdits => "acceptEdits",
                PermissionMode::Plan => "plan",
                PermissionMode::FullAccess => "bypassPermissions",
                PermissionMode::Custom(value) => value,
            },
            String::as_str,
        );
        if ![
            "manual",
            "acceptEdits",
            "plan",
            "auto",
            "dontAsk",
            "bypassPermissions",
        ]
        .contains(&permission)
        {
            return Err(RuntimeError::InvalidRequest {
                field: "harness_options.permission_mode",
                message: format!("unsupported Claude permission mode `{permission}`"),
            });
        }
        spec.args
            .extend(["--permission-mode".into(), permission.into()]);
        if permission == "bypassPermissions" {
            spec.args.push("--dangerously-skip-permissions".into());
        }
        if let Some(reasoning) = request.reasoning.as_deref() {
            match reasoning {
                "off" => spec.args.extend(["--thinking".into(), "disabled".into()]),
                "ultracode" => {
                    spec.args.extend(["--effort".into(), "xhigh".into()]);
                }
                "low" | "medium" | "high" | "xhigh" | "max" => {
                    spec.args.extend(["--effort".into(), reasoning.into()]);
                }
                value => {
                    return Err(RuntimeError::InvalidRequest {
                        field: "reasoning",
                        message: format!("unsupported Claude thinking selection `{value}`"),
                    });
                }
            }
        }
        let mut settings = serde_json::Map::new();
        if request.reasoning.as_deref() == Some("ultracode") {
            settings.insert("ultracode".into(), serde_json::Value::Bool(true));
        }
        if let Some(fast) = request.harness_options.get("fast_mode") {
            let enabled = match fast.as_str() {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(RuntimeError::InvalidRequest {
                        field: "harness_options.fast_mode",
                        message: "Claude Fast mode must be true or false".into(),
                    })
                }
            };
            settings.insert("fastMode".into(), serde_json::Value::Bool(enabled));
        }
        // Comma-separated Claude permission rules that must ask the
        // application first (`permissions.ask`), even in auto or bypass
        // modes. The application answers through its approval handler; an
        // application can take over a tool this way, such as CronCreate.
        if let Some(tools) = request.harness_options.get("permission_ask_tools") {
            let rules = split_permission_rules(tools)
                .filter(|rules| !rules.is_empty() && !tools.chars().any(char::is_control))
                .ok_or_else(|| RuntimeError::InvalidRequest {
                    field: "harness_options.permission_ask_tools",
                    message: "Claude permission ask rules must be a comma-separated list of tool \
                              rules with matching parentheses"
                        .into(),
                })?;
            settings.insert("permissions".into(), json!({ "ask": rules }));
        }
        if !settings.is_empty() {
            spec.args.extend([
                "--settings".into(),
                serde_json::Value::Object(settings).to_string().into(),
            ]);
        }
        if let Some(model) = request.model.as_deref() {
            spec.args.extend(["--model".into(), model.into()]);
        }
        if let Some(session) = request.session_id.as_deref() {
            spec.args.extend(["--resume".into(), session.into()]);
        }
        if let Some(max_turns) = request.max_turns {
            spec.args
                .extend(["--max-turns".into(), max_turns.to_string().into()]);
        }
        match request.auto_compaction {
            AutoCompactionPolicy::ProviderDefault => {}
            AutoCompactionPolicy::Automatic => {
                spec.args.extend(["--autocompact".into(), "auto".into()]);
            }
            AutoCompactionPolicy::TokenThreshold { tokens } => {
                spec.args
                    .extend(["--autocompact".into(), tokens.to_string().into()]);
            }
        }
        if let Some(system_prompt) = request.launch_context.system_prompt_append.as_deref() {
            spec.args
                .extend(["--append-system-prompt".into(), system_prompt.into()]);
        }
        if let Some(tools) = request.launch_context.allowed_tools.as_deref() {
            spec.args.extend(["--tools".into(), tools.join(",").into()]);
        }
        if let Some(mcp_config) = claude_mcp_config(request)? {
            spec.args.extend(["--mcp-config".into(), mcp_config.into()]);
            if request.launch_context.strict_mcp_config {
                spec.args.push("--strict-mcp-config".into());
            }
        }
        spec.initial_stdin = Some(
            serde_json::to_vec(&json!({
                "type": "user",
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": request.prompt}]
                },
                "parent_tool_use_id": null
            }))
            .map_err(|error| RuntimeError::Protocol {
                provider: Provider::Claude,
                message: format!("could not encode user message: {error}"),
            })?,
        );
        spec.interactive_stdin = true;
        Ok(spec)
    }

    /// A report or a title asked for during a turn can be answered after
    /// that turn ended. It says nothing about the parked process, so it must
    /// not retire it (and stop the background work it holds).
    fn classify_idle_frame(&self, line: &str) -> crate::adapter::IdleFrame {
        let late_answer = serde_json::from_str::<Value>(line)
            .ok()
            .filter(|frame| frame.get("type").and_then(Value::as_str) == Some("control_response"))
            .and_then(|frame| {
                frame
                    .pointer("/response/request_id")
                    .and_then(Value::as_str)
                    .map(|id| {
                        id.starts_with(CONTEXT_USAGE_REQUEST_PREFIX)
                            || id == SESSION_TITLE_REQUEST_ID
                    })
            })
            .unwrap_or(false);
        if late_answer {
            crate::adapter::IdleFrame::Background
        } else {
            crate::adapter::IdleFrame::Unexpected
        }
    }

    fn parse_line(&self, line: &str, state: &mut AdapterState) -> Result<AdapterOutput> {
        let value: Value = serde_json::from_str(line).map_err(|error| RuntimeError::Protocol {
            provider: Provider::Claude,
            message: format!("invalid stream-JSON record: {error}"),
        })?;
        let mut output = AdapterOutput::default();
        let mut native = take_native_state(state);
        // Claude answers `generate_session_title` only once a session holds
        // the turn's message, so ask after its first frame. Claude Code's
        // interactive client makes the same request; `persist` saves the
        // title into the session, and an already-titled session answers with
        // its existing title without generating another.
        if let Some(description) = native.session_title_description.take() {
            output
                .optional_writes
                .push(session_title_frame(&description)?);
        }
        // The same moment suits the context breakdown: the session then holds
        // this turn's message. A CLI without `get_context_usage` answers with
        // an error, which is ignored below.
        if std::mem::take(&mut native.context_breakdown_wanted) {
            let id = format!("{CONTEXT_USAGE_REQUEST_PREFIX}{}", new_message_uuid());
            if let Some(frame) = context_usage_frame(&id) {
                output.optional_writes.push(frame);
                native.context_usage_request = Some(id);
            }
        }
        match value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "system" => {
                if value.get("subtype").and_then(Value::as_str) == Some("session_title_changed") {
                    if let Some(title) = value.get("title").and_then(Value::as_str) {
                        super::report_session_title(title, state, &mut output);
                    }
                }
                if native.result_seen
                    && value.get("subtype").and_then(Value::as_str) == Some("init")
                {
                    // A notification woke the parent agent: its answer ends
                    // with another result that belongs to this turn.
                    native.follow_up_active = true;
                    native.awaiting_follow_up = false;
                }
                if let Some(mode) = reported_permission_mode(&value) {
                    change_permission_mode(&mut native, &mut output, mode);
                }
                if state.result.session_title.is_none() {
                    state.result.session_title = ["session_title", "session_name", "title", "name"]
                        .into_iter()
                        .find_map(|key| value.get(key).and_then(Value::as_str))
                        .map(str::trim)
                        .filter(|title| !title.is_empty())
                        .map(str::to_owned);
                }
                if let Some(session_id) = value.get("session_id").and_then(Value::as_str) {
                    if state.result.session_id.as_deref() != Some(session_id) {
                        state.result.session_id = Some(session_id.to_string());
                        output.events.push(TurnEvent::SessionStarted {
                            session_id: session_id.to_string(),
                            title: state.result.session_title.clone(),
                        });
                    }
                }
                if state.result.model.is_none() {
                    state.result.model = value
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                }
                if value.get("subtype").and_then(Value::as_str) == Some("compact_boundary") {
                    native.open_compaction = None;
                    native.open_compaction_succeeded = false;
                    translate_compaction(&value, state, &mut output);
                } else if value.get("subtype").and_then(Value::as_str) == Some("status") {
                    translate_compaction_status(&value, &mut native, &mut output);
                } else {
                    translate_system_task(&value, &mut native, &mut output);
                }
            }
            "stream_event" => {
                // A new text block (after a tool call, or Claude's follow-up
                // once background tasks report back) starts a new paragraph
                // instead of running into the previous block's last word --
                // once it produces text, so an empty block adds nothing.
                if value.pointer("/event/type").and_then(Value::as_str)
                    == Some("content_block_start")
                    && value
                        .pointer("/event/content_block/type")
                        .and_then(Value::as_str)
                        == Some("text")
                {
                    state
                        .extensions
                        .insert(TEXT_BLOCK_PENDING.into(), Value::Bool(true));
                }
                let delta = value.pointer("/event/delta");
                match delta
                    .and_then(|delta| delta.get("type"))
                    .and_then(Value::as_str)
                {
                    Some("text_delta") => {
                        if let Some(text) = delta
                            .and_then(|delta| delta.get("text"))
                            .and_then(Value::as_str)
                        {
                            if !text.is_empty()
                                && state.extensions.remove(TEXT_BLOCK_PENDING).is_some()
                            {
                                separate_text_block(&mut state.result.text, &mut output.events);
                            }
                            state.saw_text_delta = true;
                            state.result.text.push_str(text);
                            output.events.push(TurnEvent::TextDelta {
                                text: text.to_string(),
                            });
                        }
                    }
                    Some("thinking_delta") => {
                        if let Some(text) = delta
                            .and_then(|delta| delta.get("thinking"))
                            .and_then(Value::as_str)
                        {
                            state
                                .result
                                .reasoning
                                .get_or_insert_with(String::new)
                                .push_str(text);
                            output.events.push(TurnEvent::ReasoningDelta {
                                text: text.to_string(),
                            });
                        }
                    }
                    _ => {}
                }
            }
            "assistant" => {
                if state.result.model.is_none() {
                    state.result.model = value
                        .pointer("/message/model")
                        .and_then(Value::as_str)
                        .filter(|model| !model.is_empty() && *model != "<synthetic>")
                        .map(str::to_owned);
                }
                let task_id = task_id_for(
                    &native,
                    value.get("parent_tool_use_id").and_then(Value::as_str),
                );
                if record_subagent_model(&mut native, task_id.as_deref(), &value) {
                    emit_tasks(&native, &mut output);
                }
                if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                    for block in blocks {
                        match block.get("type").and_then(Value::as_str) {
                            Some("text") if !state.saw_text_delta => {
                                if let Some(text) = block.get("text").and_then(Value::as_str) {
                                    if !text.is_empty() {
                                        separate_text_block(
                                            &mut state.result.text,
                                            &mut output.events,
                                        );
                                    }
                                    state.result.text.push_str(text);
                                    output.events.push(TurnEvent::TextDelta {
                                        text: text.to_string(),
                                    });
                                }
                            }
                            Some("tool_use") => {
                                let id = block.get("id").and_then(Value::as_str).map(str::to_owned);
                                let name = block
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or("tool")
                                    .to_string();
                                if let Some(id) = &id {
                                    native.tool_names.insert(id.clone(), name.clone());
                                    if name == "Bash" {
                                        if let Some(input) = block.get("input") {
                                            native.bash_inputs.insert(id.clone(), input.clone());
                                        }
                                    }
                                }
                                output.events.push(TurnEvent::ToolCall {
                                    id,
                                    name,
                                    status: ToolCallStatus::Started,
                                    input: block.get("input").cloned(),
                                    output: None,
                                    error: None,
                                    task_id: task_id.clone(),
                                    images: Vec::new(),
                                });
                            }
                            _ => {}
                        }
                    }
                }
                let mut usage = super::usage_from(&value);
                // A subagent's message measures the subagent's own context,
                // not the conversation's, so it never sets occupancy.
                let subagent = value
                    .get("parent_tool_use_id")
                    .is_some_and(|parent| !parent.is_null());
                if !subagent {
                    usage.context_window =
                        context_window_usage(&value, state.result.model.as_deref());
                }
                if usage != Usage::default() {
                    super::merge_usage(&mut state.result.usage, &usage);
                    output.events.push(TurnEvent::Usage(usage));
                }
            }
            "user" => {
                if let Some(launch) = value.get("tool_use_result") {
                    if record_workflow_launch(&mut native, launch) {
                        emit_tasks(&native, &mut output);
                    }
                }
                let task_id = task_id_for(
                    &native,
                    value.get("parent_tool_use_id").and_then(Value::as_str),
                );
                if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                    for block in blocks {
                        if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                            continue;
                        }
                        let Some(tool_use_id) = block.get("tool_use_id").and_then(Value::as_str)
                        else {
                            continue;
                        };
                        let failed = block.get("is_error").and_then(Value::as_bool) == Some(true);
                        let (text, images) =
                            tool_result_text(block.get("content"), value.get("tool_use_result"));
                        // Each call reports one result; forgetting it keeps
                        // the map to calls still in flight.
                        let tool_name = native
                            .tool_names
                            .remove(tool_use_id)
                            .unwrap_or_else(|| "tool".to_string());
                        let bash_input = native.bash_inputs.remove(tool_use_id);
                        // Claude reports a local_bash task after its Bash
                        // tool_use; task_started links the tool ID to the
                        // task, so the result belongs to that shell task.
                        // Nested subagent calls keep their parent.
                        let shell_task = if task_id.is_none() {
                            native.tool_use_to_task.get(tool_use_id).and_then(|id| {
                                native
                                    .tasks
                                    .get(id)
                                    .filter(|task| task.kind == "shell")
                                    .map(|_| id.clone())
                            })
                        } else {
                            None
                        };
                        // The started call carried no task, so the shell
                        // task's history only learns its command here.
                        let input = shell_task.as_ref().and(bash_input);
                        let owning_task = task_id.clone().or(shell_task);
                        output.events.push(TurnEvent::ToolCall {
                            id: Some(tool_use_id.to_string()),
                            name: tool_name.clone(),
                            status: if failed {
                                ToolCallStatus::Failed
                            } else {
                                ToolCallStatus::Succeeded
                            },
                            input,
                            output: (!failed).then(|| text.clone()),
                            error: failed.then_some(text),
                            task_id: owning_task,
                            images,
                        });
                        if !failed {
                            match tool_name.as_str() {
                                "EnterPlanMode" => change_permission_mode(
                                    &mut native,
                                    &mut output,
                                    PermissionMode::Plan,
                                ),
                                "ExitPlanMode" => {
                                    let restored = native
                                        .permission_mode_before_plan
                                        .clone()
                                        .unwrap_or(PermissionMode::Default);
                                    change_permission_mode(&mut native, &mut output, restored);
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            "control_request" => {
                let request_id = value
                    .get("request_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| RuntimeError::Protocol {
                        provider: Provider::Claude,
                        message: "control_request omitted request_id".to_string(),
                    })?
                    .to_string();
                let tool_name = value
                    .pointer("/request/tool_name")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                let input = value
                    .pointer("/request/input")
                    .cloned()
                    .unwrap_or(Value::Null);
                if tool_name == "AskUserQuestion" {
                    let request = QuestionRequest::new(
                        request_id,
                        input
                            .get("questions")
                            .cloned()
                            .unwrap_or_else(|| input.clone()),
                    );
                    output
                        .events
                        .push(TurnEvent::QuestionRequested(request.clone()));
                    output.interaction = Some(InteractionRequest::Question {
                        request,
                        original: value,
                    });
                } else {
                    let request = ApprovalRequest {
                        id: request_id,
                        tool_name: tool_name.clone(),
                        description: input
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        input,
                        reason: approval_reason(&value),
                    };
                    output.events.push(if tool_name == "ExitPlanMode" {
                        TurnEvent::PlanApprovalRequested(request.clone())
                    } else {
                        TurnEvent::ApprovalRequested(request.clone())
                    });
                    output.interaction = Some(InteractionRequest::Approval {
                        request,
                        original: value,
                    });
                }
            }
            "result" => {
                native.result_seen = true;
                native.follow_up_active = false;
                native.awaiting_follow_up = false;
                close_unfinished_compaction(&mut native, &mut output);
                // Claude can emit its terminal result before background Task
                // subagents finish. Keep stdin available for their approvals
                // and continue reading task progress until the native task set
                // clears and the provider exits. A retained turn also waits for
                // every message it submitted: a message sent mid-turn may be
                // answered by this result or by a later exchange.
                output.terminal = !native.holds_turn_open()
                    && (!native.retained_turn || native.own_commands_done());
                if native.holds_turn_open() && native.own_commands_done() {
                    output
                        .events
                        .push(TurnEvent::ReplyFinishedWithBackgroundTasks {
                            task_ids: native.background_task_ids.iter().cloned().collect(),
                        });
                }
                // A control acknowledgement is not evidence that a result's
                // error was caused by interruption. Preserve provider failures.
                let requested_interrupt = std::mem::take(&mut native.read_now_interrupt);
                let interrupted = requested_interrupt && ended_by_interrupt(&value);
                let failed =
                    !interrupted && value.get("is_error").and_then(Value::as_bool) == Some(true);
                if interrupted {
                    state.terminal_failure = None;
                }

                state.result.status = if failed {
                    let diagnostic = value
                        .get("result")
                        .and_then(Value::as_str)
                        .filter(|message| !message.trim().is_empty())
                        .or_else(|| value.pointer("/error/message").and_then(Value::as_str))
                        .or_else(|| value.get("error").and_then(Value::as_str))
                        .map(str::to_owned)
                        // Claude's streaming JSON result can omit `result`
                        // and put the actionable failure only in `errors`.
                        .or_else(|| {
                            value
                                .get("errors")
                                .and_then(Value::as_array)
                                .and_then(|errors| {
                                    result_errors_message(errors.iter().filter_map(Value::as_str))
                                })
                        })
                        .unwrap_or_else(|| "Claude reported an error".to_owned());
                    let provider_code = value
                        .get("subtype")
                        .or_else(|| value.pointer("/error/type"))
                        .or_else(|| value.pointer("/error/code"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let kind = classify_provider_failure(&format!(
                        "{} {diagnostic}",
                        provider_code.as_deref().unwrap_or_default()
                    ));
                    let mut failure =
                        ProviderTerminalFailure::new(kind, diagnostic, DeliveryState::Accepted);
                    if let Some(code) = provider_code {
                        failure = failure.with_provider_code(format!("claude::{code}"));
                    }
                    state.terminal_failure = Some(failure);
                    RunStatus::Failed
                } else {
                    RunStatus::Succeeded
                };
                if !failed && state.result.text.is_empty() {
                    if let Some(text) = value.get("result").and_then(Value::as_str) {
                        state.result.text = text.to_string();
                        if !text.is_empty() {
                            output.events.push(TurnEvent::TextDelta {
                                text: text.to_string(),
                            });
                        }
                    }
                }
                if state.result.session_id.is_none() {
                    state.result.session_id = value
                        .get("session_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                }
                if state.result.model.is_none() {
                    state.result.model = value
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                }
                let mut usage = super::usage_from(&value);
                usage.context_window = reported_context_limit(
                    &value,
                    state.result.usage.context_window.as_ref(),
                    state.result.model.as_deref(),
                );
                super::merge_usage(&mut state.result.usage, &usage);
                if usage != crate::Usage::default() {
                    output.events.push(TurnEvent::Usage(usage));
                }
            }
            "command_lifecycle" => {
                let command = value.get("command_uuid").and_then(Value::as_str);
                let lifecycle = value.get("state").and_then(Value::as_str);
                if let (Some(command), Some(lifecycle)) = (command, lifecycle) {
                    native.lifecycle_seen = true;
                    if let Some(tracked) = native.own_commands.get_mut(command) {
                        // Repeated/out-of-order receipts must not turn consumed
                        // input back into queued work or reopen a terminal input.
                        if !accept_input_receipt(tracked, lifecycle) {
                            put_native_state(state, native);
                            return Ok(output);
                        }
                        *tracked = bounded(lifecycle);
                        if native.identified_commands.contains(command) {
                            output.events.push(TurnEvent::InputMessageState {
                                id: command.into(),
                                state: lifecycle.into(),
                            });
                        }
                        // Stopping a turn stops every message it submitted,
                        // including ones Claude had queued behind the
                        // interrupted exchange.
                        if native.interrupting && lifecycle == "started" {
                            output.writes.extend(interrupt_frame());
                        }
                    } else if lifecycle == "started" && native.result_seen {
                        // A command this turn did not submit: Claude answering
                        // a task notification on its own. Its exchange ends
                        // with a result that belongs to this turn.
                        native.follow_up_active = true;
                        native.awaiting_follow_up = false;
                    }
                    // A result may precede the final command receipt. Do not
                    // offer an idle handoff while accepted input is still queued.
                    if native.retained_turn && native.answered() && native.holds_turn_open() {
                        output
                            .events
                            .push(TurnEvent::ReplyFinishedWithBackgroundTasks {
                                task_ids: native.background_task_ids.iter().cloned().collect(),
                            });
                    }
                    // A turn whose last own message just finished ends here,
                    // unless Claude may still answer drained background work.
                    if native.retained_turn
                        && !native.interrupting
                        && !native.awaiting_follow_up
                        && native.answered()
                        && !native.holds_turn_open()
                    {
                        output.terminal = true;
                    }
                }
            }
            "control_response" => {
                match value
                    .pointer("/response/request_id")
                    .and_then(Value::as_str)
                {
                    Some(id) if id.starts_with("temps-read-now:") => {
                        let accepted = value.pointer("/response/subtype").and_then(Value::as_str)
                            == Some("success");
                        let action = id.trim_start_matches("temps-read-now:");
                        let (background, input_id) =
                            if let Some(input) = action.strip_prefix("background:") {
                                (true, input)
                            } else {
                                (false, action.strip_prefix("stop:").unwrap_or(action))
                            };
                        let no_background_task = background
                            && accepted
                            && value
                                .pointer("/response/response/backgrounded")
                                .and_then(Value::as_bool)
                                == Some(false);
                        let succeeded = accepted && !no_background_task;
                        if !succeeded && !background {
                            native.read_now_interrupt = false;
                        }
                        output.events.push(TurnEvent::InputControl {
                            id: input_id.to_string(),
                            background,
                            succeeded,
                            message: if succeeded { "Claude acknowledged the control request. Waiting for confirmation that the original message has started.".into() }
                                else if no_background_task { "Claude found no eligible foreground task to background. Refresh delivery status; the original message has not been resent.".into() }
                                else { value.pointer("/response/error").and_then(Value::as_str).unwrap_or("Claude refused the action. Wait for the step to finish or try Read it now.").to_string() },
                        });
                    }
                    Some(INTERRUPT_REQUEST_ID) => native.interrupting = true,
                    // A failed request leaves the session untitled; the
                    // caller asks again on a later turn.
                    Some(SESSION_TITLE_REQUEST_ID) => {
                        if let Some(title) = value
                            .pointer("/response/response/title")
                            .and_then(Value::as_str)
                        {
                            super::report_session_title(title, state, &mut output);
                        }
                    }
                    // Only this turn's own answer counts: an earlier turn's
                    // can arrive now, or be replayed from between turns. Only
                    // a successful report with a body is passed on; a refusal
                    // leaves the host with its last one.
                    Some(id) if native.context_usage_request.as_deref() == Some(id) => {
                        native.context_usage_request = None;
                        let succeeded = value.pointer("/response/subtype").and_then(Value::as_str)
                            == Some("success");
                        if let Some(report) = value
                            .pointer("/response/response")
                            .filter(|report| succeeded && report.is_object())
                        {
                            output.events.push(TurnEvent::ContextBreakdown {
                                report: report.clone(),
                            });
                        }
                    }
                    _ => {}
                }
            }
            "tool_progress" => {
                if let Some(progress) = tool_progress(&native, &value) {
                    output.events.push(progress);
                }
            }
            "rate_limit_event" => {
                if let Some(usage) = claude_account_usage(&value) {
                    output.events.push(TurnEvent::AccountUsageUpdated { usage });
                } else {
                    output.events.push(TurnEvent::Warning {
                        message: "Claude Code reported a rate limit without usage-window metadata"
                            .to_string(),
                    });
                }
            }
            _ => {}
        }
        put_native_state(state, native);
        Ok(output)
    }

    fn approval_response(
        &self,
        request: &ApprovalRequest,
        original: &Value,
        decision: ApprovalDecision,
    ) -> Result<Option<Vec<u8>>> {
        let original_input = original
            .pointer("/request/input")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let response = match decision {
            // Claude Code's control protocol has no session-scoped grant, so
            // a session approval permits exactly this one operation.
            ApprovalDecision::Allow | ApprovalDecision::AllowForSession => {
                json!({"behavior": "allow", "updatedInput": original_input})
            }
            ApprovalDecision::Deny { reason } => json!({
                "behavior": "deny",
                "message": reason.unwrap_or_else(|| "Permission denied".to_string())
            }),
        };
        encode_control_response(&request.id, response).map(Some)
    }

    fn question_response(
        &self,
        request: &QuestionRequest,
        original: &Value,
        answer: Option<QuestionAnswer>,
    ) -> Result<Option<Vec<u8>>> {
        let response = if let Some(answer) = answer {
            let mut input = original
                .pointer("/request/input")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if let Some(object) = input.as_object_mut() {
                object.insert("answers".to_string(), answer.answers);
            }
            json!({"behavior": "allow", "updatedInput": input})
        } else {
            json!({"behavior": "deny", "message": "Question was not answered"})
        };
        encode_control_response(&request.id, response).map(Some)
    }
}

/// Split comma-separated permission rules, keeping the commas inside a rule's
/// parentheses, such as `Read(./2026,12.csv)`. A backslash escapes the next
/// character, as in Claude's own rules. `None` when parentheses don't match:
/// Claude would be given a rule that silently protects nothing.
fn split_permission_rules(list: &str) -> Option<Vec<&str>> {
    let mut rules = Vec::new();
    let (mut start, mut depth, mut escaped) = (0, 0_usize, false);
    for (index, character) in list.char_indices() {
        if std::mem::take(&mut escaped) {
            continue;
        }
        match character {
            '\\' => escaped = true,
            '(' => depth += 1,
            ')' => depth = depth.checked_sub(1)?,
            ',' if depth == 0 => {
                rules.push(&list[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    if depth != 0 {
        return None;
    }
    rules.push(&list[start..]);
    Some(
        rules
            .into_iter()
            .map(str::trim)
            .filter(|rule| !rule.is_empty())
            .collect(),
    )
}

/// Claude's `get_context_usage` control request: the data behind `/context`.
fn context_usage_frame(id: &str) -> Option<Vec<u8>> {
    serde_json::to_vec(&json!({
        "type": "control_request",
        "request_id": id,
        "request": { "subtype": "get_context_usage" }
    }))
    .ok()
}

fn session_title_frame(description: &str) -> Result<Vec<u8>> {
    serde_json::to_vec(&json!({
        "type": "control_request",
        "request_id": SESSION_TITLE_REQUEST_ID,
        "request": {
            "subtype": "generate_session_title",
            "description": description,
            "persist": true,
        },
    }))
    .map_err(|error| RuntimeError::Protocol {
        provider: Provider::Claude,
        message: format!("could not encode the session title request: {error}"),
    })
}

fn encode_control_response(request_id: &str, response: Value) -> Result<Vec<u8>> {
    serde_json::to_vec(&json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": request_id,
            "response": response
        }
    }))
    .map_err(|error| RuntimeError::Protocol {
        provider: Provider::Claude,
        message: format!("could not encode control response: {error}"),
    })
}

fn peek_native_state(state: &AdapterState) -> Option<ClaudeNativeState> {
    state
        .extensions
        .get(CLAUDE_STATE_KEY)
        .and_then(|value| ClaudeNativeState::deserialize(value).ok())
}

fn take_native_state(state: &mut AdapterState) -> ClaudeNativeState {
    state
        .extensions
        .remove(CLAUDE_STATE_KEY)
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default()
}

fn put_native_state(state: &mut AdapterState, native: ClaudeNativeState) {
    if let Ok(value) = serde_json::to_value(native) {
        state.extensions.insert(CLAUDE_STATE_KEY.to_string(), value);
    }
}

fn context_window_usage(value: &Value, fallback_model: Option<&str>) -> Option<ContextWindowUsage> {
    let usage = value.pointer("/message/usage")?;
    let input = usage.get("input_tokens").and_then(Value::as_u64)?;
    let cache_creation = usage
        .get("cache_creation_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_read = usage
        .get("cache_read_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output = usage
        .get("output_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let used_tokens = input
        .saturating_add(cache_creation)
        .saturating_add(cache_read)
        .saturating_add(output);
    let model = value
        .pointer("/message/model")
        .and_then(Value::as_str)
        .or(fallback_model)
        .filter(|model| !model.is_empty() && *model != "<synthetic>")
        .map(str::to_owned);
    Some(ContextWindowUsage {
        used_tokens: Some(used_tokens),
        limit_tokens: model.as_deref().and_then(context_window_from_label),
        model,
        estimated: true,
    })
}

/// Completes the turn's last context occupancy with the window Claude Code
/// reports in `result.modelUsage`.
///
/// Per-message usage carries only a bare model id such as `claude-opus-5-5`,
/// which says nothing about its window. The result frame reports the actual
/// `contextWindow` for every model the turn used, subagents included, so the
/// entry for the conversation's own model is selected. Occupancy measured
/// against another model is left alone rather than paired with a window that
/// does not describe it.
fn reported_context_limit(
    value: &Value,
    occupancy: Option<&ContextWindowUsage>,
    conversation_model: Option<&str>,
) -> Option<ContextWindowUsage> {
    let occupancy = occupancy?;
    let model = conversation_model.or(occupancy.model.as_deref())?;
    if occupancy
        .model
        .as_deref()
        .is_some_and(|measured| measured != model)
    {
        return None;
    }
    let models = value.get("modelUsage")?.as_object()?;
    let entry = models.get(model).or_else(|| {
        models
            .values()
            .find(|entry| entry.get("canonicalModel").and_then(Value::as_str) == Some(model))
    })?;
    let limit_tokens = entry.get("contextWindow").and_then(Value::as_u64)?;
    Some(ContextWindowUsage {
        limit_tokens: Some(limit_tokens),
        model: Some(model.to_owned()),
        ..occupancy.clone()
    })
}

fn claude_usage_window(id: &str, value: &Value) -> Option<AccountUsageWindow> {
    let utilization = value.get("utilization").and_then(Value::as_f64)?;
    let (kind, duration_minutes) = match id {
        "five_hour" => (AccountUsageWindowKind::Session, Some(5 * 60)),
        "seven_day" | "seven_day_opus" | "seven_day_sonnet" | "seven_day_overage_included" => {
            (AccountUsageWindowKind::Weekly, Some(7 * 24 * 60))
        }
        _ => (AccountUsageWindowKind::Other, None),
    };
    Some(AccountUsageWindow {
        id: id.to_string(),
        label: None,
        kind,
        // Claude reports a ratio; the SDK contract uses a percentage.
        // Ratios above one intentionally remain percentages above 100.
        used_percent: utilization * 100.0,
        duration_minutes,
        resets_at_unix_seconds: value
            .get("resetsAt")
            .or_else(|| value.get("resets_at"))
            .and_then(Value::as_u64),
    })
}

fn claude_account_usage(value: &Value) -> Option<AccountUsageSnapshot> {
    let info = value
        .get("rate_limit_info")
        .or_else(|| value.get("rateLimitInfo"))?;
    let mut windows = Vec::new();
    if let Some(unified) = info
        .get("unifiedWindows")
        .or_else(|| info.get("unified_windows"))
        .and_then(Value::as_object)
    {
        for id in [
            "five_hour",
            "seven_day",
            "seven_day_opus",
            "seven_day_sonnet",
            "seven_day_overage_included",
        ] {
            if let Some(window) = unified
                .get(id)
                .and_then(|window| claude_usage_window(id, window))
            {
                windows.push(window);
            }
        }
        for (id, window) in unified {
            if windows.iter().any(|known| known.id == *id) {
                continue;
            }
            if let Some(window) = claude_usage_window(id, window) {
                windows.push(window);
            }
        }
    }
    if windows.is_empty() {
        let id = info
            .get("rateLimitType")
            .or_else(|| info.get("rate_limit_type"))
            .and_then(Value::as_str)?;
        if let Some(window) = claude_usage_window(id, info) {
            windows.push(window);
        }
    }
    let credits = info
        .get("overageBalance")
        .or_else(|| info.get("overage_balance"))
        .map(|balance| AccountCredits {
            unlimited: false,
            balance: Some(
                balance
                    .as_str()
                    .map_or_else(|| balance.to_string(), str::to_owned),
            ),
            currency: None,
        });
    (!windows.is_empty() || credits.is_some()).then_some(AccountUsageSnapshot {
        provider: Provider::Claude,
        plan: None,
        windows,
        credits,
    })
}

/// Whether a prompt is Claude Code's native `/compact` command.
use super::is_manual_compaction_prompt;

/// Maximum characters of a provider compaction diagnostic carried in events.
const MAX_COMPACTION_ERROR_CHARS: usize = 512;

/// Translate Claude's `system/status` frames into the compaction lifecycle.
///
/// Claude Code reports `status: "compacting"` when a compaction starts (and
/// repeats it periodically while a long compaction runs). The compaction ends
/// with a `compact_boundary` on success, or with `status: null` carrying
/// `compact_result: "failed"` and an optional `compact_error`. A
/// `compact_result: "success"` precedes the boundary, so it does not close the
/// compaction by itself.
fn translate_compaction_status(
    value: &Value,
    native: &mut ClaudeNativeState,
    output: &mut AdapterOutput,
) {
    if value.get("status").and_then(Value::as_str) == Some("compacting") {
        if native.open_compaction.is_none() {
            let trigger = if native.manual_compaction_turn {
                CompactionTrigger::Manual
            } else {
                CompactionTrigger::Automatic
            };
            native.open_compaction = Some(trigger);
            native.open_compaction_succeeded = false;
            output.events.push(TurnEvent::CompactionStarted { trigger });
        }
        return;
    }
    match value.get("compact_result").and_then(Value::as_str) {
        Some("success") => {
            if native.open_compaction.is_some() {
                native.open_compaction_succeeded = true;
            }
        }
        Some("failed") => {
            let trigger =
                native
                    .open_compaction
                    .take()
                    .unwrap_or(if native.manual_compaction_turn {
                        CompactionTrigger::Manual
                    } else {
                        CompactionTrigger::Automatic
                    });
            native.open_compaction_succeeded = false;
            let message = value
                .get("compact_error")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|message| !message.is_empty())
                .map(|message| message.chars().take(MAX_COMPACTION_ERROR_CHARS).collect());
            output
                .events
                .push(TurnEvent::CompactionFailed { trigger, message });
        }
        _ => {}
    }
}

/// Close a compaction still open when the turn reaches its terminal result.
///
/// Claude does not always follow a successful compaction with a boundary in
/// the same process (for example when the boundary was already persisted),
/// and a skipped compaction reports no result at all. Either way the
/// application must not show a compaction as running after the turn ended.
fn close_unfinished_compaction(native: &mut ClaudeNativeState, output: &mut AdapterOutput) {
    let Some(trigger) = native.open_compaction.take() else {
        return;
    };
    if std::mem::take(&mut native.open_compaction_succeeded) {
        output.events.push(TurnEvent::CompactionCompleted {
            compaction: ContextCompaction {
                trigger,
                pre_tokens: None,
                post_tokens: None,
                dropped_tokens: None,
                cumulative_dropped_tokens: None,
                duration_ms: None,
            },
        });
    } else {
        output.events.push(TurnEvent::CompactionFailed {
            trigger,
            message: Some("Claude ended the turn before the compaction finished.".to_owned()),
        });
    }
}

fn translate_compaction(value: &Value, state: &mut AdapterState, output: &mut AdapterOutput) {
    let metadata = value
        .get("compactMetadata")
        .or_else(|| value.get("compact_metadata"));
    let trigger = match metadata
        .and_then(|metadata| metadata.get("trigger"))
        .and_then(Value::as_str)
    {
        Some("auto" | "automatic") => CompactionTrigger::Automatic,
        Some("manual") => CompactionTrigger::Manual,
        _ => CompactionTrigger::Unknown,
    };
    let pre_tokens = metadata
        .and_then(|metadata| {
            metadata
                .get("preTokens")
                .or_else(|| metadata.get("pre_tokens"))
        })
        .and_then(Value::as_u64);
    let post_tokens = metadata
        .and_then(|metadata| {
            metadata
                .get("postTokens")
                .or_else(|| metadata.get("post_tokens"))
        })
        .and_then(Value::as_u64);
    let dropped_tokens = metadata
        .and_then(|metadata| {
            metadata
                .get("droppedTokens")
                .or_else(|| metadata.get("dropped_tokens"))
        })
        .and_then(Value::as_u64)
        .or_else(|| Some(pre_tokens?.saturating_sub(post_tokens?)));
    let compaction = ContextCompaction {
        trigger,
        pre_tokens,
        post_tokens,
        dropped_tokens,
        cumulative_dropped_tokens: metadata
            .and_then(|metadata| {
                metadata
                    .get("cumulativeDroppedTokens")
                    .or_else(|| metadata.get("cumulative_dropped_tokens"))
            })
            .and_then(Value::as_u64),
        duration_ms: metadata
            .and_then(|metadata| {
                metadata
                    .get("durationMs")
                    .or_else(|| metadata.get("duration_ms"))
            })
            .and_then(Value::as_u64),
    };
    output.events.push(TurnEvent::CompactionCompleted {
        compaction: compaction.clone(),
    });
    if let Some(used_tokens) = post_tokens {
        let model = state.result.model.clone();
        let context_window = ContextWindowUsage {
            used_tokens: Some(used_tokens),
            limit_tokens: model.as_deref().and_then(context_window_from_label),
            model,
            estimated: false,
        };
        state.result.usage.context_window = Some(context_window.clone());
        output.events.push(TurnEvent::Usage(Usage {
            context_window: Some(context_window),
            ..Usage::default()
        }));
    }
}

/// Records the model a subagent's message reports on its task. Claude Code
/// names the model on every message, including a subagent that inherits the
/// parent's, so this is exact where the `Agent` call's `model` input is only
/// an alias or absent. Returns whether the task changed.
fn record_subagent_model(
    native: &mut ClaudeNativeState,
    task_id: Option<&str>,
    message: &Value,
) -> bool {
    let Some(task) = task_id.and_then(|id| native.tasks.get_mut(id)) else {
        return false;
    };
    let Some(model) = message
        .pointer("/message/model")
        .and_then(Value::as_str)
        .filter(|model| !model.is_empty() && *model != "<synthetic>")
    else {
        return false;
    };
    if task.model.as_deref() == Some(model) {
        return false;
    }
    task.model = Some(bounded(model));
    true
}

/// A `tool_progress` message as a [`TurnEvent::ToolProgress`] for the tool
/// call it measures.
///
/// Claude Code sends two shapes. A heartbeat (every 30 seconds while any tool
/// runs) has its own `tool_use_id`, `<tool id>-heartbeat-<n>`, which names the
/// tool. Progress while a command prints output carries the tool's id in
/// `tool_use_id`. Either way the message's own id is the tool. A
/// `parent_tool_use_id` is the enclosing call, such as the subagent's Task, and
/// is never the running tool even when this session announced it, so a message
/// without its own id is dropped.
fn tool_progress(native: &ClaudeNativeState, value: &Value) -> Option<TurnEvent> {
    let own = value.get("tool_use_id").and_then(Value::as_str)?;
    let id = own.split_once("-heartbeat-").map_or(own, |(tool, _)| tool);
    if id.is_empty() {
        return None;
    }
    let name = native
        .tool_names
        .get(id)
        .map(String::as_str)
        .or_else(|| value.get("tool_name").and_then(Value::as_str))
        .unwrap_or("tool");
    // Claude Code declares this an integer.
    let elapsed_seconds = value
        .get("elapsed_time_seconds")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Some(TurnEvent::ToolProgress {
        id: bounded(id),
        name: bounded(name),
        elapsed_seconds,
    })
}

fn task_id_for(native: &ClaudeNativeState, tool_use_id: Option<&str>) -> Option<String> {
    tool_use_id.map(|id| {
        native
            .tool_use_to_task
            .get(id)
            .cloned()
            .unwrap_or_else(|| id.to_string())
    })
}

fn task_kind(task_type: Option<&str>, agent_type: Option<&str>) -> String {
    if agent_type.is_some_and(|value| !value.is_empty()) || task_type == Some("local_agent") {
        return "subagent".to_string();
    }
    match task_type {
        Some("local_bash") => "shell".to_string(),
        Some("local_workflow") => "workflow".to_string(),
        Some(value) if !value.is_empty() => bounded(value),
        _ => "task".to_string(),
    }
}

fn bounded(value: &str) -> String {
    if value.chars().count() <= MAX_TASK_FIELD_CHARS {
        value.to_string()
    } else {
        let mut text = value.chars().take(MAX_TASK_FIELD_CHARS).collect::<String>();
        text.push_str("… [truncated]");
        text
    }
}

fn optional_bounded(value: Option<&str>) -> Option<String> {
    value.map(bounded)
}

fn fallback_task(id: &str) -> AgentTask {
    AgentTask {
        id: id.to_string(),
        kind: "task".to_string(),
        description: "Background task".to_string(),
        status: "running".to_string(),
        agent_type: None,
        model: None,
        error: None,
        summary: None,
        workflow: None,
    }
}

fn workflow_text(value: &str) -> String {
    if value.chars().count() <= MAX_WORKFLOW_TEXT_CHARS {
        value.to_string()
    } else {
        let mut text = value
            .chars()
            .take(MAX_WORKFLOW_TEXT_CHARS)
            .collect::<String>();
        text.push('…');
        text
    }
}

fn workflow_field(entry: &Value, key: &str) -> Option<String> {
    entry
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(workflow_text)
}

fn workflow_number(entry: &Value, key: &str) -> Option<u64> {
    entry.get(key).and_then(Value::as_u64)
}

fn workflow_index(entry: &Value, key: &str) -> Option<u32> {
    workflow_number(entry, key).map(|value| u32::try_from(value).unwrap_or(u32::MAX))
}

/// Parse Claude's `workflow_progress` list: phases, agents and script logs,
/// each phase and agent reported once with its latest state.
fn parse_workflow(entries: &[Value], previous: &AgentWorkflow) -> AgentWorkflow {
    let mut workflow = AgentWorkflow {
        name: previous.name.clone(),
        run_id: previous.run_id.clone(),
        transcript_dir: previous.transcript_dir.clone(),
        ..AgentWorkflow::default()
    };
    let mut reported_agents = 0_u32;
    let mut logs = std::collections::VecDeque::new();
    for entry in entries {
        match entry.get("type").and_then(Value::as_str) {
            Some("workflow_phase") if workflow.phases.len() < MAX_WORKFLOW_PHASES => {
                let Some(index) = workflow_index(entry, "index") else {
                    continue;
                };
                workflow.phases.push(AgentWorkflowPhase {
                    index,
                    title: workflow_field(entry, "title")
                        .unwrap_or_else(|| format!("Phase {index}")),
                    kind: workflow_field(entry, "kind"),
                });
            }
            Some("workflow_agent") => {
                let Some(agent) = parse_workflow_agent(entry) else {
                    continue;
                };
                reported_agents = reported_agents.saturating_add(1);
                if workflow.agents.len() < MAX_WORKFLOW_AGENTS {
                    workflow.agents.push(agent);
                }
            }
            Some("workflow_log") => {
                if let Some(message) = workflow_field(entry, "message") {
                    if logs.len() == MAX_WORKFLOW_LOGS {
                        logs.pop_front();
                    }
                    logs.push_back(message);
                }
            }
            _ => {}
        }
    }
    workflow.logs = logs.into();
    workflow.omitted_agents =
        reported_agents.saturating_sub(u32::try_from(workflow.agents.len()).unwrap_or(u32::MAX));
    workflow
}

fn parse_workflow_agent(entry: &Value) -> Option<AgentWorkflowAgent> {
    let index = workflow_index(entry, "index")?;
    let native_state = workflow_field(entry, "state").unwrap_or_else(|| "start".to_string());
    let started_at_ms = workflow_number(entry, "startedAt");
    let blocked = entry.get("blocked").and_then(Value::as_bool) == Some(true);
    let state = match native_state.as_str() {
        _ if blocked => AgentWorkflowAgentState::Blocked,
        "done" => AgentWorkflowAgentState::Completed,
        "error" => AgentWorkflowAgentState::Failed,
        "start" if started_at_ms.is_none() => AgentWorkflowAgentState::Queued,
        _ => AgentWorkflowAgentState::Running,
    };
    let error = match entry.get("error") {
        Some(Value::String(error)) if !error.is_empty() => Some(workflow_text(error)),
        Some(Value::Null) | None => None,
        Some(other) => Some(workflow_text(&other.to_string())),
    };
    Some(AgentWorkflowAgent {
        index,
        label: workflow_field(entry, "label").unwrap_or_else(|| format!("agent {index}")),
        state,
        native_state,
        phase_index: workflow_index(entry, "phaseIndex"),
        phase_title: workflow_field(entry, "phaseTitle"),
        agent_id: workflow_field(entry, "agentId"),
        agent_type: workflow_field(entry, "agentType"),
        model: workflow_field(entry, "model"),
        isolation: workflow_field(entry, "isolation"),
        attempt: workflow_index(entry, "attempt"),
        cached: entry.get("cached").and_then(Value::as_bool) == Some(true),
        tokens: workflow_number(entry, "tokens"),
        tool_calls: workflow_number(entry, "toolCalls"),
        duration_ms: workflow_number(entry, "durationMs"),
        queued_at_ms: workflow_number(entry, "queuedAt"),
        started_at_ms,
        last_progress_at_ms: workflow_number(entry, "lastProgressAt"),
        last_tool_name: workflow_field(entry, "lastToolName"),
        last_tool_summary: workflow_field(entry, "lastToolSummary"),
        prompt_preview: workflow_field(entry, "promptPreview"),
        result_preview: workflow_field(entry, "resultPreview"),
        error,
    })
}

/// Whether two workflow snapshots differ only in counters a viewer can
/// afford to see a few ticks late: tokens, tool calls, durations and the
/// latest tool.
fn workflow_counters_only(previous: &AgentWorkflow, next: &AgentWorkflow) -> bool {
    let without_counters = |workflow: &AgentWorkflow| {
        let mut workflow = workflow.clone();
        for agent in &mut workflow.agents {
            agent.tokens = None;
            agent.tool_calls = None;
            agent.duration_ms = None;
            agent.last_progress_at_ms = None;
            agent.last_tool_name = None;
            agent.last_tool_summary = None;
        }
        workflow
    };
    without_counters(previous) == without_counters(next)
}

/// Agents that are new or changed state between two workflow snapshots.
fn changed_workflow_agents(
    previous: &AgentWorkflow,
    next: &AgentWorkflow,
) -> Vec<AgentWorkflowAgent> {
    next.agents
        .iter()
        .filter(|agent| {
            previous
                .agents
                .iter()
                .find(|earlier| earlier.index == agent.index)
                .is_none_or(|earlier| earlier.state != agent.state)
        })
        .cloned()
        .collect()
}

fn workflow_agent_summary(agent: &AgentWorkflowAgent) -> String {
    let change = match agent.state {
        AgentWorkflowAgentState::Queued => "queued",
        AgentWorkflowAgentState::Running => "started",
        AgentWorkflowAgentState::Completed if agent.cached => "reused a cached result",
        AgentWorkflowAgentState::Completed => "completed",
        AgentWorkflowAgentState::Failed => "failed",
        AgentWorkflowAgentState::Blocked => "was blocked",
    };
    format!("{} {change}", agent.label)
}

/// Record what the Workflow tool reported when it launched a run: its name,
/// run identifier and where it writes each agent's transcript.
fn record_workflow_launch(native: &mut ClaudeNativeState, launch: &Value) -> bool {
    if launch.get("taskType").and_then(Value::as_str) != Some("local_workflow") {
        return false;
    }
    let Some(task_id) = launch
        .get("taskId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return false;
    };
    if !can_track(native, task_id) {
        return false;
    }
    let mut task = native.tasks.get(task_id).cloned().unwrap_or_else(|| {
        let mut task = fallback_task(task_id);
        task.kind = "workflow".to_string();
        task
    });
    let workflow = task.workflow.get_or_insert_with(AgentWorkflow::default);
    if let Some(name) = workflow_field(launch, "workflowName") {
        workflow.name = Some(name);
    }
    if let Some(run_id) = workflow_field(launch, "runId") {
        workflow.run_id = Some(run_id);
    }
    // A path is only useful whole, so it is bounded like any task field
    // rather than shortened like display text.
    if let Some(directory) = launch.get("transcriptDir").and_then(Value::as_str) {
        if !directory.is_empty() && directory.len() <= MAX_TASK_FIELD_CHARS {
            workflow.transcript_dir = Some(directory.to_string());
        }
    }
    native.tasks.insert(task_id.to_string(), task);
    true
}

fn emit_tasks(native: &ClaudeNativeState, output: &mut AdapterOutput) {
    output.events.push(TurnEvent::TasksChanged {
        tasks: native
            .tasks
            .values()
            .take(MAX_NATIVE_TASKS)
            .cloned()
            .collect(),
    });
}

fn task_usage(value: Option<&Value>) -> Option<AgentTaskUsage> {
    let usage = value?.as_object()?;
    Some(AgentTaskUsage {
        total_tokens: usage.get("total_tokens")?.as_u64()?,
        tool_uses: usage.get("tool_uses")?.as_u64()?,
        duration_ms: usage.get("duration_ms")?.as_u64()?,
    })
}

/// Statuses after which a native task can no longer hold a turn open.
fn is_terminal_task_status(status: &str) -> bool {
    matches!(
        status,
        "completed"
            | "failed"
            | "killed"
            | "stopped"
            | "ended"
            | "cancelled"
            | "interrupted"
            | "timed_out"
            | "timeout"
    )
}

/// Map an explicit provider status to an activity without inferring success
/// from an unknown status or the absence of a task in a background snapshot.
fn task_activity_kind(status: &str) -> AgentTaskActivityKind {
    match status {
        "completed" => AgentTaskActivityKind::Completed,
        "failed" | "timed_out" | "timeout" => AgentTaskActivityKind::Failed,
        "stopped" | "killed" | "cancelled" | "interrupted" => AgentTaskActivityKind::Stopped,
        _ => AgentTaskActivityKind::Updated,
    }
}

/// Finish a turn whose background work just drained after its result.
///
/// A one-shot process closes stdin now and keeps reading until Claude exits,
/// so a follow-up answer is still captured. A retained process outlives the
/// turn: Claude answers each task notification with a follow-up
/// `init`…`result` exchange, so the turn ends at that result instead of here,
/// or after [`FOLLOW_UP_GRACE`] if Claude stays silent. That includes a shell
/// ending while other shells still run, since shells never hold a retained
/// turn -- so only a task that actually `ended` here starts that wait.
fn background_work_drained(
    native: &mut ClaudeNativeState,
    output: &mut AdapterOutput,
    ended: bool,
) {
    if !native.result_seen || native.holds_turn_open() {
        return;
    }
    if !native.retained_turn {
        output.terminal = true;
    } else if ended {
        native.awaiting_follow_up = !native.follow_up_active;
    }
}

fn can_track(native: &ClaudeNativeState, task_id: &str) -> bool {
    native.tasks.contains_key(task_id) || native.tasks.len() < MAX_NATIVE_TASKS
}

/// Reconcile one native task frame into the bounded task registry and events.
/// Terminal identities cannot be revived by replay; an unknown `ended` outcome
/// may still be enriched by an explicit terminal receipt arriving later.
fn translate_system_task(
    value: &Value,
    native: &mut ClaudeNativeState,
    output: &mut AdapterOutput,
) {
    let retired = value
        .get("task_id")
        .and_then(Value::as_str)
        .and_then(|id| native.retired_tasks.iter().position(|task| task.id == id));
    if let Some(index) = retired {
        let task = native
            .retired_tasks
            .remove(index)
            .expect("known retired task");
        let id = task.id.clone();
        native.tasks.insert(id.clone(), task);
        translate_system_task_frame(value, native, output);
        let task = native
            .tasks
            .remove(&id)
            .expect("reconciliation preserves identity");
        native.retired_tasks.insert(index, task);
    } else {
        translate_system_task_frame(value, native, output);
    }
}

/// Why Claude Code asked, from a `can_use_tool` request. `None` when it gave no
/// reason, as older versions do.
fn approval_reason(frame: &Value) -> Option<ApprovalReason> {
    let text = |key: &str| {
        frame
            .get("request")
            .and_then(|request| request.get(key))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(bounded)
    };
    let reason = ApprovalReason {
        kind: text("decision_reason_type"),
        code: text("decision_reason_code"),
        text: text("decision_reason"),
    };
    (reason != ApprovalReason::default()).then_some(reason)
}

/// Apply a native frame with any retired identity temporarily available for enrichment.
fn translate_system_task_frame(
    value: &Value,
    native: &mut ClaudeNativeState,
    output: &mut AdapterOutput,
) {
    match value.get("subtype").and_then(Value::as_str) {
        Some("permission_denied") => {
            let id = value
                .get("tool_use_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let name = value
                .get("tool_name")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            if let Some(id) = &id {
                native.tool_names.insert(id.clone(), name.clone());
            }
            output.events.push(TurnEvent::ToolCall {
                id,
                name,
                status: ToolCallStatus::Failed,
                input: None,
                output: None,
                error: Some(bounded(
                    value
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("Permission denied."),
                )),
                task_id: task_id_for(native, value.get("agent_id").and_then(Value::as_str)),
                images: Vec::new(),
            });
        }
        Some("task_started") => {
            let Some(task_id) = value.get("task_id").and_then(Value::as_str) else {
                return;
            };
            if task_id.is_empty() || !can_track(native, task_id) {
                return;
            }
            if let Some(tool_use_id) = value.get("tool_use_id").and_then(Value::as_str) {
                if !tool_use_id.is_empty() {
                    native
                        .tool_use_to_task
                        .insert(tool_use_id.to_string(), task_id.to_string());
                }
            }
            let agent_type = optional_bounded(value.get("subagent_type").and_then(Value::as_str));
            let description = bounded(
                value
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("Background task"),
            );
            let task_type = value.get("task_type").and_then(Value::as_str);
            if let Some(known) = native
                .tasks
                .get(task_id)
                .filter(|task| is_terminal_task_status(&task.status))
                .cloned()
            {
                let mut task = known.clone();
                if task_type.is_some() {
                    task.kind = task_kind(task_type, agent_type.as_deref());
                }
                if task.description == fallback_task(task_id).description
                    || task.description.is_empty()
                {
                    task.description.clone_from(&description);
                }
                if task.agent_type.is_none() {
                    task.agent_type = agent_type;
                }
                if task != known {
                    native.tasks.insert(task_id.to_string(), task);
                    emit_tasks(native, output);
                }
                return;
            }
            // The Workflow tool's result can arrive first and already record
            // where the run writes its transcripts.
            let known = native.tasks.get(task_id);
            let mut workflow = known.and_then(|task| task.workflow.clone());
            let model = known.and_then(|task| task.model.clone());
            if task_type == Some("local_workflow") {
                let workflow = workflow.get_or_insert_with(AgentWorkflow::default);
                if let Some(name) = value.get("workflow_name").and_then(Value::as_str) {
                    workflow.name = Some(workflow_text(name));
                }
            }
            native.tasks.insert(
                task_id.to_string(),
                AgentTask {
                    id: task_id.to_string(),
                    kind: task_kind(task_type, agent_type.as_deref()),
                    description: description.clone(),
                    status: "running".to_string(),
                    agent_type: agent_type.clone(),
                    model,
                    error: None,
                    summary: None,
                    workflow,
                },
            );
            if value.get("is_backgrounded").and_then(Value::as_bool) == Some(true) {
                native.background_task_ids.insert(task_id.to_string());
            }
            output.events.push(TurnEvent::TaskActivity {
                activity: AgentTaskActivity {
                    task_id: task_id.to_string(),
                    kind: AgentTaskActivityKind::Started,
                    description: Some(description),
                    status: Some("running".to_string()),
                    agent_type,
                    summary: None,
                    last_tool_name: None,
                    spawn_depth: value
                        .get("spawn_depth")
                        .and_then(Value::as_u64)
                        .map(|depth| u32::try_from(depth).unwrap_or(u32::MAX)),
                    usage: None,
                    workflow_agent: None,
                },
            });
            emit_tasks(native, output);
        }
        Some("task_updated") => {
            let Some(task_id) = value.get("task_id").and_then(Value::as_str) else {
                return;
            };
            if task_id.is_empty() || !can_track(native, task_id) {
                return;
            }
            let patch = value.get("patch").and_then(Value::as_object);
            let mut task = native
                .tasks
                .get(task_id)
                .cloned()
                .unwrap_or_else(|| fallback_task(task_id));
            if is_terminal_task_status(&task.status)
                && !(task.status == "ended"
                    && patch
                        .and_then(|patch| patch.get("status"))
                        .and_then(Value::as_str)
                        .is_some_and(is_terminal_task_status))
            {
                return;
            }
            let description = patch
                .and_then(|patch| patch.get("description"))
                .and_then(Value::as_str)
                .map(bounded);
            let status = patch
                .and_then(|patch| patch.get("status"))
                .and_then(Value::as_str)
                .map(bounded);
            let error = patch
                .and_then(|patch| patch.get("error"))
                .and_then(Value::as_str)
                .map(bounded);
            if let Some(description) = &description {
                task.description.clone_from(description);
            }
            if let Some(status) = &status {
                task.status.clone_from(status);
            }
            if let Some(error) = &error {
                task.error.clone_from(&Some(error.clone()));
            }
            let agent_type = task.agent_type.clone();
            native.tasks.insert(task_id.to_string(), task);
            // Read before the patch moves the task in or out of the set, so a
            // terminal patch that also clears `is_backgrounded` still counts
            // as background work ending.
            let was_background = native.background_task_ids.contains(task_id);
            match patch
                .and_then(|patch| patch.get("is_backgrounded"))
                .and_then(Value::as_bool)
            {
                Some(true) => {
                    native.background_task_ids.insert(task_id.to_string());
                }
                Some(false) => {
                    native.background_task_ids.remove(task_id);
                }
                None => {}
            }
            // A terminal patch is the task's last word: Claude may never send
            // a `task_notification` for it (killed tasks), so holding its id
            // would keep a finished reply's turn open with nothing running.
            if status.as_deref().is_some_and(is_terminal_task_status) {
                let ended = native.background_task_ids.remove(task_id) || was_background;
                background_work_drained(native, output, ended);
            }
            output.events.push(TurnEvent::TaskActivity {
                activity: AgentTaskActivity {
                    task_id: task_id.to_string(),
                    kind: status
                        .as_deref()
                        .map_or(AgentTaskActivityKind::Updated, task_activity_kind),
                    description,
                    status,
                    agent_type,
                    summary: None,
                    last_tool_name: None,
                    spawn_depth: None,
                    usage: None,
                    workflow_agent: None,
                },
            });
            emit_tasks(native, output);
        }
        Some("task_progress") => {
            let Some(task_id) = value.get("task_id").and_then(Value::as_str) else {
                return;
            };
            if task_id.is_empty() || !can_track(native, task_id) {
                return;
            }
            let mut task = native
                .tasks
                .get(task_id)
                .cloned()
                .unwrap_or_else(|| fallback_task(task_id));
            let agent_type = optional_bounded(value.get("subagent_type").and_then(Value::as_str))
                .or_else(|| task.agent_type.clone());
            let description = optional_bounded(value.get("description").and_then(Value::as_str));
            let summary = optional_bounded(value.get("summary").and_then(Value::as_str));
            let workflow_progress = value.get("workflow_progress").and_then(Value::as_array);
            if workflow_progress.is_some() {
                task.kind = "workflow".to_string();
            } else {
                task.kind = task_kind(Some(&task.kind), agent_type.as_deref());
            }
            // A progress `description` is what the task is doing right now
            // ("Waiting for command"), not what the task is. It is recorded on
            // the activity below; it only names the task when the task has no
            // real description yet (no `task_started` was seen), otherwise a
            // finished task would keep showing its last progress phrase.
            let adopt_description = description.as_ref().is_some_and(|_| {
                task.description.is_empty()
                    || task.description == fallback_task(task_id).description
            });
            let mut changed = native.tasks.get(task_id).is_none_or(|known| {
                known.kind != task.kind
                    || (adopt_description
                        && description
                            .as_ref()
                            .is_some_and(|description| *description != known.description))
                    || known.agent_type != agent_type
                    || (summary.is_some() && known.summary != summary)
            });
            if adopt_description {
                if let Some(description) = &description {
                    task.description.clone_from(description);
                }
            }
            task.agent_type.clone_from(&agent_type);
            if let Some(summary) = &summary {
                task.summary.clone_from(&Some(summary.clone()));
            }
            let status = task.status.clone();
            if task.kind == "workflow" {
                // Every tick carries the whole workflow: replace it, and
                // record only agents that changed state, not each tick.
                // A tick that only moves counters, or changes nothing, is
                // sent at most every few ticks.
                let mut counters_changed = false;
                if let Some(entries) = workflow_progress {
                    let previous = task.workflow.take().unwrap_or_default();
                    let next = parse_workflow(entries, &previous);
                    if previous != next {
                        if workflow_counters_only(&previous, &next) {
                            counters_changed = true;
                        } else {
                            changed = true;
                        }
                    }
                    for agent in changed_workflow_agents(&previous, &next) {
                        output.events.push(TurnEvent::TaskActivity {
                            activity: AgentTaskActivity {
                                task_id: task_id.to_string(),
                                kind: AgentTaskActivityKind::Progress,
                                description: None,
                                status: Some(status.clone()),
                                agent_type: agent_type.clone(),
                                summary: Some(workflow_agent_summary(&agent)),
                                last_tool_name: None,
                                spawn_depth: None,
                                usage: task_usage(value.get("usage")),
                                workflow_agent: Some(Box::new(agent)),
                            },
                        });
                    }
                    task.workflow = Some(next);
                }
                native.tasks.insert(task_id.to_string(), task);
                if counters_changed {
                    native.workflow_unsent.insert(task_id.to_string());
                }
                let quiet = native
                    .workflow_quiet_ticks
                    .entry(task_id.to_string())
                    .or_default();
                *quiet += 1;
                let emit = changed
                    || (*quiet >= WORKFLOW_COUNTER_TICKS
                        && native.workflow_unsent.contains(task_id));
                if emit {
                    *quiet = 0;
                    native.workflow_unsent.remove(task_id);
                    emit_tasks(native, output);
                }
                return;
            }
            native.tasks.insert(task_id.to_string(), task);
            output.events.push(TurnEvent::TaskActivity {
                activity: AgentTaskActivity {
                    task_id: task_id.to_string(),
                    kind: AgentTaskActivityKind::Progress,
                    description,
                    status: Some(status),
                    agent_type,
                    summary,
                    last_tool_name: optional_bounded(
                        value.get("last_tool_name").and_then(Value::as_str),
                    ),
                    spawn_depth: None,
                    usage: task_usage(value.get("usage")),
                    workflow_agent: None,
                },
            });
            emit_tasks(native, output);
        }
        Some("task_notification") => {
            let Some(task_id) = value.get("task_id").and_then(Value::as_str) else {
                return;
            };
            if task_id.is_empty() || !can_track(native, task_id) {
                return;
            }
            let mut task = native
                .tasks
                .get(task_id)
                .cloned()
                .unwrap_or_else(|| fallback_task(task_id));
            let previous = task.clone();
            let was_terminal = is_terminal_task_status(&task.status);
            let status = bounded(
                value
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or(&task.status),
            );
            // An empty background snapshot only says "ended", not why.
            // The explicit terminal receipt may arrive after that snapshot.
            let resolves_unknown_end =
                task.status == "ended" && is_terminal_task_status(&status) && status != "ended";
            if was_terminal && status != task.status && !resolves_unknown_end {
                return;
            }
            let summary = optional_bounded(value.get("summary").and_then(Value::as_str));
            task.status.clone_from(&status);
            if let Some(summary) = &summary {
                task.summary.clone_from(&Some(summary.clone()));
            }
            if status == "failed" && task.error.is_none() {
                task.error.clone_from(&summary);
            }
            let usage = task_usage(value.get("usage"));
            let new_usage = usage
                .as_ref()
                .is_some_and(|usage| native.task_usage.get(task_id) != Some(usage));
            if let Some(usage) = &usage {
                native.task_usage.insert(task_id.to_string(), usage.clone());
            }
            if task == previous && was_terminal && !new_usage {
                return;
            }
            let agent_type = task.agent_type.clone();
            native.tasks.insert(task_id.to_string(), task);
            if is_terminal_task_status(&status) {
                let ended = native.background_task_ids.remove(task_id);
                background_work_drained(native, output, ended);
            }
            let kind = if was_terminal && !resolves_unknown_end {
                AgentTaskActivityKind::Updated
            } else {
                task_activity_kind(&status)
            };
            output.events.push(TurnEvent::TaskActivity {
                activity: AgentTaskActivity {
                    task_id: task_id.to_string(),
                    kind,
                    description: None,
                    status: Some(status),
                    agent_type,
                    summary,
                    last_tool_name: None,
                    spawn_depth: None,
                    usage,
                    workflow_agent: None,
                },
            });
            emit_tasks(native, output);
        }
        Some("background_tasks_changed") => {
            let mut live_ids = BTreeSet::new();
            if let Some(tasks) = value.get("tasks").and_then(Value::as_array) {
                for raw in tasks {
                    let Some(task_id) = raw.get("task_id").and_then(Value::as_str) else {
                        continue;
                    };
                    if task_id.is_empty() || !can_track(native, task_id) {
                        continue;
                    }
                    if native.retired_tasks.iter().any(|task| task.id == task_id) {
                        continue;
                    }
                    if native
                        .tasks
                        .get(task_id)
                        .is_some_and(|task| is_terminal_task_status(&task.status))
                    {
                        continue;
                    }
                    live_ids.insert(task_id.to_string());
                    let mut task = native
                        .tasks
                        .get(task_id)
                        .cloned()
                        .unwrap_or_else(|| fallback_task(task_id));
                    task.kind = task_kind(
                        raw.get("task_type").and_then(Value::as_str),
                        task.agent_type.as_deref(),
                    );
                    if let Some(description) = raw.get("description").and_then(Value::as_str) {
                        task.description = bounded(description);
                    }
                    task.status = "running".to_string();
                    native.tasks.insert(task_id.to_string(), task);
                }
            }
            for task_id in native.background_task_ids.difference(&live_ids) {
                if let Some(task) = native.tasks.get_mut(task_id) {
                    if !is_terminal_task_status(&task.status) {
                        task.status = "ended".to_string();
                    }
                }
            }
            let ended = native
                .background_task_ids
                .iter()
                .any(|task_id| !live_ids.contains(task_id));
            native.background_task_ids = live_ids;
            background_work_drained(native, output, ended);
            emit_tasks(native, output);
        }
        _ => {}
    }
}

/// Ends the reply text so far with a blank line before another text block is
/// appended, and streams the same separator so live and persisted text match.
/// `AdapterState::extensions` key: a streamed text block started and has not
/// produced text yet.
const TEXT_BLOCK_PENDING: &str = "claude.text_block_pending";

fn separate_text_block(text: &mut String, events: &mut Vec<TurnEvent>) {
    if text.trim().is_empty() || text.ends_with("\n\n") {
        return;
    }
    let separator = if text.ends_with('\n') { "\n" } else { "\n\n" };
    text.push_str(separator);
    events.push(TurnEvent::TextDelta {
        text: separator.to_string(),
    });
}

/// A tool result's display text and the images it returned. Image blocks
/// never reach the text: base64 there is unreadable and would be cut
/// mid-image by the output bound.
/// Most `[Image not shown: …]` notes listed for one result; the rest are
/// counted in one more line.
const MAX_IMAGE_NOTES: usize = 8;

/// A tool result's display text and the images it returned. Image blocks
/// never reach the text: base64 there is unreadable and would be cut
/// mid-image by the output bound. Notes for images that cannot be reported
/// are appended after the bound, whichever text source is used, so they are
/// never dropped.
fn tool_result_text(
    content: Option<&Value>,
    tool_use_result: Option<&Value>,
) -> (String, Vec<ToolImage>) {
    let (content_text, notes, images) = tool_result_content(content);
    let mut text = bounded(&preferred_result_text(tool_use_result).unwrap_or(content_text));
    for note in notes {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&note);
    }
    (text, images)
}

/// The richer text Claude reports beside some results: a shell's output, or
/// a read text file's content.
fn preferred_result_text(tool_use_result: Option<&Value>) -> Option<String> {
    let result = tool_use_result.and_then(Value::as_object)?;
    if let Some(stdout) = result.get("stdout").and_then(Value::as_str) {
        let stderr = result
            .get("stderr")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let combined = format!("{stdout}{stderr}");
        if !combined.trim().is_empty() {
            return Some(combined);
        }
    }
    result
        .get("file")
        .and_then(Value::as_object)
        .and_then(|file| file.get("content"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Splits a `tool_result` content value into its text, a note for each image
/// that cannot be reported, and the images. Content is a string or an array
/// of `text`/`image` blocks.
fn tool_result_content(content: Option<&Value>) -> (String, Vec<String>, Vec<ToolImage>) {
    let Some(blocks) = content.and_then(Value::as_array) else {
        return match content {
            Some(Value::String(text)) => (text.clone(), Vec::new(), Vec::new()),
            other => (
                other.cloned().unwrap_or(Value::Null).to_string(),
                Vec::new(),
                Vec::new(),
            ),
        };
    };
    let mut text = Vec::new();
    let mut notes = Vec::new();
    let mut unlisted = 0usize;
    let mut images = Vec::new();
    for block in blocks {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(value) = block.get("text").and_then(Value::as_str) {
                    text.push(value.to_string());
                }
            }
            Some("image") => {
                let source = block.get("source");
                let media_type = source
                    .and_then(|source| source.get("media_type"))
                    .and_then(Value::as_str)
                    .unwrap_or("image");
                let data = source
                    .filter(|source| source.get("type").and_then(Value::as_str) == Some("base64"))
                    .and_then(|source| source.get("data"))
                    .and_then(Value::as_str);
                let omitted = if images.len() >= ToolImage::MAX_PER_TOOL_CALL {
                    Some(format!(
                        "more than {} images in one result",
                        ToolImage::MAX_PER_TOOL_CALL
                    ))
                } else if data.is_some_and(|data| data.len() > ToolImage::MAX_DATA_CHARS) {
                    Some("larger than 5 MiB".to_string())
                } else if data.is_some_and(|data| !crate::types::is_standard_base64(data)) {
                    Some("its data is not valid base64".to_string())
                } else {
                    match data.and_then(|data| ToolImage::new(media_type, data)) {
                        Some(image) => {
                            images.push(image);
                            None
                        }
                        None => Some(format!("{media_type} is not a displayable image")),
                    }
                };
                if let Some(reason) = omitted {
                    if notes.len() < MAX_IMAGE_NOTES {
                        notes.push(format!("[Image not shown: {}]", bounded_note(&reason)));
                    } else {
                        unlisted += 1;
                    }
                }
            }
            _ => text.push(block.to_string()),
        }
    }
    if unlisted > 0 {
        notes.push(format!("[{unlisted} more images not shown]"));
    }
    (text.join("\n"), notes, images)
}

/// Caps a provider-supplied reason (it can carry a media type) so notes stay
/// short.
fn bounded_note(reason: &str) -> String {
    const MAX_NOTE_CHARS: usize = 120;
    if reason.chars().count() <= MAX_NOTE_CHARS {
        reason.to_string()
    } else {
        let mut text: String = reason.chars().take(MAX_NOTE_CHARS).collect();
        text.push('…');
        text
    }
}

/// Prefix of the line Claude Code puts first in a failed result's `errors`
/// when an exchange ends without a reply it counts as finished:
/// `[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null`.
/// It is Claude's own debug record, not an explanation.
const CLAUDE_EDE_DIAGNOSTIC: &str = "[ede_diagnostic]";

/// Whether a result only says its exchange was cut short by an interrupt.
///
/// Claude Code ends an interrupted exchange with `error_during_execution`,
/// its debug line as the error and `terminal_reason: "aborted_streaming"` or
/// `"aborted_tools"`. Its `errors` can also list unrelated lines the CLI
/// logged meanwhile, so the reason decides whenever there is one; a provider
/// failure carries its own (`api_error`, `model_error`, ...) or none.
fn ended_by_interrupt(result: &Value) -> bool {
    if let Some(reason) = result.get("terminal_reason").and_then(Value::as_str) {
        return matches!(reason, "aborted_streaming" | "aborted_tools");
    }
    result
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|errors| {
            !errors.is_empty()
                && errors.iter().filter_map(Value::as_str).count() == errors.len()
                && errors.iter().filter_map(Value::as_str).all(|error| {
                    let error = error.trim();
                    error == "interrupted"
                        || error
                            .strip_prefix(CLAUDE_EDE_DIAGNOSTIC)
                            .is_some_and(|fields| {
                                fields
                                    .split_whitespace()
                                    .any(|field| field == "result_type=user")
                            })
                })
        })
}

/// What a failed result's `errors` should say: the first real error, or, when
/// Claude's debug line is all there is, what it means in words (the line
/// itself kept at the end for debugging).
fn result_errors_message<'a>(errors: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut diagnostic = None;
    for error in errors.map(str::trim).filter(|error| !error.is_empty()) {
        match error.strip_prefix(CLAUDE_EDE_DIAGNOSTIC) {
            Some(rest) => {
                diagnostic.get_or_insert(rest.trim());
            }
            None => return Some(error.to_owned()),
        }
    }
    diagnostic.map(explain_ede_diagnostic)
}

/// Claude ended an exchange whose last message was not a finished reply
/// (`result_type`: the last message's type; `last_content_type`: what the
/// last assistant message held; `stop_reason`: why the model stopped).
fn explain_ede_diagnostic(fields: &str) -> String {
    let field = |name: &str| {
        fields
            .split_whitespace()
            .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
    };
    let what = match (field("result_type"), field("last_content_type")) {
        (Some("user"), _) => {
            "Claude stopped without answering the last message it received (a tool \
             result, a background task's update, or a message sent while it worked)."
        }
        (Some("assistant"), Some("tool_use")) => {
            "Claude stopped after asking to use a tool, before the tool ran."
        }
        (Some("undefined"), _) => "Claude stopped before it produced anything.",
        _ => "Claude ended the turn without finishing its reply.",
    };
    format!(
        // Nothing here says whether earlier output was finished (a reply cut off
        // at `max_tokens` ends this way too), so it makes no such claim.
        "{what} Send a message to continue. (Claude reported: {fields})"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_receipts_never_regress_consumption_or_accept_unknown_states() {
        assert!(accept_input_receipt("pending", "queued"));
        assert!(accept_input_receipt("queued", "started"));
        assert!(accept_input_receipt("started", "completed"));
        assert!(!accept_input_receipt("started", "queued"));
        assert!(!accept_input_receipt("completed", "started"));
        assert!(!accept_input_receipt("cancelled", "completed"));
        assert!(!accept_input_receipt("pending", "anything"));
    }

    #[test]
    fn account_profiles_usage_never_reads_default_keychain_or_credential_file() {
        let script = serde_json::to_string(CLAUDE_ACCOUNT_USAGE_SCRIPT).unwrap();
        let harness = r"
const vm = require('node:vm'), assert = require('node:assert/strict');
const crypto = require('node:crypto'), path = require('node:path');
const root = '/accounts/work';
const expected = 'Claude Code-credentials-' + crypto.createHash('sha256').update(root).digest('hex').slice(0,8);
const services = [], files = [], output = [];
const sandbox = {
  require(name) {
    if (name === 'node:fs') return { statSync(file) { files.push(file); throw Error('missing'); } };
    if (name === 'node:os') return { homedir: () => '/default-home', userInfo: () => ({username:'fixture'}) };
    if (name === 'node:child_process') return { spawnSync(binary,args) { services.push(args.at(-1)); return {status:1}; } };
    return require(name);
  },
  process: { platform: 'darwin', env: { CLAUDE_CONFIG_DIR:root }, stdout:{write(text){ output.push(text); }} },
  fetch(){ throw Error('no account token should be sent'); },
};
vm.runInNewContext(SCRIPT, sandbox);
setTimeout(() => {
  assert.deepEqual(services,[expected,expected]);
  assert.deepEqual(files,[path.join(root,'.credentials.json')]);
  assert.equal(JSON.parse(output[0]).status,'unavailable');
},0);
".replace("SCRIPT", &script);
        let result = std::process::Command::new("node")
            .args(["-e", &harness])
            .output()
            .expect("Node is required for Claude account-usage probes");
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }

    #[test]
    fn a_profile_path_is_looked_up_exactly_as_configured() {
        let script = serde_json::to_string(CLAUDE_ACCOUNT_USAGE_SCRIPT).unwrap();
        let harness = r"
const vm = require('node:vm'), assert = require('node:assert/strict');
const crypto = require('node:crypto'), path = require('node:path');
const configured = '/accounts/work/';
const hash = value => 'Claude Code-credentials-' + crypto.createHash('sha256').update(value).digest('hex').slice(0,8);
const services = [];
const sandbox = {
  require(name) {
    if (name === 'node:fs') return { statSync() { throw Error('missing'); } };
    if (name === 'node:os') return { homedir: () => '/default-home', userInfo: () => ({username:'fixture'}) };
    if (name === 'node:child_process') return { spawnSync(binary,args) { services.push(args.at(-1)); return {status:1}; } };
    return require(name);
  },
  process: { platform: 'darwin', env: { CLAUDE_CONFIG_DIR:configured }, stdout:{write(){}} },
  fetch(){ throw Error('no account token should be sent'); },
};
vm.runInNewContext(SCRIPT, sandbox);
setTimeout(() => {
  // Never the resolved form, which could be another profile's login.
  assert.deepEqual(services,[hash(configured),hash(configured)]);
},0);
".replace("SCRIPT", &script);
        let result = std::process::Command::new("node")
            .args(["-e", &harness])
            .output()
            .expect("Node is required for Claude account-usage probes");
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }

    #[test]
    fn account_usage_prefers_the_current_macos_keychain_login_over_a_stale_file() {
        let script = serde_json::to_string(CLAUDE_ACCOUNT_USAGE_SCRIPT).unwrap();
        let harness = r"
const vm = require('node:vm'), assert = require('node:assert/strict');
const files = [], services = [], output = [], requests = [];
const sandbox = {
  require(name) {
    if (name === 'node:fs') return {
      statSync(file) { files.push(file); return { isFile: () => true, size: 100 }; },
      readFileSync() { return JSON.stringify({claudeAiOauth:{accessToken:'expired-file-token'}}); },
    };
    if (name === 'node:os') return { homedir: () => '/fixture-home', userInfo: () => ({username:'fixture'}) };
    if (name === 'node:child_process') return { spawnSync(binary,args) {
      services.push(args.at(-1));
      return {status:0,stdout:JSON.stringify({claudeAiOauth:{accessToken:'current-keychain-token',subscriptionType:'max'}})};
    } };
    return require(name);
  },
  process: { platform: 'darwin', env: {}, stdout:{write(text){ output.push(JSON.parse(text)); }} },
  AbortSignal,
  TextDecoder,
  async fetch(url, options) {
    requests.push(options.headers.Authorization);
    if (options.headers.Authorization !== 'Bearer current-keychain-token') return {status:401,ok:false};
    const bytes = new TextEncoder().encode(JSON.stringify({five_hour:{utilization:12,resets_at:'2026-10-06T00:00:00Z'}}));
    let sent = false;
    return {status:200,ok:true,headers:{get(){return null;}},body:{getReader(){return {async read(){
      if(sent)return {done:true};sent=true;return {done:false,value:bytes};
    }};}}};
  },
};
vm.runInNewContext(SCRIPT, sandbox);
setTimeout(() => {
  assert.deepEqual(services,['Claude Code-credentials']);
  assert.deepEqual(files,[]);
  assert.deepEqual(requests,['Bearer current-keychain-token']);
  assert.equal(output.length,1);
  assert.equal(output[0].status,'available');
  assert.equal(output[0].usage.windows[0].used_percent,12);
},0);
".replace("SCRIPT", &script);
        let result = std::process::Command::new("node")
            .args(["-e", &harness])
            .output()
            .expect("Node is required for Claude account-usage probes");
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }

    #[test]
    fn account_usage_falls_back_to_the_file_login_when_the_keychain_token_is_rejected() {
        let script = serde_json::to_string(CLAUDE_ACCOUNT_USAGE_SCRIPT).unwrap();
        let harness = r"
const vm = require('node:vm'), assert = require('node:assert/strict');
const output = [], requests = [];
const sandbox = {
  require(name) {
    if (name === 'node:fs') return {
      statSync() { return { isFile: () => true, size: 100 }; },
      readFileSync() { return JSON.stringify({claudeAiOauth:{accessToken:'valid-file-token'}}); },
    };
    if (name === 'node:os') return { homedir: () => '/fixture-home', userInfo: () => ({username:'fixture'}) };
    if (name === 'node:child_process') return { spawnSync() {
      return {status:0,stdout:JSON.stringify({claudeAiOauth:{accessToken:'expired-keychain-token'}})};
    } };
    return require(name);
  },
  process: { platform: 'darwin', env: {}, stdout:{write(text){ output.push(JSON.parse(text)); }} },
  AbortSignal,
  TextDecoder,
  async fetch(url, options) {
    requests.push(options.headers.Authorization);
    if (options.headers.Authorization !== 'Bearer valid-file-token') return {status:401,ok:false};
    const bytes = new TextEncoder().encode(JSON.stringify({five_hour:{utilization:7,resets_at:'2026-10-06T00:00:00Z'}}));
    let sent = false;
    return {status:200,ok:true,headers:{get(){return null;}},body:{getReader(){return {async read(){
      if(sent)return {done:true};sent=true;return {done:false,value:bytes};
    }};}}};
  },
};
vm.runInNewContext(SCRIPT, sandbox);
setTimeout(() => {
  assert.deepEqual(requests,['Bearer expired-keychain-token','Bearer valid-file-token']);
  assert.equal(output.length,1);
  assert.equal(output[0].status,'available');
  assert.equal(output[0].usage.windows[0].used_percent,7);
},0);
".replace("SCRIPT", &script);
        let result = std::process::Command::new("node")
            .args(["-e", &harness])
            .output()
            .expect("Node is required for Claude account-usage probes");
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }

    #[test]
    fn exposes_and_maps_auto_permission_mode() {
        let adapter = Claude::default();
        let group = adapter.control_groups().into_iter().next().unwrap();
        assert!(group.options.iter().any(|option| option.id == "auto"));

        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request
            .harness_options
            .insert("permission_mode".into(), "auto".into());
        let command = adapter.command(&request).unwrap();
        assert!(command
            .args
            .windows(2)
            .any(|args| args == ["--permission-mode", "auto"]));
        assert!(!command
            .args
            .iter()
            .any(|argument| argument == "--dangerously-skip-permissions"));
    }

    #[test]
    fn exposes_claude_interactive_permission_modes_with_native_labels() {
        let adapter = Claude::default();
        let group = adapter.control_groups().into_iter().next().unwrap();
        let options = group
            .options
            .iter()
            .map(|option| (option.id.as_str(), option.label.as_str(), option.is_default))
            .collect::<Vec<_>>();

        assert_eq!(
            options,
            vec![
                ("manual", "Always ask", true),
                ("acceptEdits", "Accept file edits", false),
                ("plan", "Plan mode", false),
                ("auto", "Auto mode", false),
                ("bypassPermissions", "Bypass", false),
            ]
        );
    }

    #[test]
    fn maps_default_permission_to_current_cli_default_mode() {
        let adapter = Claude::with_executable("/bin/sh");
        let request = TurnRequest::new(Provider::Claude, ".", "test");
        let command = adapter.command(&request).unwrap();
        let arguments = command
            .args
            .iter()
            .map(|value| value.to_string_lossy())
            .collect::<Vec<_>>();
        assert!(arguments
            .windows(2)
            .any(|pair| pair == ["--permission-mode", "manual"]));
    }

    #[test]
    fn supports_dont_ask_for_explicit_headless_requests_without_advertising_it() {
        let adapter = Claude::with_executable("/bin/sh");
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request.permission_mode = PermissionMode::Custom("dontAsk".into());

        let command = adapter.command(&request).unwrap();
        let arguments = command
            .args
            .iter()
            .map(|value| value.to_string_lossy())
            .collect::<Vec<_>>();
        assert!(arguments
            .windows(2)
            .any(|pair| pair == ["--permission-mode", "dontAsk"]));
        assert!(!adapter.control_groups()[0]
            .options
            .iter()
            .any(|option| option.id == "dontAsk"));
    }

    #[test]
    fn applies_structured_launch_context_without_exposing_mcp_secrets() {
        let adapter = Claude::with_executable("/bin/sh");
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request.environment.insert(
            "FLEET_MCP_TOKEN".into(),
            crate::SecretString::new("super-secret-token"),
        );
        request.launch_context.system_prompt_append =
            Some("Follow Fleet's standing instructions.".into());
        request.launch_context.allowed_tools =
            Some(vec!["Read".into(), "mcp__temps_fleet__create_agent".into()]);
        request.launch_context.strict_mcp_config = true;
        request.launch_context.mcp_servers.insert(
            "temps_fleet".into(),
            McpServerConfig::Stdio {
                command: "/usr/local/bin/temps-fleet".into(),
                args: vec!["mcp-server".into()],
                environment_from: BTreeMap::from([(
                    "TEMPS_FLEET_MCP_PARENT_TOKEN".into(),
                    "FLEET_MCP_TOKEN".into(),
                )]),
            },
        );

        let command = adapter.command(&request).unwrap();
        let arguments = command
            .args
            .iter()
            .map(|value| value.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(arguments.windows(2).any(|pair| {
            pair == [
                "--append-system-prompt",
                "Follow Fleet's standing instructions.",
            ]
        }));
        assert!(arguments
            .windows(2)
            .any(|pair| { pair == ["--tools", "Read,mcp__temps_fleet__create_agent"] }));
        assert!(arguments
            .iter()
            .any(|argument| argument == "--strict-mcp-config"));
        let config = arguments
            .windows(2)
            .find(|pair| pair[0] == "--mcp-config")
            .map(|pair| serde_json::from_str::<Value>(&pair[1]).unwrap())
            .expect("MCP configuration argument");
        assert_eq!(
            config.pointer("/mcpServers/temps_fleet/env/TEMPS_FLEET_MCP_PARENT_TOKEN"),
            Some(&json!("${FLEET_MCP_TOKEN}"))
        );
        assert!(!arguments.join(" ").contains("super-secret-token"));
        assert!(!format!("{request:?}").contains("super-secret-token"));
    }

    #[test]
    fn discovers_claude_native_models_from_the_control_initialization() {
        let adapter = Claude::default();
        let probe = adapter.catalog_probe().unwrap();
        let arguments = probe
            .command
            .args
            .iter()
            .map(|value| value.to_string_lossy())
            .collect::<Vec<_>>();
        assert!(arguments.windows(2).any(|pair| pair == ["--tools", ""]));
        assert!(arguments
            .iter()
            .any(|argument| argument == "--setting-sources="));
        let request: Value =
            serde_json::from_slice(probe.command.initial_stdin.as_deref().unwrap()).unwrap();
        assert_eq!(
            request.pointer("/request/subtype"),
            Some(&json!("initialize"))
        );

        let frame = json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "temps-agent-runtime-model-catalog",
                "response": {
                    "commands": [
                        {
                            "name": "effort",
                            "description": "Set effort level for model usage",
                            "argumentHint": "<low|medium|high|xhigh|max|ultracode|auto>"
                        },
                        {
                            "name": "deep-research",
                            "description": "Deep research harness. (dynamic workflow)",
                            "argumentHint": ""
                        }
                    ],
                    "models": [
                        {
                            "value": "default",
                            "resolvedModel": "claude-sonnet-5",
                            "displayName": "Default (recommended)",
                            "description": "Sonnet 5 · Efficient for routine tasks",
                            "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]
                        },
                        {
                            "value": "sonnet",
                            "resolvedModel": "claude-sonnet-5",
                            "displayName": "Sonnet",
                            "description": "Sonnet 5 · Efficient for routine tasks",
                            "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"],
                            "supportsAdaptiveThinking": true
                        },
                        {
                            "value": "haiku",
                            "resolvedModel": "claude-haiku-4-5-20251001",
                            "displayName": "Haiku",
                            "description": "Haiku 4.5 · Fastest for quick answers"
                        }
                    ]
                }
            }
        });
        let catalog = adapter.parse_catalog(&[frame.to_string()]).unwrap();

        assert_eq!(catalog.status, HarnessCatalogStatus::Ready);
        assert_eq!(catalog.source, "control_initialize");
        assert_eq!(catalog.models.len(), 2);
        assert_eq!(catalog.models[0].id, "sonnet");
        assert_eq!(catalog.models[0].label, "Sonnet");
        assert_eq!(
            catalog.models[0].description.as_deref(),
            Some("Sonnet 5 · Efficient for routine tasks")
        );
        assert!(catalog.models[0].is_default);
        assert!(catalog.models[0]
            .reasoning_efforts
            .iter()
            .any(|effort| effort.id == "high" && effort.is_default));
        assert_eq!(
            catalog.models[0]
                .reasoning_efforts
                .iter()
                .map(|effort| (effort.id.as_str(), effort.label.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("off", "Off"),
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
                ("xhigh", "Extra high"),
                ("max", "Max"),
                ("ultracode", "Ultra code"),
            ]
        );
        assert!(
            catalog.models[1].reasoning_efforts.is_empty(),
            "{:?}",
            catalog.models[1].reasoning_efforts
        );
        assert!(catalog.models.iter().all(|model| model.id != "default"));
    }

    #[test]
    fn omits_disabled_thinking_for_models_that_require_adaptive_thinking() {
        let model = json!({
            "value": "fable",
            "resolvedModel": "claude-fable-5",
            "displayName": "Fable",
            "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"],
            "supportsAdaptiveThinking": true
        });

        let parsed = claude_catalog_model(&model, Some("claude-fable-5"), true).unwrap();

        assert!(!parsed
            .reasoning_efforts
            .iter()
            .any(|effort| effort.id == "off"));
        assert!(parsed
            .reasoning_efforts
            .iter()
            .any(|effort| effort.id == "ultracode"));
    }

    #[test]
    fn reads_context_limits_only_when_the_harness_catalog_advertises_them() {
        let one_million = json!({
            "value": "opus[1m]",
            "resolvedModel": "claude-opus-5[1m]",
            "displayName": "Opus 5 (1M context)"
        });
        let explicit = json!({
            "value": "custom",
            "displayName": "Custom",
            "contextWindowTokens": 320_000
        });
        let unknown = json!({
            "value": "sonnet",
            "displayName": "Sonnet"
        });

        assert_eq!(advertised_context_window(&one_million), Some(1_000_000));
        assert_eq!(advertised_context_window(&explicit), Some(320_000));
        assert_eq!(advertised_context_window(&unknown), None);
    }

    #[test]
    fn fast_mode_settings_merge_with_thinking_and_reset_explicitly() {
        let adapter = Claude::default();
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request.reasoning = Some("ultracode".into());
        for enabled in [true, false] {
            request
                .harness_options
                .insert("fast_mode".into(), enabled.to_string());
            let command = adapter.command(&request).unwrap();
            let settings: Vec<_> = command
                .args
                .windows(2)
                .filter(|args| args[0] == "--settings")
                .collect();
            assert_eq!(settings.len(), 1);
            let value: serde_json::Value =
                serde_json::from_str(&settings[0][1].to_string_lossy()).unwrap();
            assert_eq!(value["fastMode"], enabled);
            assert_eq!(value["ultracode"], true);
        }
    }

    #[test]
    fn context_breakdown_is_asked_once_per_turn_and_reported() {
        use crate::adapter::IdleFrame;

        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request
            .harness_options
            .insert("context_breakdown".into(), "true".into());
        adapter.prepare_turn(&request, &mut state).unwrap();

        let first = adapter
            .parse_line(
                r#"{"type":"system","subtype":"init","session_id":"s"}"#,
                &mut state,
            )
            .unwrap();
        let asked: Vec<serde_json::Value> = first
            .optional_writes
            .iter()
            .map(|frame| serde_json::from_slice(frame).unwrap())
            .collect();
        let usage_id = |frames: &[serde_json::Value]| {
            frames
                .iter()
                .find(|frame| frame["request"]["subtype"] == "get_context_usage")
                .and_then(|frame| frame["request_id"].as_str())
                .expect("asked for the context usage")
                .to_owned()
        };
        let first_id = usage_id(&asked);
        // Asked once: later frames don't repeat it.
        let second = adapter
            .parse_line(
                r#"{"type":"system","subtype":"status","session_id":"s"}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(second.optional_writes, Vec::<Vec<u8>>::new());

        let answered = adapter
            .parse_line(
                &json!({"type":"control_response","response":{"subtype":"success","request_id":first_id,"response":{"totalTokens":19720,"maxTokens":1_000_000,"categories":[{"id":"system_prompt","name":"System prompt","tokens":2685,"kind":"used"}]}}}).to_string(),
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            answered.events.as_slice(),
            [TurnEvent::ContextBreakdown { report }] if report["totalTokens"] == 19720
                && report["categories"][0]["id"] == "system_prompt"
        ));

        // The next turn asks with its own ID, so an answer to the first one
        // that arrives late is not reported as the second turn's.
        adapter.prepare_turn(&request, &mut state).unwrap();
        let next: Vec<serde_json::Value> = adapter
            .parse_line(
                r#"{"type":"system","subtype":"init","session_id":"s"}"#,
                &mut state,
            )
            .unwrap()
            .optional_writes
            .iter()
            .map(|frame| serde_json::from_slice(frame).unwrap())
            .collect();
        let second_id = usage_id(&next);
        assert_ne!(first_id, second_id);
        let late_report = adapter
            .parse_line(
                &json!({"type":"control_response","response":{"subtype":"success","request_id":first_id,"response":{"totalTokens":1}}}).to_string(),
                &mut state,
            )
            .unwrap();
        assert_eq!(late_report.events, Vec::new());

        // A CLI without the request refuses it: nothing is reported.
        let refused = adapter
            .parse_line(
                &json!({"type":"control_response","response":{"subtype":"error","request_id":second_id,"error":"unsupported"}}).to_string(),
                &mut state,
            )
            .unwrap();
        assert_eq!(refused.events, Vec::new());

        // An answer that arrives after the turn ended leaves the parked
        // process alone; any other frame between turns still retires it.
        let late = |id: &str| {
            json!({"type":"control_response","response":{"subtype":"success","request_id":id,"response":{}}}).to_string()
        };
        assert!(matches!(
            adapter.classify_idle_frame(&late(&second_id)),
            IdleFrame::Background
        ));
        assert!(matches!(
            adapter.classify_idle_frame(&late(SESSION_TITLE_REQUEST_ID)),
            IdleFrame::Background
        ));
        assert!(matches!(
            adapter.classify_idle_frame(&late("someone-else")),
            IdleFrame::Unexpected
        ));
        assert!(matches!(
            adapter.classify_idle_frame(r#"{"type":"assistant"}"#),
            IdleFrame::Unexpected
        ));
        assert!(matches!(
            adapter.classify_idle_frame("not json"),
            IdleFrame::Unexpected
        ));

        // Without the option nothing is asked.
        let mut quiet = AdapterState::default();
        adapter
            .prepare_turn(&TurnRequest::new(Provider::Claude, ".", "test"), &mut quiet)
            .unwrap();
        let frame = adapter
            .parse_line(
                r#"{"type":"system","subtype":"init","session_id":"s"}"#,
                &mut quiet,
            )
            .unwrap();
        assert_eq!(frame.optional_writes, Vec::<Vec<u8>>::new());
    }

    #[test]
    fn permission_ask_tools_become_claude_ask_rules() {
        let adapter = Claude::default();
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request
            .harness_options
            .insert("fast_mode".into(), "false".into());
        request.harness_options.insert(
            "permission_ask_tools".into(),
            "CronCreate, ScheduleWakeup,,".into(),
        );
        let command = adapter.command(&request).unwrap();
        let settings: Vec<_> = command
            .args
            .windows(2)
            .filter(|args| args[0] == "--settings")
            .collect();
        assert_eq!(settings.len(), 1);
        let value: serde_json::Value =
            serde_json::from_str(&settings[0][1].to_string_lossy()).unwrap();
        assert_eq!(
            value["permissions"]["ask"],
            json!(["CronCreate", "ScheduleWakeup"])
        );
        assert_eq!(value["fastMode"], false);

        for (rules, expected) in [
            (
                "Read(./reports/2026,12.csv), Bash(git push:*)",
                json!(["Read(./reports/2026,12.csv)", "Bash(git push:*)"]),
            ),
            (
                r"Read(./a\(1,2.csv),CronCreate",
                json!([r"Read(./a\(1,2.csv)", "CronCreate"]),
            ),
        ] {
            request
                .harness_options
                .insert("permission_ask_tools".into(), rules.into());
            let command = adapter.command(&request).unwrap();
            let settings = command
                .args
                .windows(2)
                .find(|args| args[0] == "--settings")
                .unwrap();
            let value: serde_json::Value =
                serde_json::from_str(&settings[1].to_string_lossy()).unwrap();
            assert_eq!(value["permissions"]["ask"], expected);
        }

        for invalid in [
            " , ",
            "CronCreate\nBash",
            "Read(./a,b.csv",
            "Read(./a), b.csv)",
        ] {
            request
                .harness_options
                .insert("permission_ask_tools".into(), invalid.into());
            assert!(adapter.command(&request).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn maps_special_claude_thinking_choices_to_session_launch_flags() {
        let adapter = Claude::default();
        let mut off = TurnRequest::new(Provider::Claude, ".", "test");
        off.reasoning = Some("off".into());
        let off_command = adapter.command(&off).unwrap();
        assert!(off_command
            .args
            .windows(2)
            .any(|args| args == ["--thinking", "disabled"]));
        assert!(!off_command
            .args
            .iter()
            .any(|argument| argument == "--effort"));

        let mut ultracode = TurnRequest::new(Provider::Claude, ".", "test");
        ultracode.reasoning = Some("ultracode".into());
        let ultracode_command = adapter.command(&ultracode).unwrap();
        assert!(ultracode_command
            .args
            .windows(2)
            .any(|args| args == ["--effort", "xhigh"]));
        assert!(ultracode_command
            .args
            .windows(2)
            .any(|args| args == ["--settings", r#"{"ultracode":true}"#]));
    }

    #[test]
    fn maps_automatic_compaction_policy_to_native_cli_flags() {
        let adapter = Claude::default();
        let mut automatic = TurnRequest::new(Provider::Claude, ".", "test");
        automatic.auto_compaction = AutoCompactionPolicy::Automatic;
        let command = adapter.command(&automatic).unwrap();
        assert!(command
            .args
            .windows(2)
            .any(|args| args == ["--autocompact", "auto"]));

        let mut threshold = TurnRequest::new(Provider::Claude, ".", "test");
        threshold.auto_compaction = AutoCompactionPolicy::TokenThreshold { tokens: 250_000 };
        let command = adapter.command(&threshold).unwrap();
        assert!(command
            .args
            .windows(2)
            .any(|args| args == ["--autocompact", "250000"]));
    }

    #[test]
    fn command_accepts_an_executable_that_exists_only_in_the_transport() {
        let adapter = Claude::with_executable("/remote/bin/claude");
        let request = TurnRequest::new(Provider::Claude, "/remote/workspace", "test");

        let command = adapter.command(&request).unwrap();

        assert_eq!(command.program, PathBuf::from("/remote/bin/claude"));
    }

    #[test]
    fn parses_text_delta_without_duplicating_assistant_message() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let delta = r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}}"#;
        let assistant =
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"hi"}]}}"#;
        assert_eq!(
            adapter.parse_line(delta, &mut state).unwrap().events.len(),
            1
        );
        let events = adapter.parse_line(assistant, &mut state).unwrap().events;
        assert!(events.is_empty(), "{events:?}");
        assert_eq!(state.result.text, "hi");
    }

    #[test]
    fn emits_context_occupancy_from_claude_usage_components() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"assistant","message":{"model":"claude-opus-5[1m]","content":[],"usage":{"input_tokens":100,"cache_creation_input_tokens":20,"cache_read_input_tokens":300,"output_tokens":40}}}"#,
                &mut state,
            )
            .unwrap();

        assert!(matches!(
            &output.events[0],
            TurnEvent::Usage(Usage {
                input_tokens: Some(100),
                cache_creation_input_tokens: Some(20),
                cache_read_input_tokens: Some(300),
                output_tokens: Some(40),
                context_window: Some(ContextWindowUsage {
                    used_tokens: Some(460),
                    limit_tokens: Some(1_000_000),
                    estimated: true,
                    ..
                }),
                ..
            })
        ));
        assert_eq!(
            state
                .result
                .usage
                .context_window
                .as_ref()
                .and_then(ContextWindowUsage::remaining_tokens),
            Some(999_540)
        );
    }

    #[test]
    fn the_result_frame_reports_the_context_limit_of_a_bare_model_id() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let message = adapter
            .parse_line(
                r#"{"type":"assistant","message":{"model":"claude-opus-5-5","content":[],"usage":{"input_tokens":2,"cache_creation_input_tokens":20000,"cache_read_input_tokens":349000,"output_tokens":900}}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &message.events[0],
            TurnEvent::Usage(Usage {
                context_window: Some(ContextWindowUsage {
                    limit_tokens: None,
                    ..
                }),
                ..
            })
        ));

        let result = adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","usage":{"input_tokens":40,"output_tokens":1800},"modelUsage":{"claude-haiku-4-5":{"contextWindow":200000},"claude-opus-5-5":{"contextWindow":1000000,"canonicalModel":"claude-opus-5-5"}}}"#,
                &mut state,
            )
            .unwrap();

        let reported = result
            .events
            .iter()
            .find_map(|event| match event {
                TurnEvent::Usage(usage) => usage.context_window.clone(),
                _ => None,
            })
            .expect("the result reports the context window");
        assert_eq!(reported.used_tokens, Some(369_902));
        assert_eq!(reported.limit_tokens, Some(1_000_000));
        assert_eq!(reported.model.as_deref(), Some("claude-opus-5-5"));
        assert!(reported.estimated);
        assert_eq!(state.result.usage.context_window, Some(reported));
    }

    #[test]
    fn a_subagent_message_neither_sets_occupancy_nor_selects_the_limit() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        for line in [
            r#"{"type":"system","subtype":"init","session_id":"s","model":"claude-opus-5-5"}"#,
            r#"{"type":"assistant","message":{"model":"claude-opus-5-5","content":[],"usage":{"input_tokens":2,"cache_creation_input_tokens":20000,"cache_read_input_tokens":349000,"output_tokens":900}}}"#,
            r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"model":"claude-haiku-4-5","content":[],"usage":{"input_tokens":40,"output_tokens":10}}}"#,
        ] {
            adapter.parse_line(line, &mut state).unwrap();
        }
        adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","modelUsage":{"claude-haiku-4-5":{"contextWindow":200000},"claude-opus-5-5":{"contextWindow":1000000}}}"#,
                &mut state,
            )
            .unwrap();
        let context = state.result.usage.context_window.unwrap();
        assert_eq!(context.used_tokens, Some(369_902));
        assert_eq!(context.limit_tokens, Some(1_000_000));
        assert_eq!(context.model.as_deref(), Some("claude-opus-5-5"));
    }

    #[test]
    fn a_result_without_model_usage_keeps_the_last_occupancy() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .parse_line(
                r#"{"type":"assistant","message":{"model":"claude-opus-5-5","content":[],"usage":{"input_tokens":10,"output_tokens":5}}}"#,
                &mut state,
            )
            .unwrap();
        adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","usage":{"input_tokens":10,"output_tokens":5}}"#,
                &mut state,
            )
            .unwrap();
        let context = state.result.usage.context_window.unwrap();
        assert_eq!(context.used_tokens, Some(15));
        assert_eq!(context.limit_tokens, None);
    }

    #[test]
    fn translates_native_compact_boundary_without_provider_session_identifiers() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        state.result.model = Some("claude-opus-5[1m]".into());
        let output = adapter
            .parse_line(
                r#"{"type":"system","subtype":"compact_boundary","compactMetadata":{"trigger":"auto","preTokens":467465,"postTokens":17781,"durationMs":2400,"cumulativeDroppedTokens":449684,"preservedUUIDs":["secret-provider-id"]}}"#,
                &mut state,
            )
            .unwrap();

        assert_eq!(output.events.len(), 2);
        assert!(matches!(
            &output.events[0],
            TurnEvent::CompactionCompleted {
                compaction: ContextCompaction {
                    trigger: CompactionTrigger::Automatic,
                    pre_tokens: Some(467_465),
                    post_tokens: Some(17_781),
                    dropped_tokens: Some(449_684),
                    cumulative_dropped_tokens: Some(449_684),
                    duration_ms: Some(2_400),
                }
            }
        ));
        assert!(matches!(
            &output.events[1],
            TurnEvent::Usage(Usage {
                context_window: Some(ContextWindowUsage {
                    used_tokens: Some(17_781),
                    limit_tokens: Some(1_000_000),
                    estimated: false,
                    ..
                }),
                ..
            })
        ));
        assert!(!format!("{:?}", output.events).contains("secret-provider-id"));
    }

    fn compaction_events(events: &[TurnEvent]) -> Vec<&TurnEvent> {
        events
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    TurnEvent::CompactionStarted { .. }
                        | TurnEvent::CompactionCompleted { .. }
                        | TurnEvent::CompactionFailed { .. }
                )
            })
            .collect()
    }

    fn parse_all(adapter: &Claude, state: &mut AdapterState, records: &[&str]) -> Vec<TurnEvent> {
        records
            .iter()
            .flat_map(|record| adapter.parse_line(record, state).unwrap().events)
            .collect()
    }

    /// Recorded from Claude Code 2.1.283 `--output-format stream-json`: an
    /// automatic compaction mid-turn reports `status: compacting` (repeated as
    /// a keepalive), a success result, then the native boundary.
    #[test]
    fn reports_automatic_compaction_from_start_status_to_boundary() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, "/workspace", "Refactor the parser"),
                &mut state,
            )
            .unwrap();
        let events = parse_all(
            &adapter,
            &mut state,
            &[
                r#"{"type":"system","subtype":"status","status":"compacting","uuid":"u1","session_id":"s"}"#,
                r#"{"type":"system","subtype":"status","status":"compacting","uuid":"u2","session_id":"s"}"#,
                r#"{"type":"system","subtype":"status","status":null,"compact_result":"success","uuid":"u3","session_id":"s"}"#,
                r#"{"type":"system","subtype":"compact_boundary","session_id":"s","uuid":"u4","compact_metadata":{"trigger":"auto","pre_tokens":180000,"post_tokens":12000}}"#,
                r#"{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"s"}"#,
            ],
        );
        let compaction = compaction_events(&events);
        assert_eq!(compaction.len(), 2, "{compaction:?}");
        assert!(matches!(
            compaction[0],
            TurnEvent::CompactionStarted {
                trigger: CompactionTrigger::Automatic
            }
        ));
        assert!(matches!(
            compaction[1],
            TurnEvent::CompactionCompleted {
                compaction: ContextCompaction {
                    trigger: CompactionTrigger::Automatic,
                    pre_tokens: Some(180_000),
                    post_tokens: Some(12_000),
                    dropped_tokens: Some(168_000),
                    ..
                }
            }
        ));
    }

    #[test]
    fn reports_a_manual_compact_prompt_as_a_manual_compaction() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, "/workspace", "/compact keep the plan"),
                &mut state,
            )
            .unwrap();
        let events = parse_all(
            &adapter,
            &mut state,
            &[
                r#"{"type":"system","subtype":"status","status":"compacting","session_id":"s"}"#,
                r#"{"type":"system","subtype":"compact_boundary","session_id":"s","compact_metadata":{"trigger":"manual","pre_tokens":50000}}"#,
            ],
        );
        let compaction = compaction_events(&events);
        assert!(matches!(
            compaction[0],
            TurnEvent::CompactionStarted {
                trigger: CompactionTrigger::Manual
            }
        ));
        assert!(matches!(
            compaction[1],
            TurnEvent::CompactionCompleted {
                compaction: ContextCompaction {
                    trigger: CompactionTrigger::Manual,
                    ..
                }
            }
        ));
        assert!(!is_manual_compaction_prompt("/compaction-notes please"));
        assert!(is_manual_compaction_prompt("  /compact"));
    }

    #[test]
    fn closes_a_failed_compaction_with_the_provider_diagnostic() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let events = parse_all(
            &adapter,
            &mut state,
            &[
                r#"{"type":"system","subtype":"status","status":"compacting","session_id":"s"}"#,
                r#"{"type":"system","subtype":"status","status":null,"compact_result":"failed","compact_error":"Conversation too long to summarize","session_id":"s"}"#,
                r#"{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"s"}"#,
            ],
        );
        let compaction = compaction_events(&events);
        assert_eq!(compaction.len(), 2, "{compaction:?}");
        assert!(matches!(
            compaction[1],
            TurnEvent::CompactionFailed {
                trigger: CompactionTrigger::Automatic,
                message: Some(message),
            } if message == "Conversation too long to summarize"
        ));
    }

    #[test]
    fn never_leaves_a_compaction_open_after_the_terminal_result() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let events = parse_all(
            &adapter,
            &mut state,
            &[
                r#"{"type":"system","subtype":"status","status":"compacting","session_id":"s"}"#,
                r#"{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"s"}"#,
            ],
        );
        let compaction = compaction_events(&events);
        assert_eq!(compaction.len(), 2, "{compaction:?}");
        assert!(matches!(compaction[1], TurnEvent::CompactionFailed { .. }));

        let mut state = AdapterState::default();
        let events = parse_all(
            &adapter,
            &mut state,
            &[
                r#"{"type":"system","subtype":"status","status":"compacting","session_id":"s"}"#,
                r#"{"type":"system","subtype":"status","status":null,"compact_result":"success","session_id":"s"}"#,
                r#"{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"s"}"#,
            ],
        );
        let compaction = compaction_events(&events);
        assert!(matches!(
            compaction[1],
            TurnEvent::CompactionCompleted {
                compaction: ContextCompaction {
                    trigger: CompactionTrigger::Automatic,
                    pre_tokens: None,
                    ..
                }
            }
        ));
    }

    #[test]
    fn advertises_the_compaction_lifecycle() {
        assert!(Claude::default().turn_capabilities().compaction_lifecycle);
    }

    #[test]
    fn preserves_a_question_between_pre_and_post_answer_text_events() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let records = [
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Before the question."}}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"tool-question","name":"AskUserQuestion","input":{"questions":[{"header":"Fruit","question":"Which fruit?","options":[{"label":"Apple","description":"Choose apple"}],"multiSelect":false}]}}]}}"#,
            r#"{"type":"control_request","request_id":"question-fruit","request":{"tool_name":"AskUserQuestion","input":{"questions":[{"header":"Fruit","question":"Which fruit?","options":[{"label":"Apple","description":"Choose apple"}],"multiSelect":false}]}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"After the answer."}}}"#,
        ];
        let events = records
            .into_iter()
            .flat_map(|record| adapter.parse_line(record, &mut state).unwrap().events)
            .collect::<Vec<_>>();

        assert!(matches!(
            &events[0],
            TurnEvent::TextDelta { text } if text == "Before the question."
        ));
        assert!(matches!(
            &events[1],
            TurnEvent::ToolCall { name, status: ToolCallStatus::Started, .. }
                if name == "AskUserQuestion"
        ));
        assert!(matches!(
            &events[2],
            TurnEvent::QuestionRequested(request) if request.id == "question-fruit"
        ));
        assert!(matches!(
            &events[3],
            TurnEvent::TextDelta { text } if text == "After the answer."
        ));
        assert_eq!(state.result.text, "Before the question.After the answer.");
    }

    #[test]
    fn publishes_the_effective_permission_mode_and_tracks_native_plan_transitions() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();

        let initialized = adapter
            .parse_line(
                r#"{"type":"system","subtype":"init","permissionMode":"default"}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(
            initialized.events,
            vec![TurnEvent::PermissionModeChanged {
                mode: PermissionMode::Default,
            }]
        );

        adapter
            .parse_line(
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"enter-plan","name":"EnterPlanMode","input":{}}]}}"#,
                &mut state,
            )
            .unwrap();
        let entered = adapter
            .parse_line(
                r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"enter-plan","content":"Entered plan mode"}]}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            entered.events.as_slice(),
            [
                TurnEvent::ToolCall {
                    status: ToolCallStatus::Succeeded,
                    ..
                },
                TurnEvent::PermissionModeChanged {
                    mode: PermissionMode::Plan
                }
            ]
        ));

        adapter
            .parse_line(
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"exit-plan","name":"ExitPlanMode","input":{}}]}}"#,
                &mut state,
            )
            .unwrap();
        let exited = adapter
            .parse_line(
                r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"exit-plan","content":"Plan approved"}]}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            exited.events.as_slice(),
            [
                TurnEvent::ToolCall {
                    status: ToolCallStatus::Succeeded,
                    ..
                },
                TurnEvent::PermissionModeChanged {
                    mode: PermissionMode::Default
                }
            ]
        ));
    }

    #[test]
    fn an_approval_says_why_claude_asked() {
        let adapter = Claude::default();
        let ask = |request: Value| {
            let frame = json!({"type": "control_request", "request_id": "ask", "request": request});
            let output = adapter
                .parse_line(&frame.to_string(), &mut AdapterState::default())
                .unwrap();
            match output.interaction {
                Some(InteractionRequest::Approval { request, .. }) => request.reason,
                other => panic!("expected an approval, got {other:?}"),
            }
        };
        let reason = ask(json!({
            "tool_name": "Bash",
            "input": {"command": "ls"},
            "decision_reason_type": "classifier",
            "decision_reason_code": "classifier_transcript_too_long",
            "decision_reason": "The conversation is too long to check.",
        }))
        .expect("a reason");
        assert_eq!(reason.kind.as_deref(), Some("classifier"));
        assert_eq!(
            reason.code.as_deref(),
            Some("classifier_transcript_too_long")
        );
        assert_eq!(
            reason.text.as_deref(),
            Some("The conversation is too long to check.")
        );
        assert_eq!(
            ask(json!({"tool_name": "Bash", "input": {}, "decision_reason": " "})),
            None,
            "a version that gives no reason"
        );
    }

    #[test]
    fn exposes_exit_plan_mode_as_a_typed_plan_approval() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"control_request","request_id":"approve-plan","request":{"tool_name":"ExitPlanMode","input":{"description":"Implement the proposed steps"}}}"#,
                &mut state,
            )
            .unwrap();

        assert!(matches!(
            output.events.as_slice(),
            [TurnEvent::PlanApprovalRequested(request)]
                if request.id == "approve-plan" && request.tool_name == "ExitPlanMode"
        ));
        assert!(matches!(
            output.interaction,
            Some(InteractionRequest::Approval { request, .. })
                if request.id == "approve-plan"
        ));
    }

    #[test]
    fn parses_the_harness_session_title() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"system","session_id":"session-123","session_title":"Inspect the runtime"}"#,
                &mut state,
            )
            .unwrap();

        assert_eq!(
            state.result.session_title.as_deref(),
            Some("Inspect the runtime")
        );
        assert_eq!(
            output.events,
            vec![TurnEvent::SessionStarted {
                session_id: "session-123".into(),
                title: Some("Inspect the runtime".into()),
            }]
        );
    }

    fn titled_turn(description: Option<&str>, continuation: bool) -> AdapterState {
        let adapter = Claude::default();
        let mut request = TurnRequest::new(Provider::Claude, ".", "<context/>\nfix the login loop");
        request.request_session_title = description.map(str::to_owned);
        request.continuation = continuation;
        let mut state = AdapterState::default();
        adapter.prepare_turn(&request, &mut state).unwrap();
        state
    }

    #[test]
    fn asks_claude_to_title_the_session_once_after_its_first_frame() {
        let adapter = Claude::default();
        let mut state = titled_turn(Some("  fix the login loop on Safari  "), false);
        let first = adapter
            .parse_line(
                r#"{"type":"system","subtype":"init","session_id":"s-1"}"#,
                &mut state,
            )
            .unwrap();
        // An optional write: a blocked or closed stdin can neither delay nor
        // fail the turn over a title.
        assert_eq!(first.writes.len(), 0);
        assert_eq!(first.optional_writes.len(), 1);
        let frame: Value = serde_json::from_slice(&first.optional_writes[0]).unwrap();
        assert_eq!(frame["type"], "control_request");
        assert_eq!(frame["request_id"], SESSION_TITLE_REQUEST_ID);
        assert_eq!(frame["request"]["subtype"], "generate_session_title");
        assert_eq!(
            frame["request"]["description"],
            "fix the login loop on Safari"
        );
        assert_eq!(frame["request"]["persist"], true);

        let later = adapter
            .parse_line(r#"{"type":"rate_limit_event"}"#, &mut state)
            .unwrap();
        assert_eq!(
            later.optional_writes.len(),
            0,
            "the title is requested once per turn"
        );
    }

    fn progress_events(lines: &[&str]) -> Vec<TurnEvent> {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut events = Vec::new();
        for line in lines {
            let output = adapter.parse_line(line, &mut state).unwrap();
            events.extend(
                output
                    .events
                    .into_iter()
                    .filter(|event| matches!(event, TurnEvent::ToolProgress { .. })),
            );
        }
        events
    }

    const BASH_TOOL_USE: &str = r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_bash","name":"Bash","input":{"command":"ls -la ~/Downloads"}}]}}"#;

    #[test]
    fn reports_a_heartbeat_for_the_running_tool() {
        // Captured from Claude Code 2.1.310 while a silent Bash command ran.
        let events = progress_events(&[
            BASH_TOOL_USE,
            r#"{"type":"tool_progress","tool_use_id":"toolu_bash-heartbeat-0","tool_name":"Bash","parent_tool_use_id":"toolu_bash","elapsed_time_seconds":30,"heartbeat":true,"session_id":"s","uuid":"u0"}"#,
            r#"{"type":"tool_progress","tool_use_id":"toolu_bash-heartbeat-1","tool_name":"Bash","parent_tool_use_id":"toolu_bash","elapsed_time_seconds":60,"heartbeat":true,"session_id":"s","uuid":"u1"}"#,
        ]);
        assert_eq!(
            events,
            vec![
                TurnEvent::ToolProgress {
                    id: "toolu_bash".into(),
                    name: "Bash".into(),
                    elapsed_seconds: 30,
                },
                TurnEvent::ToolProgress {
                    id: "toolu_bash".into(),
                    name: "Bash".into(),
                    elapsed_seconds: 60,
                },
            ]
        );
    }

    #[test]
    fn reports_output_progress_without_taking_a_subagent_for_the_tool() {
        // Progress for a command a subagent runs names the command in
        // `tool_use_id` and the subagent's Task call in `parent_tool_use_id`.
        let events = progress_events(&[
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_task","name":"Task","input":{"description":"explore"}}]}}"#,
            r#"{"type":"assistant","parent_tool_use_id":"toolu_task","message":{"content":[{"type":"tool_use","id":"toolu_inner","name":"Bash","input":{"command":"cargo test"}}]}}"#,
            r#"{"type":"tool_progress","tool_use_id":"toolu_inner","tool_name":"Bash","parent_tool_use_id":"toolu_task","elapsed_time_seconds":12,"task_id":"b1","session_id":"s","uuid":"u"}"#,
        ]);
        assert_eq!(
            events,
            vec![TurnEvent::ToolProgress {
                id: "toolu_inner".into(),
                name: "Bash".into(),
                elapsed_seconds: 12,
            }]
        );
    }

    #[test]
    fn reports_progress_for_a_tool_it_did_not_see_start() {
        // A resumed process can report a tool announced before this turn.
        let events = progress_events(&[
            r#"{"type":"tool_progress","tool_use_id":"toolu_old-heartbeat-4","tool_name":"Read","parent_tool_use_id":"toolu_old","elapsed_time_seconds":150,"heartbeat":true}"#,
            r#"{"type":"tool_progress","tool_name":"Bash","elapsed_time_seconds":5}"#,
        ]);
        assert_eq!(
            events,
            vec![TurnEvent::ToolProgress {
                id: "toolu_old".into(),
                name: "Read".into(),
                elapsed_seconds: 150,
            }],
            "a message naming no tool is dropped"
        );
    }

    #[test]
    fn progress_names_the_nested_command_not_its_known_parent_task() {
        // The nested command was never announced to this session, but its
        // enclosing Task call was: the Task must not be reported as running.
        let events = progress_events(&[
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_task","name":"Task","input":{"description":"explore"}}]}}"#,
            r#"{"type":"tool_progress","tool_use_id":"toolu_nested","tool_name":"Bash","parent_tool_use_id":"toolu_task","elapsed_time_seconds":9}"#,
            r#"{"type":"tool_progress","tool_name":"Bash","parent_tool_use_id":"toolu_task","elapsed_time_seconds":9}"#,
        ]);
        assert_eq!(
            events,
            vec![TurnEvent::ToolProgress {
                id: "toolu_nested".into(),
                name: "Bash".into(),
                elapsed_seconds: 9,
            }],
            "a message with no id of its own is not attributed to its parent"
        );
    }

    #[test]
    fn bounds_the_title_description_like_claude_code() {
        let adapter = Claude::default();
        let long = "é".repeat(SESSION_TITLE_DESCRIPTION_CHARS + 50);
        let mut state = titled_turn(Some(&long), false);
        let output = adapter
            .parse_line(
                r#"{"type":"system","subtype":"init","session_id":"s-1"}"#,
                &mut state,
            )
            .unwrap();
        let frame: Value = serde_json::from_slice(&output.optional_writes[0]).unwrap();
        assert_eq!(
            frame["request"]["description"]
                .as_str()
                .unwrap()
                .chars()
                .count(),
            SESSION_TITLE_DESCRIPTION_CHARS
        );
    }

    #[test]
    fn no_title_is_requested_without_a_description_or_for_a_continuation() {
        let adapter = Claude::default();
        for mut state in [
            titled_turn(None, false),
            titled_turn(Some("   "), false),
            titled_turn(Some("fix it"), true),
        ] {
            let output = adapter
                .parse_line(
                    r#"{"type":"system","subtype":"init","session_id":"s-1"}"#,
                    &mut state,
                )
                .unwrap();
            assert_eq!(output.writes.len() + output.optional_writes.len(), 0);
        }
    }

    #[test]
    fn the_title_response_reports_the_session_title() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"control_response","response":{"subtype":"success","request_id":"temps-agent-runtime-session-title","response":{"title":" Login  redirect loop on Safari "}}}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(
            output.events,
            vec![TurnEvent::SessionTitle {
                title: "Login redirect loop on Safari".into()
            }]
        );
        assert_eq!(
            state.result.session_title.as_deref(),
            Some("Login redirect loop on Safari")
        );

        // The same title announced again is not reported twice.
        let repeated = adapter
            .parse_line(
                r#"{"type":"system","subtype":"session_title_changed","title":"Login redirect loop on Safari"}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(repeated.events.len(), 0);
        let renamed = adapter
            .parse_line(
                r#"{"type":"system","subtype":"session_title_changed","title":"Safari OAuth loop"}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(
            renamed.events,
            vec![TurnEvent::SessionTitle {
                title: "Safari OAuth loop".into()
            }]
        );
    }

    #[test]
    fn a_failed_title_request_is_silent() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"control_response","response":{"subtype":"error","request_id":"temps-agent-runtime-session-title","error":"no session"}}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(output.events.len(), 0);
        assert!(state.result.session_title.is_none());
    }

    #[test]
    fn repeated_resumed_session_id_is_not_started_again() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        state.result.session_id = Some("session-123".into());

        let output = adapter
            .parse_line(
                r#"{"type":"system","session_id":"session-123"}"#,
                &mut state,
            )
            .unwrap();

        assert!(output.events.is_empty(), "{:?}", output.events);
        assert_eq!(state.result.session_id.as_deref(), Some("session-123"));
    }

    #[test]
    fn question_response_merges_answers_into_original_input() {
        let adapter = Claude::default();
        let original = json!({"request":{"input":{"questions":[{"question":"Ship?"}]}}});
        let encoded = adapter
            .question_response(
                &QuestionRequest {
                    id: "q1".into(),
                    prompts: Vec::new(),
                    questions: json!([]),
                },
                &original,
                Some(QuestionAnswer {
                    answers: json!({"Ship?":"Yes"}),
                }),
            )
            .unwrap()
            .unwrap();
        let value: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(
            value.pointer("/response/response/behavior"),
            Some(&json!("allow"))
        );
        assert_eq!(
            value.pointer("/response/response/updatedInput/answers/Ship?"),
            Some(&json!("Yes"))
        );
    }

    #[test]
    fn local_bash_result_uses_task_started_tool_id_to_identify_shell_task() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let started = adapter
            .parse_line(
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_bash","name":"Bash","input":{"command":"pwd"}}]}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &started.events[0],
            TurnEvent::ToolCall { task_id: None, .. }
        ));
        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_started","task_id":"shell-1","tool_use_id":"toolu_bash","description":"Check directory","task_type":"local_bash"}"#,
                &mut state,
            )
            .unwrap();
        let completed = adapter
            .parse_line(
                r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_bash","content":"/tmp"}]}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &completed.events[0],
            TurnEvent::ToolCall { task_id: Some(id), output: Some(output), input: Some(input), .. }
                if id == "shell-1" && output == "/tmp" && input["command"] == "pwd"
        ));
        assert!(peek_native_state(&state).unwrap().bash_inputs.is_empty());
    }

    #[test]
    fn a_foreground_bash_result_does_not_repeat_its_input() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .parse_line(
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_bash","name":"Bash","input":{"command":"pwd"}}]}}"#,
                &mut state,
            )
            .unwrap();
        let completed = adapter
            .parse_line(
                r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_bash","content":"/tmp"}]}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &completed.events[0],
            TurnEvent::ToolCall {
                task_id: None,
                input: None,
                ..
            }
        ));
        assert!(peek_native_state(&state).unwrap().bash_inputs.is_empty());
    }

    #[test]
    fn an_image_tool_result_reports_the_image_instead_of_base64_text() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .parse_line(
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_read","name":"Read","input":{"file_path":"/tmp/shot.png"}}]}}"#,
                &mut state,
            )
            .unwrap();
        let svg = "PHN2Zz4=";
        let completed = adapter
            .parse_line(
                &json!({"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_read","content":[
                    {"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}},
                    {"type":"text","text":"Screenshot taken"},
                    {"type":"image","source":{"type":"base64","media_type":"image/svg+xml","data":svg}}
                ]}]},"tool_use_result":{"type":"image","file":{"base64":"iVBORw0KGgo=","type":"image/png"}}})
                .to_string(),
                &mut state,
            )
            .unwrap();
        let TurnEvent::ToolCall {
            name,
            output: Some(output),
            images,
            ..
        } = &completed.events[0]
        else {
            panic!("expected a completed tool call, got {:?}", completed.events);
        };
        assert_eq!(name, "Read");
        assert_eq!(
            output,
            "Screenshot taken\n[Image not shown: image/svg+xml is not a displayable image]"
        );
        assert!(!output.contains("iVBOR"));
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].media_type, "image/png");
        assert_eq!(images[0].data, "iVBORw0KGgo=");
        assert_eq!(images[0].sha256.len(), 64);
    }

    #[test]
    fn an_oversized_tool_image_is_named_in_the_output() {
        let data = "A".repeat(ToolImage::MAX_DATA_CHARS + 4);
        let content = json!([{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":data}}]);
        let (text, images) = tool_result_text(Some(&content), None);
        assert_eq!(images, Vec::<ToolImage>::new());
        assert_eq!(text, "[Image not shown: larger than 5 MiB]");
    }

    #[test]
    fn an_unshown_image_is_named_even_when_richer_text_wins() {
        let content = json!([
            {"type":"text","text":"ignored"},
            {"type":"image","source":{"type":"base64","media_type":"image/svg+xml","data":"PHN2Zz4="}}
        ]);
        let (text, images) =
            tool_result_text(Some(&content), Some(&json!({"stdout":"done","stderr":""})));
        assert_eq!(images, Vec::<ToolImage>::new());
        assert_eq!(
            text,
            "done\n[Image not shown: image/svg+xml is not a displayable image]"
        );
    }

    #[test]
    fn an_unshown_image_is_named_after_long_text_is_bounded() {
        let long = "x".repeat(MAX_TASK_FIELD_CHARS * 2);
        let mut blocks = vec![json!({"type":"text","text":long})];
        blocks.extend((0..ToolImage::MAX_PER_TOOL_CALL + 10).map(|_| {
            json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}})
        }));
        blocks.push(json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"not base64!"}}));
        let (text, images) = tool_result_text(Some(&Value::Array(blocks)), None);
        assert_eq!(images.len(), ToolImage::MAX_PER_TOOL_CALL);
        assert!(text.contains("… [truncated]"));
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("[Image not shown"))
                .count(),
            MAX_IMAGE_NOTES
        );
        assert!(text.ends_with("[3 more images not shown]"), "{text}");
    }

    #[test]
    fn tool_images_must_be_canonical_standard_base64() {
        assert!(ToolImage::new("image/png", "iVBORw0KGgo=").is_some());
        for data in [
            "",
            "not-base64!",
            "iVBORw0KGg",
            "iVBORw0KGgp=",
            "iVBO\nRw0K",
            "QQ===",
            "QQ==QQ==",
        ] {
            assert!(ToolImage::new("image/png", data).is_none(), "{data:?}");
        }
    }

    #[test]
    fn a_result_with_no_background_tasks_ends_the_turn_without_a_waiting_event() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let result = adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"Done"}"#,
                &mut state,
            )
            .unwrap();
        assert!(result.terminal);
        assert!(!result
            .events
            .iter()
            .any(|event| matches!(event, TurnEvent::ReplyFinishedWithBackgroundTasks { .. })));
    }

    #[test]
    fn live_input_after_native_reply_is_declined_before_writing() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut native = ClaudeNativeState {
            retained_turn: true,
            result_seen: true,
            lifecycle_seen: true,
            ..Default::default()
        };
        native
            .own_commands
            .insert("original".into(), "completed".into());
        put_native_state(&mut state, native);
        assert!(adapter
            .encode_identified_input(Some("next"), "do not duplicate", &mut state)
            .unwrap()
            .is_none());
        let native = peek_native_state(&state).unwrap();
        assert!(!native.own_commands.contains_key("next"));
        assert!(!native.interrupting);
    }

    #[test]
    fn a_background_shell_holds_the_turn_open_after_the_reply() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_started","task_id":"shell-9","tool_use_id":"toolu_bash","description":"Find routes","task_type":"local_bash","is_backgrounded":true}"#,
                &mut state,
            )
            .unwrap();
        let result = adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"Here is the plan"}"#,
                &mut state,
            )
            .unwrap();
        assert!(!result.terminal);
        assert!(result.events.iter().any(|event| matches!(
            event,
            TurnEvent::ReplyFinishedWithBackgroundTasks { task_ids }
                if task_ids == &vec!["shell-9".to_string()]
        )));
    }

    /// Claude reports a killed background task only as a `task_updated`
    /// patch; no `task_notification` follows. Each terminal status must
    /// release the held turn on its own.
    #[test]
    fn a_terminal_task_update_releases_the_held_turn() {
        for status in ["completed", "failed", "killed", "stopped"] {
            let adapter = Claude::default();
            let mut state = AdapterState::default();
            parse_all(
                &adapter,
                &mut state,
                &[
                    r#"{"type":"system","subtype":"task_started","task_id":"shell-9","tool_use_id":"toolu_bash","description":"Watch tests","task_type":"local_bash","is_backgrounded":true}"#,
                    r#"{"type":"system","subtype":"task_started","task_id":"agent-2","tool_use_id":"toolu_agent","description":"Review","task_type":"local_agent","is_backgrounded":true}"#,
                ],
            );
            let result = adapter
                .parse_line(
                    r#"{"type":"result","subtype":"success","is_error":false,"result":"Started"}"#,
                    &mut state,
                )
                .unwrap();
            assert!(!result.terminal, "{status}: two tasks still hold the turn");

            let first = adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"system","subtype":"task_updated","task_id":"shell-9","patch":{{"status":"{status}"}}}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            assert!(!first.terminal, "{status}: agent-2 still holds the turn");
            let second = adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"system","subtype":"task_updated","task_id":"agent-2","patch":{{"status":"{status}"}}}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            assert!(second.terminal, "{status}: no background task is left");
            assert!(second.events.iter().any(|event| matches!(
                event,
                TurnEvent::TasksChanged { tasks }
                    if tasks.iter().all(|task| task.status == status)
            )));
        }
    }

    #[test]
    fn a_non_terminal_task_update_keeps_the_turn_held() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        parse_all(
            &adapter,
            &mut state,
            &[
                r#"{"type":"system","subtype":"task_started","task_id":"shell-9","tool_use_id":"toolu_bash","description":"Watch tests","task_type":"local_bash","is_backgrounded":true}"#,
                r#"{"type":"result","subtype":"success","is_error":false,"result":"Started"}"#,
            ],
        );
        let update = adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_updated","task_id":"shell-9","patch":{"status":"running","description":"Still watching"}}"#,
                &mut state,
            )
            .unwrap();
        assert!(!update.terminal);
    }

    fn streamed_text(events: &[TurnEvent]) -> String {
        events
            .iter()
            .filter_map(|event| match event {
                TurnEvent::TextDelta { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_follow_up_text_block_starts_a_new_paragraph_when_streamed() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut events = Vec::new();
        for line in [
            r#"{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"launched"}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"The secret word is PINEAPPLE-42."}}}"#,
        ] {
            events.extend(adapter.parse_line(line, &mut state).unwrap().events);
        }
        assert_eq!(
            state.result.text,
            "launched\n\nThe secret word is PINEAPPLE-42."
        );
        assert_eq!(streamed_text(&events), state.result.text);
    }

    #[test]
    fn an_empty_streamed_text_block_adds_no_blank_paragraph() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut events = Vec::new();
        for line in [
            r#"{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Done."}}}"#,
            // Interrupted before it produced text.
            r#"{"type":"stream_event","event":{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":""}}}"#,
        ] {
            events.extend(adapter.parse_line(line, &mut state).unwrap().events);
        }
        assert_eq!(state.result.text, "Done.");
        assert_eq!(streamed_text(&events), "Done.");
    }

    #[test]
    fn text_blocks_split_by_a_tool_call_do_not_run_together() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut events = Vec::new();
        for line in [
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Checking."}]}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"pwd"}}]}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}]}}"#,
        ] {
            events.extend(adapter.parse_line(line, &mut state).unwrap().events);
        }
        assert_eq!(state.result.text, "Checking.\n\nDone.");
        assert_eq!(streamed_text(&events), state.result.text);
    }

    #[test]
    fn a_subagent_task_reports_the_model_its_messages_name() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut parse = |line: &str| adapter.parse_line(line, &mut state).unwrap().events;
        let snapshot = |events: &[TurnEvent]| {
            events.iter().find_map(|event| match event {
                TurnEvent::TasksChanged { tasks } => Some(tasks.clone()),
                _ => None,
            })
        };

        parse(r#"{"type":"system","subtype":"init","session_id":"s","model":"claude-opus-5-5"}"#);
        let started = parse(
            r#"{"type":"system","subtype":"task_started","task_id":"agent-1","tool_use_id":"toolu_agent","description":"Explore","subagent_type":"Explore","task_type":"local_agent"}"#,
        );
        assert_eq!(snapshot(&started).unwrap()[0].model, None);

        // The parent's own messages never name a task's model.
        let parent = parse(
            r#"{"type":"assistant","message":{"model":"claude-opus-5-5","content":[{"type":"text","text":"Delegating."}]}}"#,
        );
        assert!(snapshot(&parent).is_none());

        let first = parse(
            r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"model":"claude-haiku-5-5","content":[{"type":"tool_use","id":"toolu_read","name":"Read","input":{}}]}}"#,
        );
        let tasks = snapshot(&first).expect("learning the model updates the task");
        assert_eq!(tasks[0].model.as_deref(), Some("claude-haiku-5-5"));

        // Later messages on the same model do not re-announce the task, and
        // placeholder models never replace the real one.
        let again = parse(
            r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"model":"claude-haiku-5-5","content":[]}}"#,
        );
        assert!(snapshot(&again).is_none());
        let synthetic = parse(
            r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"model":"<synthetic>","content":[]}}"#,
        );
        assert!(snapshot(&synthetic).is_none());

        // A message naming a different model (a fallback, say) updates it.
        let switched = parse(
            r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"model":"claude-sonnet-5-5","content":[]}}"#,
        );
        let tasks = snapshot(&switched).expect("a new model updates the task");
        assert_eq!(tasks[0].model.as_deref(), Some("claude-sonnet-5-5"));

        // Claude can repeat task_started for a task it already reported; the
        // learned model must survive the re-insert.
        let restarted = parse(
            r#"{"type":"system","subtype":"task_started","task_id":"agent-1","tool_use_id":"toolu_agent","description":"Explore","subagent_type":"Explore","task_type":"local_agent"}"#,
        );
        let tasks = snapshot(&restarted).expect("task_started reports the task");
        assert_eq!(tasks[0].model.as_deref(), Some("claude-sonnet-5-5"));

        // A message for a task the adapter does not track changes nothing.
        let unknown = parse(
            r#"{"type":"assistant","parent_tool_use_id":"toolu_other","message":{"model":"claude-sonnet-5-5","content":[]}}"#,
        );
        assert!(snapshot(&unknown).is_none());
        assert_eq!(
            state.result.model.as_deref(),
            Some("claude-opus-5-5"),
            "a subagent's model never becomes the turn's model"
        );
    }

    #[test]
    fn a_task_without_a_model_serializes_as_before() {
        let task = fallback_task("t");
        let json = serde_json::to_value(&task).unwrap();
        assert!(json.get("model").is_none());
        let older: AgentTask = serde_json::from_value(serde_json::json!({
            "id": "t", "kind": "subagent", "description": "d", "status": "running",
            "agent_type": null, "error": null, "summary": null
        }))
        .unwrap();
        assert_eq!(older.model, None);
    }

    #[test]
    fn streams_native_subagent_lifecycle_and_nests_tool_calls() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();

        let started = adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_started","task_id":"agent-native-1","tool_use_id":"toolu_agent","description":"Explore the repo","subagent_type":"Explore","task_type":"local_agent","is_backgrounded":true,"spawn_depth":1}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &started.events[0],
            TurnEvent::TaskActivity { activity }
                if activity.task_id == "agent-native-1"
                    && activity.kind == AgentTaskActivityKind::Started
                    && activity.spawn_depth == Some(1)
        ));
        assert!(matches!(
            &started.events[1],
            TurnEvent::TasksChanged { tasks }
                if tasks.len() == 1
                    && tasks[0].kind == "subagent"
                    && tasks[0].agent_type.as_deref() == Some("Explore")
        ));

        let nested = adapter
            .parse_line(
                r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"content":[{"type":"tool_use","id":"toolu_bash","name":"Bash","input":{"command":"pwd"}}]}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &nested.events[0],
            TurnEvent::ToolCall { task_id, .. }
                if task_id.as_deref() == Some("agent-native-1")
        ));

        let progress = adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_progress","task_id":"agent-native-1","description":"Reading manifests","summary":"Found the workspace","last_tool_name":"Read","usage":{"total_tokens":500,"tool_uses":3,"duration_ms":1200}}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &progress.events[0],
            TurnEvent::TaskActivity { activity }
                if activity.kind == AgentTaskActivityKind::Progress
                    && activity.usage == Some(AgentTaskUsage {
                        total_tokens: 500,
                        tool_uses: 3,
                        duration_ms: 1200,
                    })
        ));
        // The progress phrase is the current activity, not the task's name:
        // the task keeps the description it started with.
        assert_eq!(
            peek_native_state(&state).and_then(|native| native
                .tasks
                .get("agent-native-1")
                .map(|task| task.description.clone())),
            Some("Explore the repo".to_string())
        );

        let result = adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"Parent finished"}"#,
                &mut state,
            )
            .unwrap();
        assert!(
            !result.terminal,
            "background task keeps stdin and stream alive"
        );
        assert!(
            result.events.iter().any(|event| matches!(
                event,
                TurnEvent::ReplyFinishedWithBackgroundTasks { task_ids }
                    if task_ids == &vec!["agent-native-1".to_string()]
            )),
            "the host learns the reply is done and what holds the turn open"
        );

        let finished = adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_notification","task_id":"agent-native-1","status":"completed","summary":"Done"}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &finished.events[0],
            TurnEvent::TaskActivity { activity }
                if activity.kind == AgentTaskActivityKind::Completed
        ));
        assert!(
            finished.terminal,
            "the last completion closes interactive stdin"
        );

        let empty = adapter
            .parse_line(
                r#"{"type":"system","subtype":"background_tasks_changed","tasks":[]}"#,
                &mut state,
            )
            .unwrap();
        assert!(empty.terminal, "the task bookend closes interactive stdin");
        assert!(matches!(
            &empty.events[0],
            TurnEvent::TasksChanged { tasks }
                if tasks.len() == 1 && tasks[0].status == "completed"
        ));
    }

    const BACKGROUND_STARTED: &str = r#"{"type":"system","subtype":"task_started","task_id":"agent-bg-1","tool_use_id":"toolu_agent","description":"Wait for the build","subagent_type":"general-purpose","task_type":"local_agent","is_backgrounded":true}"#;
    const PARENT_RESULT: &str =
        r#"{"type":"result","subtype":"success","is_error":false,"result":"Launched"}"#;
    const BACKGROUND_FINISHED: &str = r#"{"type":"system","subtype":"task_notification","task_id":"agent-bg-1","status":"completed","summary":"Build finished"}"#;
    const BACKGROUND_EMPTY: &str =
        r#"{"type":"system","subtype":"background_tasks_changed","tasks":[]}"#;
    const FOLLOW_UP_INIT: &str = r#"{"type":"system","subtype":"init","session_id":"session-bg"}"#;
    const FOLLOW_UP_TEXT: &str = r#"{"type":"assistant","parent_tool_use_id":null,"message":{"content":[{"type":"text","text":"The build finished."}]}}"#;
    const FOLLOW_UP_RESULT: &str =
        r#"{"type":"result","subtype":"success","is_error":false,"result":"The build finished."}"#;

    /// Unknown and intermediate notifications preserve ownership of pending work.
    #[test]
    fn nonterminal_notification_does_not_finish_background_work() {
        let adapter = Claude::default();
        for status in ["running", "queued", "unknown"] {
            let mut state = retained_state(&adapter);
            adapter.parse_line(BACKGROUND_STARTED, &mut state).unwrap();
            adapter.parse_line(PARENT_RESULT, &mut state).unwrap();
            let line = format!(
                r#"{{"type":"system","subtype":"task_notification","task_id":"agent-bg-1","status":"{status}"}}"#
            );
            let output = adapter.parse_line(&line, &mut state).unwrap();
            assert!(adapter.retained_completion_grace(&state).is_none());
            assert!(output.events.iter().any(|event| matches!(event,
                TurnEvent::TaskActivity { activity } if activity.kind == AgentTaskActivityKind::Updated
            )));
        }
    }

    /// Replayed start, patch, and snapshot frames never reopen a finished task.
    #[test]
    fn completed_task_is_not_revived_by_late_start_or_update() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        for line in [
            BACKGROUND_STARTED,
            BACKGROUND_FINISHED,
            BACKGROUND_STARTED,
            r#"{"type":"system","subtype":"task_updated","task_id":"agent-bg-1","patch":{"status":"running","is_backgrounded":true}}"#,
            r#"{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"agent-bg-1","task_type":"local_agent"}]}"#,
        ] {
            adapter.parse_line(line, &mut state).unwrap();
        }
        let result = adapter.parse_line(PARENT_RESULT, &mut state).unwrap();
        assert!(!result
            .events
            .iter()
            .any(|event| matches!(event, TurnEvent::ReplyFinishedWithBackgroundTasks { .. })));
    }

    /// Each terminal notification retains its outcome and emits at most once.
    #[test]
    fn task_notifications_preserve_outcomes_and_ignore_duplicates() {
        let adapter = Claude::default();
        for (status, kind) in [
            ("completed", AgentTaskActivityKind::Completed),
            ("failed", AgentTaskActivityKind::Failed),
            ("timed_out", AgentTaskActivityKind::Failed),
            ("cancelled", AgentTaskActivityKind::Stopped),
            ("interrupted", AgentTaskActivityKind::Stopped),
            ("ended", AgentTaskActivityKind::Updated),
        ] {
            let mut state = retained_state(&adapter);
            adapter.parse_line(BACKGROUND_STARTED, &mut state).unwrap();
            let line = format!(
                r#"{{"type":"system","subtype":"task_notification","task_id":"agent-bg-1","status":"{status}","summary":"Watcher ended; readiness not established"}}"#
            );
            let output = adapter.parse_line(&line, &mut state).unwrap();
            assert!(output.events.iter().any(|event| matches!(event,
                TurnEvent::TaskActivity { activity } if activity.kind == kind && activity.status.as_deref() == Some(status)
            )));
            let duplicate = adapter.parse_line(&line, &mut state).unwrap();
            assert_eq!(duplicate.events, Vec::new());
        }
    }

    /// A terminal patch emits the outcome even when its notification adds nothing.
    #[test]
    fn terminal_patch_emits_the_outcome_once_before_its_notification() {
        let adapter = Claude::default();
        for status in ["failed", "completed", "timed_out", "cancelled"] {
            let mut state = retained_state(&adapter);
            adapter.parse_line(BACKGROUND_STARTED, &mut state).unwrap();
            let patch = format!(
                r#"{{"type":"system","subtype":"task_updated","task_id":"agent-bg-1","patch":{{"status":"{status}"}}}}"#
            );
            let output = adapter.parse_line(&patch, &mut state).unwrap();
            let kind = task_activity_kind(status);
            assert_eq!(
                output
                    .events
                    .iter()
                    .filter(|event| matches!(event,
                        TurnEvent::TaskActivity { activity } if activity.kind == kind
                    ))
                    .count(),
                1
            );
            let notification = format!(
                r#"{{"type":"system","subtype":"task_notification","task_id":"agent-bg-1","status":"{status}"}}"#
            );
            assert_eq!(
                adapter
                    .parse_line(&notification, &mut state)
                    .unwrap()
                    .events,
                Vec::new()
            );
        }
    }

    /// Completed work cannot return after a retained process changes turns.
    #[test]
    fn terminal_identity_survives_handoff_without_filling_live_tasks() {
        let adapter = Claude::default();
        let mut previous = retained_state(&adapter);
        for line in [
            BACKGROUND_STARTED,
            BACKGROUND_FINISHED,
            r#"{"type":"system","subtype":"task_started","task_id":"still-live","task_type":"local_agent","is_backgrounded":true}"#,
            PARENT_RESULT,
        ] {
            adapter.parse_line(line, &mut previous).unwrap();
        }
        let mut next = retained_state(&adapter);
        adapter.inherit_retained_handoff(previous, &mut next);
        adapter.parse_line(BACKGROUND_STARTED, &mut next).unwrap();
        adapter.parse_line(r#"{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"agent-bg-1","task_type":"local_agent"},{"task_id":"still-live","task_type":"local_agent"}]}"#, &mut next).unwrap();
        let native = peek_native_state(&next).unwrap();
        assert_eq!(
            native.background_task_ids,
            BTreeSet::from(["still-live".into()])
        );
        assert_eq!(native.tasks.len(), 1);
        assert_eq!(
            adapter
                .parse_line(BACKGROUND_FINISHED, &mut next)
                .unwrap()
                .events,
            Vec::new()
        );
        adapter.parse_line(r#"{"type":"system","subtype":"task_notification","task_id":"still-live","status":"completed"}"#, &mut next).unwrap();
        let result = adapter.parse_line(PARENT_RESULT, &mut next).unwrap();
        assert!(!result
            .events
            .iter()
            .any(|event| matches!(event, TurnEvent::ReplyFinishedWithBackgroundTasks { .. })));
    }

    /// A receipt may precede its first start; metadata still belongs to that task.
    #[test]
    fn late_start_enriches_terminal_task_without_reviving_it() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        adapter.parse_line(BACKGROUND_FINISHED, &mut state).unwrap();
        adapter.parse_line(BACKGROUND_STARTED, &mut state).unwrap();
        let native = peek_native_state(&state).unwrap();
        let task = &native.tasks["agent-bg-1"];
        assert_eq!(task.status, "completed");
        assert_eq!(task.kind, "subagent");
        assert_eq!(task.description, "Wait for the build");
        assert_eq!(
            native
                .tool_use_to_task
                .get("toolu_agent")
                .map(String::as_str),
            Some("agent-bg-1")
        );
        assert_eq!(native.background_task_ids, BTreeSet::new());
    }

    /// Usage arriving after the outcome is an enrichment, never a second completion.
    #[test]
    fn terminal_usage_is_reported_once_after_a_patch() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        adapter.parse_line(BACKGROUND_STARTED, &mut state).unwrap();
        adapter.parse_line(r#"{"type":"system","subtype":"task_updated","task_id":"agent-bg-1","patch":{"status":"completed"}}"#, &mut state).unwrap();
        let receipt = r#"{"type":"system","subtype":"task_notification","task_id":"agent-bg-1","status":"completed","usage":{"total_tokens":42,"tool_uses":2,"duration_ms":300}}"#;
        let result = adapter.parse_line(receipt, &mut state).unwrap();
        assert!(result.events.iter().any(|event| matches!(event, TurnEvent::TaskActivity { activity } if activity.kind == AgentTaskActivityKind::Updated && activity.usage.as_ref().is_some_and(|usage| usage.total_tokens == 42))));
        assert_eq!(
            adapter.parse_line(receipt, &mut state).unwrap().events,
            Vec::new()
        );
    }

    fn retained_state(adapter: &Claude) -> AdapterState {
        let mut state = AdapterState::default();
        adapter.mark_retained_turn(&mut state);
        state
    }

    /// A killed or finished subagent can end with one `task_updated` patch
    /// that also clears `is_backgrounded`. That patch removes the id before
    /// the terminal check, which must still count it as background work
    /// ending, or the retained turn waits for an answer that already came.
    #[test]
    fn a_terminal_patch_that_clears_backgrounding_still_drains_the_turn() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        for line in [BACKGROUND_STARTED, PARENT_RESULT] {
            assert!(!adapter.parse_line(line, &mut state).unwrap().terminal);
        }
        assert!(adapter.retained_completion_grace(&state).is_none());
        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_updated","task_id":"agent-bg-1","patch":{"status":"killed","is_backgrounded":false}}"#,
                &mut state,
            )
            .unwrap();
        assert!(
            adapter.retained_completion_grace(&state).is_some(),
            "the drained turn ends after the follow-up grace"
        );
        assert!(adapter.retained_follow_up_pending(&state));
    }

    /// Shells never hold a retained turn, and a parked process keeps them:
    /// one ending (here, silently) must not let the others be retired.
    #[test]
    fn a_parked_process_reports_every_live_shell_after_one_ends() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        for line in [
            r#"{"type":"system","subtype":"task_started","task_id":"sh-a","tool_use_id":"toolu_a","description":"Run tests","task_type":"local_bash","is_backgrounded":true}"#,
            r#"{"type":"system","subtype":"task_started","task_id":"sh-b","tool_use_id":"toolu_b","description":"Run dev server","task_type":"local_bash","is_backgrounded":true}"#,
        ] {
            adapter.parse_line(line, &mut state).unwrap();
        }
        assert!(
            adapter
                .parse_line(PARENT_RESULT, &mut state)
                .unwrap()
                .terminal,
            "shells alone do not hold a retained turn"
        );
        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_notification","task_id":"sh-a","status":"completed","summary":"Tests passed"}"#,
                &mut state,
            )
            .unwrap();
        assert!(adapter.retained_follow_up_pending(&state));
        assert_eq!(
            adapter.retained_background_task_ids(&state),
            vec!["sh-b".to_string()]
        );
    }

    #[test]
    fn retained_turn_waits_for_the_follow_up_answer_after_background_drain() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        for line in [BACKGROUND_STARTED, PARENT_RESULT] {
            assert!(!adapter.parse_line(line, &mut state).unwrap().terminal);
        }
        // Claude answers the notification with its own init..result exchange
        // after the task set drains; ending at the drain would orphan it on a
        // process that outlives this turn.
        for line in [
            BACKGROUND_FINISHED,
            BACKGROUND_EMPTY,
            FOLLOW_UP_INIT,
            FOLLOW_UP_TEXT,
        ] {
            assert!(
                !adapter.parse_line(line, &mut state).unwrap().terminal,
                "{line}"
            );
        }
        assert!(
            adapter
                .parse_line(FOLLOW_UP_RESULT, &mut state)
                .unwrap()
                .terminal
        );
        assert!(state.result.text.ends_with("The build finished."));
    }

    #[test]
    fn retained_drain_without_a_follow_up_completes_after_a_quiet_grace() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        for line in [BACKGROUND_STARTED, PARENT_RESULT] {
            adapter.parse_line(line, &mut state).unwrap();
        }
        assert_eq!(adapter.retained_completion_grace(&state), None);
        adapter.parse_line(BACKGROUND_FINISHED, &mut state).unwrap();
        assert_eq!(
            adapter.retained_completion_grace(&state),
            Some(FOLLOW_UP_GRACE)
        );
        adapter.parse_line(FOLLOW_UP_INIT, &mut state).unwrap();
        assert_eq!(
            adapter.retained_completion_grace(&state),
            None,
            "a started follow-up ends with its own result"
        );
    }

    #[test]
    fn retained_turn_hands_off_only_between_exchanges() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        adapter.parse_line(BACKGROUND_STARTED, &mut state).unwrap();
        assert!(
            !adapter.retained_handoff_ready(&state),
            "the turn has not answered yet"
        );
        adapter.parse_line(PARENT_RESULT, &mut state).unwrap();
        assert!(adapter.retained_handoff_ready(&state));
        adapter.parse_line(FOLLOW_UP_INIT, &mut state).unwrap();
        assert!(
            !adapter.retained_handoff_ready(&state),
            "a follow-up answer in progress is never split across turns"
        );
        adapter.parse_line(FOLLOW_UP_RESULT, &mut state).unwrap();
        assert!(adapter.retained_handoff_ready(&state));
        adapter.parse_line(BACKGROUND_FINISHED, &mut state).unwrap();
        assert!(
            !adapter.retained_handoff_ready(&state),
            "the follow-up for the drained task may already be starting"
        );

        let mut one_shot = AdapterState::default();
        for line in [BACKGROUND_STARTED, PARENT_RESULT] {
            adapter.parse_line(line, &mut one_shot).unwrap();
        }
        assert!(
            !adapter.retained_handoff_ready(&one_shot),
            "a one-shot process exits with its turn and cannot be handed off"
        );

        let mut failed = retained_state(&adapter);
        adapter.parse_line(BACKGROUND_STARTED, &mut failed).unwrap();
        adapter
            .parse_line(
                r#"{"type":"result","subtype":"error_during_execution","is_error":true,"result":"tool failed"}"#,
                &mut failed,
            )
            .unwrap();
        assert!(
            !adapter.retained_handoff_ready(&failed),
            "a failed answer must surface as this turn's failure"
        );
    }

    #[test]
    fn handed_off_turn_keeps_tracking_inherited_background_tasks() {
        let adapter = Claude::default();
        let mut previous = retained_state(&adapter);
        for line in [BACKGROUND_STARTED, PARENT_RESULT] {
            adapter.parse_line(line, &mut previous).unwrap();
        }

        let mut next = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, ".", "/compact"),
                &mut next,
            )
            .unwrap();
        adapter.mark_retained_turn(&mut next);
        adapter.inherit_retained_handoff(previous, &mut next);
        let native = peek_native_state(&next).unwrap();
        assert!(native.background_task_ids.contains("agent-bg-1"));
        assert!(
            !native.result_seen,
            "the next turn still owes its own answer"
        );
        assert!(
            native.manual_compaction_turn,
            "the next turn keeps its own prompt state"
        );

        let nested = adapter
            .parse_line(
                r#"{"type":"assistant","parent_tool_use_id":"toolu_agent","message":{"content":[{"type":"tool_use","id":"toolu_wait","name":"Bash","input":{"command":"make"}}]}}"#,
                &mut next,
            )
            .unwrap();
        assert!(matches!(
            &nested.events[0],
            TurnEvent::ToolCall { task_id, .. } if task_id.as_deref() == Some("agent-bg-1")
        ));
        let own_answer = adapter
            .parse_line(
                r#"{"type":"result","subtype":"success","is_error":false,"result":"4"}"#,
                &mut next,
            )
            .unwrap();
        assert!(
            !own_answer.terminal,
            "inherited background work keeps the new turn open"
        );
        let finished = adapter.parse_line(BACKGROUND_FINISHED, &mut next).unwrap();
        assert!(matches!(
            &finished.events[0],
            TurnEvent::TaskActivity { activity }
                if activity.task_id == "agent-bg-1"
                    && activity.kind == AgentTaskActivityKind::Completed
        ));
    }

    #[test]
    fn a_chain_of_handoffs_never_fills_the_task_table() {
        let adapter = Claude::default();
        let mut state = retained_state(&adapter);
        for line in [BACKGROUND_STARTED, PARENT_RESULT] {
            adapter.parse_line(line, &mut state).unwrap();
        }
        // A long-running subagent keeps every turn open while each turn
        // starts and finishes another one, then hands off.
        for turn in 0..(MAX_RETIRED_TASKS * 2) {
            let mut next = retained_state(&adapter);
            adapter.inherit_retained_handoff(state, &mut next);
            state = next;
            let task_id = format!("short-{turn}");
            let started = adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"system","subtype":"task_started","task_id":"{task_id}","tool_use_id":"toolu_{task_id}","description":"Short task","task_type":"local_agent","is_backgrounded":true}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            assert!(
                started.events.iter().any(|event| matches!(
                    event,
                    TurnEvent::TaskActivity { activity } if activity.task_id == task_id
                )),
                "turn {turn} stopped tracking new subagents"
            );
            adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"assistant","parent_tool_use_id":"toolu_{task_id}","message":{{"content":[{{"type":"tool_use","id":"toolu_call_{task_id}","name":"Bash","input":{{}}}}]}}}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"user","parent_tool_use_id":"toolu_{task_id}","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_call_{task_id}","content":"ok"}}]}}}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"system","subtype":"task_notification","task_id":"{task_id}","status":"completed"}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            adapter.parse_line(PARENT_RESULT, &mut state).unwrap();
        }
        let native = peek_native_state(&state).unwrap();
        assert!(native.retired_tasks.len() <= MAX_RETIRED_TASKS);
        assert!(native.task_usage.len() <= MAX_RETIRED_TASKS + MAX_NATIVE_TASKS);
        assert!(native.tasks.len() <= 2, "{:?}", native.tasks.keys());
        assert!(native.tool_use_to_task.len() <= 2);
        assert!(
            native.tool_names.is_empty() || native.tool_names.len() <= 1,
            "answered tool calls are forgotten: {:?}",
            native.tool_names
        );
        assert!(native.background_task_ids.contains("agent-bg-1"));
    }

    fn own_uuids(state: &AdapterState) -> Vec<String> {
        peek_native_state(state)
            .unwrap()
            .own_commands
            .keys()
            .cloned()
            .collect()
    }

    fn lifecycle(uuid: &str, state: &str) -> String {
        format!(r#"{{"type":"command_lifecycle","command_uuid":"{uuid}","state":"{state}"}}"#)
    }

    /// A retained turn prepared like the runtime does, with its prompt UUID.
    fn retained_turn_with_prompt(adapter: &Claude) -> (AdapterState, String) {
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, ".", "build it"),
                &mut state,
            )
            .unwrap();
        adapter.mark_retained_turn(&mut state);
        let prompt = own_uuids(&state).remove(0);
        (state, prompt)
    }

    const WORKFLOW_STREAM: &str = include_str!("fixtures/claude_workflow_stream.jsonl");
    const WORKFLOW_AGENT_TRANSCRIPT: &str =
        include_str!("fixtures/claude_workflow_agent_transcript.jsonl");

    /// Replay a recorded Workflow run, returning every event and the final
    /// task snapshot.
    fn replay_workflow() -> (Vec<TurnEvent>, Vec<AgentTask>) {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let mut events = Vec::new();
        let mut tasks = Vec::new();
        for line in WORKFLOW_STREAM.lines() {
            for event in adapter.parse_line(line, &mut state).unwrap().events {
                if let TurnEvent::TasksChanged { tasks: snapshot } = &event {
                    tasks.clone_from(snapshot);
                }
                events.push(event);
            }
        }
        (events, tasks)
    }

    #[test]
    fn a_workflow_task_carries_its_phases_agents_and_transcripts() {
        let (_, tasks) = replay_workflow();
        let [task] = tasks.as_slice() else {
            panic!("one workflow task: {tasks:?}");
        };
        assert_eq!(task.kind, "workflow");
        let workflow = task.workflow.as_ref().expect("workflow structure");
        assert_eq!(workflow.name.as_deref(), Some("probe-tools"));
        assert_eq!(workflow.run_id.as_deref(), Some("wf_1cd9e1a5-ccf"));
        assert_eq!(
            workflow.transcript_dir.as_deref(),
            Some("/home/user/.claude/projects/-workspace/session-1/subagents/workflows/wf_1cd9e1a5-ccf")
        );
        let phases: Vec<_> = workflow
            .phases
            .iter()
            .map(|p| (p.index, p.title.as_str()))
            .collect();
        assert_eq!(phases, [(1, "Scan"), (2, "Report")]);
        let agents: Vec<_> = workflow
            .agents
            .iter()
            .map(|a| (a.label.as_str(), a.phase_index, a.state))
            .collect();
        assert_eq!(
            agents,
            [
                ("scan:read", Some(1), AgentWorkflowAgentState::Completed),
                ("scan:list", Some(1), AgentWorkflowAgentState::Completed),
                ("report", Some(2), AgentWorkflowAgentState::Completed),
            ]
        );
        let read = &workflow.agents[0];
        assert_eq!(read.last_tool_name.as_deref(), Some("Read"));
        assert_eq!(read.tool_calls, Some(1));
        assert_eq!(read.result_preview.as_deref(), Some("alpha"));
        assert_eq!(
            workflow.agent_transcript_path(read).unwrap(),
            std::path::Path::new(
                "/home/user/.claude/projects/-workspace/session-1/subagents/workflows/wf_1cd9e1a5-ccf/agent-ab60d568c07a44b25.jsonl"
            )
        );
        assert_eq!(workflow.omitted_agents, 0);
    }

    #[test]
    fn workflow_activity_records_agent_state_changes_not_every_tick() {
        let (events, _) = replay_workflow();
        let changes: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                TurnEvent::TaskActivity { activity }
                    if activity.kind == AgentTaskActivityKind::Progress =>
                {
                    let agent = activity.workflow_agent.as_ref().expect("agent change");
                    Some((agent.label.clone(), agent.state, activity.summary.clone()))
                }
                _ => None,
            })
            .collect();
        let ticks = WORKFLOW_STREAM.matches("\"task_progress\"").count();
        assert!(
            changes.len() < ticks,
            "{} changes for {ticks} ticks",
            changes.len()
        );
        assert!(changes.contains(&(
            "scan:read".to_string(),
            AgentWorkflowAgentState::Running,
            Some("scan:read started".to_string())
        )));
        assert!(changes.contains(&(
            "report".to_string(),
            AgentWorkflowAgentState::Completed,
            Some("report completed".to_string())
        )));
        // Each agent's transitions are recorded once each.
        let mut seen = std::collections::BTreeSet::new();
        for (label, state, _) in &changes {
            assert!(seen.insert((label.clone(), *state as u8)), "{changes:?}");
        }
    }

    #[test]
    fn counter_only_workflow_ticks_are_emitted_every_few_ticks() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let tick = |tokens: u64, workflow_state: &str| {
            json!({"type": "system", "subtype": "task_progress", "task_id": "wf-1",
            "workflow_progress": [
                {"type": "workflow_agent", "index": 1, "label": "a", "state": workflow_state,
                 "startedAt": 1, "tokens": tokens}
            ]})
            .to_string()
        };
        let snapshots = |state: &mut AdapterState, line: String| {
            adapter
                .parse_line(&line, state)
                .unwrap()
                .events
                .iter()
                .filter(|event| matches!(event, TurnEvent::TasksChanged { .. }))
                .count()
        };
        assert_eq!(snapshots(&mut state, tick(1, "start")), 1);
        let emitted: usize = (2..=u64::from(WORKFLOW_COUNTER_TICKS) * 2 + 1)
            .map(|tokens| snapshots(&mut state, tick(tokens, "start")))
            .sum();
        assert_eq!(emitted, 2);
        // A state change is emitted at once, carrying the latest counters.
        assert_eq!(snapshots(&mut state, tick(99, "done")), 1);
        let task = take_native_state(&mut state).tasks.remove("wf-1").unwrap();
        assert_eq!(task.workflow.unwrap().agents[0].tokens, Some(99));
    }

    #[test]
    fn workflow_ticks_that_change_nothing_are_not_emitted() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let tick = json!({"type": "system", "subtype": "task_progress", "task_id": "wf-1",
        "workflow_progress": [
            {"type": "workflow_agent", "index": 1, "label": "a", "state": "start",
             "startedAt": 1, "tokens": 5}
        ]})
        .to_string();
        let bare =
            json!({"type": "system", "subtype": "task_progress", "task_id": "wf-1"}).to_string();
        let snapshots = |state: &mut AdapterState, line: &str| {
            adapter
                .parse_line(line, state)
                .unwrap()
                .events
                .iter()
                .filter(|event| matches!(event, TurnEvent::TasksChanged { .. }))
                .count()
        };
        assert_eq!(snapshots(&mut state, &tick), 1);
        let emitted: usize = (0..WORKFLOW_COUNTER_TICKS * 3)
            .map(|n| snapshots(&mut state, if n % 2 == 0 { &tick } else { &bare }))
            .sum();
        assert_eq!(emitted, 0);
        let task = take_native_state(&mut state).tasks.remove("wf-1").unwrap();
        assert_eq!(task.kind, "workflow");
        assert_eq!(task.workflow.unwrap().agents.len(), 1);
    }

    #[test]
    fn workflow_agent_states_are_normalized() {
        let parse = |entry: Value| parse_workflow_agent(&entry).unwrap().state;
        assert_eq!(
            parse(json!({"index": 1, "state": "start", "queuedAt": 1})),
            AgentWorkflowAgentState::Queued
        );
        assert_eq!(
            parse(json!({"index": 1, "state": "start", "startedAt": 2})),
            AgentWorkflowAgentState::Running
        );
        assert_eq!(
            parse(json!({"index": 1, "state": "error", "blocked": true, "error": "refused"})),
            AgentWorkflowAgentState::Blocked
        );
        assert_eq!(
            parse(json!({"index": 1, "state": "error", "error": {"message": "boom"}})),
            AgentWorkflowAgentState::Failed
        );
        assert!(parse_workflow_agent(&json!({"state": "done"})).is_none());
    }

    #[test]
    fn a_large_workflow_is_bounded() {
        let mut entries: Vec<Value> = (1..=MAX_WORKFLOW_AGENTS + 5)
            .map(|index| {
                json!({"type": "workflow_agent", "index": index, "label": "x".repeat(1_000),
                       "state": "start", "startedAt": 1})
            })
            .collect();
        entries.extend(
            (0..MAX_WORKFLOW_LOGS + 3)
                .map(|n| json!({"type": "workflow_log", "message": format!("log {n}")})),
        );
        let workflow = parse_workflow(&entries, &AgentWorkflow::default());
        assert_eq!(workflow.agents.len(), MAX_WORKFLOW_AGENTS);
        assert_eq!(workflow.omitted_agents, 5);
        assert!(workflow.agents[0].label.chars().count() <= MAX_WORKFLOW_TEXT_CHARS + 1);
        assert_eq!(workflow.logs.len(), MAX_WORKFLOW_LOGS);
        assert_eq!(workflow.logs.last().map(String::as_str), Some("log 12"));
    }

    #[test]
    fn transcript_paths_never_leave_the_transcript_directory() {
        let mut workflow = AgentWorkflow {
            transcript_dir: Some("/runs/wf_1".to_string()),
            ..AgentWorkflow::default()
        };
        let mut agent = parse_workflow_agent(&json!({"index": 1})).unwrap();
        assert_eq!(workflow.agent_transcript_path(&agent), None);
        for unsafe_id in ["../../etc/passwd", "a/b", "a\\b", ".", ""] {
            agent.agent_id = Some(unsafe_id.to_string());
            assert_eq!(workflow.agent_transcript_path(&agent), None, "{unsafe_id}");
        }
        agent.agent_id = Some("ab60d568c07a44b25".to_string());
        assert_eq!(
            workflow.agent_transcript_path(&agent).unwrap(),
            std::path::Path::new("/runs/wf_1/agent-ab60d568c07a44b25.jsonl")
        );
        workflow.transcript_dir = None;
        assert_eq!(workflow.agent_transcript_path(&agent), None);
    }

    #[test]
    fn a_workflow_agent_transcript_reads_as_its_activity() {
        let entries = Claude::default().transcript_activity(WORKFLOW_AGENT_TRANSCRIPT, 100);
        let summary: Vec<String> = entries
            .iter()
            .map(|entry| match &entry.event {
                TurnEvent::ToolCall {
                    name,
                    status,
                    input,
                    output,
                    ..
                } => format!(
                    "{name} {status:?} {} {}",
                    input.as_ref().map(Value::to_string).unwrap_or_default(),
                    output.clone().unwrap_or_default()
                ),
                TurnEvent::TextDelta { text } => format!("text {text}"),
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            summary,
            [
                r#"Read Started {"file_path":"/workspace/notes.txt"} "#.to_string(),
                "Read Succeeded  1\talpha\n2\t".to_string(),
                "text alpha".to_string(),
            ]
        );
        assert!(entries.iter().all(|entry| entry.timestamp.is_some()));
        // Only the most recent entries are kept.
        let last = Claude::default().transcript_activity(WORKFLOW_AGENT_TRANSCRIPT, 1);
        assert!(matches!(
            &last[..],
            [AgentTranscriptEntry {
                event: TurnEvent::TextDelta { .. },
                ..
            }]
        ));
        assert_eq!(
            Claude::default().transcript_activity(WORKFLOW_AGENT_TRANSCRIPT, 0),
            Vec::<AgentTranscriptEntry>::new()
        );
    }

    #[test]
    fn a_transcript_replays_recorded_reasoning() {
        let transcript = [
            json!({"type": "assistant", "timestamp": "2026-01-01T00:00:00Z", "message": {
            "role": "assistant", "content": [
                {"type": "thinking", "thinking": "Check the notes first.", "signature": "s"},
                {"type": "text", "text": "Done."}
            ]}}),
            json!({"type": "assistant", "message": {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "", "signature": "redacted"}
            ]}}),
        ]
        .map(|line| line.to_string())
        .join("\n");
        let events: Vec<_> = Claude::default()
            .transcript_activity(&transcript, 10)
            .into_iter()
            .map(|entry| entry.event)
            .collect();
        assert_eq!(
            events,
            [
                TurnEvent::ReasoningDelta {
                    text: "Check the notes first.".into()
                },
                TurnEvent::TextDelta {
                    text: "Done.".into()
                },
            ]
        );
    }

    #[test]
    fn workflow_snapshots_from_before_the_field_existed_still_load() {
        let task: AgentTask = serde_json::from_value(json!({
            "id": "t1", "kind": "subagent", "description": "d", "status": "running",
            "agent_type": null, "error": null, "summary": null
        }))
        .unwrap();
        assert_eq!(task.workflow, None);
        let activity: AgentTaskActivity = serde_json::from_value(json!({
            "task_id": "t1", "kind": "progress", "description": null, "status": null,
            "agent_type": null, "summary": null, "last_tool_name": null, "spawn_depth": null,
            "usage": null
        }))
        .unwrap();
        assert_eq!(activity.workflow_agent, None);
    }

    #[test]
    fn read_now_retains_injected_messages_exactly_once() {
        for background in [false, true] {
            let adapter = Claude::default();
            let (mut state, prompt) = retained_turn_with_prompt(&adapter);
            adapter
                .parse_line(&lifecycle(&prompt, "started"), &mut state)
                .unwrap();
            for id in ["message-one", "message-two"] {
                let frame = adapter
                    .encode_identified_input(Some(id), id, &mut state)
                    .unwrap()
                    .unwrap();
                let frame: Value = serde_json::from_slice(&frame).unwrap();
                assert_eq!(frame["uuid"], id);
                adapter
                    .parse_line(&lifecycle(id, "queued"), &mut state)
                    .unwrap();
            }
            let control = adapter
                .encode_input_control("message-one", background, &mut state)
                .unwrap()
                .unwrap();
            let control: Value = serde_json::from_slice(&control).unwrap();
            assert_eq!(control["type"], "control_request");
            assert!(
                control.get("message").is_none(),
                "never sends the text a second time"
            );
            assert_eq!(
                control["request"]["subtype"],
                if background {
                    "background_tasks"
                } else {
                    "interrupt"
                }
            );
            if !background {
                assert_eq!(control["request"]["cancel_queued"], false);
            }
            adapter.parse_line(&json!({"type":"control_response","response":{"subtype":"success","request_id":control["request_id"]}}).to_string(), &mut state).unwrap();
            assert!(!peek_native_state(&state).unwrap().interrupting);
            if !background {
                adapter
                    .parse_line(
                        r#"{"type":"result","is_error":true,"errors":["interrupted"]}"#,
                        &mut state,
                    )
                    .unwrap();
                assert!(state.terminal_failure.is_none());
            }
            adapter
                .parse_line(&lifecycle(&prompt, "cancelled"), &mut state)
                .unwrap();
            for id in ["message-one", "message-two"] {
                let output = adapter
                    .parse_line(&lifecycle(id, "started"), &mut state)
                    .unwrap();
                assert!(
                    output.writes.is_empty(),
                    "injected messages are not interrupted or replayed"
                );
                assert!(
                    adapter
                        .encode_input_control(id, false, &mut state)
                        .unwrap()
                        .is_none(),
                    "read messages cannot interrupt later work"
                );
                adapter
                    .parse_line(&lifecycle(id, "completed"), &mut state)
                    .unwrap();
            }
            assert_eq!(peek_native_state(&state).unwrap().own_commands.len(), 3);
        }
    }

    #[test]
    fn background_ack_with_false_result_is_actionable_refusal_without_stop() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        adapter
            .encode_identified_input(Some("original"), "fixture", &mut state)
            .unwrap();
        let control: Value = serde_json::from_slice(
            &adapter
                .encode_input_control("original", true, &mut state)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let output = adapter.parse_line(&json!({"type":"control_response","response":{"subtype":"success","request_id":control["request_id"],"response":{"backgrounded":false}}}).to_string(), &mut state).unwrap();
        assert_eq!(output.writes, Vec::<Vec<u8>>::new());
        assert!(
            matches!(output.events.last(), Some(TurnEvent::InputControl {background:true,succeeded:false,message,..}) if message.contains("no eligible foreground task"))
        );
        assert!(!peek_native_state(&state).unwrap().read_now_interrupt);
    }

    #[test]
    fn duplicate_identified_input_preserves_consumed_state() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        assert!(adapter
            .encode_identified_input(Some(&prompt), "duplicate prompt", &mut state)
            .is_err());
        adapter
            .encode_identified_input(Some("same"), "first", &mut state)
            .unwrap();
        adapter
            .parse_line(&lifecycle("same", "started"), &mut state)
            .unwrap();
        assert!(adapter
            .encode_identified_input(Some("same"), "retry", &mut state)
            .is_err());
        assert_eq!(
            peek_native_state(&state).unwrap().own_commands["same"],
            "started"
        );
    }

    /// Frames Claude Code 2.1.334 sends when a queued message is read now: the
    /// interrupted exchange ends as a failed result, then the queued message
    /// is answered in the same turn.
    const READ_NOW_INTERRUPTED_RESULT: &str = r#"{"type":"result","subtype":"error_during_execution","is_error":true,"stop_reason":"tool_use","terminal_reason":"aborted_tools","errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=tool_use"]}"#;

    /// A retained turn working on its prompt, with `waiting` queued and asked
    /// to be read now.
    fn turn_reading_waiting_message_now(adapter: &Claude) -> (AdapterState, String) {
        let (mut state, prompt) = retained_turn_with_prompt(adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        adapter
            .encode_identified_input(Some("waiting"), "read this now", &mut state)
            .unwrap();
        adapter
            .parse_line(&lifecycle("waiting", "queued"), &mut state)
            .unwrap();
        adapter
            .encode_input_control("waiting", false, &mut state)
            .unwrap()
            .unwrap();
        (state, prompt)
    }

    #[test]
    fn a_message_read_now_is_answered_in_a_turn_that_succeeds() {
        let adapter = Claude::default();
        let (mut state, prompt) = turn_reading_waiting_message_now(&adapter);
        let mut feed = |line: &str| adapter.parse_line(line, &mut state).unwrap();
        assert!(!feed(READ_NOW_INTERRUPTED_RESULT).terminal);
        feed(&lifecycle(&prompt, "cancelled"));
        feed(&lifecycle("waiting", "started"));
        feed(
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Fixed. All done."}}}"#,
        );
        feed(
            r#"{"type":"result","subtype":"success","is_error":false,"stop_reason":"end_turn","terminal_reason":"completed","result":"Fixed. All done."}"#,
        );
        assert!(feed(&lifecycle("waiting", "completed")).terminal);
        assert!(state.terminal_failure.is_none());
        assert_eq!(state.result.status, RunStatus::Succeeded);
        assert!(state.result.text.ends_with("Fixed. All done."));
    }

    #[test]
    fn a_message_read_now_keeps_background_work_for_the_next_turn() {
        let adapter = Claude::default();
        let (mut state, prompt) = turn_reading_waiting_message_now(&adapter);
        for line in [
            READ_NOW_INTERRUPTED_RESULT.to_owned(),
            lifecycle(&prompt, "cancelled"),
            lifecycle("waiting", "started"),
            r#"{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"b1","task_type":"local_bash","description":"Watch CI"}]}"#.to_owned(),
            r#"{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","result":"Watching."}"#.to_owned(),
            lifecycle("waiting", "completed"),
        ] {
            adapter.parse_line(&line, &mut state).unwrap();
        }
        assert!(adapter.retained_handoff_ready(&state));
        assert!(adapter.retained_background_work(&state));
    }

    #[test]
    fn an_interrupt_is_told_from_a_provider_failure_by_why_the_exchange_ended() {
        // (result fields, whether the turn keeps a failure)
        for (fields, failed) in [
            // A line the CLI logged meanwhile does not turn it into a failure.
            (
                r#""terminal_reason":"aborted_streaming","errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null","Error: logged meanwhile"]"#,
                false,
            ),
            // CLIs that report no reason.
            (
                r#""errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null"]"#,
                false,
            ),
            (
                r#""errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null","API Error: 529 Overloaded"]"#,
                true,
            ),
            (
                r#""errors":["[ede_diagnostic] result_type=assistant last_content_type=none stop_reason=max_tokens"]"#,
                true,
            ),
            (r#""errors":[]"#, true),
            // The exchange failed by itself before the interrupt reached it.
            (
                r#""terminal_reason":"api_error","errors":["interrupted"]"#,
                true,
            ),
        ] {
            let adapter = Claude::default();
            let (mut state, _) = turn_reading_waiting_message_now(&adapter);
            adapter
                .parse_line(
                    &format!(
                        r#"{{"type":"result","subtype":"error_during_execution","is_error":true,{fields}}}"#
                    ),
                    &mut state,
                )
                .unwrap();
            assert_eq!(state.terminal_failure.is_some(), failed, "{fields}");
        }
    }

    #[test]
    fn an_aborted_exchange_nobody_interrupted_still_fails() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        adapter
            .parse_line(READ_NOW_INTERRUPTED_RESULT, &mut state)
            .unwrap();
        assert!(state.terminal_failure.is_some());
    }

    #[test]
    fn interrupt_request_does_not_mask_provider_failure() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        adapter
            .encode_identified_input(Some("waiting"), "next", &mut state)
            .unwrap();
        adapter
            .encode_input_control("waiting", false, &mut state)
            .unwrap();
        adapter
            .parse_line(
                &json!({"type":"result","is_error":true,"result":"authentication failed"})
                    .to_string(),
                &mut state,
            )
            .unwrap();
        assert!(state.terminal_failure.is_some());
    }

    #[test]
    fn late_background_refusal_does_not_clear_explicit_foreground_stop() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        adapter
            .encode_identified_input(Some("original"), "fixture", &mut state)
            .unwrap();
        let background: Value = serde_json::from_slice(
            &adapter
                .encode_input_control("original", true, &mut state)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let stop: Value = serde_json::from_slice(
            &adapter
                .encode_input_control("original", false, &mut state)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_ne!(background["request_id"], stop["request_id"]);
        let output = adapter.parse_line(&json!({"type":"control_response","response":{"subtype":"error","request_id":background["request_id"],"error":"late refusal"}}).to_string(), &mut state).unwrap();
        assert!(peek_native_state(&state).unwrap().read_now_interrupt);
        assert!(matches!(
            output.events.last(),
            Some(TurnEvent::InputControl {
                background: true,
                succeeded: false,
                ..
            })
        ));
    }

    #[test]
    fn read_now_refusal_is_reported_and_never_falls_back_to_stop() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        adapter
            .encode_identified_input(Some("waiting"), "text", &mut state)
            .unwrap();
        let control = adapter
            .encode_input_control("waiting", true, &mut state)
            .unwrap()
            .unwrap();
        let control: Value = serde_json::from_slice(&control).unwrap();
        let output = adapter.parse_line(&json!({"type":"control_response","response":{"subtype":"error","request_id":control["request_id"],"error":"unsupported"}}).to_string(),&mut state).unwrap();
        assert_eq!(output.writes, Vec::<Vec<u8>>::new());
        assert!(output.events.iter().any(|e| matches!(
            e,
            TurnEvent::InputControl {
                succeeded: false,
                ..
            }
        )));
        assert!(!peek_native_state(&state).unwrap().interrupting);
        assert!(adapter
            .encode_input_control("missing", false, &mut state)
            .unwrap()
            .is_none());
    }

    #[test]
    fn message_uuids_are_unique_version_four_uuids() {
        let first = new_message_uuid();
        assert_ne!(first, new_message_uuid());
        let parts: Vec<_> = first.split('-').map(str::len).collect();
        assert_eq!(parts, [8, 4, 4, 4, 12], "{first}");
        assert!(first.chars().all(|c| c == '-' || c.is_ascii_hexdigit()));
        assert_eq!(&first[14..15], "4");
        assert!(matches!(&first[19..20], "8" | "9" | "a" | "b"), "{first}");
    }

    #[test]
    fn the_prompt_carries_the_uuid_its_turn_tracks() {
        let adapter = Claude::default();
        let (state, prompt) = retained_turn_with_prompt(&adapter);
        let request = TurnRequest::new(Provider::Claude, ".", "build it");
        let spec = adapter.command_for_turn(&request, &state).unwrap();
        let frame: Value = serde_json::from_slice(spec.initial_stdin.as_deref().unwrap()).unwrap();
        assert_eq!(frame["uuid"], prompt.as_str());
        assert_eq!(frame["message"]["content"][0]["text"], "build it");
    }

    #[test]
    fn a_message_folded_into_the_running_reply_is_answered_by_its_turn() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        for line in [lifecycle(&prompt, "queued"), lifecycle(&prompt, "started")] {
            adapter.parse_line(&line, &mut state).unwrap();
        }
        let frame = adapter
            .encode_user_message("also run the tests", &mut state)
            .unwrap()
            .expect("a retained turn accepts messages");
        let frame: Value = serde_json::from_slice(&frame).unwrap();
        let message = frame["uuid"].as_str().unwrap().to_string();
        assert_eq!(frame["message"]["content"][0]["text"], "also run the tests");

        // Claude folds the queued message into the running exchange: one
        // result, then the prompt's own completion.
        for line in [
            lifecycle(&message, "queued"),
            lifecycle(&message, "started"),
            lifecycle(&message, "completed"),
            PARENT_RESULT.to_string(),
        ] {
            assert!(
                !adapter.parse_line(&line, &mut state).unwrap().terminal,
                "{line}"
            );
        }
        assert!(
            adapter
                .parse_line(&lifecycle(&prompt, "completed"), &mut state)
                .unwrap()
                .terminal
        );
    }

    #[test]
    fn a_reply_before_a_message_is_queued_does_not_end_the_turn() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        for line in [
            lifecycle(&prompt, "queued"),
            lifecycle(&prompt, "started"),
            PARENT_RESULT.to_string(),
        ] {
            adapter.parse_line(&line, &mut state).unwrap();
        }
        // Written, but Claude has not reported it yet when another result
        // (for example its answer to a finished task) arrives.
        assert!(adapter
            .encode_user_message("next", &mut state)
            .unwrap()
            .is_some());
        adapter
            .parse_line(&lifecycle(&prompt, "completed"), &mut state)
            .unwrap();
        assert!(
            !adapter
                .parse_line(PARENT_RESULT, &mut state)
                .unwrap()
                .terminal
        );
        assert!(!adapter.retained_handoff_ready(&state));
    }

    #[test]
    fn claudes_own_command_after_the_answer_is_a_follow_up() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        for line in [
            lifecycle(&prompt, "started"),
            BACKGROUND_STARTED.to_string(),
            PARENT_RESULT.to_string(),
            lifecycle(&prompt, "completed"),
            BACKGROUND_FINISHED.to_string(),
        ] {
            assert!(
                !adapter.parse_line(&line, &mut state).unwrap().terminal,
                "{line}"
            );
        }
        // Claude answers the notification under a command UUID of its own.
        assert!(
            !adapter
                .parse_line(&lifecycle("notification-1", "started"), &mut state)
                .unwrap()
                .terminal
        );
        assert_eq!(adapter.retained_completion_grace(&state), None);
        assert!(
            adapter
                .parse_line(FOLLOW_UP_RESULT, &mut state)
                .unwrap()
                .terminal
        );
    }

    #[test]
    fn interruption_stops_queued_messages_and_settles_once_they_end() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        let queued = adapter
            .encode_user_message("queued", &mut state)
            .unwrap()
            .unwrap();
        let queued: Value = serde_json::from_slice(&queued).unwrap();
        let queued = queued["uuid"].as_str().unwrap().to_string();
        adapter
            .parse_line(&lifecycle(&queued, "queued"), &mut state)
            .unwrap();

        assert_eq!(adapter.retained_interrupt_settled(&state), Some(false));
        let interrupt: Value =
            serde_json::from_slice(&adapter.interrupt_request(&state).unwrap()).unwrap();
        assert_eq!(interrupt["request"]["subtype"], "interrupt");
        assert_eq!(interrupt["request"]["cancel_queued"], true);
        adapter
            .parse_line(
                &format!(
                    r#"{{"type":"control_response","response":{{"subtype":"success","request_id":"{}","response":{{"still_queued":["{queued}"]}}}}}}"#,
                    interrupt["request_id"].as_str().unwrap()
                ),
                &mut state,
            )
            .unwrap();
        for line in [
            r#"{"type":"result","subtype":"error_during_execution","is_error":true,"result":""}"#
                .to_string(),
            lifecycle(&prompt, "cancelled"),
        ] {
            adapter.parse_line(&line, &mut state).unwrap();
        }
        assert_eq!(adapter.retained_interrupt_settled(&state), Some(false));
        // Claude starts the queued message; the turn stops it too.
        let started = adapter
            .parse_line(&lifecycle(&queued, "started"), &mut state)
            .unwrap();
        assert_eq!(started.writes.len(), 1);
        let again: Value = serde_json::from_slice(&started.writes[0]).unwrap();
        assert_eq!(again["request"]["subtype"], "interrupt");
        adapter
            .parse_line(&lifecycle(&queued, "cancelled"), &mut state)
            .unwrap();
        assert_eq!(adapter.retained_interrupt_settled(&state), Some(true));
    }

    #[test]
    fn claude_cancelling_queued_messages_with_the_stop_settles_the_turn() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        adapter
            .parse_line(&lifecycle(&prompt, "started"), &mut state)
            .unwrap();
        let queued = adapter
            .encode_user_message("queued", &mut state)
            .unwrap()
            .unwrap();
        let queued: Value = serde_json::from_slice(&queued).unwrap();
        let queued = queued["uuid"].as_str().unwrap().to_string();
        adapter
            .parse_line(&lifecycle(&queued, "queued"), &mut state)
            .unwrap();
        adapter.interrupt_request(&state).unwrap();

        // `interrupt_cancel_queued_v1`: the queued message is cancelled with
        // the abort and never starts, so nothing has to be stopped again.
        let mut writes = Vec::new();
        for line in [
            lifecycle(&queued, "cancelled"),
            format!(
                r#"{{"type":"control_response","response":{{"subtype":"success","request_id":"{INTERRUPT_REQUEST_ID}","response":{{"still_queued":[],"cancelled":["{queued}"]}}}}}}"#
            ),
            r#"{"type":"result","subtype":"error_during_execution","is_error":true,"result":""}"#
                .to_string(),
            lifecycle(&prompt, "cancelled"),
        ] {
            writes.extend(adapter.parse_line(&line, &mut state).unwrap().writes);
        }
        assert_eq!(writes, Vec::<Vec<u8>>::new());
        assert_eq!(adapter.retained_interrupt_settled(&state), Some(true));
    }

    #[test]
    fn an_answered_turn_settles_without_an_interrupt() {
        let adapter = Claude::default();
        let (mut state, prompt) = retained_turn_with_prompt(&adapter);
        for line in [
            lifecycle(&prompt, "started"),
            BACKGROUND_STARTED.to_string(),
            PARENT_RESULT.to_string(),
            lifecycle(&prompt, "completed"),
        ] {
            adapter.parse_line(&line, &mut state).unwrap();
        }
        assert_eq!(adapter.retained_interrupt_settled(&state), Some(true));
        assert!(adapter.retained_background_work(&state));
    }

    #[test]
    fn one_shot_turns_keep_hard_cancellation_and_reject_messages() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, ".", "build it"),
                &mut state,
            )
            .unwrap();
        assert!(adapter.interrupt_request(&state).is_none());
        assert_eq!(adapter.retained_interrupt_settled(&state), None);
        assert!(adapter
            .encode_user_message("later", &mut state)
            .unwrap()
            .is_none());
    }

    #[test]
    fn a_turn_bounds_the_messages_it_accepts() {
        let adapter = Claude::default();
        let (mut state, _) = retained_turn_with_prompt(&adapter);
        for _ in 1..MAX_TURN_MESSAGES {
            adapter
                .encode_user_message("more", &mut state)
                .unwrap()
                .unwrap();
        }
        assert!(matches!(
            adapter.encode_user_message("one too many", &mut state),
            Err(RuntimeError::InvalidRequest {
                field: "message",
                ..
            })
        ));
    }

    #[test]
    fn retains_error_result_as_a_native_terminal_failure() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"result","subtype":"error_during_execution","is_error":true,"result":"authentication failed for secret"}"#,
                &mut state,
            )
            .unwrap();

        assert!(output.terminal);
        assert!(output.events.is_empty(), "{:?}", output.events);
        assert!(state.result.text.is_empty(), "{:?}", state.result.text);
        let failure = state.terminal_failure.unwrap();
        assert_eq!(
            failure.kind,
            crate::ProviderProcessErrorKind::AuthenticationFailed
        );
        assert_eq!(failure.delivery, DeliveryState::Accepted);
        assert_eq!(
            failure.provider_code.as_deref(),
            Some("claude::error_during_execution")
        );
        assert_eq!(failure.diagnostic, "authentication failed for secret");
    }

    #[test]
    fn retains_errors_array_when_claude_omits_result_text() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["No conversation found with session ID: old-session"]}"#,
                &mut state,
            )
            .expect("Claude result parses");

        assert!(output.terminal);
        assert!(output.events.is_empty(), "{:?}", output.events);
        let failure = state.terminal_failure.expect("terminal failure");
        assert_eq!(
            failure.diagnostic,
            "No conversation found with session ID: old-session"
        );
        assert_eq!(failure.delivery, DeliveryState::Accepted);
        assert_eq!(
            failure.provider_code.as_deref(),
            Some("claude::error_during_execution")
        );
    }

    fn failure_of(line: &str) -> crate::adapter::ProviderTerminalFailure {
        let mut state = AdapterState::default();
        Claude::default()
            .parse_line(line, &mut state)
            .expect("Claude result parses");
        state.terminal_failure.expect("terminal failure")
    }

    /// Claude Code 2.1.304 ended a turn this way after a reply that was
    /// complete; the user saw only its debug line as the error.
    #[test]
    fn claudes_ede_debug_line_is_explained_instead_of_shown_as_the_error() {
        let failure = failure_of(
            r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null"]}"#,
        );
        assert!(
            failure
                .diagnostic
                .starts_with("Claude stopped without answering the last message it received"),
            "{}",
            failure.diagnostic
        );
        assert!(failure.diagnostic.contains("Send a message to continue."));
        // It cannot know whether earlier output was finished, so it never says so.
        assert!(
            !failure.diagnostic.contains("complete"),
            "{}",
            failure.diagnostic
        );
        // The raw line stays at the end for whoever debugs it.
        assert!(failure.diagnostic.ends_with(
            "(Claude reported: result_type=user last_content_type=n/a stop_reason=null)"
        ));
        assert!(!failure.diagnostic.contains("[ede_diagnostic]"));
        assert_eq!(failure.kind, crate::ProviderProcessErrorKind::Unknown);
        assert_eq!(
            failure.provider_code.as_deref(),
            Some("claude::error_during_execution")
        );
    }

    #[test]
    fn a_real_error_after_claudes_debug_line_is_the_one_shown() {
        let failure = failure_of(
            r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null","","API Error: 529 Overloaded"]}"#,
        );
        assert_eq!(failure.diagnostic, "API Error: 529 Overloaded");
    }

    #[test]
    fn each_kind_of_unfinished_exchange_is_named() {
        let explained = |fields: &str| explain_ede_diagnostic(fields);
        assert!(
            explained("result_type=assistant last_content_type=tool_use stop_reason=tool_use")
                .starts_with("Claude stopped after asking to use a tool")
        );
        assert!(
            explained("result_type=undefined last_content_type=n/a stop_reason=null")
                .starts_with("Claude stopped before it produced anything.")
        );
        assert!(
            explained("result_type=assistant last_content_type=none stop_reason=max_tokens")
                .starts_with("Claude ended the turn without finishing its reply.")
        );
        // An unexpected shape is still explained, never dropped.
        assert!(explained("something new").ends_with("(Claude reported: something new)"));
        assert_eq!(result_errors_message(["", "  "].into_iter()), None);
    }

    #[test]
    fn links_permission_denials_to_their_native_subagent() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_started","task_id":"agent-1","tool_use_id":"toolu_agent","description":"Check policy","task_type":"local_agent"}"#,
                &mut state,
            )
            .unwrap();
        let denied = adapter
            .parse_line(
                r#"{"type":"system","subtype":"permission_denied","agent_id":"toolu_agent","tool_use_id":"toolu_bash","tool_name":"Bash","message":"Denied by policy"}"#,
                &mut state,
            )
            .unwrap();
        assert!(matches!(
            &denied.events[0],
            TurnEvent::ToolCall { status: ToolCallStatus::Failed, task_id, .. }
                if task_id.as_deref() == Some("agent-1")
        ));
    }

    #[test]
    fn normalizes_claude_session_and_weekly_usage_windows() {
        let adapter = Claude::default();
        let mut state = AdapterState::default();
        let output = adapter
            .parse_line(
                r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed_warning","rateLimitType":"five_hour","unifiedWindows":{"five_hour":{"utilization":0.63,"resetsAt":1780000000},"seven_day":{"utilization":0.41,"resetsAt":1780500000}}}}"#,
                &mut state,
            )
            .unwrap();

        let TurnEvent::AccountUsageUpdated { usage } = &output.events[0] else {
            panic!("expected account usage event");
        };
        assert_eq!(usage.windows.len(), 2);
        assert_eq!(usage.windows[0].kind, AccountUsageWindowKind::Session);
        assert!((usage.windows[0].used_percent - 63.0).abs() < f64::EPSILON * 100.0);
        assert_eq!(usage.windows[0].duration_minutes, Some(300));
        assert_eq!(usage.windows[1].kind, AccountUsageWindowKind::Weekly);
        assert_eq!(usage.windows[1].resets_at_unix_seconds, Some(1_780_500_000));
    }

    #[test]
    fn keeps_model_specific_claude_weekly_windows() {
        let usage = claude_account_usage(&json!({
            "rate_limit_info": {
                "rateLimitType": "seven_day_sonnet",
                "utilization": 1.12,
                "resetsAt": 1_780_500_000
            }
        }))
        .unwrap();

        assert_eq!(usage.windows[0].id, "seven_day_sonnet");
        assert_eq!(usage.windows[0].kind, AccountUsageWindowKind::Weekly);
        assert!((usage.windows[0].used_percent - 112.0).abs() < f64::EPSILON * 100.0);
    }

    #[test]
    fn parses_fetch_on_demand_claude_account_usage() {
        let report = Claude::default()
            .parse_account_usage_probe(&[r#"{"type":"temps_agent_runtime_account_usage","status":"available","usage":{"provider":"claude","plan":"Max 20","windows":[{"id":"five_hour","kind":"session","used_percent":63.0,"duration_minutes":300,"resets_at_unix_seconds":1780000000},{"id":"weekly_scoped:model:opus","label":"Opus","kind":"weekly","used_percent":41.0,"duration_minutes":10080,"resets_at_unix_seconds":1780500000}],"credits":null}}"#.into()])
            .unwrap();

        assert_eq!(report.status, crate::AccountUsageStatus::Available);
        let usage = report.usage.unwrap();
        assert_eq!(usage.plan.as_deref(), Some("Max 20"));
        assert_eq!(usage.windows[1].label.as_deref(), Some("Opus"));
        assert_eq!(usage.windows[1].kind, AccountUsageWindowKind::Weekly);
    }

    #[test]
    fn preserves_fetch_on_demand_claude_unavailability() {
        let report = Claude::default()
            .parse_account_usage_probe(&[r#"{"type":"temps_agent_runtime_account_usage","status":"unavailable","reason":"Claude Code is not authenticated on this execution host","retryable":false}"#.into()])
            .unwrap();

        assert_eq!(report.status, crate::AccountUsageStatus::Unavailable);
        assert!(report.usage.is_none());
        assert_eq!(
            report.reason.as_deref(),
            Some("Claude Code is not authenticated on this execution host")
        );
        assert!(!report.retryable);
    }

    #[test]
    fn parses_provider_native_authentication_status() {
        let adapter = Claude::default();
        let authenticated = adapter
            .parse_authentication_probe(
                br#"{"loggedIn":true,"authMethod":"oauth"}"#,
                "",
                TransportExitStatus {
                    success: true,
                    code: Some(0),
                },
            )
            .unwrap();
        assert_eq!(
            authenticated.status,
            crate::HarnessAuthenticationStatus::Authenticated
        );

        let required = adapter
            .parse_authentication_probe(
                br#"{"loggedIn":false,"authMethod":"none"}"#,
                "",
                TransportExitStatus {
                    success: false,
                    code: Some(1),
                },
            )
            .unwrap();
        assert_eq!(
            required.status,
            crate::HarnessAuthenticationStatus::Required
        );
    }
}
