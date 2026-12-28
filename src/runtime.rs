use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore};

use crate::adapter::{
    AdapterOutput, AdapterState, AgentAdapter, CommandSpec, IdleFrame, InteractionRequest,
    OversizedFrame,
};
use crate::error::classify_provider_failure;
use crate::startup::{StartupObserver, StartupObserverState, StartupStage, StartupTrace};
use crate::{
    AccountUsageReport, DenyAll, EventSink, ExecutionTransport, HarnessAuthentication,
    HarnessCatalogError, HarnessCatalogErrorKind, HarnessCatalogStatus, HarnessControlGroup,
    HarnessExtensionAccess, HarnessExtensionDenialKind, HarnessExtensionInventory,
    HarnessExtensionQuery, HarnessExtensionScope, HarnessExtensionWarning, HarnessInventory,
    HarnessLimitation, HarnessMcpDefinition, HarnessMcpServer, HarnessModelCatalog,
    HarnessReadiness, HarnessSkill, HarnessStatus, InteractionHandler, LocalTransport,
    McpServerConfig, McpServerManagementRequest, Provider, ProviderProbeContext,
    ProviderProcessErrorKind, Result, RuntimeError, SandboxContext, SandboxError,
    SandboxProfileUpdate, SandboxRecoveryDecision, SandboxRecoveryHandler, SandboxRecoveryPolicy,
    SandboxRecoveryRequest, SandboxViolation, SecretString, SkillManagementRequest, TransportError,
    TransportErrorKind, TransportExitStatus, TransportReadinessRequest, TransportSpawnRequest,
    TurnEvent, TurnRequest, TurnResult,
};

const DEFAULT_MAX_PROMPT_BYTES: usize = 256 * 1024;
const DEFAULT_MAX_EVENT_LINE_BYTES: usize = 2 * 1024 * 1024;
// Codex repeats complete MCP arguments/results in one JSON record (including
// file contents). Keep complete protocol records, with a finite transport cap.
const DEFAULT_CODEX_MAX_EVENT_LINE_BYTES: usize = 32 * 1024 * 1024;
const STDERR_TAIL_BYTES: usize = 32 * 1024;
/// How long a finished process's stderr may stay open before the reader is
/// stopped. A descendant that outlived the process can hold the pipe, and the
/// result of a finished turn or probe must not wait for it.
const STDERR_DRAIN_GRACE: Duration = Duration::from_secs(2);
const MAX_PROVIDER_CODE_CHARS: usize = 256;
const CATALOG_MAX_BYTES: usize = 1024 * 1024;
const CATALOG_TIMEOUT: Duration = Duration::from_secs(15);
const EXTENSION_TIMEOUT: Duration = Duration::from_secs(5);
const EXTENSION_MAX_BYTES: usize = 1024 * 1024;
const ACCOUNT_USAGE_TIMEOUT: Duration = Duration::from_secs(15);
const ACCOUNT_USAGE_MAX_BYTES: usize = 256 * 1024;
const AUTHENTICATION_TIMEOUT: Duration = Duration::from_secs(5);
const AUTHENTICATION_MAX_BYTES: usize = 64 * 1024;
const AUTHENTICATION_SOURCE_MAX_CHARS: usize = 128;
const AUTHENTICATION_REASON_MAX_CHARS: usize = 4_096;
const MAX_SANDBOX_RECOVERY_RETRIES: u8 = 8;
const MAX_ALLOWED_TOOLS: usize = 256;
const MAX_TOOL_NAME_BYTES: usize = 256;
const MAX_ATTACHMENTS: usize = 64;
const MAX_MCP_SERVERS: usize = 64;
const MAX_MCP_SERVER_NAME_BYTES: usize = 128;
const MAX_MCP_ARGUMENTS: usize = 256;
const MAX_ENVIRONMENT_VARIABLES: usize = 128;
const MAX_ENVIRONMENT_NAME_BYTES: usize = 256;
const MAX_ENVIRONMENT_VALUE_BYTES: usize = 64 * 1024;
const MAX_ENVIRONMENT_TOTAL_BYTES: usize = 256 * 1024;
const SANDBOX_RETRY_PROMPT: &str = "The sandbox profile was updated with the approved access. Retry only the previously blocked operation, then continue the task.";
/// How long a cancelled provider may keep running after acknowledging an
/// adapter-encoded interrupt, before the process tree is terminated anyway.
const INTERRUPT_GRACE: Duration = Duration::from_secs(5);
/// How long delivering an adapter-encoded interrupt may take. The frame is a
/// few bytes, so a provider that does not accept it in this time has stopped
/// reading its stdin (a full pipe while a tool runs) and will not act on it.
const INTERRUPT_WRITE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long to wait for a terminated provider to be reaped when the turn ran
/// over adapter-supplied protocol streams. The process is already being
/// stopped; this only bounds how long the turn waits to observe it.
const ATTACHED_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Limits for opt-in Codex app-server process reuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodexProcessRetention {
    /// Maximum native Codex processes retained by one [`AgentRuntime`].
    pub max_processes: usize,
    /// How long an idle process may remain alive after a completed turn.
    pub idle_timeout: Duration,
}

/// Limits and health deadlines for opt-in built-in provider process reuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderProcessRetention {
    /// Maximum retained Claude, Codex, and OpenCode processes in aggregate.
    pub max_processes: usize,
    /// How long an idle process may remain alive after a completed turn.
    pub idle_timeout: Duration,
    /// Maximum time for a retained provider to become ready for a turn.
    pub initialization_timeout: Duration,
    /// Optional maximum silence while a submitted turn is active.
    ///
    /// Silence means no model output, tool call or result, or other progress.
    /// A tool progress heartbeat ([`TurnEvent::ToolProgress`]) is delivered but
    /// does not end it: a tool that never returns still times out while its
    /// harness keeps heartbeating.
    pub active_inactivity_timeout: Option<Duration>,
    /// Optional maximum silence once a turn has answered and only background
    /// work (such as Claude subagents) keeps it open.
    ///
    /// A background task whose completion is never reported would otherwise
    /// hold the turn open for as long as `active_inactivity_timeout` allows,
    /// which an application that waits on background work leaves unbounded.
    /// When this elapses the turn completes successfully with a
    /// [`TurnEvent::Warning`] naming the tasks it stopped waiting for. The
    /// process is parked with that work exactly as after a hand-off, so a task
    /// that finishes later is still reported as a background follow-up.
    pub held_task_quiet_timeout: Option<Duration>,
}

impl ProviderProcessRetention {
    fn validate(self) -> Result<()> {
        if self.max_processes == 0 {
            return Err(RuntimeError::InvalidRequest {
                field: "provider_process_retention.max_processes",
                message: "must be greater than zero".to_string(),
            });
        }
        if self.idle_timeout.is_zero() || self.initialization_timeout.is_zero() {
            return Err(RuntimeError::InvalidRequest {
                field: "provider_process_retention",
                message: "idle and initialization timeouts must be greater than zero".to_string(),
            });
        }
        if self
            .active_inactivity_timeout
            .is_some_and(|timeout| timeout.is_zero())
        {
            return Err(RuntimeError::InvalidRequest {
                field: "provider_process_retention.active_inactivity_timeout",
                message: "must be greater than zero when configured".to_string(),
            });
        }
        if self
            .held_task_quiet_timeout
            .is_some_and(|timeout| timeout.is_zero())
        {
            return Err(RuntimeError::InvalidRequest {
                field: "provider_process_retention.held_task_quiet_timeout",
                message: "must be greater than zero when configured".to_string(),
            });
        }
        Ok(())
    }
}

impl CodexProcessRetention {
    fn validate(self) -> Result<()> {
        if self.max_processes == 0 {
            return Err(RuntimeError::InvalidRequest {
                field: "codex_process_retention.max_processes",
                message: "must be greater than zero".to_string(),
            });
        }
        if self.idle_timeout.is_zero() {
            return Err(RuntimeError::InvalidRequest {
                field: "codex_process_retention.idle_timeout",
                message: "must be greater than zero".to_string(),
            });
        }
        Ok(())
    }
}

#[derive(Clone)]
struct CodexProcessSupervisor {
    inner: Arc<CodexProcessSupervisorInner>,
}

struct CodexProcessSupervisorInner {
    config: ProviderProcessRetention,
    permits: Arc<Semaphore>,
    processes: AsyncMutex<HashMap<crate::lifecycle::RuntimeId, Arc<RetainedCodexProcess>>>,
    /// Runtimes whose parked process started answering background work.
    follow_ups: tokio::sync::broadcast::Sender<crate::lifecycle::RuntimeId>,
    /// Parked processes that ended with background work still running.
    parked_ends: tokio::sync::broadcast::Sender<ParkedProcessEnded>,
}

/// Announcements a slow subscriber may fall behind by before missing some.
const FOLLOW_UP_ANNOUNCEMENTS: usize = 64;

/// A parked process that ended while background work it started was still
/// running, taking that work with it.
///
/// Announced by [`AgentRuntime::subscribe_parked_process_ends`]. Nobody asked
/// for this: [`crate::retained::RuntimeClient::dispose`] and a configuration
/// change the caller requested are not announced, and a process retires on
/// its own only once its background work has finished. The provider never
/// reports these tasks' end, so while the process is parked this is the only
/// notice that they stopped.
///
/// Only a parked process is announced. Once a turn claims the process, its
/// tasks are that turn's: if the process has died the turn fails, and
/// [`AgentRuntime::parked_background_tasks`] read after it no longer lists
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkedProcessEnded {
    /// The runtime whose parked process ended.
    pub runtime_id: crate::lifecycle::RuntimeId,
    /// Provider ids of the background tasks it was still running, as
    /// [`AgentRuntime::parked_background_tasks`] reported them.
    pub task_ids: Vec<String>,
    /// Why the process ended.
    pub reason: ParkedProcessEndReason,
}

/// Why a parked process ended with its background work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParkedProcessEndReason {
    /// The provider process exited, or closed its output or input.
    Exited,
    /// The process wrote output the runtime could not read, so it was retired.
    UnreadableOutput,
    /// A turn resumed a different provider session, which replaced it.
    Replaced,
}

impl ParkedProcessEndReason {
    /// The reason in words, for a message about the stopped tasks.
    #[must_use]
    pub fn describe(self) -> &'static str {
        match self {
            Self::Exited => "the agent's process exited",
            Self::UnreadableOutput => "the agent's process wrote output that could not be read",
            Self::Replaced => "a turn resumed a different session in a new process",
        }
    }
}

impl CodexProcessSupervisor {
    fn new(config: ProviderProcessRetention) -> Self {
        Self {
            inner: Arc::new(CodexProcessSupervisorInner {
                config,
                permits: Arc::new(Semaphore::new(config.max_processes)),
                processes: AsyncMutex::new(HashMap::new()),
                follow_ups: tokio::sync::broadcast::channel(FOLLOW_UP_ANNOUNCEMENTS).0,
                parked_ends: tokio::sync::broadcast::channel(FOLLOW_UP_ANNOUNCEMENTS).0,
            }),
        }
    }

    async fn dispose(&self, runtime_id: &crate::lifecycle::RuntimeId) -> Result<()> {
        // Keep the exact process owned until termination is acknowledged.
        // Cancellation or transport failure must leave something a retry can
        // terminate, rather than turning an absent entry into false success.
        let process = self.inner.processes.lock().await.get(runtime_id).cloned();
        if let Some(process) = process {
            process.terminate().await?;
            self.remove_if_same(runtime_id, &process).await;
        }
        Ok(())
    }

    /// Tell subscribers that `runtime_id`'s parked process ended with
    /// `task_ids` still running. Nothing to tell without tasks.
    fn announce_parked_end(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        task_ids: Vec<String>,
        reason: ParkedProcessEndReason,
    ) {
        if task_ids.is_empty() {
            return;
        }
        // No subscriber is fine: nobody is tracking these tasks.
        let _ = self.inner.parked_ends.send(ParkedProcessEnded {
            runtime_id: runtime_id.clone(),
            task_ids,
            reason,
        });
    }

    async fn remove_if_same(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        expected: &Arc<RetainedCodexProcess>,
    ) {
        let mut processes = self.inner.processes.lock().await;
        if processes
            .get(runtime_id)
            .is_some_and(|current| Arc::ptr_eq(current, expected))
        {
            processes.remove(runtime_id);
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
struct RetainedCodexFingerprint {
    command: CommandSpec,
    working_directory: PathBuf,
    model: Option<String>,
    reasoning: Option<String>,
    permission_mode: crate::PermissionMode,
    harness_options: BTreeMap<String, String>,
    launch_context: crate::LaunchContext,
    auto_compaction: crate::AutoCompactionPolicy,
    required_sandbox_capabilities: crate::SandboxCapabilities,
}

fn retained_fingerprint_command(provider: Provider, mut command: CommandSpec) -> CommandSpec {
    command.initial_stdin = None;
    if provider == Provider::Claude {
        // The session to resume, and the settings a live process switches in
        // place (see `ClaudeLiveSettings`), do not call for a new process.
        let mut filtered = Vec::with_capacity(command.args.len());
        let mut arguments = command.args.into_iter();
        while let Some(argument) = arguments.next() {
            if argument == "--resume" || CLAUDE_LIVE_FLAGS.iter().any(|flag| argument == *flag) {
                let _ = arguments.next();
            } else if argument == "--settings" {
                // Fast mode and ultracode travel in this JSON and switch in
                // place; anything else it holds still decides on a new process.
                match arguments.next() {
                    Some(value) => {
                        if let Some(rest) = without_live_settings(&value) {
                            filtered.extend(["--settings".into(), rest]);
                        }
                    }
                    None => filtered.push(argument),
                }
            } else if argument != CLAUDE_BYPASS_FLAG {
                filtered.push(argument);
            }
        }
        command.args = filtered;
    }
    command
}

/// The `--settings` JSON without the keys a live process switches in place
/// (`fastMode`, `ultracode`), or `None` when nothing else is left. Anything that is not a
/// JSON object is kept as it is.
fn without_live_settings(value: &std::ffi::OsStr) -> Option<std::ffi::OsString> {
    let Some(serde_json::Value::Object(mut settings)) = value
        .to_str()
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
    else {
        return Some(value.to_owned());
    };
    settings.remove(CLAUDE_FAST_MODE_SETTING);
    settings.remove(CLAUDE_ULTRACODE_SETTING);
    (!settings.is_empty()).then(|| serde_json::Value::Object(settings).to_string().into())
}

/// The setting key Claude Code reads Fast mode from.
const CLAUDE_FAST_MODE_SETTING: &str = "fastMode";
/// The setting key Claude Code reads ultracode (standing workflow
/// orchestration) from.
const CLAUDE_ULTRACODE_SETTING: &str = "ultracode";

/// Claude flags whose settings a live process can switch between turns.
const CLAUDE_LIVE_FLAGS: [&str; 3] = ["--model", "--effort", "--permission-mode"];
/// Launch flag without which Claude refuses to switch into bypass mode.
const CLAUDE_BYPASS_FLAG: &str = "--dangerously-skip-permissions";
/// Upper bound for Claude to answer the requests that switch its settings.
const CLAUDE_SETTINGS_SWITCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Frames an idle Claude process may write, besides its answers, while its
/// settings switch; the turn reads them first.
const MAX_SWITCH_UNSOLICITED_FRAMES: usize = 64;

/// The mode behind Claude's own name for it.
pub(crate) fn claude_permission_mode(value: &str) -> crate::PermissionMode {
    match value {
        "default" | "manual" => crate::PermissionMode::Default,
        "acceptEdits" => crate::PermissionMode::AcceptEdits,
        "plan" => crate::PermissionMode::Plan,
        "bypassPermissions" => crate::PermissionMode::FullAccess,
        other => crate::PermissionMode::Custom(other.to_string()),
    }
}

/// Claude's own name for `mode`, as its `--permission-mode` takes it.
pub(crate) fn claude_permission_mode_name(mode: &crate::PermissionMode) -> &str {
    match mode {
        crate::PermissionMode::Default => "manual",
        crate::PermissionMode::AcceptEdits => "acceptEdits",
        crate::PermissionMode::Plan => "plan",
        crate::PermissionMode::FullAccess => "bypassPermissions",
        crate::PermissionMode::Custom(value) => value,
    }
}

/// What the process runs after a switch (`None` if unknown), and the control
/// requests that make it.
type ClaudeSettingsSwitch = (Option<ClaudeLiveSettings>, Vec<serde_json::Value>);

/// Why Claude's settings were not switched.
struct SwitchFailure {
    /// Claude answered that it did not switch. Otherwise it may have.
    refused: bool,
    reason: String,
}

impl SwitchFailure {
    fn unknown(reason: impl Into<String>) -> Self {
        Self {
            refused: false,
            reason: reason.into(),
        }
    }
}

/// Tell the host that a continuation runs in `running`, the previous turn's
/// permission mode, or may do so when `running` is unknown. Claude is already
/// answering and only this process has the answer, so it is read as it is.
async fn report_kept_permission_mode(
    events: &dyn EventSink,
    running: Option<String>,
    reason: &str,
) -> Result<()> {
    let kept = if running.is_some() {
        "Claude kept"
    } else {
        "Claude may have kept"
    };
    if let Some(mode) = running {
        events
            .emit(TurnEvent::PermissionModeChanged {
                mode: claude_permission_mode(&mode),
            })
            .await?;
    }
    events
        .emit(TurnEvent::Warning {
            message: format!(
                "{kept} the previous turn's permission mode for this answer: it could not \
                 switch ({reason})."
            ),
        })
        .await
}

/// The Claude settings a retained process can switch in place between turns:
/// model (`set_model`), effort, Fast mode and ultracode (`apply_flag_settings`)
/// and permission mode (`set_permission_mode`). Changing anything else needs a new
/// process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ClaudeLiveSettings {
    model: Option<String>,
    effort: Option<String>,
    permission_mode: Option<String>,
    fast_mode: Option<bool>,
    ultracode: Option<bool>,
}

impl ClaudeLiveSettings {
    /// The settings a Claude command line selects, and whether it allows
    /// switching into bypass mode later.
    fn from_args(args: &[std::ffi::OsString]) -> (Self, bool) {
        let mut settings = Self::default();
        let mut bypass_allowed = false;
        let mut arguments = args.iter();
        while let Some(argument) = arguments.next() {
            let value = |arguments: &mut std::slice::Iter<'_, std::ffi::OsString>| {
                arguments
                    .next()
                    .map(|value| value.to_string_lossy().into_owned())
            };
            match argument.to_str() {
                Some("--model") => settings.model = value(&mut arguments),
                Some("--effort") => settings.effort = value(&mut arguments),
                Some("--permission-mode") => settings.permission_mode = value(&mut arguments),
                Some("--settings") => {
                    let json = value(&mut arguments)
                        .and_then(|json| serde_json::from_str::<serde_json::Value>(&json).ok());
                    let flag = |key: &str| json.as_ref()?.get(key)?.as_bool();
                    settings.fast_mode = flag(CLAUDE_FAST_MODE_SETTING);
                    settings.ultracode = flag(CLAUDE_ULTRACODE_SETTING);
                }
                Some(CLAUDE_BYPASS_FLAG) => bypass_allowed = true,
                _ => {}
            }
        }
        (settings, bypass_allowed)
    }
}

/// What a retained Claude process was launched with and runs now.
struct ClaudeProcessSettings {
    launch: ClaudeLiveSettings,
    bypass_allowed: bool,
    /// `None` once a failed switch left the live settings unknown.
    current: Mutex<Option<ClaudeLiveSettings>>,
}

impl ClaudeProcessSettings {
    fn set_current(&self, settings: Option<ClaudeLiveSettings>) {
        *self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = settings;
    }

    /// Record the mode Claude itself reported, which it can change on its own.
    fn note_permission_mode(&self, reported: &crate::PermissionMode) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(current) = current.as_mut() else {
            return;
        };
        let known = current.permission_mode.as_deref();
        if known.map(claude_permission_mode).as_ref() != Some(reported) {
            current.permission_mode = Some(claude_permission_mode_name(reported).to_owned());
        }
    }

    /// The permission mode the process runs in, when known.
    fn permission_mode(&self) -> Option<String> {
        self.current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()?
            .permission_mode
            .clone()
    }

    /// The request that puts a continuation in the permission mode of
    /// `wanted`, and what the process runs then (`None` if that is unknown).
    ///
    /// Claude started the answer itself, in whatever mode the previous turn
    /// set, and a host may have narrowed or widened that turn alone. The
    /// model, effort and other settings wait for the next prompt: they don't
    /// decide what the agent may do. `Ok(None)` when there is nothing to
    /// switch, and the reason when Claude cannot switch to that mode in place.
    fn permission_switch(
        &self,
        wanted: &ClaudeLiveSettings,
    ) -> std::result::Result<Option<ClaudeSettingsSwitch>, String> {
        let Some(mode) = wanted.permission_mode.as_deref() else {
            return Ok(None);
        };
        let mut target = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(target) = &mut target {
            if target.permission_mode.as_deref() == Some(mode) {
                return Ok(None);
            }
            target.permission_mode = Some(mode.to_owned());
        }
        if mode == "bypassPermissions" && !self.bypass_allowed {
            return Err("Claude was not started with full access allowed".to_owned());
        }
        let request = serde_json::json!({"subtype": "set_permission_mode", "mode": mode});
        Ok(Some((target, vec![request])))
    }

    /// The control requests that switch the process to `wanted`, or what
    /// about `wanted` it cannot switch to in place.
    fn switch_to(
        &self,
        wanted: &ClaudeLiveSettings,
    ) -> std::result::Result<Vec<serde_json::Value>, String> {
        let current = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        // Unknown settings are all sent again.
        let changed = |pick: fn(&ClaudeLiveSettings) -> &Option<String>| {
            current
                .as_ref()
                .is_none_or(|current| pick(current) != pick(wanted))
        };
        let mut requests = Vec::new();
        if changed(|settings| &settings.model) {
            // Claude resets a cleared model to the one it was launched with,
            // not to its own default.
            if wanted.model.is_none() && self.launch.model.is_some() {
                return Err("the default model".to_owned());
            }
            requests.push(serde_json::json!({"subtype": "set_model", "model": wanted.model}));
        }
        if changed(|settings| &settings.effort) {
            if wanted.effort.is_none() && self.launch.effort.is_some() {
                return Err("the default effort".to_owned());
            }
            requests.push(serde_json::json!({
                "subtype": "apply_flag_settings",
                "settings": {"effortLevel": wanted.effort},
            }));
        }
        if current
            .as_ref()
            .is_none_or(|current| current.fast_mode != wanted.fast_mode)
        {
            if wanted.fast_mode.is_none() && self.launch.fast_mode.is_some() {
                return Err("the default Fast mode".to_owned());
            }
            requests.push(serde_json::json!({
                "subtype": "apply_flag_settings",
                "settings": {CLAUDE_FAST_MODE_SETTING: wanted.fast_mode},
            }));
        }
        if current
            .as_ref()
            .is_none_or(|current| current.ultracode != wanted.ultracode)
        {
            // Clearing the setting does not undo a value the launch set, so
            // such a launch is turned off explicitly. Otherwise clearing it
            // restores what a launch without it has (the user's own setting).
            let ultracode = match (wanted.ultracode, self.launch.ultracode) {
                (Some(on), _) => serde_json::Value::Bool(on),
                (None, Some(_)) => serde_json::Value::Bool(false),
                (None, None) => serde_json::Value::Null,
            };
            requests.push(serde_json::json!({
                "subtype": "apply_flag_settings",
                "settings": {CLAUDE_ULTRACODE_SETTING: ultracode},
            }));
        }
        if changed(|settings| &settings.permission_mode) {
            match wanted.permission_mode.as_deref() {
                Some("bypassPermissions") if !self.bypass_allowed => {
                    return Err("bypass permissions mode".to_owned());
                }
                Some(mode) => requests.push(serde_json::json!({
                    "subtype": "set_permission_mode",
                    "mode": mode,
                })),
                None => return Err("the default permission mode".to_owned()),
            }
        }
        Ok(requests)
    }
}

/// Describe what differs between two retained-process fingerprints, for
/// telling a caller why the process would have to be replaced.
fn describe_restart(old: &RetainedCodexFingerprint, new: &RetainedCodexFingerprint) -> String {
    let mut changes = Vec::new();
    if old.working_directory != new.working_directory {
        changes.push("a different working directory");
    }
    if old.model != new.model {
        changes.push("a different model");
    }
    if old.reasoning != new.reasoning {
        changes.push("a different reasoning setting");
    }
    if old.permission_mode != new.permission_mode {
        changes.push("a different permission mode");
    }
    if old.harness_options != new.harness_options {
        changes.push("different harness options");
    }
    if old.launch_context != new.launch_context {
        changes.push("different MCP servers or launch context");
    }
    if old.auto_compaction != new.auto_compaction {
        changes.push("a different auto-compaction policy");
    }
    if old.required_sandbox_capabilities != new.required_sandbox_capabilities {
        changes.push("different sandbox requirements");
    }
    if changes.is_empty() {
        changes.push("a different launch command");
    }
    changes.join(", ")
}

/// `request` on the model, reasoning and auto-compaction policy a retained
/// process already runs, or `None` when something else differs: everything
/// else decides what the agent can reach, so it is never deferred.
///
/// The launch command also carries these settings, so it is left out here and
/// checked when the returned turn claims the process.
///
/// A Claude fingerprint leaves out the model and effort, which switch in
/// place, so for Claude they come from `claude`: the process's settings and
/// the ones this turn wants. Unknown live settings (after a failed switch)
/// leave nothing to fall back to.
fn with_retained_turn_settings(
    request: &TurnRequest,
    running: &RetainedCodexFingerprint,
    wanted: &RetainedCodexFingerprint,
    claude: Option<(&ClaudeProcessSettings, &ClaudeLiveSettings)>,
) -> Option<TurnRequest> {
    let deferrable_cleared = |fingerprint: &RetainedCodexFingerprint| RetainedCodexFingerprint {
        command: CommandSpec::new(""),
        model: None,
        reasoning: None,
        auto_compaction: crate::AutoCompactionPolicy::default(),
        ..fingerprint.clone()
    };
    if deferrable_cleared(running) != deferrable_cleared(wanted) {
        return None;
    }
    let mut kept = request.clone();
    kept.auto_compaction = running.auto_compaction;
    if request.provider != Provider::Claude {
        if running.model != wanted.model {
            kept.model.clone_from(&running.model);
        }
        if running.reasoning != wanted.reasoning {
            kept.reasoning.clone_from(&running.reasoning);
        }
        return Some(kept);
    }
    let (process, wanted_live) = claude?;
    let current = process
        .current
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()?;
    // What Claude cannot switch in place: back to the default model or effort
    // after launching with one, and turning thinking off or back on.
    if wanted_live.model.is_none() && process.launch.model.is_some() {
        kept.model.clone_from(&current.model);
    }
    let thinking_changed = running.reasoning != wanted.reasoning;
    if thinking_changed || (wanted_live.effort.is_none() && process.launch.effort.is_some()) {
        kept.reasoning = if running.reasoning.as_deref() == Some("off") {
            Some("off".to_owned())
        } else if current.ultracode == Some(true) {
            Some("ultracode".to_owned())
        } else {
            current.effort.clone()
        };
    }
    Some(kept)
}

/// Whether a retained process is usable and still runs background work, the
/// only reason a turn keeps its settings (`TurnRequest::keep_background_work`).
fn parked_with_background_work(adapter: &dyn AgentAdapter, process: &RetainedCodexProcess) -> bool {
    process.usable.load(Ordering::Acquire) && retained_background_tasks(adapter, process).is_some()
}

/// The turn as it was asked for, run when keeping the process's settings no
/// longer keeps any background work. It does not fall back again, so a
/// process that keeps changing cannot send a turn back and forth.
fn as_asked(request: &TurnRequest) -> TurnRequest {
    let mut asked = request.clone();
    asked.keep_background_work = false;
    asked
}

/// The background work a retained process still runs for a parked turn,
/// described for the caller; `None` when replacing it would stop nothing.
fn retained_background_tasks(
    adapter: &dyn AgentAdapter,
    process: &RetainedCodexProcess,
) -> Option<Vec<String>> {
    let inherited = process
        .handoff
        .inherited
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let state = inherited
        .as_ref()
        .filter(|state| adapter.retained_background_work(state))?;
    let summary = adapter.retained_background_summary(state);
    Some(if summary.is_empty() {
        vec!["background work".to_owned()]
    } else {
        summary
    })
}

/// Switch a claimed Claude process to new settings before its prompt is
/// written, waiting for each request's answer.
///
/// Other output that arrives meanwhile is kept, never dropped. A parked
/// process's belongs to its background work: it is parsed and buffered for
/// the turn, exactly as while parked. An idle process's (such as Claude's
/// announcement of a permission change) is added to `unsolicited`, in order
/// and also when the switch fails, for the turn to read before its own output.
async fn switch_claude_settings(
    adapter: &dyn AgentAdapter,
    provider: Provider,
    process: &RetainedCodexProcess,
    generation: u64,
    requests: Vec<serde_json::Value>,
    max_event_line_bytes: usize,
    unsolicited: &mut std::collections::VecDeque<String>,
) -> std::result::Result<(), SwitchFailure> {
    let mut pending = std::collections::BTreeSet::new();
    let mut frames = Vec::with_capacity(requests.len());
    for (index, request) in requests.into_iter().enumerate() {
        let request_id = format!("temps-agent-runtime-settings-{generation}-{index}");
        frames.push(
            serde_json::to_vec(&serde_json::json!({
                "type": "control_request",
                "request_id": request_id,
                "request": request,
            }))
            .map_err(|error| {
                SwitchFailure::unknown(format!("could not encode the request: {error}"))
            })?,
        );
        pending.insert(request_id);
    }
    let mut guard = process.io.lock().await;
    let io = guard
        .as_mut()
        .ok_or_else(|| SwitchFailure::unknown("the process is no longer running"))?;
    let late = |_| SwitchFailure::unknown("Claude did not answer in time");
    let deadline = tokio::time::Instant::now() + CLAUDE_SETTINGS_SWITCH_TIMEOUT;
    tokio::time::timeout_at(
        deadline,
        write_provider_frames(provider, Some(&mut io.stdin), &frames, "settings switch"),
    )
    .await
    .map_err(late)?
    .map_err(|error| SwitchFailure::unknown(error.to_string()))?;
    let unread = |error| SwitchFailure::unknown(format!("could not read Claude's answer: {error}"));
    while !pending.is_empty() {
        // Waiting for a frame to begin consumes nothing. One that has begun is
        // read whole, so running out of time never leaves half of it behind.
        tokio::time::timeout_at(deadline, io.reader.fill_buf())
            .await
            .map_err(late)?
            .map_err(unread)?;
        let line = tokio::time::timeout(
            CLAUDE_SETTINGS_SWITCH_TIMEOUT,
            read_bounded_retained_line(&mut io.reader, max_event_line_bytes),
        )
        .await
        .map_err(late)?
        .map_err(unread)?
        .ok_or_else(|| SwitchFailure::unknown("Claude closed its output"))?;
        let frame = serde_json::from_str::<serde_json::Value>(&line).ok();
        let answer = frame.as_ref().and_then(|frame| {
            let id = frame.pointer("/response/request_id")?.as_str()?;
            pending.take(id).map(|_| frame)
        });
        if let Some(answer) = answer {
            if answer
                .pointer("/response/subtype")
                .and_then(serde_json::Value::as_str)
                != Some("success")
            {
                let error = answer
                    .pointer("/response/error")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("no reason given");
                return Err(SwitchFailure {
                    refused: true,
                    reason: error.chars().take(200).collect(),
                });
            }
        } else if process.handoff.pending() {
            if park_frame(adapter, &process.handoff, provider, io, &line)
                .await
                .is_err()
            {
                return Err(SwitchFailure::unknown(
                    "background output could not be read",
                ));
            }
        } else {
            unsolicited.push_back(line);
            if unsolicited.len() > MAX_SWITCH_UNSOLICITED_FRAMES {
                return Err(SwitchFailure::unknown(
                    "Claude wrote more than expected while switching",
                ));
            }
        }
    }
    Ok(())
}

struct RetainedCodexProcess {
    provider: Provider,
    fingerprint: RetainedCodexFingerprint,
    /// Claude's switchable settings; `None` for other providers.
    claude_settings: Option<ClaudeProcessSettings>,
    io: AsyncMutex<Option<RetainedCodexIo>>,
    generation: AtomicU64,
    usable: AtomicBool,
    process_hint: Option<u64>,
    session_id: AsyncMutex<Option<String>>,
    permit: AsyncMutex<Option<OwnedSemaphorePermit>>,
    handoff: RetainedHandoff,
}

/// Hand-off of a live process from an active turn to the next one.
///
/// The active turn publishes whether it could yield; a requester parks a
/// reply channel and wakes it; the active turn answers and, on `true`,
/// completes while leaving its parser state behind for the next claim.
#[derive(Default)]
struct RetainedHandoff {
    ready: AtomicBool,
    /// The process has already answered a turn. A reused process is not
    /// starting up, so its silence is judged by the active limits rather than
    /// the (short) initialization deadline: it may be busy finishing work an
    /// earlier turn left behind, or running a long tool for a queued message.
    initialized: AtomicBool,
    wake: Notify,
    request: Mutex<Option<oneshot::Sender<bool>>>,
    /// Parser state of the turn that yielded, until the next turn claims it.
    inherited: Mutex<Option<AdapterState>>,
    /// Output of background work read while no turn owned the process.
    parked: Mutex<ParkedOutput>,
    /// Entry point for messages sent into the turn currently driving the
    /// process; `None` between turns.
    messages: Mutex<Option<mpsc::Sender<TurnMessage>>>,
}

/// A user message sent into a running turn, answered once it is written.
struct TurnMessage {
    external_id: Option<String>,
    control: Option<(String, bool)>,
    text: String,
    reply: oneshot::Sender<Result<crate::retained::MessageDelivery>>,
    /// Decides once whether the turn writes the message or the sender
    /// withdraws it, so a message that timed out is never written later.
    claim: Arc<AtomicU8>,
}

/// The message is still queued.
const MESSAGE_QUEUED: u8 = 0;
/// The turn has taken the message and is writing it.
const MESSAGE_TAKEN: u8 = 1;
/// The sender gave up waiting; the message must not be written.
const MESSAGE_WITHDRAWN: u8 = 2;

/// Background output read from a parked process, held for the next turn.
#[derive(Default)]
struct ParkedOutput {
    events: std::collections::VecDeque<TurnEvent>,
    dropped_events: u64,
    /// Requests refused because too many were already waiting.
    declined_interactions: u64,
    interactions: Vec<InteractionRequest>,
    /// The provider started answering background work on its own while
    /// parked ([`AgentAdapter::retained_follow_up_pending`]), so a
    /// continuation has an answer to deliver even if it already finished.
    follow_up: bool,
}

impl ParkedOutput {
    /// Buffer the events of one parked frame, oldest dropped first.
    ///
    /// `declined_request` says the frame's approval or question was refused
    /// because too many were waiting; its request event is counted for the
    /// next turn's warning instead of being presented as waiting for an
    /// answer. Request events of held interactions are never dropped, or the
    /// application could not show what the next turn is answering; at most
    /// `MAX_PARKED_INTERACTIONS` events are kept that way.
    fn buffer(&mut self, events: Vec<TurnEvent>, declined_request: bool) {
        if declined_request {
            self.declined_interactions = self.declined_interactions.saturating_add(1);
        }
        for event in events {
            if declined_request && is_interaction_request(&event) {
                continue;
            }
            // A report answers the turn that asked, which is over; the next
            // turn asks for its own if it wants one.
            if matches!(event, TurnEvent::ContextBreakdown { .. }) {
                continue;
            }
            if self.events.len() >= MAX_PARKED_EVENTS {
                if let Some(oldest) = self
                    .events
                    .iter()
                    .position(|event| !is_interaction_request(event))
                {
                    self.events.remove(oldest);
                    self.dropped_events = self.dropped_events.saturating_add(1);
                }
            }
            self.events.push_back(event);
        }
    }
}

/// Whether a parked process still has background work to wait for.
///
/// A live background task always does: the grace below only bounds how long
/// to wait for the provider's answer to work that already drained, measured
/// from the last frame, and must never retire a process whose other shells
/// (a dev server) still run.
fn parked_work_remains(
    adapter: &dyn AgentAdapter,
    state: &AdapterState,
    since_last_frame: Duration,
) -> bool {
    !adapter.retained_background_task_ids(state).is_empty()
        || (adapter.retained_background_work(state)
            && adapter
                .retained_completion_grace(state)
                .is_none_or(|grace| since_last_frame < grace))
}

/// Events buffered for the next turn while a process is parked.
const MAX_PARKED_EVENTS: usize = 1_024;
/// Approvals and questions held for the next turn while a process is parked.
const MAX_PARKED_INTERACTIONS: usize = 16;
/// Messages queued for a running turn before senders wait.
const TURN_MESSAGE_QUEUE: usize = 8;
/// Upper bound for a running turn to write a message sent into it. It is
/// only exceeded while the turn is blocked delivering events to a consumer
/// that stopped reading.
const TURN_MESSAGE_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound for an interrupted retained turn to unwind cooperatively
/// before its process is terminated instead.
const INTERRUPT_SETTLE_TIMEOUT: Duration = Duration::from_secs(3);
/// Silence that marks the end of what Claude writes for a stopped exchange.
const INTERRUPT_QUIET: Duration = Duration::from_millis(300);

impl RetainedHandoff {
    fn take_request(&self) -> Option<oneshot::Sender<bool>> {
        self.request
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// The permission mode a parked provider last reported.
    fn permission_mode(&self, adapter: &dyn AgentAdapter) -> Option<crate::PermissionMode> {
        self.inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(|state| adapter.retained_permission_mode(state))
    }

    fn take_inherited(&self) -> Option<AdapterState> {
        self.inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn take_parked(&self) -> ParkedOutput {
        std::mem::take(
            &mut *self
                .parked
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn set_messages(&self, sender: Option<mpsc::Sender<TurnMessage>>) {
        *self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = sender;
    }

    fn pending(&self) -> bool {
        self.inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    /// Answer a parked request from the active turn's read loop.
    ///
    /// Returns whether the turn must now yield. A requester that already
    /// gave up dropped its receiver, so the send fails and the turn goes on.
    fn answer(&self, adapter: &dyn AgentAdapter, state: &AdapterState) -> bool {
        let Some(reply) = self.take_request() else {
            return false;
        };
        let accepted = adapter.retained_handoff_ready(state);
        reply.send(accepted).is_ok() && accepted
    }
}

/// A completed segment must either continue or establish idle within this
/// bound. Traffic and user messages cannot extend this reconciliation phase.
const COMPLETION_SETTLEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// How a retained turn released its process.
enum RetainedTurnEnd {
    /// Reply completed, but its connection must not be reused.
    Retired(TurnResult),
    /// The turn reached its terminal frame, with the parser state to park
    /// when background work outlives it.
    Completed(TurnResult, Option<Box<AdapterState>>),
    /// The turn yielded its live process to the next turn.
    HandedOff(TurnResult, Box<AdapterState>),
    /// The turn was interrupted and its provider unwound cooperatively, so
    /// the process (and any background work it runs) is kept.
    Interrupted(Box<AdapterState>),
}

/// Upper bound for an active turn to accept or decline a hand-off. The read
/// loop answers immediately unless it is blocked on an approval or on event
/// backpressure, in which case the requester sees an ordinary busy runtime.
const HANDOFF_DECISION_TIMEOUT: Duration = Duration::from_secs(2);

/// A provider's stdin that never leaves a frame half written.
///
/// An optional frame ([`AdapterOutput::optional_writes`]) is offered once and
/// dropped if the writer has no room, but a writer can accept only a prefix of
/// it. The unsent remainder is kept here and goes out before any later write,
/// required or optional, so the next frame is never glued onto a fragment.
struct FrameWriter {
    inner: crate::TransportWriter,
    /// Unsent remainder of an optional frame the writer accepted in part.
    tail: Vec<u8>,
}

impl FrameWriter {
    fn new(inner: crate::TransportWriter) -> Self {
        Self {
            inner,
            tail: Vec::new(),
        }
    }

    /// Send what an earlier partial frame left behind.
    fn poll_drain(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::pin::Pin;
        use std::task::Poll;
        use tokio::io::AsyncWrite;
        while !self.tail.is_empty() {
            let written = match Pin::new(&mut self.inner).poll_write(cx, &self.tail) {
                Poll::Ready(Ok(written)) => written,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            };
            if written == 0 {
                return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
            }
            self.tail.drain(..written);
        }
        Poll::Ready(Ok(()))
    }

    /// Offer one whole newline-terminated frame without waiting. Returns
    /// whether the writer can take another one.
    fn offer(&mut self, cx: &mut std::task::Context<'_>, frame: &[u8]) -> bool {
        use std::pin::Pin;
        use std::task::Poll;
        use tokio::io::AsyncWrite;
        if !matches!(self.poll_drain(cx), Poll::Ready(Ok(()))) {
            return false;
        }
        match Pin::new(&mut self.inner).poll_write(cx, frame) {
            Poll::Ready(Ok(written)) if written == frame.len() => {
                // A buffering writer holds the bytes until a flush. One that
                // cannot flush yet keeps them for the next write to push out.
                let _ = Pin::new(&mut self.inner).poll_flush(cx);
                true
            }
            Poll::Ready(Ok(written)) if written > 0 => {
                self.tail.extend_from_slice(&frame[written..]);
                false
            }
            Poll::Pending | Poll::Ready(_) => false,
        }
    }
}

impl tokio::io::AsyncWrite for FrameWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if let std::task::Poll::Ready(Err(error)) = this.poll_drain(cx) {
            return std::task::Poll::Ready(Err(error));
        }
        if !this.tail.is_empty() {
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut this.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if let std::task::Poll::Ready(Err(error)) = this.poll_drain(cx) {
            return std::task::Poll::Ready(Err(error));
        }
        if !this.tail.is_empty() {
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if let std::task::Poll::Ready(Err(error)) = this.poll_drain(cx) {
            return std::task::Poll::Ready(Err(error));
        }
        if !this.tail.is_empty() {
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

struct RetainedCodexIo {
    process: crate::TransportProcess,
    stdin: FrameWriter,
    reader: BufReader<crate::TransportReader>,
    stderr_task: Option<crate::process::StderrCapture>,
    // Lifetime-scoped: continuations can omit or rotate their environment.
    launch_secrets: Vec<crate::SecretString>,
    launch_environment_cleared: bool,
    stdout_task: Option<tokio::task::JoinHandle<std::io::Result<String>>>,
}

async fn read_bounded_retained_line(
    reader: &mut BufReader<crate::TransportReader>,
    limit: usize,
) -> std::io::Result<Option<String>> {
    match read_provider_frame(reader, limit, |_| false).await? {
        None => Ok(None),
        Some(ProviderFrame::Line(line)) => Ok(Some(line)),
        Some(ProviderFrame::Oversized { .. } | ProviderFrame::Rejected) => {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "provider event line exceeded configured limit",
            ))
        }
    }
}

/// Bytes kept from each end of an oversized frame.
const OVERSIZED_FRAME_EDGE_BYTES: usize = 512;

/// One newline-delimited provider frame read within the event-line limit.
#[derive(Debug, PartialEq, Eq)]
enum ProviderFrame {
    /// A complete frame without its line terminator.
    Line(String),
    /// A frame longer than the limit that the adapter accepted. Only its
    /// first and last [`OVERSIZED_FRAME_EDGE_BYTES`] bytes were kept; the
    /// rest was consumed without being buffered.
    Oversized { prefix: String, suffix: String },
    /// A frame longer than the limit that the adapter declined. Reading
    /// stopped there, so the stream is no longer aligned on a frame.
    Rejected,
}

/// Read one frame, bounding memory by `limit` even when the frame is larger.
///
/// When a frame grows past `limit`, `accept_oversized` decides from its first
/// bytes whether to read on. A declined frame is reported at once; an
/// accepted one is consumed through its terminating newline, so the stream
/// stays aligned on the next frame.
async fn read_provider_frame<R, F>(
    reader: &mut R,
    limit: usize,
    accept_oversized: F,
) -> std::io::Result<Option<ProviderFrame>>
where
    R: tokio::io::AsyncBufRead + Unpin,
    F: Fn(&str) -> bool,
{
    let mut bytes = Vec::new();
    // Once the frame is known to be oversized: its prefix, and a window over
    // the last bytes read.
    let mut oversized: Option<(String, Vec<u8>)> = None;
    let mut read_any = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if !read_any {
                return Ok(None);
            }
            break;
        }
        read_any = true;
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |position| position + 1);
        let chunk = &available[..take];
        if let Some((_, tail)) = oversized.as_mut() {
            keep_frame_tail(tail, chunk);
        } else if bytes.len().saturating_add(take)
            > limit.saturating_add(2).max(OVERSIZED_FRAME_EDGE_BYTES - 1)
        {
            // Past room for a `\r\n` terminator, the frame exceeds `limit`
            // however it ends. Under a limit smaller than the prefix, the
            // decision waits for the whole prefix or the end of the frame.
            bytes.extend_from_slice(chunk);
            let prefix = frame_prefix(&bytes);
            if !accept_oversized(&prefix) {
                // A closed stderr must not turn a rejected frame into a panic.
                let _ = std::io::Write::write_fmt(
                    &mut std::io::stderr(),
                    format_args!(
                        "agent-runtime: protocol frame rejected: limit_bytes={limit}, observed_at_least_bytes={}; payload omitted\n",
                        bytes.len()
                    ),
                );
                return Ok(Some(ProviderFrame::Rejected));
            }
            let mut tail = Vec::new();
            keep_frame_tail(&mut tail, &bytes);
            bytes = Vec::new();
            oversized = Some((prefix, tail));
        } else {
            bytes.extend_from_slice(chunk);
        }
        reader.consume(take);
        if newline.is_some() {
            break;
        }
    }
    if let Some((prefix, tail)) = oversized {
        return Ok(Some(ProviderFrame::Oversized {
            prefix,
            suffix: frame_suffix(tail),
        }));
    }
    strip_frame_terminator(&mut bytes);
    // A frame up to two bytes over can only be judged once its terminator is
    // known.
    if bytes.len() > limit {
        let prefix = frame_prefix(&bytes);
        if !accept_oversized(&prefix) {
            return Ok(Some(ProviderFrame::Rejected));
        }
        return Ok(Some(ProviderFrame::Oversized {
            prefix,
            suffix: frame_suffix(bytes),
        }));
    }
    String::from_utf8(bytes)
        .map(|line| Some(ProviderFrame::Line(line)))
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))
}

fn frame_prefix(bytes: &[u8]) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(OVERSIZED_FRAME_EDGE_BYTES)]).into_owned()
}

/// Slide `tail` over `chunk`, keeping enough to strip a `\r\n` terminator
/// and still hold [`OVERSIZED_FRAME_EDGE_BYTES`].
fn keep_frame_tail(tail: &mut Vec<u8>, chunk: &[u8]) {
    let keep = OVERSIZED_FRAME_EDGE_BYTES + 2;
    tail.extend_from_slice(&chunk[chunk.len().saturating_sub(keep)..]);
    if tail.len() > keep {
        tail.drain(..tail.len() - keep);
    }
}

fn frame_suffix(mut tail: Vec<u8>) -> String {
    strip_frame_terminator(&mut tail);
    let start = tail.len().saturating_sub(OVERSIZED_FRAME_EDGE_BYTES);
    String::from_utf8_lossy(&tail[start..]).into_owned()
}

fn strip_frame_terminator(bytes: &mut Vec<u8>) {
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
}

impl RetainedCodexProcess {
    /// Claim the process for a new turn.
    ///
    /// Idle retirement decides under the same I/O lock, so a process is never
    /// both claimed by a turn and retired by its idle supervisor. `None` means
    /// the process was already retired and must be replaced.
    async fn claim(&self) -> Option<u64> {
        let io = self.io.lock().await;
        (io.is_some() && self.usable.load(Ordering::Acquire))
            .then(|| self.generation.fetch_add(1, Ordering::AcqRel) + 1)
    }

    /// Whether this process is parked with the provider's own answer to
    /// background work, started or already finished, for a continuation.
    fn continuation_ready(&self, adapter: &dyn AgentAdapter) -> bool {
        let answered_while_parked = self
            .handoff
            .parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .follow_up;
        self.handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(|state| answered_while_parked || adapter.retained_follow_up_pending(state))
    }

    /// Take the background tasks this process still runs while parked, as
    /// `adapter` tracks them, to announce that they ended with it. Empty
    /// unless it is parked with background work, or once taken: only the one
    /// that ends the process announces them.
    fn take_parked_task_ids(&self, adapter: &dyn AgentAdapter) -> Vec<String> {
        self.handoff
            .take_inherited()
            .map(|state| adapter.retained_background_task_ids(&state))
            .unwrap_or_default()
    }

    /// Mark the process unusable unless a turn claimed it after `generation`.
    ///
    /// Returns whether the caller now owns terminating it.
    async fn retire_if_unclaimed(&self, generation: u64) -> bool {
        let io = self.io.lock().await;
        if io.is_none() || self.generation.load(Ordering::Acquire) != generation {
            return false;
        }
        self.usable.store(false, Ordering::Release);
        true
    }

    /// [`Self::retire_if_unclaimed`] for a parked process, taking the tasks
    /// it still runs ([`Self::take_parked_task_ids`]) when the caller now owns
    /// terminating it.
    async fn retire_parked_if_unclaimed(
        &self,
        generation: u64,
        adapter: &dyn AgentAdapter,
    ) -> Option<Vec<String>> {
        let io = self.io.lock().await;
        self.retire_parked(io.as_ref(), generation, adapter)
    }

    /// [`Self::retire_parked_if_unclaimed`] for a caller already holding
    /// the process's I/O, `io`.
    fn retire_parked(
        &self,
        io: Option<&RetainedCodexIo>,
        generation: u64,
        adapter: &dyn AgentAdapter,
    ) -> Option<Vec<String>> {
        if io.is_none() || self.generation.load(Ordering::Acquire) != generation {
            return None;
        }
        self.usable.store(false, Ordering::Release);
        // Under the I/O lock, so a turn replacing the process meanwhile
        // terminates it only after this, and finds no tasks to announce.
        Some(self.take_parked_task_ids(adapter))
    }

    async fn terminate(&self) -> Result<()> {
        self.usable.store(false, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
        let mut owned_io = self.io.lock().await;
        if let Some(io) = owned_io.as_mut() {
            if let Some(stderr) = &io.stderr_task {
                stderr.abort();
            }
            if let Some(stdout_task) = io.stdout_task.take() {
                stdout_task.abort();
            }
            io.process
                .terminate()
                .await
                .map_err(|source| RuntimeError::Transport {
                    provider: Provider::Codex,
                    source,
                })?;
            // Do not take the transport before the awaited acknowledgement:
            // a cancelled future must leave it available to the next retry.
            owned_io.take();
        }
        Ok(())
    }
}

struct RetainedTurnCleanup {
    armed: bool,
    supervisor: CodexProcessSupervisor,
    runtime_id: crate::lifecycle::RuntimeId,
    process: Arc<RetainedCodexProcess>,
}

impl RetainedTurnCleanup {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for RetainedTurnCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.process.usable.store(false, Ordering::Release);
        let supervisor = self.supervisor.clone();
        let runtime_id = self.runtime_id.clone();
        let process = Arc::clone(&self.process);
        tokio::spawn(async move {
            supervisor.remove_if_same(&runtime_id, &process).await;
            let _ = process.terminate().await;
        });
    }
}

/// How long an idle retained process holds its I/O lock waiting for a frame
/// to begin, so a claiming turn is never blocked for longer.
const IDLE_FRAME_WAIT: Duration = Duration::from_millis(25);
/// Upper bound for reading the rest of a frame once it has begun.
const IDLE_FRAME_COMPLETION: Duration = Duration::from_secs(5);
/// The longest one provider frame may take to arrive while its bytes keep
/// coming. Arriving bytes extend the inactivity deadline, never past this.
const FRAME_ARRIVAL_LIMIT: Duration = Duration::from_secs(120);

/// Records when bytes were last available from the wrapped reader, so a
/// deadline can tell a large frame still streaming in from a silent provider.
struct ArrivalReader<'a, R> {
    inner: &'a mut R,
    arrivals: &'a FrameArrivals,
}

/// When bytes of one frame last arrived, as an offset from when the read began.
/// An atomic, because the turn future holding it must be `Send`.
struct FrameArrivals {
    started: tokio::time::Instant,
    last_offset_nanos: AtomicU64,
}

impl FrameArrivals {
    fn new() -> Self {
        Self {
            started: tokio::time::Instant::now(),
            last_offset_nanos: AtomicU64::new(u64::MAX),
        }
    }

    fn record(&self) {
        let offset = tokio::time::Instant::now().saturating_duration_since(self.started);
        let nanos = u64::try_from(offset.as_nanos()).unwrap_or(u64::MAX - 1);
        self.last_offset_nanos
            .store(nanos.min(u64::MAX - 1), Ordering::Relaxed);
    }

    fn last_bytes(&self) -> Option<tokio::time::Instant> {
        match self.last_offset_nanos.load(Ordering::Relaxed) {
            u64::MAX => None,
            nanos => Some(self.started + Duration::from_nanos(nanos)),
        }
    }
}

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for ArrivalReader<'_, R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let poll = std::pin::Pin::new(&mut *this.inner).poll_read(cx, buf);
        if matches!(poll, std::task::Poll::Ready(Ok(()))) && buf.filled().len() > before {
            this.arrivals.record();
        }
        poll
    }
}

impl<R: tokio::io::AsyncBufRead + Unpin> tokio::io::AsyncBufRead for ArrivalReader<'_, R> {
    fn poll_fill_buf(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<&[u8]>> {
        let this = self.get_mut();
        let poll = std::pin::Pin::new(&mut *this.inner).poll_fill_buf(cx);
        if let std::task::Poll::Ready(Ok(bytes)) = &poll {
            if !bytes.is_empty() {
                this.arrivals.record();
            }
        }
        poll
    }

    fn consume(self: std::pin::Pin<&mut Self>, amount: usize) {
        std::pin::Pin::new(&mut *self.get_mut().inner).consume(amount);
    }
}

/// Options a host sets for itself, which the adapter validates: they are not
/// choices a user makes, so no control group advertises them.
///
/// - Claude `permission_ask_tools`: the tools that ask the host before running.
/// - Claude `context_breakdown`: report what fills the context window.
fn host_owned_option(provider: Provider, key: &str, value: &str) -> bool {
    provider == Provider::Claude
        && match key {
            "permission_ask_tools" => true,
            "context_breakdown" => matches!(value, "true" | "false"),
            _ => false,
        }
}

/// The harness options that decide whether a retained process is reused, left
/// without those the process applies in place: a Claude process switches Fast
/// mode and permission mode live, and an ACP session applies a changed `config`
/// through `configure_session` when the next turn takes it over. Keeping them
/// would replace (or refuse to replace, with background work) a process that
/// could have taken the change.
fn retained_fingerprint_options(
    provider: Provider,
    options: &std::collections::BTreeMap<String, String>,
    claude_live: bool,
) -> std::collections::BTreeMap<String, String> {
    let mut options = options.clone();
    if claude_live {
        options.remove("permission_mode");
        options.remove("fast_mode");
    }
    // Asks for one turn's report; the process is the same either way.
    if provider == Provider::Claude {
        options.remove("context_breakdown");
    }
    if provider == Provider::Acp {
        options.remove("config");
    }
    options
}

/// Whether provider output is progress on the turn, restarting its inactivity
/// deadline and the quiet timeout for held background work.
///
/// A [`TurnEvent::ToolProgress`] heartbeat alone is not: it says the harness is
/// alive, not that the tool is getting anywhere, and Claude Code sends one every
/// 30 seconds for as long as a tool runs. Counting it would let a tool that
/// never returns hold the turn, its concurrency permit and its process open
/// past `active_inactivity_timeout`. The heartbeat is still delivered to the
/// application, which can use it to tell a slow command from a stalled harness.
fn counts_as_semantic_activity(output: &AdapterOutput) -> bool {
    output
        .events
        .iter()
        .any(|event| !matches!(event, TurnEvent::ToolProgress { .. }))
        || !output.writes.is_empty()
        || output.interaction.is_some()
        || output.terminal
        || output.turn_submitted
}

/// The inactivity deadline for a frame whose bytes are still arriving: the
/// last arrival plus `inactivity`, bounded by [`FRAME_ARRIVAL_LIMIT`] from the
/// start of the read. `None` when arrivals do not move `current` later.
fn frame_deadline_after_arrivals(
    current: tokio::time::Instant,
    last_bytes: Option<tokio::time::Instant>,
    inactivity: Duration,
    started: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    let refreshed = (last_bytes? + inactivity).min(started + FRAME_ARRIVAL_LIMIT.max(inactivity));
    (refreshed > current).then_some(refreshed)
}
/// Upper bound for an answer to [`AgentAdapter::retained_keepalive_probe`].
const KEEPALIVE_RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Read one frame from an idle retained process without splitting it.
///
/// Returns `None` when no frame began within [`IDLE_FRAME_WAIT`]. Waiting on
/// `fill_buf` consumes nothing, so giving up leaves the stream at a frame
/// boundary for the next turn; a frame that has begun is read to completion.
async fn read_idle_retained_line(
    reader: &mut BufReader<crate::TransportReader>,
    limit: usize,
) -> Option<std::io::Result<Option<String>>> {
    read_retained_line_within(reader, limit, IDLE_FRAME_WAIT).await
}

/// Like [`read_idle_retained_line`], waiting up to `wait` for a frame to begin.
async fn read_retained_line_within(
    reader: &mut BufReader<crate::TransportReader>,
    limit: usize,
    wait: Duration,
) -> Option<std::io::Result<Option<String>>> {
    match tokio::time::timeout(wait, tokio::io::AsyncBufReadExt::fill_buf(reader)).await {
        Err(_) => None,
        Ok(Err(error)) => Some(Err(error)),
        Ok(Ok(_)) => Some(
            tokio::time::timeout(
                IDLE_FRAME_COMPLETION,
                read_bounded_retained_line(reader, limit),
            )
            .await
            .unwrap_or_else(|_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "provider frame did not complete",
                ))
            }),
        ),
    }
}

/// Own a retained Claude or Codex process between turns.
///
/// Background work the process owns (a Codex background terminal running a
/// dev server) keeps emitting frames and dies with the process. Such frames
/// are dropped, and when the idle timeout elapses the adapter is asked
/// whether that work is still live before the process is terminated. Frames
/// that cannot be assigned to a turn retire the process. A turn that claims
/// the process bumps its generation, which ends this task.
#[allow(clippy::too_many_arguments)]
async fn supervise_idle_retained_process(
    adapter: Arc<dyn AgentAdapter>,
    supervisor: CodexProcessSupervisor,
    runtime_id: crate::lifecycle::RuntimeId,
    retained: Arc<RetainedCodexProcess>,
    generation: u64,
    provider: Provider,
    idle_timeout: Duration,
    max_event_line_bytes: usize,
) {
    let current = |retained: &RetainedCodexProcess| {
        retained.generation.load(Ordering::Acquire) == generation
            && retained.usable.load(Ordering::Acquire)
    };
    let mut expires_at = tokio::time::Instant::now() + idle_timeout;
    let mut probe_deadline: Option<tokio::time::Instant> = None;
    loop {
        if !current(&retained) {
            return;
        }
        let now = tokio::time::Instant::now();
        // Checked on every iteration: a terminal that keeps logging must not
        // hold the process open while its probe goes unanswered.
        if probe_deadline.is_some_and(|deadline| now >= deadline) {
            break;
        }
        let probe = if probe_deadline.is_none() && now >= expires_at {
            let session_id = retained.session_id.lock().await.clone();
            match session_id
                .as_deref()
                .and_then(|session_id| adapter.retained_keepalive_probe(session_id))
            {
                Some(probe) => Some(probe),
                None => break,
            }
        } else {
            None
        };
        let observed = {
            let mut io = retained.io.lock().await;
            if !current(&retained) {
                return;
            }
            let Some(io) = io.as_mut() else { return };
            if let Some(probe) = probe {
                if write_provider_frames(provider, Some(&mut io.stdin), &[probe], "keepalive")
                    .await
                    .is_err()
                {
                    break;
                }
                probe_deadline = Some(now + KEEPALIVE_RESPONSE_TIMEOUT);
            }
            let read = read_idle_retained_line(&mut io.reader, max_event_line_bytes).await;
            // A frame is handled under the I/O lock that read it: a turn claims
            // the process through the same lock, so it cannot take the inherited
            // state or change the generation between the read and what it says
            // about the process, and the reply goes to the process it came from.
            if let Some(Ok(Some(line))) = &read {
                if matches!(adapter.classify_idle_frame(line), IdleFrame::Background) {
                    {
                        let mut inherited = retained
                            .handoff
                            .inherited
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if let Some(state) = inherited.as_mut() {
                            adapter.observe_idle_frame(line, state);
                        }
                    }
                    // Work an earlier turn left pending can still answer; the
                    // adapter may need to clean up what it opened.
                    let replies = adapter.idle_frame_writes(line);
                    if !replies.is_empty() {
                        write_optional_frames(Some(&mut io.stdin), &replies).await;
                    }
                }
            }
            read
        };
        match observed {
            None => {}
            Some(Ok(Some(line))) => match adapter.classify_idle_frame(&line) {
                // Handled above, under the lock that read it.
                IdleFrame::Background => {}
                IdleFrame::KeepaliveResult { active: true } => {
                    probe_deadline = None;
                    expires_at = tokio::time::Instant::now() + idle_timeout;
                }
                IdleFrame::KeepaliveResult { active: false } | IdleFrame::Unexpected => break,
            },
            Some(Ok(None) | Err(_)) => break,
        }
    }
    if retained.retire_if_unclaimed(generation).await {
        supervisor.remove_if_same(&runtime_id, &retained).await;
        let _ = retained.terminate().await;
    }
}

/// Write a message sent into the running turn and report the outcome.
///
/// Only a failed write ends the turn; a message the adapter cannot encode is
/// refused without disturbing it.
async fn deliver_turn_message(
    adapter: &dyn AgentAdapter,
    provider: Provider,
    stdin: &mut FrameWriter,
    state: &mut AdapterState,
    message: TurnMessage,
) -> Result<()> {
    use crate::retained::MessageDelivery;
    if message
        .claim
        .compare_exchange(
            MESSAGE_QUEUED,
            MESSAGE_TAKEN,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_err()
    {
        // Withdrawn by a sender that stopped waiting.
        return Ok(());
    }
    let encoded = match &message.control {
        Some((id, background)) => adapter.encode_input_control(id, *background, state),
        None => {
            adapter.encode_identified_input(message.external_id.as_deref(), &message.text, state)
        }
    };
    let frame = match encoded {
        Ok(Some(frame)) => frame,
        Ok(None) => {
            let _ = message.reply.send(Ok(MessageDelivery::Unsupported));
            return Ok(());
        }
        Err(error) => {
            let _ = message.reply.send(Err(error));
            return Ok(());
        }
    };
    match write_provider_frames(provider, Some(stdin), &[frame], "user message").await {
        Ok(()) => {
            let _ = message.reply.send(Ok(MessageDelivery::Delivered));
            Ok(())
        }
        Err(error) => {
            let _ = message.reply.send(Err(RuntimeError::Protocol {
                provider,
                message: format!("the message could not be written: {error}"),
            }));
            Err(error)
        }
    }
}

/// Wait for `future` while still delivering messages sent into the turn.
///
/// Returns `None` if the turn is cancelled first.
async fn serve_messages_until<T>(
    adapter: &dyn AgentAdapter,
    provider: Provider,
    io: &mut RetainedCodexIo,
    state: &mut AdapterState,
    messages: &mut mpsc::Receiver<TurnMessage>,
    cancellation: &tokio_util::sync::CancellationToken,
    future: impl std::future::Future<Output = T>,
) -> Result<Option<T>> {
    tokio::pin!(future);
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(None),
            value = &mut future => return Ok(Some(value)),
            Some(message) = messages.recv() => {
                deliver_turn_message(adapter, provider, &mut io.stdin, state, message).await?;
            }
        }
    }
}

/// Parse one frame of an exchange being stopped: emit its events and refuse
/// any approval or question, which the stopped turn can no longer answer.
///
/// Returns `false` when the process can no longer be trusted.
async fn apply_interrupted_frame(
    adapter: &dyn AgentAdapter,
    provider: Provider,
    events: &dyn EventSink,
    io: &mut RetainedCodexIo,
    state: &mut AdapterState,
    line: &str,
) -> bool {
    let Ok(output) = adapter.parse_line(line, state) else {
        return false;
    };
    for event in output.events {
        if events.emit(event).await.is_err() {
            return false;
        }
    }
    let mut writes = output.writes;
    if let Some(interaction) = output.interaction {
        match decline_interaction(adapter, interaction, "The turn was interrupted") {
            Ok(response) => writes.extend(response),
            Err(_) => return false,
        }
    }
    if write_provider_frames(provider, Some(&mut io.stdin), &writes, "interrupt write")
        .await
        .is_err()
    {
        return false;
    }
    write_optional_frames(Some(&mut io.stdin), &output.optional_writes).await;
    true
}

/// Encode a refusal for an approval or question no one can answer.
fn decline_interaction(
    adapter: &dyn AgentAdapter,
    interaction: InteractionRequest,
    reason: &str,
) -> Result<Option<Vec<u8>>> {
    match interaction {
        InteractionRequest::Approval { request, original } => adapter.approval_response(
            &request,
            &original,
            crate::ApprovalDecision::Deny {
                reason: Some(reason.to_string()),
            },
        ),
        InteractionRequest::Question { request, original } => {
            adapter.question_response(&request, &original, None)
        }
    }
}

/// Own a retained process whose background work outlives the turn that
/// started it, until the next turn claims it.
///
/// Every frame is parsed with the parser state the turn left behind, so task
/// tracking stays current, and its events are buffered (bounded, oldest
/// dropped first) for the next turn. Approvals and questions are held for
/// that turn's handler. The process is retired once its background work has
/// finished and no turn claimed it for `idle_timeout`, or when its output
/// cannot be parsed. A claiming turn bumps the generation, which ends this
/// task; it holds the I/O lock while handling a frame, so a claim never
/// observes a half-buffered frame.
#[allow(clippy::too_many_arguments)]
async fn supervise_parked_retained_process(
    adapter: Arc<dyn AgentAdapter>,
    supervisor: CodexProcessSupervisor,
    runtime_id: crate::lifecycle::RuntimeId,
    retained: Arc<RetainedCodexProcess>,
    generation: u64,
    provider: Provider,
    idle_timeout: Duration,
    max_event_line_bytes: usize,
) {
    let current = |retained: &RetainedCodexProcess| {
        retained.generation.load(Ordering::Acquire) == generation
            && retained.usable.load(Ordering::Acquire)
    };
    let mut idle_since: Option<tokio::time::Instant> = None;
    let mut last_frame = tokio::time::Instant::now();
    let mut announced = false;
    // Why the process failed, with the tasks it took along, when it did;
    // `None` once its work is done.
    let failure = loop {
        let read = {
            let mut guard = retained.io.lock().await;
            if !current(&retained) {
                return;
            }
            let Some(io) = guard.as_mut() else { return };
            let read = match read_idle_retained_line(&mut io.reader, max_event_line_bytes).await {
                None => Ok(()),
                Some(Ok(Some(line))) => {
                    last_frame = tokio::time::Instant::now();
                    park_frame(adapter.as_ref(), &retained.handoff, provider, io, &line).await
                }
                Some(Ok(None)) => Err(ParkedProcessEndReason::Exited),
                Some(Err(error)) => Err(match error.kind() {
                    // An oversized or never-completed frame.
                    std::io::ErrorKind::InvalidData | std::io::ErrorKind::TimedOut => {
                        ParkedProcessEndReason::UnreadableOutput
                    }
                    _ => ParkedProcessEndReason::Exited,
                }),
            };
            // Retired before its I/O is let go: a turn waiting to claim the
            // failed process starts a new one instead of inheriting its tasks.
            read.map_err(|reason| {
                let task_ids = retained.retire_parked(guard.as_ref(), generation, adapter.as_ref());
                (reason, task_ids)
            })
        };
        if let Err(failed) = read {
            break Some(failed);
        }
        if !announced
            && retained
                .handoff
                .parked
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .follow_up
        {
            announced = true;
            // No subscriber is fine: the next turn delivers the answer.
            let _ = supervisor.inner.follow_ups.send(runtime_id.clone());
        }
        let background = retained
            .handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(|state| {
                parked_work_remains(adapter.as_ref(), state, last_frame.elapsed())
            });
        if background {
            idle_since = None;
        } else if idle_since
            .get_or_insert_with(tokio::time::Instant::now)
            .elapsed()
            >= idle_timeout
        {
            break None;
        }
    };
    // Output nobody claimed is dropped with the process; the provider's own
    // session transcript still records the conversation.
    let stopped = match failure {
        Some((reason, Some(task_ids))) => Some((reason, task_ids)),
        Some((_, None)) => return,
        None => {
            if retained
                .retire_parked_if_unclaimed(generation, adapter.as_ref())
                .await
                .is_none()
            {
                return;
            }
            None
        }
    };
    supervisor.remove_if_same(&runtime_id, &retained).await;
    let _ = retained.terminate().await;
    // The tasks the process was still running end with it, and nothing else
    // will ever report that.
    if let Some((reason, task_ids)) = stopped {
        supervisor.announce_parked_end(&runtime_id, task_ids, reason);
    }
}

/// Parse and buffer one frame read from a parked process.
///
/// Returns why the process must be retired, when it must.
async fn park_frame(
    adapter: &dyn AgentAdapter,
    handoff: &RetainedHandoff,
    provider: Provider,
    io: &mut RetainedCodexIo,
    line: &str,
) -> std::result::Result<(), ParkedProcessEndReason> {
    let (output, follow_up) = {
        let mut inherited = handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = inherited.as_mut() else {
            return Err(ParkedProcessEndReason::UnreadableOutput);
        };
        match adapter.parse_line(line, state) {
            Ok(output) => (output, adapter.retained_follow_up_pending(state)),
            Err(_) => return Err(ParkedProcessEndReason::UnreadableOutput),
        }
    };
    let mut writes = output.writes;
    {
        let mut parked = handoff
            .parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        parked.follow_up |= follow_up;
        let mut declined = false;
        if let Some(interaction) = output.interaction {
            if parked.interactions.len() < MAX_PARKED_INTERACTIONS {
                parked.interactions.push(interaction);
            } else {
                match decline_interaction(
                    adapter,
                    interaction,
                    "Too many requests are waiting for the next turn",
                ) {
                    Ok(response) => writes.extend(response),
                    Err(_) => return Err(ParkedProcessEndReason::UnreadableOutput),
                }
                declined = true;
            }
        }
        parked.buffer(output.events, declined);
    }
    if write_provider_frames(provider, Some(&mut io.stdin), &writes, "parked write")
        .await
        .is_err()
    {
        return Err(ParkedProcessEndReason::Exited);
    }
    write_optional_frames(Some(&mut io.stdin), &output.optional_writes).await;
    Ok(())
}

/// Whether `event` announces an approval or question awaiting an answer.
fn is_interaction_request(event: &TurnEvent) -> bool {
    matches!(
        event,
        TurnEvent::ApprovalRequested(_)
            | TurnEvent::PlanApprovalRequested(_)
            | TurnEvent::QuestionRequested(_)
    )
}

/// Write newline-terminated provider frames to an interactive stdin.
async fn write_provider_frames(
    provider: Provider,
    stdin: Option<&mut FrameWriter>,
    frames: &[Vec<u8>],
    stream: &'static str,
) -> Result<()> {
    if frames.is_empty() {
        return Ok(());
    }
    let writer = stdin.ok_or_else(|| RuntimeError::Protocol {
        provider,
        message: format!("adapter produced a {stream} without interactive stdin"),
    })?;
    for frame in frames {
        for bytes in [frame.as_slice(), b"\n".as_slice()] {
            writer
                .write_all(bytes)
                .await
                .map_err(|source| RuntimeError::ProcessIo {
                    provider,
                    stream,
                    source,
                })?;
        }
    }
    writer
        .flush()
        .await
        .map_err(|source| RuntimeError::ProcessIo {
            provider,
            stream,
            source,
        })
}

/// Required completion writes share the read-side deadline and cancellation.
async fn write_completion_frames(
    provider: Provider,
    stdin: Option<&mut FrameWriter>,
    frames: &[Vec<u8>],
    deadline: Option<tokio::time::Instant>,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    if frames.is_empty() {
        return Ok(());
    }
    let write = write_provider_frames(provider, stdin, frames, "provider write");
    let Some(deadline) = deadline else {
        return write.await;
    };
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(RuntimeError::Cancelled { provider }),
        _ = tokio::time::sleep_until(deadline) => Err(RuntimeError::Timeout {
            provider, seconds: COMPLETION_SETTLEMENT_TIMEOUT.as_secs(),
        }),
        result = write => result,
    }
}

/// Deliver an adapter-encoded interrupt, giving up after
/// [`INTERRUPT_WRITE_TIMEOUT`].
///
/// A provider busy inside a tool may stop reading its stdin; an unbounded
/// write would then hold cancellation (and the process-tree cleanup that
/// follows it) until the tool ended on its own. Returns whether the frame was
/// written. After a timeout the writer may hold a partial frame, so callers
/// stop using it and terminate the provider.
async fn write_interrupt_frame(
    provider: Provider,
    stdin: Option<&mut FrameWriter>,
    frame: &[u8],
) -> bool {
    matches!(
        tokio::time::timeout(
            INTERRUPT_WRITE_TIMEOUT,
            write_provider_frames(provider, stdin, &[frame.to_vec()], "interrupt"),
        )
        .await,
        Ok(Ok(()))
    )
}

/// Write [`AdapterOutput::optional_writes`] without ever waiting for them.
///
/// Each frame is offered to the writer exactly once. If it accepts nothing
/// right away (a full pipe, a provider that stopped reading) the frame and the
/// rest of the batch are dropped; a closed or failing writer is ignored. A
/// frame the writer accepted only in part keeps its remainder in the
/// [`FrameWriter`], which sends it before anything else, so the stream stays
/// framed. These writes therefore cannot delay a turn, and nothing here can
/// turn a completed turn into an error.
async fn write_optional_frames(stdin: Option<&mut FrameWriter>, frames: &[Vec<u8>]) {
    let Some(writer) = stdin else { return };
    for frame in frames {
        let mut bytes = Vec::with_capacity(frame.len() + 1);
        bytes.extend_from_slice(frame);
        bytes.push(b'\n');
        if !std::future::poll_fn(|cx| std::task::Poll::Ready(writer.offer(cx, &bytes))).await {
            return;
        }
    }
}

/// Close a retained turn that reached its terminal frame or quiet completion.
/// Whether this turn was a provider-native manual compaction, which has no
/// reply text by design. Adapters without native compaction (pi, Codex exec,
/// OpenCode run) send `/compact` as an ordinary prompt, so an empty reply
/// there still warns.
fn performed_native_compaction(adapter: &dyn AgentAdapter, request: &TurnRequest) -> bool {
    adapter.turn_capabilities().manual_compaction
        && crate::providers::is_manual_compaction_prompt(&request.prompt)
}

async fn finish_retained_turn(
    adapter: &dyn AgentAdapter,
    request: &TurnRequest,
    events: &dyn EventSink,
    state: &mut AdapterState,
    launch_secrets: &[crate::SecretString],
) -> Result<TurnResult> {
    let provider = request.provider;
    if let Some(failure) = state.terminal_failure.take() {
        let scrub = |value: &str| {
            crate::diagnostic_scrub::scrub(
                value,
                launch_secrets
                    .iter()
                    .chain(diagnostic_environment_values(&request.environment))
                    .map(crate::SecretString::expose),
            )
        };
        return Err(RuntimeError::ProcessFailed {
            provider,
            kind: failure.kind,
            exit_code: None,
            stderr: scrub(&failure.diagnostic),
            provider_code: failure.provider_code.as_deref().map(scrub),
            delivery: failure.delivery,
        });
    }
    if state.result.text.is_empty() && !performed_native_compaction(adapter, request) {
        events
            .emit(TurnEvent::Warning {
                message: format!("{provider} completed without a text response"),
            })
            .await?;
    }
    let result = std::mem::take(&mut state.result);
    state.result.session_id.clone_from(&result.session_id);
    Ok(result)
}

/// End a retained turn at its terminal frame. Background work the provider
/// lets outlive the turn (Claude's background shells) keeps the process
/// parked with the parser state, which a continuation or the next turn
/// picks up; otherwise the process waits idle for the next turn.
/// What a turn tells its viewers when it stops waiting for background work
/// that reported nothing for `quiet`.
fn held_work_warning(quiet: Duration, work: &[String]) -> String {
    let minutes = quiet.as_secs().div_ceil(60).max(1);
    let waited = if quiet.as_secs() < 60 {
        format!("{} seconds", quiet.as_secs())
    } else {
        format!("{minutes} minute{}", if minutes == 1 { "" } else { "s" })
    };
    let names = if work.is_empty() {
        "background work".to_owned()
    } else {
        work.join("; ")
    };
    format!(
        "Stopped waiting for {names}: it reported nothing for {waited}. It may still be running; \
         its result is delivered as a follow-up if it finishes."
    )
}

async fn complete_retained_turn(
    adapter: &dyn AgentAdapter,
    request: &TurnRequest,
    events: &dyn EventSink,
    mut state: AdapterState,
    launch_secrets: &[crate::SecretString],
) -> Result<RetainedTurnEnd> {
    let result = finish_retained_turn(adapter, request, events, &mut state, launch_secrets).await?;
    let keep_state = adapter.retained_background_work(&state) || request.provider == Provider::Acp;
    if request.provider == Provider::Acp {
        state.result = TurnResult::default();
    }
    let carried = keep_state.then(|| Box::new(state));
    Ok(RetainedTurnEnd::Completed(result, carried))
}

/// Stop a running provider, preferring its own cooperative interrupt.
///
/// An adapter that encodes an interrupt gets a bounded moment to unwind its
/// tool processes and persist session state; the turn is cancelled either way.
async fn cancel_running_process(
    provider: Provider,
    adapter: &dyn AgentAdapter,
    state: &AdapterState,
    stdin: &mut Option<FrameWriter>,
    process: &mut crate::TransportProcess,
) -> RuntimeError {
    if stdin.is_some() {
        if let Some(frame) = adapter.interrupt_request(state) {
            let delivered = write_interrupt_frame(provider, stdin.as_mut(), &frame).await;
            // End-of-input lets a stdio protocol server exit on its own once
            // it has acknowledged the interrupt.
            stdin.take();
            if delivered {
                let _ = tokio::time::timeout(INTERRUPT_GRACE, process.wait()).await;
            }
        }
    }
    let _ = process.terminate().await;
    RuntimeError::Cancelled { provider }
}

const SKILL_DISCOVERY_SCRIPT: &str = r#"
provider=$1
limit=$2
marker=$(printf '\036')
emit_access() {
  scope=$1
  target=$2
  probe=$target
  depth=0
  while test ! -e "$probe" && test "$depth" -lt 4; do
    next=${probe%/*}
    test -n "$next" || next=/
    test "$next" = "$probe" && break
    probe=$next
    depth=$((depth + 1))
  done
  if test -e "$probe" && test -w "$probe"; then
    printf 'access\0%s\0%s\0%s\0' "$scope" '1' ''
  else
    printf 'access\0%s\0%s\0%s\0' "$scope" '0' 'The execution identity cannot write this provider extension location.'
  fi
}
emit_root() {
  scope=$1
  source=$2
  root=$3
  test -d "$root" || return
  for entry in "$root"/*; do
    test -f "$entry/SKILL.md" || continue
    description=$(sed -n '/^---$/,/^---$/s/^description:[[:space:]]*//p' "$entry/SKILL.md" 2>/dev/null | sed -n '1p')
    printf 'skill\0%s\0%s\0%s\0%s\0' "$scope" "$source" "$entry/SKILL.md" "$description"
  done
}
printf '%sTEMPS_AGENT_RUNTIME_EXTENSIONS\0' "$marker"
case "$provider" in
  claude)
    user_base=$HOME/.claude
    project_base=$PWD/.claude
    emit_access user "$user_base/skills"
    emit_access project "$project_base/skills"
    emit_access user_mcp "$HOME/.claude.json"
    emit_access project_mcp "$PWD/.mcp.json"
    emit_root user claude "$user_base/skills"
    ;;
  codex)
    user_base=$HOME/.agents
    project_base=$PWD/.agents
    emit_access user "$user_base/skills"
    emit_access project "$project_base/skills"
    emit_access user_mcp "$HOME/.codex/config.toml"
    emit_root user codex "$HOME/.codex/skills"
    emit_root user agents "$HOME/.agents/skills"
    ;;
  open_code)
    user_base=${XDG_CONFIG_HOME:-$HOME/.config}/opencode
    project_base=$PWD/.opencode
    emit_access user "$user_base/skills"
    emit_access project "$project_base/skills"
    emit_root user opencode "$user_base/skills"
    emit_root user claude "$HOME/.claude/skills"
    emit_root user agents "$HOME/.agents/skills"
    ;;
  pi)
    user_base=${PI_CODING_AGENT_DIR:-$HOME/.pi/agent}
    project_base=$PWD/.pi
    emit_access user "$user_base/skills"
    emit_access project "$project_base/skills"
    emit_access user_mcp "$user_base/mcp.json"
    emit_access project_mcp "$project_base/mcp.json"
    emit_root user pi "$user_base/skills"
    emit_root user agents "$HOME/.agents/skills"
    ;;
  *) exit 64 ;;
esac
cursor=$PWD
depth=0
project_root=$PWD
if command -v git >/dev/null 2>&1; then
  detected=$(git -C "$PWD" rev-parse --show-toplevel 2>/dev/null) && project_root=$detected
fi
while test "$depth" -lt 32; do
  case "$provider" in
    claude) emit_root project claude "$cursor/.claude/skills" ;;
    codex) emit_root project agents "$cursor/.agents/skills" ;;
    open_code)
      emit_root project claude "$cursor/.claude/skills"
      emit_root project agents "$cursor/.agents/skills"
      emit_root project opencode "$cursor/.opencode/skills"
      ;;
    pi)
      emit_root project pi "$cursor/.pi/skills"
      emit_root project agents "$cursor/.agents/skills"
      ;;
  esac
  test "$cursor" = "$project_root" && break
  next=${cursor%/*}
  test -n "$next" || next=/
  test "$next" = "$cursor" && break
  cursor=$next
  depth=$((depth + 1))
done
test "$limit" -gt 0
"#;

const SKILL_MANAGEMENT_SCRIPT: &str = r#"
provider=$1
scope=$2
name=$3
action=$4
case "$scope:$provider" in
  user:claude) base=$HOME/.claude/skills ;;
  user:codex) base=$HOME/.agents/skills ;;
  user:open_code) base=${XDG_CONFIG_HOME:-$HOME/.config}/opencode/skills ;;
  user:pi) base=${PI_CODING_AGENT_DIR:-$HOME/.pi/agent}/skills ;;
  project:claude) base=$PWD/.claude/skills ;;
  project:codex) base=$PWD/.agents/skills ;;
  project:open_code) base=$PWD/.opencode/skills ;;
  project:pi) base=$PWD/.pi/skills ;;
  *) exit 64 ;;
esac
target=$base/$name
reject_symlink_components() {
  inspected=$1
  case "$inspected" in
    /*) current=/; remaining=${inspected#/} ;;
    *) printf '%s\n' 'extension path must be absolute' >&2; exit 78 ;;
  esac
  while test -n "$remaining"; do
    case "$remaining" in
      */*) component=${remaining%%/*}; remaining=${remaining#*/} ;;
      *) component=$remaining; remaining= ;;
    esac
    test -n "$component" || continue
    current=${current%/}/$component
    if test -L "$current"; then
      printf '%s\n' "refusing extension path with symlink component: $current" >&2
      exit 78
    fi
  done
}
reject_symlink_components "$target"
case "$action" in
  write)
    umask 077
    mkdir -p -- "$target" || exit 73
    reject_symlink_components "$target"
    temp=$(mktemp "$target/.SKILL.md.temps-agent-runtime.XXXXXXXXXX") || exit 74
    cat > "$temp" || { rm -f -- "$temp"; exit 74; }
    mv -f -- "$temp" "$target/SKILL.md" || { rm -f -- "$temp"; exit 74; }
    ;;
  remove)
    test -e "$target" || exit 0
    rm -rf -- "$target" || exit 77
    ;;
  *) exit 64 ;;
esac
"#;

struct SandboxEventSink<'a> {
    inner: &'a dyn EventSink,
    sandbox: &'a crate::sandbox::ResolvedSandbox,
    violation: Mutex<Option<SandboxViolation>>,
}

impl<'a> SandboxEventSink<'a> {
    fn new(inner: &'a dyn EventSink, sandbox: &'a crate::sandbox::ResolvedSandbox) -> Self {
        Self {
            inner,
            sandbox,
            violation: Mutex::new(None),
        }
    }

    fn violation(&self) -> Option<SandboxViolation> {
        self.violation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[async_trait::async_trait]
impl EventSink for SandboxEventSink<'_> {
    async fn emit(&self, event: TurnEvent) -> Result<()> {
        let violation = self.sandbox.classify_event(&event);
        self.inner.emit(event).await?;
        if let Some(violation) = violation {
            let should_emit = {
                let mut current = self
                    .violation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if current.is_none() {
                    *current = Some(violation.clone());
                    true
                } else {
                    false
                }
            };
            if should_emit {
                self.inner
                    .emit(TurnEvent::SandboxAccessDenied {
                        profile: self.sandbox.profile.clone(),
                        violation,
                    })
                    .await?;
            }
        }
        Ok(())
    }
}

/// Builder for a bounded agent runtime.
pub struct AgentRuntimeBuilder {
    adapters: HashMap<Provider, Arc<dyn AgentAdapter>>,
    transport: Arc<dyn ExecutionTransport>,
    concurrency_limit: usize,
    max_prompt_bytes: usize,
    max_event_line_bytes: usize,
    codex_max_event_line_bytes: usize,
    startup_observer: Option<Arc<StartupObserverState>>,
    codex_process_retention: Option<CodexProcessRetention>,
    provider_process_retention: Option<ProviderProcessRetention>,
}

impl AgentRuntimeBuilder {
    /// Start with all adapters enabled by Cargo features.
    pub fn new() -> Self {
        #[allow(unused_mut)]
        let mut builder = Self {
            adapters: HashMap::new(),
            transport: Arc::new(LocalTransport),
            concurrency_limit: 2,
            max_prompt_bytes: DEFAULT_MAX_PROMPT_BYTES,
            max_event_line_bytes: DEFAULT_MAX_EVENT_LINE_BYTES,
            codex_max_event_line_bytes: DEFAULT_CODEX_MAX_EVENT_LINE_BYTES,
            startup_observer: None,
            codex_process_retention: None,
            provider_process_retention: None,
        };
        #[cfg(feature = "claude")]
        builder.register(crate::providers::Claude::default());
        #[cfg(feature = "codex")]
        builder.register(crate::providers::Codex::default());
        #[cfg(feature = "opencode")]
        builder.register(crate::providers::OpenCode::default());
        #[cfg(feature = "pi")]
        builder.register(crate::providers::Pi::default());
        builder
    }

    /// Replace or add an adapter.
    pub fn register(&mut self, adapter: impl AgentAdapter + 'static) -> &mut Self {
        self.adapters.insert(adapter.provider(), Arc::new(adapter));
        self
    }

    /// Execute provider processes through a configured local or remote transport.
    pub fn transport(mut self, transport: impl ExecutionTransport + 'static) -> Self {
        self.transport = Arc::new(transport);
        self
    }

    /// Execute provider processes through an already shared transport.
    pub fn transport_from_arc(mut self, transport: Arc<dyn ExecutionTransport>) -> Self {
        self.transport = transport;
        self
    }

    /// Limit concurrently running provider processes.
    pub fn concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit = limit;
        self
    }

    /// Limit prompt bytes before any process is spawned.
    pub fn max_prompt_bytes(mut self, limit: usize) -> Self {
        self.max_prompt_bytes = limit;
        self
    }

    /// Limit one provider NDJSON record.
    pub fn max_event_line_bytes(mut self, limit: usize) -> Self {
        self.max_event_line_bytes = limit;
        self.codex_max_event_line_bytes = limit;
        self
    }

    /// Observe payload-free startup boundaries. Disabled by default.
    ///
    /// Callbacks must return promptly; see [`StartupObserver`]. Observations
    /// do not add provider events, change the remote protocol, or start extra
    /// processes. A resumed session still starts a fresh process in this driver.
    pub fn startup_observer(mut self, observer: Arc<dyn StartupObserver>) -> Self {
        self.startup_observer = Some(Arc::new(StartupObserverState::new(observer)));
        self
    }

    /// Keep opted-in Codex app-server processes across retained-runtime turns.
    ///
    /// Ordinary [`AgentRuntime::run`] calls preserve their existing
    /// one-process-per-turn behavior. This setting is used only by the
    /// in-process retained-runtime client.
    pub fn codex_process_retention(mut self, config: CodexProcessRetention) -> Self {
        self.codex_process_retention = Some(config);
        self
    }

    /// Keep supported built-in provider processes across retained-runtime turns.
    pub fn provider_process_retention(mut self, config: ProviderProcessRetention) -> Self {
        self.provider_process_retention = Some(config);
        self
    }

    /// Validate limits and construct the runtime.
    pub fn build(self) -> Result<AgentRuntime> {
        if self.concurrency_limit == 0 {
            return Err(RuntimeError::InvalidRequest {
                field: "concurrency_limit",
                message: "must be greater than zero".to_string(),
            });
        }
        if self.max_prompt_bytes == 0 || self.max_event_line_bytes == 0 {
            return Err(RuntimeError::InvalidRequest {
                field: "limits",
                message: "prompt and event-line limits must be greater than zero".to_string(),
            });
        }
        if let Some(config) = self.codex_process_retention {
            config.validate()?;
        }
        if let Some(config) = self.provider_process_retention {
            config.validate()?;
        }
        let retention = self.provider_process_retention.or_else(|| {
            self.codex_process_retention
                .map(|config| ProviderProcessRetention {
                    max_processes: config.max_processes,
                    idle_timeout: config.idle_timeout,
                    initialization_timeout: Duration::from_secs(30),
                    active_inactivity_timeout: None,
                    held_task_quiet_timeout: None,
                })
        });
        Ok(AgentRuntime {
            retained_identity_owners: Arc::new(Mutex::new(std::collections::HashSet::new())),
            adapters: self.adapters,
            transport: self.transport,
            permits: Arc::new(Semaphore::new(self.concurrency_limit)),
            max_prompt_bytes: self.max_prompt_bytes,
            max_event_line_bytes: self.max_event_line_bytes,
            codex_max_event_line_bytes: self.codex_max_event_line_bytes,
            startup_observer: self.startup_observer,
            codex_process_retention: retention.map(CodexProcessSupervisor::new),
            provider_process_retention: self.provider_process_retention,
        })
    }
}

impl Default for AgentRuntimeBuilder {
    fn default() -> Self {
        Self::new()
    }
}

fn valid_environment_name(name: &str) -> bool {
    !name.is_empty() && !name.contains(['=', '\0'])
}

fn validate_explicit_environment(
    environment: &BTreeMap<String, SecretString>,
    field: &'static str,
) -> Result<()> {
    if environment.len() > MAX_ENVIRONMENT_VARIABLES {
        return Err(RuntimeError::InvalidRequest {
            field,
            message: format!("may contain at most {MAX_ENVIRONMENT_VARIABLES} explicit variables"),
        });
    }
    let mut environment_bytes = 0_usize;
    for (name, value) in environment {
        if name.is_empty() || name.len() > MAX_ENVIRONMENT_NAME_BYTES || name.contains(['=', '\0'])
        {
            return Err(RuntimeError::InvalidRequest {
                field,
                message: format!(
                    "variable names must be non-empty, at most {MAX_ENVIRONMENT_NAME_BYTES} bytes, and cannot contain `=` or NUL"
                ),
            });
        }
        if value.expose().len() > MAX_ENVIRONMENT_VALUE_BYTES || value.expose().contains('\0') {
            return Err(RuntimeError::InvalidRequest {
                field,
                message: format!(
                    "variable values must be at most {MAX_ENVIRONMENT_VALUE_BYTES} bytes and cannot contain NUL"
                ),
            });
        }
        environment_bytes = environment_bytes
            .saturating_add(name.len())
            .saturating_add(value.expose().len());
    }
    if environment_bytes > MAX_ENVIRONMENT_TOTAL_BYTES {
        return Err(RuntimeError::InvalidRequest {
            field,
            message: format!(
                "explicit variable names and values exceed the {MAX_ENVIRONMENT_TOTAL_BYTES} byte aggregate limit"
            ),
        });
    }
    Ok(())
}

fn apply_probe_context(command: &mut CommandSpec, context: &ProviderProbeContext) {
    for (name, value) in &context.environment {
        command
            .environment
            .insert(name.into(), value.expose().into());
    }
}

fn bounded_probe_diagnostic(
    diagnostic: &str,
    environment: &BTreeMap<String, SecretString>,
) -> String {
    redact_secrets(diagnostic, environment)
        .chars()
        .take(AUTHENTICATION_REASON_MAX_CHARS)
        .collect()
}

fn catalog_failure_kind(
    diagnostic: &str,
    fallback: HarnessCatalogErrorKind,
) -> HarnessCatalogErrorKind {
    match classify_provider_failure(diagnostic) {
        ProviderProcessErrorKind::AuthenticationFailed => HarnessCatalogErrorKind::Authentication,
        ProviderProcessErrorKind::PermissionDenied => HarnessCatalogErrorKind::Permission,
        ProviderProcessErrorKind::ModelUnavailable => HarnessCatalogErrorKind::ModelUnavailable,
        ProviderProcessErrorKind::RateLimited => HarnessCatalogErrorKind::RateLimited,
        ProviderProcessErrorKind::Network => HarnessCatalogErrorKind::Network,
        ProviderProcessErrorKind::Unknown => fallback,
    }
}

fn validate_environment_reference(
    request: &TurnRequest,
    field: &'static str,
    target: &str,
    source: &str,
) -> Result<()> {
    if !valid_environment_name(target) || !valid_environment_name(source) {
        return Err(RuntimeError::InvalidRequest {
            field,
            message: "environment target and source names must be non-empty and cannot contain `=` or NUL"
                .to_string(),
        });
    }
    if !request.environment.contains_key(source) {
        return Err(RuntimeError::InvalidRequest {
            field,
            message: format!(
                "references environment variable `{source}`, but that variable was not supplied to the turn"
            ),
        });
    }
    Ok(())
}

fn validate_launch_context(
    request: &TurnRequest,
    capabilities: crate::LaunchContextCapabilities,
) -> Result<()> {
    let context = &request.launch_context;
    if context.system_prompt_append.is_some() && !capabilities.system_prompt_append {
        return Err(RuntimeError::InvalidRequest {
            field: "launch_context.system_prompt_append",
            message: format!(
                "{} does not support system-prompt additions",
                request.provider
            ),
        });
    }
    if context.allowed_tools.is_some() && !capabilities.allowed_tools {
        return Err(RuntimeError::InvalidRequest {
            field: "launch_context.allowed_tools",
            message: format!(
                "{} does not support an exact tool allowlist",
                request.provider
            ),
        });
    }
    if context.strict_mcp_config && !capabilities.strict_mcp_config {
        return Err(RuntimeError::InvalidRequest {
            field: "launch_context.strict_mcp_config",
            message: format!(
                "{} cannot exclude ambient MCP configuration",
                request.provider
            ),
        });
    }
    if let Some(system_prompt) = context.system_prompt_append.as_deref() {
        if system_prompt.len() > DEFAULT_MAX_PROMPT_BYTES || system_prompt.contains('\0') {
            return Err(RuntimeError::InvalidRequest {
                field: "launch_context.system_prompt_append",
                message: format!(
                    "must be at most {DEFAULT_MAX_PROMPT_BYTES} bytes and cannot contain NUL"
                ),
            });
        }
    }
    if let Some(tools) = context.allowed_tools.as_deref() {
        if tools.len() > MAX_ALLOWED_TOOLS {
            return Err(RuntimeError::InvalidRequest {
                field: "launch_context.allowed_tools",
                message: format!("may contain at most {MAX_ALLOWED_TOOLS} tools"),
            });
        }
        for tool in tools {
            if tool.is_empty()
                || tool.len() > MAX_TOOL_NAME_BYTES
                || tool.contains(['\0', '\n', '\r', ','])
            {
                return Err(RuntimeError::InvalidRequest {
                    field: "launch_context.allowed_tools",
                    message: format!(
                        "tool names must be non-empty, at most {MAX_TOOL_NAME_BYTES} bytes, and cannot contain commas, NUL, or newlines"
                    ),
                });
            }
        }
    }
    if context.mcp_servers.len() > MAX_MCP_SERVERS {
        return Err(RuntimeError::InvalidRequest {
            field: "launch_context.mcp_servers",
            message: format!("may contain at most {MAX_MCP_SERVERS} servers"),
        });
    }
    for (name, server) in &context.mcp_servers {
        if name.is_empty()
            || name.len() > MAX_MCP_SERVER_NAME_BYTES
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(RuntimeError::InvalidRequest {
                field: "launch_context.mcp_servers",
                message: format!(
                    "server names must use only ASCII letters, numbers, `-`, or `_` and be at most {MAX_MCP_SERVER_NAME_BYTES} bytes"
                ),
            });
        }
        match server {
            McpServerConfig::Stdio {
                command,
                args,
                environment_from,
            } => {
                if !capabilities.stdio_mcp {
                    return Err(RuntimeError::InvalidRequest {
                        field: "launch_context.mcp_servers",
                        message: format!(
                            "{} does not support turn-scoped stdio MCP servers",
                            request.provider
                        ),
                    });
                }
                let Some(command) = command.to_str() else {
                    return Err(RuntimeError::InvalidRequest {
                        field: "launch_context.mcp_servers.command",
                        message: "stdio commands must be valid UTF-8".to_string(),
                    });
                };
                if command.is_empty() || command.contains('\0') {
                    return Err(RuntimeError::InvalidRequest {
                        field: "launch_context.mcp_servers.command",
                        message: "stdio commands must be non-empty and cannot contain NUL"
                            .to_string(),
                    });
                }
                if args.len() > MAX_MCP_ARGUMENTS || args.iter().any(|arg| arg.contains('\0')) {
                    return Err(RuntimeError::InvalidRequest {
                        field: "launch_context.mcp_servers.args",
                        message: format!(
                            "stdio servers may have at most {MAX_MCP_ARGUMENTS} arguments and arguments cannot contain NUL"
                        ),
                    });
                }
                for (target, source) in environment_from {
                    validate_environment_reference(
                        request,
                        "launch_context.mcp_servers.environment_from",
                        target,
                        source,
                    )?;
                }
            }
            McpServerConfig::Http { url, headers_from } => {
                if !capabilities.http_mcp {
                    return Err(RuntimeError::InvalidRequest {
                        field: "launch_context.mcp_servers",
                        message: format!(
                            "{} does not support turn-scoped HTTP MCP servers",
                            request.provider
                        ),
                    });
                }
                if let Err(message) = crate::url_security::validate_http_endpoint(url) {
                    return Err(RuntimeError::InvalidRequest {
                        field: "launch_context.mcp_servers.url",
                        message: format!("HTTP MCP URL {message}"),
                    });
                }
                for (header, source) in headers_from {
                    if header.is_empty()
                        || !header
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
                    {
                        return Err(RuntimeError::InvalidRequest {
                            field: "launch_context.mcp_servers.headers_from",
                            message: "HTTP header names must use only ASCII letters, numbers, `-`, or `_`"
                                .to_string(),
                        });
                    }
                    validate_environment_reference(
                        request,
                        "launch_context.mcp_servers.headers_from",
                        header,
                        source,
                    )?;
                }
            }
        }
    }
    Ok(())
}

/// Reject attachment references an adapter could not place in argv or a
/// provider request without corrupting it.
fn validate_attachments(request: &TurnRequest) -> Result<()> {
    if request.attachments.len() > MAX_ATTACHMENTS {
        return Err(RuntimeError::InvalidRequest {
            field: "attachments",
            message: format!("a turn may reference at most {MAX_ATTACHMENTS} attachments"),
        });
    }
    for attachment in &request.attachments {
        let valid = attachment
            .path
            .to_str()
            .is_some_and(|path| !path.is_empty() && !path.contains(['\0', '\n', '\r']));
        if !valid {
            return Err(RuntimeError::InvalidRequest {
                field: "attachments.path",
                message: "attachment paths must be non-empty UTF-8 without NUL or newlines"
                    .to_string(),
            });
        }
    }
    Ok(())
}

/// Readiness of one adapter, with the selectable executables that resolved.
struct AdapterInspection {
    readiness: crate::ProviderReadiness,
    /// Ids of the installed [`crate::SelectableExecutable`]s, or `None` for an
    /// adapter that runs one fixed executable.
    installed_choices: Option<Vec<String>>,
}

/// Keep only the installed agents in `Agent` control groups, so an
/// application offers what can actually run, and drop a group left empty.
fn retain_installed_agents(groups: &mut Vec<HarnessControlGroup>, installed: &[String]) {
    for group in groups
        .iter_mut()
        .filter(|group| group.kind == crate::HarnessControlKind::Agent)
    {
        group
            .options
            .retain(|option| installed.contains(&option.id));
    }
    groups.retain(|group| {
        group.kind != crate::HarnessControlKind::Agent || !group.options.is_empty()
    });
}

/// Bounded process runtime shared by all provider adapters.
#[derive(Clone)]
pub struct AgentRuntime {
    pub(crate) retained_identity_owners:
        Arc<Mutex<std::collections::HashSet<crate::lifecycle::RuntimeId>>>,
    adapters: HashMap<Provider, Arc<dyn AgentAdapter>>,
    transport: Arc<dyn ExecutionTransport>,
    permits: Arc<Semaphore>,
    max_prompt_bytes: usize,
    max_event_line_bytes: usize,
    codex_max_event_line_bytes: usize,
    startup_observer: Option<Arc<StartupObserverState>>,
    codex_process_retention: Option<CodexProcessSupervisor>,
    provider_process_retention: Option<ProviderProcessRetention>,
}

impl AgentRuntime {
    fn event_line_limit(&self, provider: Provider) -> usize {
        if provider == Provider::Codex {
            self.codex_max_event_line_bytes
        } else {
            self.max_event_line_bytes
        }
    }

    /// Create a runtime builder.
    pub fn builder() -> AgentRuntimeBuilder {
        AgentRuntimeBuilder::new()
    }

    /// Announces runtimes whose parked process started answering background
    /// work on its own, after the turn that started that work ended.
    ///
    /// A retained Claude turn ends at its answer while background shells keep
    /// running in the parked process. When one ends, Claude answers its
    /// notification without a prompt. Start a
    /// [`crate::retained::RuntimeInvocationKind::Continuation`] for the announced runtime
    /// to stream that answer; otherwise it is delivered at the start of the
    /// next turn, or dropped if the process expires first. Announced once per
    /// parked period. Without process retention nothing is ever announced.
    pub fn subscribe_background_follow_ups(
        &self,
    ) -> tokio::sync::broadcast::Receiver<crate::lifecycle::RuntimeId> {
        match &self.codex_process_retention {
            Some(supervisor) => supervisor.inner.follow_ups.subscribe(),
            None => tokio::sync::broadcast::channel(1).1,
        }
    }

    /// Announces parked processes that ended while background work they
    /// started was still running, with that work's task ids and why.
    ///
    /// A retained turn can end while its background shells keep running in
    /// the parked process ([`Self::parked_background_tasks`]). If that
    /// process then exits (it crashed or was killed) or has to be retired,
    /// the shells end with it and the provider never reports them again:
    /// subscribe to settle those tasks and tell whoever waits on them.
    /// A process a turn has claimed is not announced: compare
    /// [`Self::parked_background_tasks`] after that turn instead. Without
    /// process retention nothing is ever announced.
    ///
    /// A subscriber more than 64 announcements behind receives
    /// [`tokio::sync::broadcast::error::RecvError::Lagged`] with how many it
    /// missed. To catch up it rereads [`Self::parked_background_tasks`] for
    /// each runtime it tracks that is not running a turn, and settles the
    /// tasks no longer listed. A running turn owns its process's tasks, so
    /// the list stays empty until that turn ends: compare then, as after any
    /// turn. An announcement for a task it already settled this way can
    /// still arrive, so settling a task twice must be harmless.
    pub fn subscribe_parked_process_ends(
        &self,
    ) -> tokio::sync::broadcast::Receiver<ParkedProcessEnded> {
        match &self.codex_process_retention {
            Some(supervisor) => supervisor.inner.parked_ends.subscribe(),
            None => tokio::sync::broadcast::channel(1).1,
        }
    }

    /// Ids of the background tasks still running in `runtime_id`'s parked
    /// process, as the provider reported them (Claude's task ids).
    ///
    /// Empty when no process is parked for the runtime: none was retained,
    /// it was terminated, or a turn currently owns it. Read it after a turn
    /// ends (an interrupt has settled once `interrupt` returns) to tell the
    /// tasks that outlived the turn from those that ended with it.
    pub async fn parked_background_tasks(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
    ) -> Vec<String> {
        let Some(supervisor) = &self.codex_process_retention else {
            return Vec::new();
        };
        let Some(process) = supervisor
            .inner
            .processes
            .lock()
            .await
            .get(runtime_id)
            .cloned()
        else {
            return Vec::new();
        };
        if !process.usable.load(Ordering::Acquire) {
            return Vec::new();
        }
        let Some(adapter) = self.adapters.get(&process.provider) else {
            return Vec::new();
        };
        let inherited = process
            .handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inherited
            .as_ref()
            .map(|state| adapter.retained_background_task_ids(state))
            .unwrap_or_default()
    }

    /// A conservative reclamation observation, distinct from the task-ID list.
    /// Unknown means that pending or buffered provider output must be consumed
    /// before this runtime can be reclaimed, even when no task IDs remain.
    pub(crate) async fn parked_reclamation_task_count(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
    ) -> Option<usize> {
        let Some(supervisor) = &self.codex_process_retention else {
            return Some(0);
        };
        let Some(process) = supervisor
            .inner
            .processes
            .lock()
            .await
            .get(runtime_id)
            .cloned()
        else {
            return Some(0);
        };
        let adapter = self.adapters.get(&process.provider)?;
        let inherited = process
            .handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Ordinary completed turns deliberately carry no parser state. They
        // are idle, not unknown; active turns are fenced by the retained entry.
        if let Some(state) = inherited.as_ref() {
            let count = adapter.retained_background_task_ids(state).len();
            if count > 0 {
                return Some(count);
            }
            if adapter.retained_background_work(state) || adapter.retained_follow_up_pending(state)
            {
                return None;
            }
        }
        let parked = process
            .handoff
            .parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if parked.follow_up || !parked.interactions.is_empty() || !parked.events.is_empty() {
            return None;
        }
        Some(0)
    }

    /// Inspect one compiled adapter inside the configured execution transport.
    ///
    /// An adapter that runs one of several registered executables, such as
    /// the ACP adapter, is installed when at least one of them resolves;
    /// [`crate::ProviderReadiness::detail`] names each.
    pub async fn readiness(&self, provider: Provider) -> Result<crate::ProviderReadiness> {
        let adapter = self
            .adapters
            .get(&provider)
            .ok_or(RuntimeError::AdapterUnavailable { provider })?;
        self.inspect_adapter(provider, adapter.as_ref())
            .await
            .map(|inspection| inspection.readiness)
            .map_err(|source| RuntimeError::Transport { provider, source })
    }

    /// Resolve an adapter's executable, or each executable it can select
    /// among, inside the configured transport.
    async fn inspect_adapter(
        &self,
        provider: Provider,
        adapter: &dyn AgentAdapter,
    ) -> crate::TransportResult<AdapterInspection> {
        let Some(choices) = adapter.selectable_executables() else {
            let readiness = self
                .transport
                .readiness(TransportReadinessRequest {
                    provider,
                    program: adapter.executable(),
                })
                .await?;
            return Ok(AdapterInspection {
                readiness,
                installed_choices: None,
            });
        };
        if choices.is_empty() {
            return Ok(AdapterInspection {
                readiness: crate::ProviderReadiness {
                    provider,
                    installed: false,
                    executable: None,
                    version: None,
                    detail: format!(
                        "No {provider} agent is registered; register one to make this provider available."
                    ),
                },
                installed_choices: Some(Vec::new()),
            });
        }
        let mut tasks = tokio::task::JoinSet::new();
        for (index, choice) in choices.iter().enumerate() {
            let transport = Arc::clone(&self.transport);
            let request = TransportReadinessRequest {
                provider,
                program: choice.executable.clone(),
            };
            tasks.spawn(async move { (index, transport.readiness(request).await) });
        }
        let mut outcomes = choices.iter().map(|_| None).collect::<Vec<_>>();
        while let Some(joined) = tasks.join_next().await {
            if let Ok((index, outcome)) = joined {
                outcomes[index] = Some(outcome);
            }
        }
        let mut installed = Vec::new();
        let mut notes = Vec::with_capacity(choices.len());
        let mut first_error = None;
        let mut inspected = 0usize;
        for (choice, outcome) in choices.iter().zip(outcomes) {
            match outcome {
                Some(Ok(readiness)) if readiness.installed => {
                    inspected += 1;
                    let version = readiness
                        .version
                        .as_deref()
                        .and_then(|version| version.lines().next())
                        .map(|version| version.chars().take(60).collect::<String>())
                        .filter(|version| !version.is_empty());
                    notes.push(match version {
                        Some(version) => format!("{}: installed ({version})", choice.label),
                        None => format!("{}: installed", choice.label),
                    });
                    installed.push((choice.id.clone(), readiness));
                }
                Some(Ok(_)) => {
                    inspected += 1;
                    notes.push(format!(
                        "{}: `{}` was not found",
                        choice.label,
                        choice.executable.display()
                    ));
                }
                Some(Err(error)) => {
                    notes.push(format!(
                        "{}: could not be inspected ({})",
                        choice.label,
                        error.message.chars().take(160).collect::<String>()
                    ));
                    first_error.get_or_insert(error);
                }
                None => notes.push(format!("{}: inspection did not finish", choice.label)),
            }
        }
        if inspected == 0 {
            if let Some(error) = first_error {
                return Err(error);
            }
        }
        let installed_choices = installed.iter().map(|(id, _)| id.clone()).collect();
        let single = (installed.len() == 1).then(|| installed[0].1.clone());
        Ok(AdapterInspection {
            readiness: crate::ProviderReadiness {
                provider,
                installed: !installed.is_empty(),
                // One resolved path and version identify an executable only
                // when exactly one of the registered ones is installed.
                executable: single.as_ref().and_then(|found| found.executable.clone()),
                version: single.and_then(|found| found.version),
                detail: format!(
                    "{} of {} registered {provider} agent(s) installed. {}.",
                    installed.len(),
                    choices.len(),
                    notes.join("; ")
                ),
            },
            installed_choices: Some(installed_choices),
        })
    }

    /// Autocomplete working directories inside this runtime's transport.
    pub async fn suggest_working_directories(
        &self,
        input: impl Into<String>,
        limit: usize,
    ) -> crate::TransportResult<crate::WorkingDirectoryCandidates> {
        let input = input.into();
        if input.len() > 4_096 || input.contains('\0') {
            return Err(crate::TransportError::new(
                TransportErrorKind::InvalidConfiguration,
                self.transport.name(),
                "suggest_working_directories",
                "directory input must be at most 4096 bytes and cannot contain NUL bytes",
                false,
            ));
        }
        if !(1..=50).contains(&limit) {
            return Err(crate::TransportError::new(
                TransportErrorKind::InvalidConfiguration,
                self.transport.name(),
                "suggest_working_directories",
                "directory suggestion limit must be between 1 and 50",
                false,
            ));
        }
        self.transport
            .suggest_working_directories(crate::WorkingDirectoryQuery { input, limit })
            .await
    }

    /// Fetch provider-account quota for the identity authenticated on this execution host.
    ///
    /// The query is explicit and bounded. It does not start an agent turn and it is separate
    /// from [`crate::Usage::context_window`], which belongs to one provider session. Applications
    /// should cache successful reports briefly and refresh when the usage surface is opened.
    pub async fn fetch_account_usage(&self, provider: Provider) -> AccountUsageReport {
        self.fetch_account_usage_inner(provider, ProviderProbeContext::default())
            .await
    }

    /// Fetch provider-account quota using explicit target-local probe context.
    ///
    /// Secret environment values are bounded, excluded from `Debug`, and
    /// injected only into the provider probe process. The working directory is
    /// interpreted by the configured execution transport.
    pub async fn fetch_account_usage_with(
        &self,
        provider: Provider,
        context: ProviderProbeContext,
    ) -> Result<AccountUsageReport> {
        validate_explicit_environment(&context.environment, "probe_context.environment")?;
        Ok(self.fetch_account_usage_inner(provider, context).await)
    }

    async fn fetch_account_usage_inner(
        &self,
        provider: Provider,
        context: ProviderProbeContext,
    ) -> AccountUsageReport {
        let Some(adapter) = self.adapters.get(&provider) else {
            return AccountUsageReport::unsupported(
                provider,
                format!("the {provider} adapter is not registered"),
            );
        };
        let Some(probe) = adapter.account_usage_probe() else {
            return AccountUsageReport::unsupported(
                provider,
                format!("the {provider} adapter does not expose account usage"),
            );
        };
        let Ok(_permit) = self.permits.acquire().await else {
            return AccountUsageReport::unavailable(
                provider,
                "the runtime stopped before account usage could be queried",
                true,
            );
        };
        let mut command = probe.command;
        apply_probe_context(&mut command, &context);
        let lines = match if let Some(expected) = probe.expected_response_ids {
            self.execute_response_probe(
                command,
                context.working_directory,
                "fetch_account_usage",
                expected,
                ACCOUNT_USAGE_TIMEOUT,
                ACCOUNT_USAGE_MAX_BYTES,
            )
            .await
        } else {
            self.execute_bounded_command(
                command,
                context.working_directory,
                "fetch_account_usage",
                ACCOUNT_USAGE_TIMEOUT,
                ACCOUNT_USAGE_MAX_BYTES,
            )
            .await
            .map(|output| {
                String::from_utf8_lossy(&output)
                    .lines()
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
        } {
            Ok(lines) => lines,
            Err(error) => {
                let message = redact_secrets(&error.message, &context.environment);
                return AccountUsageReport::unavailable(
                    provider,
                    format!("account usage could not be fetched: {message}"),
                    error.retryable,
                );
            }
        };
        match adapter.parse_account_usage_probe(&lines) {
            Ok(mut report) if report.provider == provider => {
                if let Some(reason) = report.reason.take() {
                    report.reason = Some(redact_secrets(&reason, &context.environment));
                }
                report
            }
            Ok(_) => AccountUsageReport::unavailable(
                provider,
                "the account-usage response named another provider",
                false,
            ),
            Err(error) => {
                let message = redact_secrets(&error.to_string(), &context.environment);
                AccountUsageReport::unavailable(
                    provider,
                    format!("account usage could not be parsed: {message}"),
                    false,
                )
            }
        }
    }

    /// Search skills and inspect MCP servers applicable to one harness on this execution host.
    ///
    /// This is an explicit, bounded operation and is intentionally separate from
    /// [`Self::discover_harnesses`] so remote filesystem and provider configuration probes never
    /// delay the initial harness picker.
    pub async fn discover_harness_extensions(
        &self,
        query: HarnessExtensionQuery,
    ) -> crate::TransportResult<HarnessExtensionInventory> {
        validate_extension_query(&query, self.transport.name())?;
        let adapter = self.adapters.get(&query.provider).ok_or_else(|| {
            TransportError::new(
                TransportErrorKind::Unsupported,
                self.transport.name(),
                "discover_harness_extensions",
                format!("the {} adapter is not registered", query.provider),
                false,
            )
        })?;
        self.transport
            .validate_working_directory(&query.working_directory)
            .await?;

        let skills = self.run_skill_probe(&query);
        let mcp_servers = self.run_mcp_probe(
            query.provider,
            Arc::clone(adapter),
            &query.working_directory,
        );
        let (skills, mcp_servers) = tokio::join!(skills, mcp_servers);
        let mut warnings = Vec::new();
        let (
            skills,
            user_skill_access,
            project_skill_access,
            user_mcp_write_access,
            project_mcp_write_access,
        ) = match skills {
            Ok(result) => result,
            Err(error) => {
                warnings.push(HarnessExtensionWarning {
                    stage: "skills".into(),
                    message: error.message.clone(),
                    retryable: error.retryable,
                });
                let access =
                    HarnessExtensionAccess::denied(denial_from_transport(&error), error.message);
                (
                    Vec::new(),
                    access.clone(),
                    access.clone(),
                    access.clone(),
                    access,
                )
            }
        };
        let mut mcp_probe_denial = None;
        let mcp_servers = match mcp_servers {
            Ok(servers) => servers,
            Err(error) => {
                mcp_probe_denial = Some(HarnessExtensionAccess::denied(
                    denial_from_transport(&error),
                    error.message.clone(),
                ));
                warnings.push(HarnessExtensionWarning {
                    stage: "mcp_servers".into(),
                    message: error.message,
                    retryable: error.retryable,
                });
                Vec::new()
            }
        };
        let (mut manage_user_mcp_servers, mut manage_project_mcp_servers) =
            mcp_management_access(query.provider);
        if manage_user_mcp_servers.allowed {
            manage_user_mcp_servers = user_mcp_write_access;
        }
        if manage_project_mcp_servers.allowed {
            manage_project_mcp_servers = project_mcp_write_access;
        }
        if let Some(denial) = mcp_probe_denial {
            if manage_user_mcp_servers.allowed {
                manage_user_mcp_servers = denial.clone();
            }
            if manage_project_mcp_servers.allowed {
                manage_project_mcp_servers = denial;
            }
        }

        Ok(HarnessExtensionInventory {
            provider: query.provider,
            transport: self.transport.name().to_string(),
            working_directory: query.working_directory,
            skills,
            mcp_servers,
            manage_user_skills: user_skill_access,
            manage_project_skills: project_skill_access,
            manage_user_mcp_servers,
            manage_project_mcp_servers,
            warnings,
        })
    }

    /// Install, replace, or remove a host-scoped `SKILL.md` definition.
    pub async fn manage_skill(
        &self,
        request: SkillManagementRequest,
    ) -> crate::TransportResult<()> {
        validate_extension_name(&request.name, self.transport.name(), "manage_skill")?;
        if request
            .content
            .as_ref()
            .is_some_and(|content| content.len() > EXTENSION_MAX_BYTES)
        {
            return Err(invalid_extension_request(
                self.transport.name(),
                "manage_skill",
                "SKILL.md content must not exceed 1 MiB",
            ));
        }
        self.transport
            .validate_working_directory(&request.working_directory)
            .await?;
        let mut command = CommandSpec::new("/bin/sh");
        command.args.extend([
            "-c".into(),
            SKILL_MANAGEMENT_SCRIPT.into(),
            "runtime-skill-management".into(),
            provider_argument(request.provider).into(),
            scope_argument(request.scope).into(),
            request.name.clone().into(),
            if request.content.is_some() {
                "write"
            } else {
                "remove"
            }
            .into(),
        ]);
        command.initial_stdin = request.content.map(String::into_bytes);
        self.execute_extension_command(command, request.working_directory, "manage_skill")
            .await
            .map(|_| ())
    }

    /// Add or remove an MCP server through the provider's supported CLI.
    pub async fn manage_mcp_server(
        &self,
        request: McpServerManagementRequest,
    ) -> crate::TransportResult<()> {
        validate_extension_name(&request.name, self.transport.name(), "manage_mcp_server")?;
        self.transport
            .validate_working_directory(&request.working_directory)
            .await?;
        let adapter = self.adapters.get(&request.provider).ok_or_else(|| {
            invalid_extension_request(
                self.transport.name(),
                "manage_mcp_server",
                format!("the {} adapter is not registered", request.provider),
            )
        })?;
        let command = build_mcp_management_command(
            request.provider,
            adapter.executable(),
            request.scope,
            &request.name,
            request.definition,
            self.transport.name(),
        )?;
        self.execute_extension_command(command, request.working_directory, "manage_mcp_server")
            .await
            .map(|_| ())
    }

    async fn run_skill_probe(
        &self,
        query: &HarnessExtensionQuery,
    ) -> crate::TransportResult<(
        Vec<HarnessSkill>,
        HarnessExtensionAccess,
        HarnessExtensionAccess,
        HarnessExtensionAccess,
        HarnessExtensionAccess,
    )> {
        let mut command = CommandSpec::new("/bin/sh");
        command.args.extend([
            "-c".into(),
            SKILL_DISCOVERY_SCRIPT.into(),
            "runtime-skill-discovery".into(),
            provider_argument(query.provider).into(),
            query.limit.to_string().into(),
        ]);
        let output = self
            .execute_extension_command(command, query.working_directory.clone(), "discover_skills")
            .await?;
        parse_skill_probe(
            &output,
            query.skill_query.as_deref(),
            query.limit,
            self.transport.name(),
        )
    }

    async fn run_mcp_probe(
        &self,
        provider: Provider,
        adapter: Arc<dyn AgentAdapter>,
        working_directory: &std::path::Path,
    ) -> crate::TransportResult<Vec<HarnessMcpServer>> {
        if provider == Provider::Acp {
            return Err(TransportError::new(
                TransportErrorKind::Unsupported,
                self.transport.name(),
                "discover_mcp",
                "ACP agents have no common MCP listing command",
                false,
            ));
        }
        if provider == Provider::Pi {
            // `pi mcp list` connects to every configured server and exits
            // nonzero when any of them is unreachable, so it cannot serve as a
            // bounded, side-effect-free configuration listing.
            return Err(TransportError::new(
                TransportErrorKind::Unsupported,
                self.transport.name(),
                "discover_mcp",
                "pi MCP discovery connects to every configured server; listing is not supported",
                false,
            ));
        }
        let mut command = CommandSpec::new(adapter.executable());
        command.args.extend(["mcp".into(), "list".into()]);
        if provider == Provider::Codex {
            command.args.push("--json".into());
        }
        let output = self
            .execute_extension_command(command, working_directory.to_path_buf(), "discover_mcp")
            .await?;
        parse_mcp_servers(provider, &output, self.transport.name())
    }

    async fn execute_extension_command(
        &self,
        command: CommandSpec,
        working_directory: PathBuf,
        operation: &'static str,
    ) -> crate::TransportResult<Vec<u8>> {
        self.execute_bounded_command(
            command,
            working_directory,
            operation,
            EXTENSION_TIMEOUT,
            EXTENSION_MAX_BYTES,
        )
        .await
    }

    async fn execute_bounded_command(
        &self,
        command: CommandSpec,
        working_directory: PathBuf,
        operation: &'static str,
        timeout: Duration,
        max_bytes: usize,
    ) -> crate::TransportResult<Vec<u8>> {
        let initial_stdin = command.initial_stdin.clone();
        let mut process = self
            .transport
            .spawn(TransportSpawnRequest {
                command,
                working_directory,
            })
            .await?;
        // A rejecting command may close stdin before reading the content.
        // Keep its exit status and stderr authoritative rather than returning
        // a timing-dependent broken-pipe error and hiding the rejection.
        let stdin = process.take_stdin();
        let write_input = async move {
            if let Some(initial) = initial_stdin {
                let Some(mut stdin) = stdin else {
                    return Err("the extension command did not expose stdin".to_string());
                };
                stdin
                    .write_all(&initial)
                    .await
                    .map_err(|error| format!("could not write extension content: {error}"))?;
                stdin
                    .flush()
                    .await
                    .map_err(|error| format!("could not flush extension content: {error}"))?;
            }
            Ok::<_, String>(())
        };
        let Some(stdout) = process.take_stdout() else {
            let _ = process.terminate().await;
            return Err(extension_transport_error(
                self.transport.name(),
                operation,
                "the extension probe did not expose stdout",
                false,
            ));
        };
        let stderr_task = process
            .take_stderr()
            .map(|stderr| crate::process::StderrCapture::spawn(stderr, STDERR_TAIL_BYTES));
        let run = async {
            let read_output = async {
                let mut output = Vec::new();
                stdout
                    .take((max_bytes + 1) as u64)
                    .read_to_end(&mut output)
                    .await
                    .map_err(|error| error.to_string())?;
                if output.len() > max_bytes {
                    return Err(format!("command output exceeded {max_bytes} bytes"));
                }
                Ok::<_, String>(output)
            };
            let (output, input_result) = tokio::join!(read_output, write_input);
            let output = output?;
            let status = process.wait().await.map_err(|error| error.message)?;
            if status.success {
                input_result?;
            }
            Ok::<_, String>((output, status))
        };
        let result = tokio::time::timeout(timeout, run).await;
        match result {
            Ok(Ok((output, status))) if status.success => {
                if let Some(task) = stderr_task {
                    task.abort();
                }
                Ok(output)
            }
            Ok(Ok((_, _))) => {
                let stderr = match stderr_task {
                    Some(task) => task.finish(STDERR_DRAIN_GRACE).await.unwrap_or_default(),
                    None => String::new(),
                };
                Err(extension_transport_error(
                    self.transport.name(),
                    operation,
                    if stderr.trim().is_empty() {
                        "the provider extension command exited unsuccessfully".to_string()
                    } else {
                        format!("the provider extension command failed: {}", stderr.trim())
                    },
                    false,
                ))
            }
            Ok(Err(message)) => {
                if let Some(task) = stderr_task {
                    task.abort();
                }
                let _ = process.terminate().await;
                Err(extension_transport_error(
                    self.transport.name(),
                    operation,
                    message,
                    true,
                ))
            }
            Err(_) => {
                if let Some(task) = stderr_task {
                    task.abort();
                }
                let _ = process.terminate().await;
                Err(TransportError::new(
                    TransportErrorKind::ConnectionTimedOut,
                    self.transport.name(),
                    operation,
                    format!("{operation} exceeded {} seconds", timeout.as_secs()),
                    true,
                ))
            }
        }
    }

    async fn execute_response_probe(
        &self,
        command: CommandSpec,
        working_directory: PathBuf,
        operation: &'static str,
        expected_response_ids: Vec<u64>,
        timeout: Duration,
        max_bytes: usize,
    ) -> crate::TransportResult<Vec<String>> {
        let initial_stdin = command.initial_stdin.clone();
        let mut process = self
            .transport
            .spawn(TransportSpawnRequest {
                command,
                working_directory,
            })
            .await?;
        let mut stdin_guard = if let Some(initial) = initial_stdin {
            let Some(mut stdin) = process.take_stdin() else {
                let _ = process.terminate().await;
                return Err(extension_transport_error(
                    self.transport.name(),
                    operation,
                    "the provider probe did not expose stdin",
                    false,
                ));
            };
            stdin.write_all(&initial).await.map_err(|error| {
                extension_transport_error(
                    self.transport.name(),
                    operation,
                    format!("could not write provider probe input: {error}"),
                    true,
                )
            })?;
            if !initial.ends_with(b"\n") {
                stdin.write_all(b"\n").await.map_err(|error| {
                    extension_transport_error(
                        self.transport.name(),
                        operation,
                        format!("could not terminate provider probe input: {error}"),
                        true,
                    )
                })?;
            }
            stdin.flush().await.map_err(|error| {
                extension_transport_error(
                    self.transport.name(),
                    operation,
                    format!("could not flush provider probe input: {error}"),
                    true,
                )
            })?;
            Some(stdin)
        } else {
            drop(process.take_stdin());
            None
        };
        let Some(stdout) = process.take_stdout() else {
            let _ = process.terminate().await;
            return Err(extension_transport_error(
                self.transport.name(),
                operation,
                "the provider probe did not expose stdout",
                false,
            ));
        };
        let stderr_task = process
            .take_stderr()
            .map(|stderr| crate::process::StderrCapture::spawn(stderr, STDERR_TAIL_BYTES));
        let read = async {
            let mut reader = BufReader::new(stdout).lines();
            let mut lines = Vec::new();
            let mut seen = Vec::with_capacity(expected_response_ids.len());
            let mut bytes = 0usize;
            while let Some(line) = reader
                .next_line()
                .await
                .map_err(|error| error.to_string())?
            {
                bytes = bytes.saturating_add(line.len().saturating_add(1));
                if bytes > max_bytes {
                    return Err(format!("command output exceeded {max_bytes} bytes"));
                }
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) {
                    if let Some(id) = value.get("id").and_then(serde_json::Value::as_u64) {
                        if expected_response_ids.contains(&id) && !seen.contains(&id) {
                            seen.push(id);
                        }
                    }
                }
                lines.push(line);
                if expected_response_ids.iter().all(|id| seen.contains(id)) {
                    return Ok(lines);
                }
            }
            Err("provider probe ended before every expected response arrived".to_string())
        };
        let result = tokio::time::timeout(timeout, read).await;
        drop(stdin_guard.take());
        let _ = process.terminate().await;
        if let Some(task) = stderr_task {
            task.abort();
        }
        match result {
            Ok(Ok(lines)) => Ok(lines),
            Ok(Err(message)) => Err(extension_transport_error(
                self.transport.name(),
                operation,
                message,
                true,
            )),
            Err(_) => Err(TransportError::new(
                TransportErrorKind::ConnectionTimedOut,
                self.transport.name(),
                operation,
                format!("{operation} exceeded {} seconds", timeout.as_secs()),
                true,
            )),
        }
    }

    /// Probe every registered provider inside this runtime's configured transport.
    ///
    /// Probes run concurrently with an upper bound equal to the number of known
    /// provider variants. A transport failure is retained on the corresponding
    /// harness instead of aborting the rest of the inventory.
    pub async fn discover_harnesses(&self) -> HarnessInventory {
        self.discover_harnesses_inner(ProviderProbeContext::default())
            .await
    }

    /// Probe every registered provider with explicit target-local context.
    ///
    /// Use this when authentication or project configuration is supplied by
    /// the embedding application rather than ambient target state. Invalid
    /// environment input is rejected before any probe process is spawned.
    pub async fn discover_harnesses_with(
        &self,
        context: ProviderProbeContext,
    ) -> Result<HarnessInventory> {
        validate_explicit_environment(&context.environment, "probe_context.environment")?;
        Ok(self.discover_harnesses_inner(context).await)
    }

    async fn discover_harnesses_inner(&self, context: ProviderProbeContext) -> HarnessInventory {
        let capabilities = self.transport.capabilities();
        let mut tasks = tokio::task::JoinSet::new();
        for provider in [
            Provider::Claude,
            Provider::Codex,
            Provider::OpenCode,
            Provider::Pi,
            Provider::Acp,
        ] {
            if self.adapters.contains_key(&provider) {
                let runtime = self.clone();
                let context = context.clone();
                tasks.spawn(async move { runtime.probe_harness(provider, context).await });
            }
        }
        let mut harnesses = Vec::with_capacity(tasks.len());
        while let Some(result) = tasks.join_next().await {
            if let Ok(harness) = result {
                harnesses.push(harness);
            }
        }
        harnesses.sort_by_key(|harness| provider_order(harness.provider));
        HarnessInventory {
            transport: self.transport.name().to_string(),
            transport_capabilities: capabilities,
            harnesses,
        }
    }

    async fn probe_harness(
        &self,
        provider: Provider,
        context: ProviderProbeContext,
    ) -> HarnessReadiness {
        let adapter = self
            .adapters
            .get(&provider)
            .expect("discovery only schedules registered adapters");
        let permissions = adapter.permission_support();
        let launch_context = adapter.launch_context_capabilities();
        let capabilities = self.transport.capabilities();
        let mut limitations = Vec::with_capacity(2);
        if (permissions.live_approvals || permissions.live_questions)
            && !capabilities.interactive_stdin
        {
            limitations.push(HarnessLimitation::InteractiveStdinUnavailable);
        }
        if !capabilities.process_tree_termination {
            limitations.push(HarnessLimitation::ProcessTreeTerminationUnavailable);
        }
        match self.inspect_adapter(provider, adapter.as_ref()).await {
            Ok(AdapterInspection {
                readiness,
                installed_choices,
            }) => {
                let (authentication, mut control_groups, models, account_usage) =
                    if readiness.installed {
                        let authentication =
                            self.probe_harness_authentication(Arc::clone(adapter), context.clone());
                        let metadata = self.probe_harness_metadata(Arc::clone(adapter), context);
                        let (authentication, metadata) = tokio::join!(authentication, metadata);
                        let (control_groups, models, account_usage) = metadata;
                        (authentication, control_groups, models, account_usage)
                    } else {
                        (
                            HarnessAuthentication::unknown("executable_not_installed"),
                            adapter.control_groups(),
                            HarnessModelCatalog::unsupported("executable_not_installed"),
                            None,
                        )
                    };
                if let Some(installed) = &installed_choices {
                    retain_installed_agents(&mut control_groups, installed);
                }
                HarnessReadiness {
                    provider,
                    status: if !readiness.installed {
                        HarnessStatus::NotInstalled
                    } else if limitations.is_empty() {
                        HarnessStatus::Ready
                    } else {
                        HarnessStatus::Incompatible
                    },
                    readiness: Some(readiness),
                    authentication,
                    permissions,
                    launch_context,
                    control_groups,
                    models,
                    account_usage,
                    limitations,
                    error: None,
                }
            }
            Err(error) => {
                let authentication = HarnessAuthentication::unavailable(
                    "transport_readiness",
                    error.message.clone(),
                    error.retryable,
                );
                HarnessReadiness {
                    provider,
                    status: HarnessStatus::Unavailable,
                    readiness: None,
                    authentication,
                    permissions,
                    launch_context,
                    control_groups: adapter.control_groups(),
                    models: HarnessModelCatalog::unsupported("transport_unavailable"),
                    account_usage: None,
                    limitations,
                    error: Some(error),
                }
            }
        }
    }

    async fn probe_harness_authentication(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        context: ProviderProbeContext,
    ) -> HarnessAuthentication {
        let Some(probe) = adapter.authentication_probe() else {
            return HarnessAuthentication::unknown("unsupported");
        };
        let mut command = probe.command;
        apply_probe_context(&mut command, &context);
        let provider = adapter.provider();
        match self
            .execute_authentication_command(command, context.working_directory.clone())
            .await
        {
            Ok((stdout, stderr, status)) => {
                match adapter.parse_authentication_probe(&stdout, &stderr, status) {
                    Ok(mut authentication) => {
                        authentication.source =
                            bounded_probe_diagnostic(&authentication.source, &context.environment)
                                .chars()
                                .take(AUTHENTICATION_SOURCE_MAX_CHARS)
                                .collect();
                        if authentication.source.is_empty() {
                            authentication.source = "authentication_probe".into();
                        }
                        if let Some(reason) = authentication.reason.take() {
                            authentication.reason =
                                Some(bounded_probe_diagnostic(&reason, &context.environment));
                        }
                        authentication
                    }
                    Err(error) => HarnessAuthentication::unavailable(
                        "authentication_probe",
                        bounded_probe_diagnostic(&error.to_string(), &context.environment),
                        false,
                    ),
                }
            }
            Err(error) => HarnessAuthentication::unavailable(
                "authentication_probe",
                bounded_probe_diagnostic(
                    &format!(
                        "{provider} authentication could not be inspected: {}",
                        error.message
                    ),
                    &context.environment,
                ),
                error.retryable,
            ),
        }
    }

    async fn execute_authentication_command(
        &self,
        command: CommandSpec,
        working_directory: PathBuf,
    ) -> crate::TransportResult<(Vec<u8>, String, TransportExitStatus)> {
        let initial_stdin = command.initial_stdin.clone();
        let mut process = self
            .transport
            .spawn(TransportSpawnRequest {
                command,
                working_directory,
            })
            .await?;
        if let Some(initial) = initial_stdin {
            let Some(mut stdin) = process.take_stdin() else {
                let _ = process.terminate().await;
                return Err(extension_transport_error(
                    self.transport.name(),
                    "probe_authentication",
                    "the authentication probe did not expose stdin",
                    false,
                ));
            };
            if let Err(error) = stdin.write_all(&initial).await {
                let _ = process.terminate().await;
                return Err(extension_transport_error(
                    self.transport.name(),
                    "probe_authentication",
                    format!("could not write authentication probe input: {error}"),
                    true,
                ));
            }
            drop(stdin);
        } else {
            drop(process.take_stdin());
        }
        let Some(stdout) = process.take_stdout() else {
            let _ = process.terminate().await;
            return Err(extension_transport_error(
                self.transport.name(),
                "probe_authentication",
                "the authentication probe did not expose stdout",
                false,
            ));
        };
        let stderr = process.take_stderr();
        let run = async {
            let read_stdout = async {
                let mut output = Vec::new();
                stdout
                    .take((AUTHENTICATION_MAX_BYTES + 1) as u64)
                    .read_to_end(&mut output)
                    .await
                    .map_err(|error| error.to_string())?;
                if output.len() > AUTHENTICATION_MAX_BYTES {
                    return Err(format!(
                        "authentication output exceeded {AUTHENTICATION_MAX_BYTES} bytes"
                    ));
                }
                Ok(output)
            };
            let read_stderr = async {
                match stderr {
                    Some(stderr) => crate::process::bounded_stderr(stderr, STDERR_TAIL_BYTES)
                        .await
                        .map_err(|error| error.to_string()),
                    None => Ok(String::new()),
                }
            };
            let (status, stdout, stderr) = tokio::join!(process.wait(), read_stdout, read_stderr);
            Ok::<_, String>((stdout?, stderr?, status.map_err(|error| error.message)?))
        };
        match tokio::time::timeout(AUTHENTICATION_TIMEOUT, run).await {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(message)) => {
                let _ = process.terminate().await;
                Err(extension_transport_error(
                    self.transport.name(),
                    "probe_authentication",
                    message,
                    true,
                ))
            }
            Err(_) => {
                let _ = process.terminate().await;
                Err(TransportError::new(
                    TransportErrorKind::ConnectionTimedOut,
                    self.transport.name(),
                    "probe_authentication",
                    format!(
                        "authentication probe exceeded {} seconds",
                        AUTHENTICATION_TIMEOUT.as_secs()
                    ),
                    true,
                ))
            }
        }
    }

    async fn probe_harness_metadata(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        context: ProviderProbeContext,
    ) -> (
        Vec<HarnessControlGroup>,
        HarnessModelCatalog,
        Option<crate::AccountUsageSnapshot>,
    ) {
        let static_controls = adapter.control_groups();
        let Some(probe) = adapter.catalog_probe() else {
            return (
                static_controls,
                HarnessModelCatalog::unsupported("unsupported"),
                None,
            );
        };
        let provider = adapter.provider();
        let mut command = probe.command;
        apply_probe_context(&mut command, &context);
        let program = command.program.clone();
        let expected = probe.expected_response_ids.clone().unwrap_or_default();
        let mut process = match self
            .transport
            .spawn(TransportSpawnRequest {
                command: command.clone(),
                working_directory: context.working_directory,
            })
            .await
        {
            Ok(process) => process,
            Err(error) => {
                let message = redact_secrets(&error.message, &context.environment);
                return (
                    static_controls,
                    failed_catalog(
                        HarnessCatalogErrorKind::Transport,
                        format!(
                            "could not start {} metadata probe: {}",
                            program.display(),
                            message
                        ),
                        error.retryable,
                    ),
                    None,
                );
            }
        };
        let mut stdin_guard = None;
        if let Some(initial) = &command.initial_stdin {
            let Some(mut stdin) = process.take_stdin() else {
                let _ = process.terminate().await;
                return (
                    static_controls,
                    failed_catalog(
                        HarnessCatalogErrorKind::Transport,
                        "metadata probe did not expose stdin".into(),
                        false,
                    ),
                    None,
                );
            };
            if stdin.write_all(initial).await.is_err()
                || stdin.write_all(b"\n").await.is_err()
                || stdin.flush().await.is_err()
            {
                let _ = process.terminate().await;
                return (
                    static_controls,
                    failed_catalog(
                        HarnessCatalogErrorKind::Transport,
                        "could not write metadata probe request".into(),
                        true,
                    ),
                    None,
                );
            }
            if !expected.is_empty() {
                stdin_guard = Some(stdin);
            }
        }
        let Some(stdout) = process.take_stdout() else {
            let _ = process.terminate().await;
            return (
                static_controls,
                failed_catalog(
                    HarnessCatalogErrorKind::Transport,
                    "metadata probe did not expose stdout".into(),
                    false,
                ),
                None,
            );
        };
        let stderr_task = process
            .take_stderr()
            .map(|stderr| crate::process::StderrCapture::spawn(stderr, STDERR_TAIL_BYTES));
        let mut seen = Vec::with_capacity(expected.len());
        let read_lines = async {
            let mut reader = BufReader::new(stdout).lines();
            let mut lines = Vec::new();
            let mut bytes = 0usize;
            while let Some(line) = reader
                .next_line()
                .await
                .map_err(|error| error.to_string())?
            {
                bytes = bytes.saturating_add(line.len());
                if bytes > CATALOG_MAX_BYTES {
                    return Err(format!(
                        "metadata output exceeded {CATALOG_MAX_BYTES} bytes"
                    ));
                }
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) {
                    if let Some(id) = value.get("id").and_then(serde_json::Value::as_u64) {
                        if expected.contains(&id) && !seen.contains(&id) {
                            seen.push(id);
                        }
                    }
                }
                lines.push(line);
                if !expected.is_empty() && expected.iter().all(|id| seen.contains(id)) {
                    break;
                }
            }
            Ok::<_, String>(lines)
        };
        let lines = match tokio::time::timeout(CATALOG_TIMEOUT, read_lines).await {
            Ok(Ok(lines)) => lines,
            Ok(Err(message)) => {
                let _ = process.terminate().await;
                if let Some(task) = stderr_task {
                    task.abort();
                }
                return (
                    static_controls,
                    failed_catalog(HarnessCatalogErrorKind::Transport, message, true),
                    None,
                );
            }
            Err(_) => {
                let _ = process.terminate().await;
                if let Some(task) = stderr_task {
                    task.abort();
                }
                return (
                    static_controls,
                    failed_catalog(
                        HarnessCatalogErrorKind::Timeout,
                        format!(
                            "{provider} metadata probe exceeded {} seconds",
                            CATALOG_TIMEOUT.as_secs()
                        ),
                        true,
                    ),
                    None,
                );
            }
        };
        let completed_early = !expected.is_empty() && expected.iter().all(|id| seen.contains(id));
        drop(stdin_guard);
        let status = if completed_early {
            let _ = process.terminate().await;
            None
        } else {
            process.wait().await.ok()
        };
        let stderr = match stderr_task {
            Some(task) => task.finish(STDERR_DRAIN_GRACE).await.unwrap_or_default(),
            None => String::new(),
        };
        if status.is_some_and(|status| !status.success) {
            let diagnostic = if stderr.trim().is_empty() {
                format!("{provider} metadata command exited unsuccessfully")
            } else {
                redact_secrets(&stderr, &context.environment)
            };
            return (
                static_controls,
                failed_catalog(
                    catalog_failure_kind(&diagnostic, HarnessCatalogErrorKind::CommandFailed),
                    diagnostic,
                    false,
                ),
                None,
            );
        }
        let controls = adapter
            .parse_control_groups(&lines)
            .unwrap_or_else(|_| static_controls.clone());
        let models = adapter.parse_catalog(&lines).unwrap_or_else(|error| {
            let diagnostic = redact_secrets(&error.to_string(), &context.environment);
            failed_catalog(
                catalog_failure_kind(&diagnostic, HarnessCatalogErrorKind::Protocol),
                diagnostic,
                false,
            )
        });
        let account_usage = adapter.parse_account_usage(&lines).ok().flatten();
        (controls, models, account_usage)
    }

    /// Inspect static and interactive permission behavior without starting a turn.
    pub fn permission_support(&self, provider: Provider) -> Result<crate::PermissionSupport> {
        let adapter = self
            .adapters
            .get(&provider)
            .ok_or(RuntimeError::AdapterUnavailable { provider })?;
        Ok(adapter.permission_support())
    }

    /// Inspect provider-neutral launch-context support without starting a turn.
    pub fn launch_context_capabilities(
        &self,
        provider: Provider,
    ) -> Result<crate::LaunchContextCapabilities> {
        let adapter = self
            .adapters
            .get(&provider)
            .ok_or(RuntimeError::AdapterUnavailable { provider })?;
        Ok(adapter.launch_context_capabilities())
    }

    /// Inspect optional per-turn provider behaviors without starting a turn.
    pub fn turn_capabilities(&self, provider: Provider) -> Result<crate::TurnCapabilities> {
        let adapter = self
            .adapters
            .get(&provider)
            .ok_or(RuntimeError::AdapterUnavailable { provider })?;
        Ok(adapter.turn_capabilities())
    }

    /// Run one turn, streaming normalized events with backpressure.
    pub async fn run(
        &self,
        request: TurnRequest,
        events: &dyn EventSink,
        interactions: Option<&dyn InteractionHandler>,
    ) -> Result<TurnResult> {
        let mut trace = StartupTrace::new(request.provider, self.startup_observer.clone());
        let guard = CompactionGuard::new(events);
        let result = self.run_inner(request, &guard, interactions, &trace).await;
        guard.close_open_compaction(&result).await;
        trace.finish(&result);
        result
    }

    pub(crate) fn process_retention_enabled(&self, provider: Provider) -> bool {
        self.codex_process_retention.is_some()
            && (provider == Provider::Codex || self.provider_process_retention.is_some())
            && !(provider == Provider::OpenCode && self.transport.capabilities().remote)
            && self
                .adapters
                .get(&provider)
                .is_some_and(|adapter| adapter.supports_retained_process())
    }

    pub(crate) async fn run_retained(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        request: TurnRequest,
        events: &dyn EventSink,
        interactions: Option<&dyn InteractionHandler>,
    ) -> Result<TurnResult> {
        if !self.process_retention_enabled(request.provider) {
            return self.run(request, events, interactions).await;
        }
        let mut trace = StartupTrace::new(request.provider, self.startup_observer.clone());
        let guard = CompactionGuard::new(events);
        let result = self
            .run_inner_with_retention(Some(runtime_id), request, &guard, interactions, &trace)
            .await;
        guard.close_open_compaction(&result).await;
        trace.finish(&result);
        result
    }

    /// Ask the active turn of `runtime_id` to hand its live process to the
    /// next turn. Returns `true` once that turn committed to completing.
    pub(crate) async fn request_retained_handoff(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
    ) -> bool {
        let Some(supervisor) = &self.codex_process_retention else {
            return false;
        };
        let Some(process) = supervisor
            .inner
            .processes
            .lock()
            .await
            .get(runtime_id)
            .cloned()
        else {
            return false;
        };
        let handoff = &process.handoff;
        if !process.usable.load(Ordering::Acquire)
            || !handoff.ready.load(Ordering::Acquire)
            || handoff.pending()
        {
            return false;
        }
        let (reply, mut decision) = oneshot::channel();
        {
            let mut slot = handoff
                .request
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if slot.is_some() {
                return false;
            }
            *slot = Some(reply);
        }
        handoff.wake.notify_one();
        if let Ok(accepted) = tokio::time::timeout(HANDOFF_DECISION_TIMEOUT, &mut decision).await {
            return accepted.unwrap_or(false);
        }
        drop(handoff.take_request());
        // Closing first makes a concurrent acceptance fail its send, unless it
        // already landed, which then must be honored.
        decision.close();
        decision.try_recv().unwrap_or(false)
    }

    /// Write another user message into the turn currently driving the
    /// retained process of `runtime_id`.
    pub(crate) async fn send_retained_message(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        provider: Provider,
        text: String,
    ) -> Result<crate::retained::MessageDelivery> {
        self.submit_retained_input(runtime_id, provider, text, None, None)
            .await
    }

    pub(crate) async fn send_identified_input(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        provider: Provider,
        id: String,
        text: String,
    ) -> Result<crate::retained::MessageDelivery> {
        self.submit_retained_input(
            runtime_id,
            provider,
            text,
            None,
            (!id.is_empty()).then_some(id),
        )
        .await
    }
    pub(crate) async fn control_retained_input(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        provider: Provider,
        id: String,
        background: bool,
    ) -> Result<crate::retained::MessageDelivery> {
        self.submit_retained_input(
            runtime_id,
            provider,
            String::new(),
            Some((id, background)),
            None,
        )
        .await
    }

    async fn submit_retained_input(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
        provider: Provider,
        text: String,
        control: Option<(String, bool)>,
        external_id: Option<String>,
    ) -> Result<crate::retained::MessageDelivery> {
        use crate::retained::MessageDelivery;
        if text.len() > self.max_prompt_bytes {
            return Err(RuntimeError::InvalidRequest {
                field: "message",
                message: format!("exceeds the {} byte limit", self.max_prompt_bytes),
            });
        }
        let Some(supervisor) = &self.codex_process_retention else {
            return Ok(MessageDelivery::Unsupported);
        };
        let Some(process) = supervisor
            .inner
            .processes
            .lock()
            .await
            .get(runtime_id)
            .cloned()
        else {
            return Ok(MessageDelivery::NotAccepting);
        };
        let sender = process
            .handoff
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let Some(sender) = sender else {
            return Ok(MessageDelivery::NotAccepting);
        };
        let (reply, mut delivered) = oneshot::channel();
        let claim = Arc::new(AtomicU8::new(MESSAGE_QUEUED));
        let message = TurnMessage {
            external_id,
            control,
            text,
            reply,
            claim: Arc::clone(&claim),
        };
        let deadline = tokio::time::Instant::now() + TURN_MESSAGE_TIMEOUT;
        match tokio::time::timeout_at(deadline, sender.send(message)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return Ok(MessageDelivery::NotAccepting),
            // Never queued, so never written.
            Err(_) => return Ok(MessageDelivery::Withdrawn),
        }
        let outcome = if let Ok(outcome) = tokio::time::timeout_at(deadline, &mut delivered).await {
            outcome
        } else {
            if claim
                .compare_exchange(
                    MESSAGE_QUEUED,
                    MESSAGE_WITHDRAWN,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return Ok(MessageDelivery::Withdrawn);
            }
            // The turn took it just in time; its write is the outcome.
            tokio::time::timeout(TURN_MESSAGE_TIMEOUT, delivered)
                .await
                .map_err(|_| RuntimeError::Timeout {
                    provider,
                    seconds: 2 * TURN_MESSAGE_TIMEOUT.as_secs(),
                })?
        };
        // A turn that ends with the message still queued never wrote it.
        outcome.unwrap_or(Ok(MessageDelivery::NotAccepting))
    }

    pub(crate) async fn dispose_retained_process(
        &self,
        runtime_id: &crate::lifecycle::RuntimeId,
    ) -> Result<()> {
        if let Some(supervisor) = &self.codex_process_retention {
            supervisor.dispose(runtime_id).await?;
        }
        Ok(())
    }

    async fn run_inner(
        &self,
        request: TurnRequest,
        events: &dyn EventSink,
        interactions: Option<&dyn InteractionHandler>,
        trace: &StartupTrace,
    ) -> Result<TurnResult> {
        self.run_inner_with_retention(None, request, events, interactions, trace)
            .await
    }

    async fn run_inner_with_retention(
        &self,
        retained_runtime_id: Option<&crate::lifecycle::RuntimeId>,
        request: TurnRequest,
        events: &dyn EventSink,
        interactions: Option<&dyn InteractionHandler>,
        trace: &StartupTrace,
    ) -> Result<TurnResult> {
        self.validate(&request)?;
        self.validate_working_directory(&request).await?;
        let provider = request.provider;
        // Only a retained process can be parked with something to continue.
        if request.continuation
            && (retained_runtime_id.is_none() || !self.process_retention_enabled(provider))
        {
            return Err(RuntimeError::NothingToContinue { provider });
        }
        let adapter = self
            .adapters
            .get(&provider)
            .cloned()
            .ok_or(RuntimeError::AdapterUnavailable { provider })?;
        if !adapter
            .permission_support()
            .supports(&request.permission_mode)
        {
            return Err(RuntimeError::InvalidRequest {
                field: "permission_mode",
                message: format!(
                    "{:?} is not supported by the configured {provider} adapter",
                    request.permission_mode
                ),
            });
        }
        let control_groups = adapter.control_groups();
        for (key, value) in &request.harness_options {
            // Codex's credential-free relay descriptor is an embedder-only
            // option validated by its adapter, not a user-selectable control.
            // Do not advertise its free-form JSON as a control-group choice.
            if key == "model_relay" && provider == Provider::Codex {
                continue;
            }
            // ACP session configuration is an opaque map validated against the
            // agent's actual setup response before prompting, not one static choice.
            if key == "config" && provider == Provider::Acp {
                continue;
            }
            if key == "service_tier" && provider == Provider::Codex {
                continue;
            }
            // Host-owned permission routing, not a model-selectable command
            // approval mode. The adapter refuses it in noninteractive exec.
            if key == "mcp_elicitations"
                && provider == Provider::Codex
                && matches!(value.as_str(), "true" | "false")
            {
                continue;
            }
            if key == "fast_mode"
                && provider == Provider::Claude
                && matches!(value.as_str(), "true" | "false")
            {
                continue;
            }
            if host_owned_option(provider, key, value) {
                continue;
            }
            let Some(group) = control_groups.iter().find(|group| group.id == *key) else {
                return Err(RuntimeError::InvalidRequest {
                    field: "harness_options",
                    message: format!("{provider} does not advertise the `{key}` control"),
                });
            };
            if !group.options.iter().any(|option| option.id == *value) {
                return Err(RuntimeError::InvalidRequest {
                    field: "harness_options",
                    message: format!("{provider} does not advertise `{value}` for `{key}`"),
                });
            }
        }
        trace.record(StartupStage::Validated);
        // A pre-cancelled turn must never race an immediately available permit
        // into spawning a provider executable.
        if request.cancellation.is_cancelled() {
            return Err(RuntimeError::Cancelled { provider });
        }
        trace.record(StartupStage::WaitingForPermit);
        let permit = tokio::select! {
            _ = request.cancellation.cancelled() => {
                return Err(RuntimeError::Cancelled { provider });
            }
            permit = self.permits.clone().acquire_owned() => permit.map_err(|_| RuntimeError::Cancelled { provider })?,
        };
        trace.record(StartupStage::PermitAcquired);
        let timeout = request.timeout;
        let process = async {
            if let (Some(runtime_id), Some(supervisor)) =
                (retained_runtime_id, &self.codex_process_retention)
            {
                self.run_retained_codex_process(
                    supervisor,
                    runtime_id,
                    adapter,
                    &request,
                    events,
                    interactions.unwrap_or(&DenyAll),
                    trace,
                    None,
                )
                .await
            } else {
                self.run_process(
                    adapter,
                    &request,
                    events,
                    interactions.unwrap_or(&DenyAll),
                    trace,
                )
                .await
            }
        };
        let result = tokio::time::timeout(timeout, process).await;
        drop(permit);
        let Ok(result) = result else {
            if let (Some(runtime_id), Some(supervisor)) =
                (retained_runtime_id, &self.codex_process_retention)
            {
                supervisor.dispose(runtime_id).await?;
            }
            return Err(RuntimeError::Timeout {
                provider,
                seconds: timeout.as_secs(),
            });
        };
        result
    }

    /// Run a turn with opt-in, bounded recovery for an application-managed
    /// sandbox profile.
    ///
    /// A denied tool step is never approved automatically. The handler first
    /// chooses an exact least-privilege change, the manager durably commits a
    /// new profile revision, and only then does the runtime resume the same
    /// provider session with a narrow retry instruction. The runtime never
    /// retries without a sandbox or changes provider permission mode.
    pub async fn run_with_sandbox_recovery(
        &self,
        mut request: TurnRequest,
        events: &dyn EventSink,
        interactions: Option<&dyn InteractionHandler>,
        recovery: &dyn SandboxRecoveryHandler,
        policy: SandboxRecoveryPolicy,
    ) -> Result<TurnResult> {
        if policy.max_retries > MAX_SANDBOX_RECOVERY_RETRIES {
            return Err(RuntimeError::InvalidRequest {
                field: "sandbox_recovery.max_retries",
                message: format!("must be at most {MAX_SANDBOX_RECOVERY_RETRIES}"),
            });
        }
        self.validate(&request)?;
        self.validate_working_directory(&request).await?;
        let provider = request.provider;
        if request.continuation {
            return Err(RuntimeError::NothingToContinue { provider });
        }
        let adapter = self
            .adapters
            .get(&provider)
            .cloned()
            .ok_or(RuntimeError::AdapterUnavailable { provider })?;
        if !adapter
            .permission_support()
            .supports(&request.permission_mode)
        {
            return Err(RuntimeError::InvalidRequest {
                field: "permission_mode",
                message: format!(
                    "{:?} is not supported by the configured {provider} adapter",
                    request.permission_mode
                ),
            });
        }
        let sandbox = request
            .sandbox
            .as_ref()
            .ok_or_else(|| RuntimeError::InvalidRequest {
                field: "sandbox",
                message: "managed sandbox recovery requires a sandbox profile".to_string(),
            })?;
        let (manager, mut profile) =
            sandbox
                .managed_parts()
                .ok_or_else(|| RuntimeError::InvalidRequest {
                    field: "sandbox",
                    message: "managed sandbox recovery requires SandboxRequest::managed"
                        .to_string(),
                })?;
        let required = sandbox.required_capabilities();
        let context = SandboxContext {
            provider,
            working_directory: request.working_directory.clone(),
        };
        let _permit = tokio::select! {
            _ = request.cancellation.cancelled() => {
                return Err(RuntimeError::Cancelled { provider });
            }
            permit = self.permits.clone().acquire_owned() => permit.map_err(|_| RuntimeError::Cancelled { provider })?,
        };

        for retry_index in 0..=policy.max_retries {
            let resolved = tokio::select! {
                _ = request.cancellation.cancelled() => {
                    return Err(RuntimeError::Cancelled { provider });
                }
                resolved = tokio::time::timeout(
                    request.interaction_timeout,
                    manager.resolve(&profile, &context),
                ) => resolved.map_err(|_| {
                    RuntimeError::Sandbox(SandboxError::ProfileTimeout {
                        manager: manager.name().to_string(),
                        operation: "profile resolution",
                        seconds: request.interaction_timeout.as_secs(),
                    })
                })??,
            };
            if resolved.profile.id != profile.id || resolved.profile.revision.is_none() {
                return Err(RuntimeError::Sandbox(SandboxError::InvalidProfile {
                    manager: manager.name().to_string(),
                    profile: profile.id,
                    message: "resolution must preserve identity and return an exact revision"
                        .to_string(),
                }));
            }
            let exact_profile = resolved.profile.clone();
            let resolved = crate::sandbox::ResolvedSandbox {
                backend: resolved.backend,
                profile: Some(exact_profile.clone()),
                required,
            };
            if !resolved.backend.capabilities().satisfies(required) {
                return Err(RuntimeError::Sandbox(SandboxError::MissingCapabilities {
                    backend: resolved.backend.name().to_string(),
                    missing: resolved.backend.capabilities().missing(required),
                }));
            }
            profile = exact_profile;
            let mut attempt = request.clone();
            attempt.sandbox = Some(resolved.as_request());
            let tracking_events = SandboxEventSink::new(events, &resolved);
            let timeout = attempt.timeout;
            let mut trace = StartupTrace::new(provider, self.startup_observer.clone());
            let result = tokio::time::timeout(
                timeout,
                self.run_process(
                    adapter.clone(),
                    &attempt,
                    &tracking_events,
                    interactions.unwrap_or(&DenyAll),
                    &trace,
                ),
            )
            .await
            .map_err(|_| RuntimeError::Timeout {
                provider,
                seconds: timeout.as_secs(),
            })
            .and_then(std::convert::identity);
            trace.finish(&result);
            let result = result?;
            let Some(violation) = tracking_events.violation() else {
                return Ok(result);
            };
            if retry_index == policy.max_retries {
                return Ok(result);
            }
            let Some(session_id) = result.session_id.clone() else {
                events
                    .emit(TurnEvent::Warning {
                        message: "sandbox access was denied, but the provider supplied no resumable session id; the step was not retried".to_string(),
                    })
                    .await?;
                return Ok(result);
            };
            let attempt_number = retry_index.saturating_add(1);
            let decision = tokio::select! {
                _ = request.cancellation.cancelled() => {
                    return Err(RuntimeError::Cancelled { provider });
                }
                decision = tokio::time::timeout(
                    request.interaction_timeout,
                    recovery.recover(SandboxRecoveryRequest {
                        profile: profile.clone(),
                        violation: violation.clone(),
                        attempt: attempt_number,
                    }),
                ) => decision.unwrap_or(SandboxRecoveryDecision::Deny {
                    reason: Some("sandbox recovery approval timed out".to_string()),
                }),
            };
            let SandboxRecoveryDecision::Retry { change } = decision else {
                return Ok(result);
            };
            let updated = tokio::select! {
                _ = request.cancellation.cancelled() => {
                    return Err(RuntimeError::Cancelled { provider });
                }
                updated = tokio::time::timeout(
                    request.interaction_timeout,
                    manager.update(
                        SandboxProfileUpdate {
                            profile: profile.clone(),
                            change: change.clone(),
                            violation: violation.clone(),
                        },
                        &context,
                    ),
                ) => updated.map_err(|_| {
                    RuntimeError::Sandbox(SandboxError::ProfileTimeout {
                        manager: manager.name().to_string(),
                        operation: "profile update",
                        seconds: request.interaction_timeout.as_secs(),
                    })
                })??,
            };
            if updated.profile.id != profile.id || updated.profile.revision.is_none() {
                return Err(RuntimeError::Sandbox(SandboxError::InvalidProfile {
                    manager: manager.name().to_string(),
                    profile: profile.id,
                    message: "update must preserve identity and return an exact revision"
                        .to_string(),
                }));
            }
            profile = updated.profile;
            events
                .emit(TurnEvent::SandboxProfileUpdated {
                    profile: profile.clone(),
                    change,
                })
                .await?;
            events
                .emit(TurnEvent::SandboxStepRetrying {
                    step_id: violation.step_id,
                    attempt: attempt_number,
                })
                .await?;
            request.session_id = Some(session_id);
            request.prompt = SANDBOX_RETRY_PROMPT.to_string();
        }
        unreachable!("bounded sandbox recovery loop always returns")
    }

    fn validate(&self, request: &TurnRequest) -> Result<()> {
        // A continuation submits no prompt.
        if !request.continuation && request.prompt.trim().is_empty() {
            return Err(RuntimeError::InvalidRequest {
                field: "prompt",
                message: "must not be empty".to_string(),
            });
        }
        if request.prompt.len() > self.max_prompt_bytes {
            return Err(RuntimeError::InvalidRequest {
                field: "prompt",
                message: format!("exceeds the {} byte limit", self.max_prompt_bytes),
            });
        }
        if request.timeout.is_zero() || request.interaction_timeout.is_zero() {
            return Err(RuntimeError::InvalidRequest {
                field: "timeout",
                message: "turn and interaction timeouts must be greater than zero".to_string(),
            });
        }
        match request.auto_compaction {
            crate::AutoCompactionPolicy::Automatic
            | crate::AutoCompactionPolicy::TokenThreshold { .. }
                if request.provider != Provider::Claude =>
            {
                return Err(RuntimeError::InvalidRequest {
                    field: "auto_compaction",
                    message: format!(
                        "{} does not support configurable automatic compaction",
                        request.provider
                    ),
                });
            }
            crate::AutoCompactionPolicy::TokenThreshold { tokens }
                if !(100_000..=1_000_000).contains(&tokens) =>
            {
                return Err(RuntimeError::InvalidRequest {
                    field: "auto_compaction",
                    message: "Claude automatic compaction threshold must be between 100000 and 1000000 tokens"
                        .to_string(),
                });
            }
            crate::AutoCompactionPolicy::ProviderDefault
            | crate::AutoCompactionPolicy::Automatic
            | crate::AutoCompactionPolicy::TokenThreshold { .. } => {}
        }
        validate_attachments(request)?;
        validate_explicit_environment(&request.environment, "environment")?;
        let capabilities = self
            .adapters
            .get(&request.provider)
            .ok_or(RuntimeError::AdapterUnavailable {
                provider: request.provider,
            })?
            .launch_context_capabilities();
        validate_launch_context(request, capabilities)?;
        if let Some(sandbox) = &request.sandbox {
            sandbox.validate()?;
        }
        let available_sandbox =
            self.transport
                .capabilities()
                .sandbox
                .union(request.sandbox.as_ref().map_or(
                    crate::SandboxCapabilities::NONE,
                    crate::SandboxRequest::capabilities,
                ));
        if !available_sandbox.satisfies(request.required_sandbox_capabilities) {
            return Err(RuntimeError::Sandbox(SandboxError::MissingCapabilities {
                backend: format!("{} execution transport", self.transport.name()),
                missing: available_sandbox.missing(request.required_sandbox_capabilities),
            }));
        }
        Ok(())
    }

    async fn validate_working_directory(&self, request: &TurnRequest) -> Result<()> {
        self.transport
            .validate_working_directory(&request.working_directory)
            .await
            .map_err(|source| RuntimeError::Transport {
                provider: request.provider,
                source,
            })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_retained_codex_process(
        &self,
        supervisor: &CodexProcessSupervisor,
        runtime_id: &crate::lifecycle::RuntimeId,
        adapter: Arc<dyn AgentAdapter>,
        request: &TurnRequest,
        events: &dyn EventSink,
        interactions: &dyn InteractionHandler,
        trace: &StartupTrace,
        // Set when this is a turn re-run on the settings its process already
        // has (see `TurnRequest::keep_background_work`): the turn as asked,
        // and the refusal it would have met, as `(turn, change, tasks)`.
        deferred: Option<(&TurnRequest, String, Vec<String>)>,
    ) -> Result<TurnResult> {
        let provider = request.provider;
        let initial_process = supervisor
            .inner
            .processes
            .lock()
            .await
            .get(runtime_id)
            .cloned();
        // The work this re-run keeps the settings for may have ended, or its
        // process gone, since the first run: a new process stops nothing now,
        // so the turn runs as asked.
        if let Some((asked, ..)) = &deferred {
            if !initial_process
                .as_deref()
                .is_some_and(|process| parked_with_background_work(adapter.as_ref(), process))
            {
                return Box::pin(self.run_retained_codex_process(
                    supervisor,
                    runtime_id,
                    adapter,
                    &as_asked(asked),
                    events,
                    interactions,
                    trace,
                    None,
                ))
                .await;
            }
        }
        // Checked before anything is prepared: a continuation never starts,
        // replaces or prompts a process.
        if request.continuation
            && !initial_process
                .as_ref()
                .is_some_and(|process| process.continuation_ready(adapter.as_ref()))
        {
            return Err(RuntimeError::NothingToContinue { provider });
        }
        let reserved_permit = if initial_process.is_some() {
            None
        } else {
            match supervisor.inner.permits.clone().try_acquire_owned() {
                Ok(permit) => Some(permit),
                Err(_) => {
                    // Decide the cold fallback before adapter or sandbox
                    // preparation: preparation may own resources and is not
                    // required to be side-effect-free.
                    return self
                        .run_process(adapter, request, events, interactions, trace)
                        .await;
                }
            }
        };
        let mut state = AdapterState::default();
        state.result.session_id.clone_from(&request.session_id);
        if provider == Provider::OpenCode {
            if let Some(initial) = &initial_process {
                adapter.prepare_retained_turn(request, &mut state, initial.process_hint)?;
            } else {
                adapter.prepare_turn(request, &mut state)?;
            }
        } else {
            adapter.prepare_turn(request, &mut state)?;
        }
        adapter.mark_retained_turn(&mut state);
        let mut spec = adapter.command_for_turn(request, &state)?;
        for (name, value) in &request.environment {
            spec.environment.insert(name.into(), value.expose().into());
        }
        // A re-run's stages were already recorded by the run before it.
        if deferred.is_none() {
            trace.record(StartupStage::CommandPrepared);
        }
        if let Some(sandbox) = &request.sandbox {
            let context = SandboxContext {
                provider,
                working_directory: request.working_directory.clone(),
            };
            spec = tokio::select! {
                _ = request.cancellation.cancelled() => return Err(RuntimeError::Cancelled { provider }),
                prepared = sandbox.prepare(context, spec) => prepared?,
            };
            if deferred.is_none() {
                trace.record(StartupStage::SandboxPrepared);
            }
        }
        let capabilities = self.transport.capabilities();
        if provider != Provider::OpenCode
            && (!spec.interactive_stdin || !capabilities.interactive_stdin)
        {
            return Err(RuntimeError::TransportCapabilityUnavailable {
                provider,
                transport: self.transport.name().to_string(),
                capability: "interactive_stdin",
                message: format!("retained {provider} requires writable provider stdin"),
            });
        }
        if !capabilities.process_tree_termination {
            return Err(RuntimeError::TransportCapabilityUnavailable {
                provider,
                transport: self.transport.name().to_string(),
                capability: "process_tree_termination",
                message: format!("retained {provider} requires complete process-tree termination"),
            });
        }
        // A Claude process switches model, effort, Fast mode, ultracode and
        // permission mode in place, so they are left out of what decides on a
        // new process.
        let claude_live =
            (provider == Provider::Claude).then(|| ClaudeLiveSettings::from_args(&spec.args));
        let fingerprint = RetainedCodexFingerprint {
            command: retained_fingerprint_command(provider, spec.clone()),
            working_directory: request.working_directory.clone(),
            model: if claude_live.is_some() {
                None
            } else {
                request.model.clone()
            },
            // Turning thinking off still needs a new one.
            reasoning: if claude_live.is_some() {
                request
                    .reasoning
                    .clone()
                    .filter(|reasoning| reasoning == "off")
            } else {
                request.reasoning.clone()
            },
            permission_mode: if claude_live.is_some() {
                crate::PermissionMode::Default
            } else {
                request.permission_mode.clone()
            },
            harness_options: retained_fingerprint_options(
                provider,
                &request.harness_options,
                claude_live.is_some(),
            ),
            launch_context: request.launch_context.clone(),
            auto_compaction: request.auto_compaction,
            required_sandbox_capabilities: request.required_sandbox_capabilities,
        };

        let mut settings_switch = None;
        // Why a continuation can't run in its own permission mode, and the mode
        // it runs in, when known.
        let mut mode_kept: Option<(String, Option<String>)> = None;
        // This turn on the process's own model, reasoning and auto-compaction
        // policy, when only those would replace a process that still runs
        // background work.
        let mut kept_turn = None;
        // A re-run whose reason to keep the settings went while it prepared.
        let mut run_as_asked = false;
        let previous = {
            let mut processes = supervisor.inner.processes.lock().await;
            if deferred.is_some()
                && !processes
                    .get(runtime_id)
                    .is_some_and(|process| parked_with_background_work(adapter.as_ref(), process))
            {
                run_as_asked = true;
                None
            } else {
                match processes.get(runtime_id) {
                    Some(process) if process.usable.load(Ordering::Acquire) => {
                        // A continuation resumes the parked process as it is,
                        // in this turn's permission mode; its other settings
                        // apply from the next prompt on.
                        let live = process.claude_settings.as_ref().zip(claude_live.as_ref());
                        if let (Some((settings, _)), Some(reported)) =
                            (live, process.handoff.permission_mode(adapter.as_ref()))
                        {
                            settings.note_permission_mode(&reported);
                        }
                        let reuse = if request.continuation {
                            let switch = live.map_or(Ok(None), |(settings, (wanted, _))| {
                                settings.permission_switch(wanted)
                            });
                            // The answer is never given up for its mode.
                            Ok(switch.unwrap_or_else(|reason| {
                                let running = live.and_then(|(it, _)| it.permission_mode());
                                mode_kept = Some((reason, running));
                                None
                            }))
                        } else if process.fingerprint == fingerprint {
                            live.map_or(Ok(None), |(settings, (wanted, _))| {
                                settings.switch_to(wanted).map(|requests| {
                                    (!requests.is_empty()).then(|| (Some(wanted.clone()), requests))
                                })
                            })
                        } else {
                            Err(describe_restart(&process.fingerprint, &fingerprint))
                        };
                        match reuse {
                            Ok(switch) => {
                                settings_switch = switch;
                                None
                            }
                            // Never stop background work nobody asked to stop.
                            Err(change) => {
                                if let Some(tasks) =
                                    retained_background_tasks(adapter.as_ref(), process)
                                {
                                    // A re-run that still does not match reports
                                    // what the turn itself asked for.
                                    let (change, tasks) = deferred
                                        .as_ref()
                                        .map_or((change, tasks), |(_, change, tasks)| {
                                            (change.clone(), tasks.clone())
                                        });
                                    let kept = (request.keep_background_work && deferred.is_none())
                                        .then(|| {
                                            with_retained_turn_settings(
                                                request,
                                                &process.fingerprint,
                                                &fingerprint,
                                                process.claude_settings.as_ref().zip(
                                                    claude_live.as_ref().map(|(wanted, _)| wanted),
                                                ),
                                            )
                                        })
                                        .flatten();
                                    let Some(kept) = kept else {
                                        return Err(RuntimeError::RestartWouldStopBackgroundWork {
                                            provider,
                                            change,
                                            tasks,
                                        });
                                    };
                                    kept_turn = Some((kept, change, tasks));
                                    None
                                } else {
                                    processes.remove(runtime_id)
                                }
                            }
                        }
                    }
                    Some(_) => processes.remove(runtime_id),
                    None => None,
                }
            }
        };
        if run_as_asked {
            if let Some((asked, ..)) = &deferred {
                drop(reserved_permit);
                return Box::pin(self.run_retained_codex_process(
                    supervisor,
                    runtime_id,
                    adapter,
                    &as_asked(asked),
                    events,
                    interactions,
                    trace,
                    None,
                ))
                .await;
            }
        }
        if let Some((kept, change, tasks)) = kept_turn {
            drop(reserved_permit);
            return Box::pin(self.run_retained_codex_process(
                supervisor,
                runtime_id,
                adapter,
                &kept,
                events,
                interactions,
                trace,
                Some((request, change, tasks)),
            ))
            .await;
        }
        let mut available_permit = reserved_permit;
        if let Some(previous) = previous {
            // Transfer the slot before teardown. This makes a configuration
            // replacement atomic with respect to pool capacity: another
            // runtime cannot steal the released slot after sandbox preparation.
            if available_permit.is_none() {
                available_permit = previous.permit.lock().await.take();
            }
            previous.terminate().await?;
        }

        let mut existing = supervisor
            .inner
            .processes
            .lock()
            .await
            .get(runtime_id)
            .cloned();
        if let Some(candidate) = existing.clone() {
            if *candidate.session_id.lock().await != request.session_id {
                supervisor.remove_if_same(runtime_id, &candidate).await;
                if available_permit.is_none() {
                    available_permit = candidate.permit.lock().await.take();
                }
                let terminated = candidate.terminate().await;
                // Taken only once `terminate` held the I/O: a frame the parked
                // supervisor was still parsing may have finished a task, and a
                // supervisor that retired the process first took the tasks to
                // announce them itself. Removed from the pool, the process's
                // tasks are gone even when terminating it failed.
                supervisor.announce_parked_end(
                    runtime_id,
                    candidate.take_parked_task_ids(adapter.as_ref()),
                    ParkedProcessEndReason::Replaced,
                );
                terminated?;
                existing = None;
            }
        }
        let mut prepared_protocol_streams = None;
        let mut prefetched_lines = std::collections::VecDeque::new();
        let mut preflight_events = Vec::new();
        let mut claimed_generation = None;
        let mut inherited_state = None;
        let mut parked_output = ParkedOutput::default();
        // Answers to a settings switch already showed the process is live.
        let mut settings_switched = false;
        if provider == Provider::Claude {
            if let Some(candidate) = existing.clone() {
                let claim = candidate.claim().await;
                claimed_generation = claim;
                if let (Some(generation), Some((target, requests)), Some(settings)) = (
                    claim,
                    settings_switch.take(),
                    candidate.claude_settings.as_ref(),
                ) {
                    // Nothing may fail between a continuation's claim and its
                    // cleanup: the process holds the only copy of the answer.
                    if !request.continuation {
                        events
                            .emit(TurnEvent::ProviderProcessStatus {
                                status: crate::ProviderProcessStatus::Checking,
                                message: "Switching the retained Claude process to this turn's \
                                          model, effort, Fast mode, ultracode and permission \
                                          mode."
                                    .to_string(),
                            })
                            .await?;
                    }
                    let mut unsolicited = std::collections::VecDeque::new();
                    let switched = switch_claude_settings(
                        adapter.as_ref(),
                        provider,
                        &candidate,
                        generation,
                        requests,
                        self.event_line_limit(provider),
                        &mut unsolicited,
                    )
                    .await;
                    match switched {
                        Ok(()) => {
                            settings.set_current(target);
                            settings_switched = true;
                            prefetched_lines.extend(unsolicited);
                        }
                        Err(failure) if request.continuation => {
                            let running = settings.permission_mode().filter(|_| failure.refused);
                            mode_kept = Some((failure.reason, running));
                            settings.set_current(None);
                            prefetched_lines.extend(unsolicited);
                        }
                        Err(SwitchFailure { reason, .. }) => {
                            settings.set_current(None);
                            if let Some(tasks) =
                                retained_background_tasks(adapter.as_ref(), &candidate)
                            {
                                // Give the process back to its background work.
                                tokio::spawn(supervise_parked_retained_process(
                                    adapter.clone(),
                                    supervisor.clone(),
                                    runtime_id.clone(),
                                    Arc::clone(&candidate),
                                    generation,
                                    provider,
                                    supervisor.inner.config.idle_timeout,
                                    self.event_line_limit(provider),
                                ));
                                return Err(RuntimeError::RestartWouldStopBackgroundWork {
                                    provider,
                                    change: format!(
                                        "this turn's settings, which it could not switch in \
                                         place ({reason})"
                                    ),
                                    tasks,
                                });
                            }
                            supervisor.remove_if_same(runtime_id, &candidate).await;
                            if available_permit.is_none() {
                                available_permit = candidate.permit.lock().await.take();
                            }
                            candidate.terminate().await?;
                            existing = None;
                            claimed_generation = None;
                            events
                                .emit(TurnEvent::ProviderProcessStatus {
                                    status: crate::ProviderProcessStatus::Replacing,
                                    message: format!(
                                        "The retained Claude process could not switch to this \
                                         turn's settings ({reason}); starting a replacement."
                                    ),
                                })
                                .await?;
                        }
                    }
                }
                // A process handed off by the previous turn was streaming
                // background work until a moment ago, and that output may
                // already be queued ahead of any probe response. It is live
                // by construction, so it skips the probe.
                inherited_state =
                    claimed_generation.and_then(|_| candidate.handoff.take_inherited());
                if inherited_state.is_some() {
                    parked_output = candidate.handoff.take_parked();
                }
                if request.continuation && inherited_state.is_none() {
                    // Retired or claimed since the check above.
                    if let Some(generation) = claimed_generation {
                        self.retain_idle_process(
                            adapter.clone(),
                            supervisor,
                            runtime_id,
                            Arc::clone(&candidate),
                            generation,
                            provider,
                        );
                    }
                    return Err(RuntimeError::NothingToContinue { provider });
                }
            }
            if let Some(candidate) = existing
                .clone()
                .filter(|_| inherited_state.is_none() && !settings_switched)
            {
                events
                    .emit(TurnEvent::ProviderProcessStatus {
                        status: crate::ProviderProcessStatus::Checking,
                        message: "Checking the retained Claude process before sending the prompt."
                            .to_string(),
                    })
                    .await?;
                let claim = claimed_generation;
                let request_id =
                    format!("temps-agent-runtime-health-{}", claim.unwrap_or_default());
                let probe = serde_json::to_vec(&serde_json::json!({
                    "type": "control_request",
                    "request_id": request_id,
                    "request": { "subtype": "mcp_status" }
                }))
                .map_err(|error| RuntimeError::Protocol {
                    provider,
                    message: format!("could not encode Claude health probe: {error}"),
                })?;
                let health_timeout = supervisor
                    .inner
                    .config
                    .initialization_timeout
                    .min(Duration::from_secs(3));
                let healthy = claim.is_some() && {
                    let mut guard = candidate.io.lock().await;
                    if let Some(io) = guard.as_mut() {
                        let exchange = async {
                            write_provider_frames(
                                provider,
                                Some(&mut io.stdin),
                                &[probe],
                                "health probe",
                            )
                            .await?;
                            read_bounded_retained_line(
                                &mut io.reader,
                                self.event_line_limit(provider),
                            )
                            .await
                            .map_err(|source| {
                                RuntimeError::ProcessIo {
                                    provider,
                                    stream: "stdout read",
                                    source,
                                }
                            })
                        };
                        tokio::time::timeout(health_timeout, exchange)
                            .await
                            .ok()
                            .and_then(std::result::Result::ok)
                            .flatten()
                            .and_then(|line| serde_json::from_str::<serde_json::Value>(&line).ok())
                            .is_some_and(|frame| {
                                frame
                                    .pointer("/response/request_id")
                                    .and_then(serde_json::Value::as_str)
                                    == Some(request_id.as_str())
                                    && frame
                                        .pointer("/response/subtype")
                                        .and_then(serde_json::Value::as_str)
                                        == Some("success")
                            })
                    } else {
                        false
                    }
                };
                if !healthy {
                    supervisor.remove_if_same(runtime_id, &candidate).await;
                    if available_permit.is_none() {
                        available_permit = candidate.permit.lock().await.take();
                    }
                    candidate.terminate().await?;
                    existing = None;
                    claimed_generation = None;
                    events
                        .emit(TurnEvent::ProviderProcessStatus {
                            status: crate::ProviderProcessStatus::Replacing,
                            message: "The retained Claude process stopped responding before prompt submission; starting a replacement.".to_string(),
                        })
                        .await?;
                }
            }
        } else if provider == Provider::OpenCode {
            if let Some(candidate) = existing.clone() {
                // Handshake parsing can record a terminal failure. Keep it in
                // disposable state until every pre-prompt step succeeds so a
                // replacement never inherits failure from the stale server.
                let mut preflight_state = AdapterState::default();
                preflight_state
                    .result
                    .session_id
                    .clone_from(&request.session_id);
                adapter.prepare_retained_turn(
                    request,
                    &mut preflight_state,
                    candidate.process_hint,
                )?;
                adapter.mark_retained_turn(&mut preflight_state);
                events
                    .emit(TurnEvent::ProviderProcessStatus {
                        status: crate::ProviderProcessStatus::Checking,
                        message: "Checking the retained OpenCode server before sending the prompt."
                            .to_string(),
                    })
                    .await?;
                claimed_generation = candidate.claim().await;
                let health_timeout = supervisor
                    .inner
                    .config
                    .initialization_timeout
                    .min(Duration::from_secs(3));
                let health = tokio::time::timeout(health_timeout, async {
                    if claimed_generation.is_none() {
                        return Err(RuntimeError::Protocol {
                            provider,
                            message: "the retained OpenCode server was retired while idle"
                                .to_string(),
                        });
                    }
                    let streams = adapter.attach(request, &state).await?.ok_or_else(|| {
                        RuntimeError::Protocol {
                            provider,
                            message:
                                "retained OpenCode adapter did not provide HTTP bridge streams"
                                    .to_string(),
                        }
                    })?;
                    let mut writer = FrameWriter::new(streams.writer);
                    let mut reader = BufReader::new(streams.reader);
                    let mut pending_events = Vec::new();
                    loop {
                        let line = read_bounded_retained_line(
                            &mut reader,
                            self.event_line_limit(provider),
                        )
                        .await
                        .map_err(|source| RuntimeError::ProcessIo {
                            provider,
                            stream: "HTTP bridge read",
                            source,
                        })?
                        .ok_or_else(|| RuntimeError::Protocol {
                            provider,
                            message: "OpenCode's pre-prompt bridge closed".to_string(),
                        })?;
                        let kind = serde_json::from_str::<serde_json::Value>(&line)
                            .ok()
                            .and_then(|frame| {
                                frame
                                    .get("type")
                                    .and_then(serde_json::Value::as_str)
                                    .map(str::to_owned)
                            });
                        if kind.as_deref() == Some("@subscribed") {
                            break Ok::<_, RuntimeError>((writer, reader, line, pending_events));
                        }
                        let output = adapter.parse_line(&line, &mut preflight_state)?;
                        if output.terminal || output.interaction.is_some() {
                            return Err(RuntimeError::Protocol {
                                provider,
                                message: "OpenCode failed before prompt submission".to_string(),
                            });
                        }
                        pending_events.extend(output.events);
                        write_provider_frames(
                            provider,
                            Some(&mut writer),
                            &output.writes,
                            "OpenCode preflight",
                        )
                        .await?;
                        write_optional_frames(Some(&mut writer), &output.optional_writes).await;
                    }
                })
                .await;
                if let Ok(Ok((writer, reader, line, pending_events))) = health {
                    state = preflight_state;
                    prepared_protocol_streams = Some((writer, reader));
                    prefetched_lines.push_back(line);
                    preflight_events = pending_events;
                } else {
                    supervisor.remove_if_same(runtime_id, &candidate).await;
                    if available_permit.is_none() {
                        available_permit = candidate.permit.lock().await.take();
                    }
                    candidate.terminate().await?;
                    existing = None;
                    claimed_generation = None;
                    events.emit(TurnEvent::ProviderProcessStatus {
                            status: crate::ProviderProcessStatus::Replacing,
                            message: "The retained OpenCode server stopped responding before prompt submission; starting a replacement.".to_string(),
                        }).await?;
                }
            }
        } else if let Some(candidate) = existing.clone() {
            claimed_generation = candidate.claim().await;
            if provider == Provider::Acp && claimed_generation.is_some() {
                inherited_state = candidate.handoff.take_inherited();
            }
            if claimed_generation.is_none() {
                // Its idle supervisor retired it after the lookup above.
                supervisor.remove_if_same(runtime_id, &candidate).await;
                if available_permit.is_none() {
                    available_permit = candidate.permit.lock().await.take();
                }
                candidate.terminate().await?;
                existing = None;
            }
        }
        // Whatever retired or replaced the parked process since the check on
        // entry, a continuation never starts a new one: it would have nothing
        // to resume and would send the provider an empty prompt.
        if request.continuation && inherited_state.is_none() {
            return Err(RuntimeError::NothingToContinue { provider });
        }
        let retained = if let Some(existing) = existing {
            existing
        } else {
            // The kept process went (it failed its check, or was retired), and
            // its work with it: a new one stops nothing, so it starts as asked.
            if let Some((asked, ..)) = &deferred {
                // Its capacity goes back to the pool for that run to take.
                drop(available_permit);
                return Box::pin(self.run_retained_codex_process(
                    supervisor,
                    runtime_id,
                    adapter,
                    &as_asked(asked),
                    events,
                    interactions,
                    trace,
                    None,
                ))
                .await;
            }
            if available_permit.is_none() {
                if let Some(initial) = &initial_process {
                    available_permit = initial.permit.lock().await.take();
                    initial.terminate().await?;
                }
            }
            let permit = if let Some(permit) = available_permit {
                permit
            } else {
                supervisor
                    .inner
                    .permits
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| RuntimeError::Transport {
                        provider,
                        source: TransportError::new(
                            TransportErrorKind::SpawnFailed,
                            self.transport.name(),
                            "retain_process",
                            format!(
                                "retained {provider} capacity changed while preparing the process"
                            ),
                            true,
                        ),
                    })?
            };
            let program = spec.program.clone();
            let mut process = self
                .transport
                .spawn(TransportSpawnRequest {
                    command: spec.clone(),
                    working_directory: request.working_directory.clone(),
                })
                .await
                .map_err(|source| {
                    if source.kind == TransportErrorKind::ExecutableNotFound {
                        RuntimeError::ExecutableNotFound {
                            provider,
                            executable: program.display().to_string(),
                        }
                    } else {
                        RuntimeError::Transport {
                            provider,
                            source: redact_transport_error(source, &request.environment),
                        }
                    }
                })?;
            trace.record(StartupStage::ProcessSpawned);
            // From this point until the process is registered, every fallible
            // setup step must explicitly terminate the child.
            let setup_result: Result<_> = async {
                let mut stdin = if provider == Provider::OpenCode {
                    let (writer, _reader) = tokio::io::duplex(1);
                    FrameWriter::new(Box::new(writer) as crate::TransportWriter)
                } else {
                    FrameWriter::new(process.take_stdin().ok_or_else(|| {
                        RuntimeError::Protocol {
                            provider,
                            message: "retained provider process did not expose stdin".to_string(),
                        }
                    })?)
                };
                if let Some(initial) = &spec.initial_stdin {
                    write_provider_frames(
                        provider,
                        Some(&mut stdin),
                        std::slice::from_ref(initial),
                        "initial input",
                    )
                    .await?;
                    trace.record(StartupStage::InitialInputWritten);
                }
                let stdout = process
                    .take_stdout()
                    .ok_or_else(|| RuntimeError::Protocol {
                        provider,
                        message: format!("retained {provider} process did not expose stdout"),
                    })?;
                let stderr = process
                    .take_stderr()
                    .ok_or_else(|| RuntimeError::Protocol {
                        provider,
                        message: format!("retained {provider} process did not expose stderr"),
                    })?;
                let (stdin, reader, stdout_task) = if provider == Provider::OpenCode {
                    let streams = adapter.attach(request, &state).await?.ok_or_else(|| {
                        RuntimeError::Protocol {
                            provider,
                            message:
                                "retained OpenCode adapter did not provide HTTP bridge streams"
                                    .to_string(),
                        }
                    })?;
                    (
                        FrameWriter::new(streams.writer),
                        BufReader::new(streams.reader),
                        Some(tokio::spawn(crate::process::bounded_stderr(
                            stdout,
                            STDERR_TAIL_BYTES,
                        ))),
                    )
                } else {
                    (stdin, BufReader::new(stdout), None)
                };
                Ok((stdin, reader, stdout_task, stderr))
            }
            .await;
            let (stdin, reader, stdout_task, stderr) = match setup_result {
                Ok(parts) => parts,
                Err(error) => {
                    let _ = process.terminate().await;
                    return Err(error);
                }
            };
            let retained = Arc::new(RetainedCodexProcess {
                provider,
                fingerprint,
                claude_settings: claude_live.map(|(launch, bypass_allowed)| {
                    ClaudeProcessSettings {
                        current: Mutex::new(Some(launch.clone())),
                        launch,
                        bypass_allowed,
                    }
                }),
                io: AsyncMutex::new(Some(RetainedCodexIo {
                    process,
                    stdin,
                    reader,
                    stderr_task: Some(crate::process::StderrCapture::spawn(
                        stderr,
                        STDERR_TAIL_BYTES,
                    )),
                    launch_secrets: diagnostic_launch_secrets(
                        &request.environment,
                        &spec.environment,
                    ),
                    launch_environment_cleared: spec.clear_environment,
                    stdout_task,
                })),
                generation: AtomicU64::new(0),
                usable: AtomicBool::new(true),
                process_hint: adapter.retained_process_hint(&state),
                session_id: AsyncMutex::new(request.session_id.clone()),
                permit: AsyncMutex::new(Some(permit)),
                handoff: RetainedHandoff::default(),
            });
            supervisor
                .inner
                .processes
                .lock()
                .await
                .insert(runtime_id.clone(), Arc::clone(&retained));
            retained
        };

        let generation = claimed_generation
            .unwrap_or_else(|| retained.generation.fetch_add(1, Ordering::AcqRel) + 1);
        let mut cleanup = RetainedTurnCleanup {
            armed: true,
            supervisor: supervisor.clone(),
            runtime_id: runtime_id.clone(),
            process: Arc::clone(&retained),
        };
        // A re-run reaching here has its kept process (a new one runs as
        // asked): say what waits, and for what. Cleanup is armed, so a
        // failure to tell the caller ends the turn like any other failure.
        if let Some((_, change, tasks)) = deferred {
            events
                .emit(TurnEvent::SettingsDeferred { change, tasks })
                .await?;
        }
        if let Some((reason, running)) = mode_kept {
            report_kept_permission_mode(events, running, &reason).await?;
        }
        let mut io_guard = retained.io.lock().await;
        let io = io_guard.as_mut().ok_or_else(|| RuntimeError::Protocol {
            provider,
            message: format!("retained {provider} process is no longer available"),
        })?;
        // Classification can change without changing the command fingerprint.
        // Once this process has seen a value as secret, later turns and
        // continuations must never downgrade it. Deduplicate by raw value so
        // repeated turns do not grow the lifetime set.
        io.launch_secrets.extend(diagnostic_launch_secrets(
            &request.environment,
            &spec.environment,
        ));
        io.launch_secrets
            .sort_unstable_by(|a, b| a.expose().cmp(b.expose()));
        io.launch_secrets.dedup_by(|a, b| a.expose() == b.expose());
        let reused = generation > 1;
        if let Some(previous) = inherited_state.take() {
            if request.continuation {
                // The answer belongs to the exchange the parked state tracks,
                // and that state already holds what was parsed of it.
                state = previous;
                if state.result.session_id.is_none() {
                    state.result.session_id.clone_from(&request.session_id);
                }
            } else {
                adapter.inherit_retained_handoff(previous, &mut state);
            }
        }
        if reused && !request.continuation {
            if provider == Provider::OpenCode {
                if let Some((writer, reader)) = prepared_protocol_streams.take() {
                    io.stdin = writer;
                    io.reader = reader;
                } else {
                    let streams = adapter.attach(request, &state).await?.ok_or_else(|| {
                        RuntimeError::Protocol {
                            provider,
                            message:
                                "retained OpenCode adapter did not provide HTTP bridge streams"
                                    .to_string(),
                        }
                    })?;
                    io.stdin = FrameWriter::new(streams.writer);
                    io.reader = BufReader::new(streams.reader);
                }
            }
            if provider != Provider::OpenCode {
                let start = if provider == Provider::Claude {
                    spec.initial_stdin.clone()
                } else {
                    adapter.retained_turn_start(&state)?
                }
                .ok_or_else(|| RuntimeError::Protocol {
                    provider,
                    message: format!("configured {provider} adapter cannot start a retained turn"),
                })?;
                write_provider_frames(
                    provider,
                    Some(&mut io.stdin),
                    std::slice::from_ref(&start),
                    "retained turn start",
                )
                .await?;
            }
        }
        trace.record(StartupStage::StreamsAttached);
        for event in preflight_events {
            events.emit(event).await?;
        }
        // Background work kept running while no turn owned the process; its
        // output belongs to the conversation, so this turn delivers it first.
        if parked_output.dropped_events > 0 {
            events
                .emit(TurnEvent::Warning {
                    message: format!(
                        "{} background event(s) were dropped while no turn was running",
                        parked_output.dropped_events
                    ),
                })
                .await?;
        }
        if parked_output.declined_interactions > 0 {
            events
                .emit(TurnEvent::Warning {
                    message: format!(
                        "{} background request(s) were denied because {} were already \
                         waiting for this turn",
                        parked_output.declined_interactions, MAX_PARKED_INTERACTIONS
                    ),
                })
                .await?;
        }
        for event in parked_output.events {
            events.emit(event).await?;
        }
        // A continuation whose answer finished while parked has nothing left
        // to read: the events above were all of it.
        let result = if request.continuation
            && parked_output.interactions.is_empty()
            && !adapter.retained_follow_up_pending(&state)
        {
            complete_retained_turn(adapter.as_ref(), request, events, state, &io.launch_secrets)
                .await
        } else {
            self.drive_retained_codex_turn(
                adapter.as_ref(),
                request,
                events,
                interactions,
                trace,
                io,
                &retained.handoff,
                supervisor.inner.config,
                state,
                prefetched_lines,
                parked_output.interactions,
            )
            .await
        };
        drop(io_guard);
        retained.handoff.ready.store(false, Ordering::Release);
        match result {
            Ok(RetainedTurnEnd::Retired(result)) => {
                // Keep the cleanup guard armed: it removes this generation
                // from the pool. The process tree was already terminated.
                Ok(result)
            }
            Ok(RetainedTurnEnd::HandedOff(result, carried)) => {
                *retained.session_id.lock().await = result.session_id.clone();
                cleanup.disarm();
                self.park_retained_process(
                    adapter.clone(),
                    supervisor,
                    runtime_id,
                    retained,
                    generation,
                    provider,
                    *carried,
                );
                Ok(result)
            }
            Ok(RetainedTurnEnd::Interrupted(carried)) => {
                retained
                    .session_id
                    .lock()
                    .await
                    .clone_from(&carried.result.session_id);
                cleanup.disarm();
                if adapter.retained_background_work(&carried) {
                    self.park_retained_process(
                        adapter.clone(),
                        supervisor,
                        runtime_id,
                        retained,
                        generation,
                        provider,
                        *carried,
                    );
                } else {
                    self.retain_idle_process(
                        adapter.clone(),
                        supervisor,
                        runtime_id,
                        retained,
                        generation,
                        provider,
                    );
                }
                Err(RuntimeError::Cancelled { provider })
            }
            Ok(RetainedTurnEnd::Completed(result, carried)) => {
                *retained.session_id.lock().await = result.session_id.clone();
                cleanup.disarm();
                if provider == Provider::Acp {
                    *retained
                        .handoff
                        .inherited
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = carried.map(|s| *s);
                    self.retain_idle_process(
                        adapter.clone(),
                        supervisor,
                        runtime_id,
                        retained,
                        generation,
                        provider,
                    );
                } else if let Some(carried) = carried {
                    self.park_retained_process(
                        adapter.clone(),
                        supervisor,
                        runtime_id,
                        retained,
                        generation,
                        provider,
                        *carried,
                    );
                } else {
                    self.retain_idle_process(
                        adapter.clone(),
                        supervisor,
                        runtime_id,
                        retained,
                        generation,
                        provider,
                    );
                }
                Ok(result)
            }
            Err(error) => Err(error),
        }
    }

    /// Keep a process whose turn ended with nothing running, until it expires.
    fn retain_idle_process(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        supervisor: &CodexProcessSupervisor,
        runtime_id: &crate::lifecycle::RuntimeId,
        retained: Arc<RetainedCodexProcess>,
        generation: u64,
        provider: Provider,
    ) {
        let runtime_id = runtime_id.clone();
        let supervisor = supervisor.clone();
        let idle_timeout = supervisor.inner.config.idle_timeout;
        if provider == Provider::OpenCode {
            tokio::spawn(async move {
                tokio::time::sleep(idle_timeout).await;
                if retained.retire_if_unclaimed(generation).await {
                    supervisor.remove_if_same(&runtime_id, &retained).await;
                    let _ = retained.terminate().await;
                }
            });
        } else {
            tokio::spawn(supervise_idle_retained_process(
                adapter,
                supervisor,
                runtime_id,
                retained,
                generation,
                provider,
                idle_timeout,
                self.event_line_limit(provider),
            ));
        }
    }

    /// Keep a process whose background work outlives its turn, buffering that
    /// work's output for the next turn, which inherits `carried`.
    #[allow(clippy::too_many_arguments)]
    fn park_retained_process(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        supervisor: &CodexProcessSupervisor,
        runtime_id: &crate::lifecycle::RuntimeId,
        retained: Arc<RetainedCodexProcess>,
        generation: u64,
        provider: Provider,
        carried: AdapterState,
    ) {
        *retained
            .handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(carried);
        let idle_timeout = supervisor.inner.config.idle_timeout;
        tokio::spawn(supervise_parked_retained_process(
            adapter,
            supervisor.clone(),
            runtime_id.clone(),
            retained,
            generation,
            provider,
            idle_timeout,
            self.event_line_limit(provider),
        ));
    }

    /// Drive one retained turn, accepting messages sent into it while it runs.
    #[allow(clippy::too_many_arguments)]
    async fn drive_retained_codex_turn(
        &self,
        adapter: &dyn AgentAdapter,
        request: &TurnRequest,
        events: &dyn EventSink,
        interactions: &dyn InteractionHandler,
        trace: &StartupTrace,
        io: &mut RetainedCodexIo,
        handoff: &RetainedHandoff,
        retention: ProviderProcessRetention,
        state: AdapterState,
        prefetched_lines: std::collections::VecDeque<String>,
        parked_interactions: Vec<InteractionRequest>,
    ) -> Result<RetainedTurnEnd> {
        let (sender, mut messages) = mpsc::channel(TURN_MESSAGE_QUEUE);
        handoff.set_messages(Some(sender));
        let result = self
            .drive_retained_turn_frames(
                adapter,
                request,
                events,
                interactions,
                trace,
                io,
                handoff,
                retention,
                state,
                prefetched_lines,
                parked_interactions,
                &mut messages,
            )
            .await;
        handoff.set_messages(None);
        messages.close();
        while let Ok(message) = messages.try_recv() {
            let _ = message
                .reply
                .send(Ok(crate::retained::MessageDelivery::NotAccepting));
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn drive_retained_turn_frames(
        &self,
        adapter: &dyn AgentAdapter,
        request: &TurnRequest,
        events: &dyn EventSink,
        interactions: &dyn InteractionHandler,
        trace: &StartupTrace,
        io: &mut RetainedCodexIo,
        handoff: &RetainedHandoff,
        retention: ProviderProcessRetention,
        mut state: AdapterState,
        mut prefetched_lines: std::collections::VecDeque<String>,
        parked_interactions: Vec<InteractionRequest>,
        messages: &mut mpsc::Receiver<TurnMessage>,
    ) -> Result<RetainedTurnEnd> {
        let provider = request.provider;
        let mut first_output = true;
        // A continuation resumes an exchange already under way, so it is
        // past initialization from its first moment.
        let mut saw_semantic_activity =
            request.continuation || handoff.initialized.load(Ordering::Acquire);
        let mut turn_submitted = !matches!(provider, Provider::OpenCode | Provider::Acp)
            || handoff.initialized.load(Ordering::Acquire);
        let mut last_semantic_activity = tokio::time::Instant::now();
        let mut first_text = true;
        let mut process_ready = false;
        if provider == Provider::Acp && handoff.initialized.load(Ordering::Acquire) {
            events
                .emit(TurnEvent::ProviderProcessStatus {
                    status: crate::ProviderProcessStatus::Ready,
                    message: "Using the existing ACP session".into(),
                })
                .await?;
            process_ready = true;
        }
        // Requests background work raised while no turn owned the process.
        for interaction in parked_interactions {
            if self
                .answer_retained_interaction(
                    adapter,
                    request,
                    interactions,
                    io,
                    &mut state,
                    messages,
                    interaction,
                )
                .await?
            {
                return self
                    .settle_retained_interrupt(adapter, request, events, io, state)
                    .await;
            }
            // The answer is progress, and the provider needs time to act on it.
            last_semantic_activity = tokio::time::Instant::now();
        }
        let mut settlement_deadline = None;
        loop {
            if adapter.completion_pending(&state) {
                settlement_deadline.get_or_insert_with(|| {
                    tokio::time::Instant::now() + COMPLETION_SETTLEMENT_TIMEOUT
                });
            } else {
                settlement_deadline = None;
            }
            if settlement_deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                return Err(RuntimeError::Timeout {
                    provider,
                    seconds: 30,
                });
            }
            let inactivity_timeout = if !saw_semantic_activity || !turn_submitted {
                retention.initialization_timeout
            } else {
                retention
                    .active_inactivity_timeout
                    .unwrap_or(request.timeout)
            };
            let starting = !saw_semantic_activity || !turn_submitted;
            let timed_out = || {
                if settlement_deadline
                    .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
                {
                    return RuntimeError::Timeout {
                        provider,
                        seconds: COMPLETION_SETTLEMENT_TIMEOUT.as_secs(),
                    };
                }
                if starting {
                    RuntimeError::StartupTimeout {
                        provider,
                        seconds: inactivity_timeout.as_secs(),
                    }
                } else {
                    RuntimeError::Timeout {
                        provider,
                        seconds: inactivity_timeout.as_secs(),
                    }
                }
            };
            let deadline = settlement_deadline
                .map_or(last_semantic_activity + inactivity_timeout, |settlement| {
                    settlement.min(last_semantic_activity + inactivity_timeout)
                });
            let frame = if let Some(line) = prefetched_lines.pop_front() {
                Some(ProviderFrame::Line(line))
            } else {
                let handoff_ready = adapter.retained_handoff_ready(&state);
                handoff.ready.store(handoff_ready, Ordering::Release);
                // A turn that has answered and is held open only by
                // background work stops waiting for it after the configured
                // quiet period (never later than the inactivity deadline).
                let held_quiet = retention
                    .held_task_quiet_timeout
                    .filter(|quiet| handoff_ready && *quiet < inactivity_timeout);
                // Anchored to semantic activity like the inactivity deadline,
                // so frames that carry nothing cannot postpone it. While armed
                // it replaces that deadline: it is the shorter bound on a
                // turn whose work is already done.
                let grace = adapter.retained_completion_grace(&state);
                let held_quiet = held_quiet.filter(|_| grace.is_none());
                let quiet_completion = grace
                    .or(held_quiet)
                    .map(|quiet| last_semantic_activity + quiet);
                // Wait for the next frame to begin without consuming it, so a
                // hand-off or a quiet completion never splits a frame that
                // the process (and the next turn) still owns.
                tokio::select! {
                    _ = request.cancellation.cancelled() => {
                        return self
                            .settle_retained_interrupt(adapter, request, events, io, state)
                            .await;
                    }
                    available = io.reader.fill_buf() => {
                        available.map(|_| ()).map_err(|source| RuntimeError::ProcessIo {
                            provider,
                            stream: "stdout read",
                            source,
                        })?;
                    }
                    _ = tokio::time::sleep_until(deadline), if quiet_completion.is_none() => {
                        return Err(timed_out());
                    }
                    () = handoff.wake.notified() => {
                        if handoff.answer(adapter, &state) {
                            handoff.ready.store(false, Ordering::Release);
                            let result = std::mem::take(&mut state.result);
                            return Ok(RetainedTurnEnd::HandedOff(result, Box::new(state)));
                        }
                        continue;
                    }
                    Some(message) = messages.recv() => {
                        deliver_turn_message(adapter, provider, &mut io.stdin, &mut state, message)
                            .await?;
                        last_semantic_activity = tokio::time::Instant::now();
                        continue;
                    }
                    () = tokio::time::sleep_until(quiet_completion.unwrap_or(deadline)), if quiet_completion.is_some() => {
                        if let Some(quiet) = held_quiet {
                            events
                                .emit(TurnEvent::Warning {
                                    message: held_work_warning(
                                        quiet,
                                        &adapter.retained_background_summary(&state),
                                    ),
                                })
                                .await?;
                        }
                        return complete_retained_turn(adapter, request, events, state, &io.launch_secrets).await;
                    }
                }
                // Finish a frame that has begun even if the turn is cancelled
                // meanwhile: abandoning the read would lose its consumed prefix
                // and corrupt the stream an interrupted process still owns.
                let frame_arrivals = FrameArrivals::new();
                let mut arrivals = ArrivalReader {
                    inner: &mut io.reader,
                    arrivals: &frame_arrivals,
                };
                let read =
                    read_provider_frame(&mut arrivals, self.event_line_limit(provider), |prefix| {
                        adapter.accepts_oversized_frame(prefix)
                    });
                tokio::pin!(read);
                let mut frame_deadline = deadline;
                let mut cancel_seen = false;
                loop {
                    tokio::select! {
                        line = &mut read => break line.map_err(|source| RuntimeError::ProcessIo {
                            provider,
                            stream: "stdout read",
                            source,
                        })?,
                        _ = tokio::time::sleep_until(frame_deadline) => {
                            // A frame that is still arriving is progress, not
                            // silence; a cancelled turn keeps its short bound.
                            if !cancel_seen && settlement_deadline.is_none() {
                                if let Some(extended) = frame_deadline_after_arrivals(
                                    frame_deadline,
                                    frame_arrivals.last_bytes(),
                                    inactivity_timeout,
                                    frame_arrivals.started,
                                ) {
                                    frame_deadline = extended;
                                    continue;
                                }
                            }
                            return Err(if cancel_seen {
                                RuntimeError::Cancelled { provider }
                            } else {
                                timed_out()
                            });
                        }
                        _ = request.cancellation.cancelled(), if !cancel_seen => {
                            cancel_seen = true;
                            frame_deadline = frame_deadline
                                .min(tokio::time::Instant::now() + IDLE_FRAME_COMPLETION);
                        }
                    }
                }
            };
            let Some(frame) = frame else {
                // stdout EOF is often the sandbox launcher rejecting startup.
                // Keep its bounded stderr even when a descendant holds the pipe.
                let diagnostic = match io.stderr_task.take() {
                    Some(capture) => capture.finish(STDERR_DRAIN_GRACE).await.unwrap_or_default(),
                    None => String::new(),
                };
                let diagnostic = if !io.launch_environment_cleared && !diagnostic.is_empty() {
                    // Inherited values belong to the transport's host and may
                    // be absent from both explicit secret maps. Keep this
                    // supported launch mode, but do not publish unknown stderr.
                    "Launcher diagnostic withheld to protect credentials from its inherited environment.".to_owned()
                } else {
                    crate::diagnostic_scrub::scrub(
                        &diagnostic,
                        io.launch_secrets
                            .iter()
                            .chain(diagnostic_environment_values(&request.environment))
                            .map(crate::SecretString::expose),
                    )
                    .trim()
                    .chars()
                    .take(STDERR_TAIL_BYTES)
                    .collect::<String>()
                };
                if adapter.can_finish_after_retirement(&state) {
                    io.process
                        .terminate()
                        .await
                        .map_err(|source| RuntimeError::Transport { provider, source })?;
                    let result = finish_retained_turn(
                        adapter,
                        request,
                        events,
                        &mut state,
                        &io.launch_secrets,
                    )
                    .await?;
                    return Ok(RetainedTurnEnd::Retired(result));
                }
                return Err(RuntimeError::ProcessFailed {
                    provider,
                    kind: ProviderProcessErrorKind::Unknown,
                    exit_code: None,
                    stderr: if diagnostic.is_empty() {
                        format!("retained {provider} process exited before completing the turn")
                    } else {
                        diagnostic
                    },
                    provider_code: None,
                    delivery: crate::lifecycle::DeliveryState::PossiblySent,
                });
            };
            if first_output {
                first_output = false;
                trace.record(StartupStage::FirstOutput);
            }
            let output = match frame {
                ProviderFrame::Line(line) if line.len() <= self.event_line_limit(provider) => {
                    adapter.parse_line(&line, &mut state)?
                }
                ProviderFrame::Oversized { prefix, suffix } => adapter
                    .parse_oversized_frame(OversizedFrame::new(&prefix, &suffix), &mut state)?,
                ProviderFrame::Line(_) | ProviderFrame::Rejected => {
                    return Err(RuntimeError::Protocol {
                        provider,
                        message: format!("event line exceeded the {} byte safety limit. The provider may already have completed external actions. Check their outcome before continuing; do not repeat a push, publish, or pull-request creation blindly.", self.event_line_limit(provider)),
                    });
                }
            };
            let semantic_activity = counts_as_semantic_activity(&output);
            if output.turn_submitted {
                turn_submitted = true;
            }
            if semantic_activity {
                saw_semantic_activity = true;
                last_semantic_activity = tokio::time::Instant::now();
            }
            if !process_ready
                && semantic_activity
                && (!matches!(provider, Provider::OpenCode | Provider::Acp)
                    || output.turn_submitted)
            {
                events
                    .emit(TurnEvent::ProviderProcessStatus {
                        status: crate::ProviderProcessStatus::Ready,
                        message: format!("The retained {provider} process is ready."),
                    })
                    .await?;
                process_ready = true;
                handoff.initialized.store(true, Ordering::Release);
            }
            if adapter.completion_pending(&state) {
                settlement_deadline.get_or_insert_with(|| {
                    tokio::time::Instant::now() + COMPLETION_SETTLEMENT_TIMEOUT
                });
            } else {
                settlement_deadline = None;
            }
            for event in output.events {
                if first_text && matches!(&event, TurnEvent::TextDelta { text } if !text.is_empty())
                {
                    first_text = false;
                    trace.record(StartupStage::FirstText);
                }
                let _delivery = trace.event_delivery();
                events.emit(event).await?;
            }
            if let Err(error) = write_completion_frames(
                provider,
                Some(&mut io.stdin),
                &output.writes,
                settlement_deadline,
                &request.cancellation,
            )
            .await
            {
                if matches!(
                    error,
                    RuntimeError::Timeout { .. } | RuntimeError::Cancelled { .. }
                ) || !adapter.can_finish_after_retirement(&state)
                {
                    return Err(error);
                }
                io.process
                    .terminate()
                    .await
                    .map_err(|source| RuntimeError::Transport { provider, source })?;
                let result =
                    finish_retained_turn(adapter, request, events, &mut state, &io.launch_secrets)
                        .await?;
                return Ok(RetainedTurnEnd::Retired(result));
            }
            write_optional_frames(Some(&mut io.stdin), &output.optional_writes).await;
            if let Some(interaction) = output.interaction {
                if self
                    .answer_retained_interaction(
                        adapter,
                        request,
                        interactions,
                        io,
                        &mut state,
                        messages,
                        interaction,
                    )
                    .await?
                {
                    return self
                        .settle_retained_interrupt(adapter, request, events, io, state)
                        .await;
                }
                // Waiting for a person can outlast the inactivity timeout. The
                // answer is progress, and the provider needs time to act on it.
                last_semantic_activity = tokio::time::Instant::now();
            }
            if output.terminal {
                if adapter.retire_after_completion(&state) {
                    io.process
                        .terminate()
                        .await
                        .map_err(|source| RuntimeError::Transport { provider, source })?;
                    let result = finish_retained_turn(
                        adapter,
                        request,
                        events,
                        &mut state,
                        &io.launch_secrets,
                    )
                    .await?;
                    return Ok(RetainedTurnEnd::Retired(result));
                }
                return complete_retained_turn(adapter, request, events, state, &io.launch_secrets)
                    .await;
            }
            if request.cancellation.is_cancelled() {
                return self
                    .settle_retained_interrupt(adapter, request, events, io, state)
                    .await;
            }
        }
    }

    /// Ask the application to answer an approval or question, delivering
    /// messages sent into the turn meanwhile. Returns `true` if the turn was
    /// cancelled before an answer arrived.
    #[allow(clippy::too_many_arguments)]
    async fn answer_retained_interaction(
        &self,
        adapter: &dyn AgentAdapter,
        request: &TurnRequest,
        interactions: &dyn InteractionHandler,
        io: &mut RetainedCodexIo,
        state: &mut AdapterState,
        messages: &mut mpsc::Receiver<TurnMessage>,
        interaction: InteractionRequest,
    ) -> Result<bool> {
        let provider = request.provider;
        let response = match interaction {
            InteractionRequest::Approval {
                request: approval,
                original,
            } => {
                let pending = tokio::time::timeout(
                    request.interaction_timeout,
                    interactions.approve(approval.clone()),
                );
                let Some(decision) = serve_messages_until(
                    adapter,
                    provider,
                    io,
                    state,
                    messages,
                    &request.cancellation,
                    pending,
                )
                .await?
                else {
                    return Ok(true);
                };
                let decision = decision.unwrap_or_else(|_| crate::ApprovalDecision::Deny {
                    reason: Some("Approval timed out".to_string()),
                });
                let response = adapter.approval_response(&approval, &original, decision)?;
                adapter.interaction_answered(&original, state);
                response
            }
            InteractionRequest::Question {
                request: question,
                original,
            } => {
                let pending = tokio::time::timeout(
                    request.interaction_timeout,
                    interactions.answer(question.clone()),
                );
                let Some(answer) = serve_messages_until(
                    adapter,
                    provider,
                    io,
                    state,
                    messages,
                    &request.cancellation,
                    pending,
                )
                .await?
                else {
                    return Ok(true);
                };
                let response =
                    adapter.question_response(&question, &original, answer.ok().flatten())?;
                adapter.interaction_answered(&original, state);
                response
            }
        };
        if let Some(response) = response {
            write_provider_frames(
                provider,
                Some(&mut io.stdin),
                &[response],
                "interaction response",
            )
            .await?;
        }
        Ok(false)
    }

    /// End a cancelled retained turn.
    ///
    /// An adapter that can unwind cooperatively is sent its native interrupt
    /// and given [`INTERRUPT_SETTLE_TIMEOUT`] to finish the turn's own
    /// exchange. The process is then kept, with any background work it runs.
    /// Otherwise the turn is cancelled and its process is terminated.
    async fn settle_retained_interrupt(
        &self,
        adapter: &dyn AgentAdapter,
        request: &TurnRequest,
        events: &dyn EventSink,
        io: &mut RetainedCodexIo,
        mut state: AdapterState,
    ) -> Result<RetainedTurnEnd> {
        let provider = request.provider;
        // A turn that already answered and only waits on background work
        // has nothing in the foreground to stop.
        if adapter.retained_interrupt_settled(&state) == Some(true) {
            return Ok(RetainedTurnEnd::Interrupted(Box::new(state)));
        }
        let Some(frame) = adapter.interrupt_request(&state) else {
            return Err(RuntimeError::Cancelled { provider });
        };
        let delivered = write_interrupt_frame(provider, Some(&mut io.stdin), &frame).await;
        if !delivered || adapter.retained_interrupt_settled(&state).is_none() {
            return Err(RuntimeError::Cancelled { provider });
        }
        let max_event_line_bytes = self.event_line_limit(provider);
        let settled = tokio::time::timeout(INTERRUPT_SETTLE_TIMEOUT, async {
            while adapter.retained_interrupt_settled(&state) != Some(true) {
                let Ok(Some(line)) =
                    read_bounded_retained_line(&mut io.reader, max_event_line_bytes).await
                else {
                    return false;
                };
                if !apply_interrupted_frame(adapter, provider, events, io, &mut state, &line).await
                {
                    return false;
                }
            }
            // Claude may write the stopped exchange to its transcript (the
            // stopped tools' results, the interruption marker) just after it
            // reports the turn ended. A parked process reads on regardless,
            // but an idle one treats any output as unexpected, so take it
            // here until the stream goes quiet.
            if adapter.retained_background_work(&state) {
                return true;
            }
            loop {
                match read_retained_line_within(
                    &mut io.reader,
                    max_event_line_bytes,
                    INTERRUPT_QUIET,
                )
                .await
                {
                    None => return true,
                    Some(Ok(Some(line))) => {
                        if !apply_interrupted_frame(
                            adapter, provider, events, io, &mut state, &line,
                        )
                        .await
                        {
                            return false;
                        }
                    }
                    Some(Ok(None) | Err(_)) => return false,
                }
            }
        })
        .await
        .unwrap_or(false);
        if settled {
            Ok(RetainedTurnEnd::Interrupted(Box::new(state)))
        } else {
            Err(RuntimeError::Cancelled { provider })
        }
    }

    async fn run_process(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        request: &TurnRequest,
        events: &dyn EventSink,
        interactions: &dyn InteractionHandler,
        trace: &StartupTrace,
    ) -> Result<TurnResult> {
        let provider = request.provider;
        let mut state = AdapterState::default();
        // A resumed provider process commonly repeats its native session ID in
        // the startup handshake. Seed the parser with the ID the caller is
        // already attached to so adapters do not project that handshake as a
        // second `SessionStarted` lifecycle event.
        state.result.session_id.clone_from(&request.session_id);
        // Seeded before the command is built so an adapter that must agree
        // with itself about a per-turn value — the loopback port an
        // `opencode serve` child is told to bind, which `attach` later
        // connects to — decides it once, here.
        adapter.prepare_turn(request, &mut state)?;
        let mut spec = adapter.command_for_turn(request, &state)?;
        for (name, value) in &request.environment {
            spec.environment.insert(name.into(), value.expose().into());
        }
        trace.record(StartupStage::CommandPrepared);
        if let Some(sandbox) = &request.sandbox {
            let context = SandboxContext {
                provider,
                working_directory: request.working_directory.clone(),
            };
            spec = tokio::select! {
                _ = request.cancellation.cancelled() => {
                    return Err(RuntimeError::Cancelled { provider });
                }
                prepared = sandbox.prepare(context, spec) => prepared?,
            };
            trace.record(StartupStage::SandboxPrepared);
        }
        let capabilities = self.transport.capabilities();
        if spec.interactive_stdin && !capabilities.interactive_stdin {
            return Err(RuntimeError::TransportCapabilityUnavailable {
                provider,
                transport: self.transport.name().to_string(),
                capability: "interactive_stdin",
                message: "select an SSH transport or a raw terminal transport for live approvals"
                    .to_string(),
            });
        }
        if !capabilities.process_tree_termination {
            return Err(RuntimeError::TransportCapabilityUnavailable {
                provider,
                transport: self.transport.name().to_string(),
                capability: "process_tree_termination",
                message: "the transport must terminate provider tool descendants".to_string(),
            });
        }
        let program = spec.program.clone();
        let mut process = self
            .transport
            .spawn(TransportSpawnRequest {
                command: spec.clone(),
                working_directory: request.working_directory.clone(),
            })
            .await
            .map_err(|source| {
                if source.kind == TransportErrorKind::ExecutableNotFound {
                    RuntimeError::ExecutableNotFound {
                        provider,
                        executable: program.display().to_string(),
                    }
                } else {
                    RuntimeError::Transport {
                        provider,
                        source: redact_transport_error(source, &request.environment),
                    }
                }
            })?;
        trace.record(StartupStage::ProcessSpawned);
        let stdin = process
            .take_stdin()
            .ok_or_else(|| RuntimeError::ProcessIo {
                provider,
                stream: "stdin setup",
                source: std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stdin was not piped"),
            })?;
        let mut stdin = Some(FrameWriter::new(stdin));
        if let Some(initial) = &spec.initial_stdin {
            let writer = stdin.as_mut().expect("stdin initialized");
            writer
                .write_all(initial)
                .await
                .map_err(|source| RuntimeError::ProcessIo {
                    provider,
                    stream: "stdin write",
                    source,
                })?;
            writer
                .write_all(b"\n")
                .await
                .map_err(|source| RuntimeError::ProcessIo {
                    provider,
                    stream: "stdin write",
                    source,
                })?;
            writer
                .flush()
                .await
                .map_err(|source| RuntimeError::ProcessIo {
                    provider,
                    stream: "stdin flush",
                    source,
                })?;
        }
        if spec.initial_stdin.is_some() {
            trace.record(StartupStage::InitialInputWritten);
        }
        if !spec.interactive_stdin {
            stdin.take();
        }
        let stdout = process
            .take_stdout()
            .ok_or_else(|| RuntimeError::ProcessIo {
                provider,
                stream: "stdout setup",
                source: std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stdout was not piped"),
            })?;
        let stderr = process
            .take_stderr()
            .ok_or_else(|| RuntimeError::ProcessIo {
                provider,
                stream: "stderr setup",
                source: std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stderr was not piped"),
            })?;
        let mut stderr_task = crate::process::StderrCapture::spawn(stderr, STDERR_TAIL_BYTES);
        // A provider whose protocol is not carried by its own stdio replaces
        // both halves here. The child stays spawned, supervised and
        // stderr-drained exactly as before; only the frame carrier differs,
        // so everything below this point — cancellation, interrupts,
        // interaction timeouts, line bounding — is shared by both kinds of
        // provider instead of growing a second turn loop.
        let mut attached = false;
        let exit_grace = adapter.terminal_exit_grace();
        let reader: crate::TransportReader = match adapter.attach(request, &state).await {
            Ok(Some(streams)) => {
                attached = true;
                stdin = Some(FrameWriter::new(streams.writer));
                streams.reader
            }
            Ok(None) => stdout,
            Err(error) => {
                let _ = process.terminate().await;
                stderr_task.abort();
                return Err(error);
            }
        };
        trace.record(StartupStage::StreamsAttached);
        let mut first_output = true;
        let mut first_text = true;
        let mut reader = BufReader::new(reader);
        let mut protocol_completed = false;
        let mut retired = false;
        let mut settlement_deadline = None;
        loop {
            if adapter.completion_pending(&state) {
                settlement_deadline.get_or_insert_with(|| {
                    tokio::time::Instant::now() + COMPLETION_SETTLEMENT_TIMEOUT
                });
            } else {
                settlement_deadline = None;
            }
            let frame = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(settlement_deadline.unwrap_or_else(|| tokio::time::Instant::now() + COMPLETION_SETTLEMENT_TIMEOUT)), if settlement_deadline.is_some() => {
                    process.terminate().await.map_err(|source| RuntimeError::Transport { provider, source })?;
                    stderr_task.abort();
                    return Err(RuntimeError::Timeout { provider, seconds: 30 });
                }
                _ = request.cancellation.cancelled() => {
                    let error = cancel_running_process(
                        provider,
                        adapter.as_ref(),
                        &state,
                        &mut stdin,
                        &mut process,
                    )
                    .await;
                    stderr_task.abort();
                    return Err(error);
                }
                frame = read_provider_frame(&mut reader, self.event_line_limit(provider), |prefix| adapter.accepts_oversized_frame(prefix)) => frame.map_err(|source| RuntimeError::ProcessIo {
                    provider,
                    stream: "stdout read",
                    source,
                })?,
            };
            let Some(frame) = frame else {
                if adapter.can_finish_after_retirement(&state) {
                    process
                        .terminate()
                        .await
                        .map_err(|source| RuntimeError::Transport { provider, source })?;
                    protocol_completed = true;
                    retired = true;
                } else if adapter.completion_pending(&state) {
                    process
                        .terminate()
                        .await
                        .map_err(|source| RuntimeError::Transport { provider, source })?;
                    stderr_task.abort();
                    return Err(RuntimeError::Protocol {
                        provider,
                        message: "Codex exited with an unfinished goal; resume the goal explicitly"
                            .into(),
                    });
                }
                break;
            };
            if first_output {
                first_output = false;
                trace.record(StartupStage::FirstOutput);
            }
            let output = match frame {
                ProviderFrame::Line(line) => adapter.parse_line(&line, &mut state)?,
                ProviderFrame::Oversized { prefix, suffix } => adapter
                    .parse_oversized_frame(OversizedFrame::new(&prefix, &suffix), &mut state)?,
                ProviderFrame::Rejected => {
                    let _ = process.terminate().await;
                    stderr_task.abort();
                    return Err(RuntimeError::Protocol {
                        provider,
                        message: format!("event line exceeded the {} byte safety limit. The provider may already have completed external actions. Check their outcome before continuing; do not repeat a push, publish, or pull-request creation blindly.", self.event_line_limit(provider)),
                    });
                }
            };
            if adapter.completion_pending(&state) {
                settlement_deadline.get_or_insert_with(|| {
                    tokio::time::Instant::now() + COMPLETION_SETTLEMENT_TIMEOUT
                });
            } else {
                settlement_deadline = None;
            }
            for event in output.events {
                if first_text && matches!(&event, TurnEvent::TextDelta { text } if !text.is_empty())
                {
                    first_text = false;
                    trace.record(StartupStage::FirstText);
                }
                {
                    let _delivery = trace.event_delivery();
                    events.emit(event).await?;
                }
            }
            if let Err(error) = write_completion_frames(
                provider,
                stdin.as_mut(),
                &output.writes,
                settlement_deadline,
                &request.cancellation,
            )
            .await
            {
                if matches!(
                    error,
                    RuntimeError::Timeout { .. } | RuntimeError::Cancelled { .. }
                ) || !adapter.can_finish_after_retirement(&state)
                {
                    return Err(error);
                }
                process
                    .terminate()
                    .await
                    .map_err(|source| RuntimeError::Transport { provider, source })?;
                protocol_completed = true;
                retired = true;
                break;
            }
            write_optional_frames(stdin.as_mut(), &output.optional_writes).await;
            if let Some(interaction) = output.interaction {
                let response = match interaction {
                    InteractionRequest::Approval {
                        request: approval,
                        original,
                    } => {
                        let decision = tokio::select! {
                            _ = request.cancellation.cancelled() => {
                                let error = cancel_running_process(
                                    provider,
                                    adapter.as_ref(),
                                    &state,
                                    &mut stdin,
                                    &mut process,
                                )
                                .await;
                                stderr_task.abort();
                                return Err(error);
                            }
                            decision = tokio::time::timeout(
                                request.interaction_timeout,
                                interactions.approve(approval.clone()),
                            ) => decision.unwrap_or_else(|_| {
                                crate::ApprovalDecision::Deny {
                                    reason: Some("Approval timed out".to_string()),
                                }
                            }),
                        };
                        let response = adapter.approval_response(&approval, &original, decision)?;
                        adapter.interaction_answered(&original, &mut state);
                        response
                    }
                    InteractionRequest::Question {
                        request: question,
                        original,
                    } => {
                        let answer = tokio::select! {
                            _ = request.cancellation.cancelled() => {
                                let error = cancel_running_process(
                                    provider,
                                    adapter.as_ref(),
                                    &state,
                                    &mut stdin,
                                    &mut process,
                                )
                                .await;
                                stderr_task.abort();
                                return Err(error);
                            }
                            answer = tokio::time::timeout(
                                request.interaction_timeout,
                                interactions.answer(question.clone()),
                            ) => answer.ok().flatten(),
                        };
                        let response = adapter.question_response(&question, &original, answer)?;
                        adapter.interaction_answered(&original, &mut state);
                        response
                    }
                };
                if let Some(response) = response {
                    write_provider_frames(
                        provider,
                        stdin.as_mut(),
                        std::slice::from_ref(&response),
                        "interaction response",
                    )
                    .await?;
                }
            }
            if output.terminal {
                if adapter.retire_after_completion(&state) {
                    process
                        .terminate()
                        .await
                        .map_err(|source| RuntimeError::Transport { provider, source })?;
                    protocol_completed = true;
                    retired = true;
                    break;
                }
                protocol_completed = true;
                stdin.take();
                if attached || exit_grace.is_some() {
                    // A stdio provider is read to end-of-output because
                    // closing its stdin is what makes it exit, and trailing
                    // lines can still arrive. An adapter-supplied carrier has
                    // no such contract: the protocol is over, and waiting for
                    // the adapter to close its own reader would hand a third
                    // party the ability to hang the turn.
                    break;
                }
            }
        }
        drop(stdin);
        let status = if attached {
            // A provider driven over adapter-supplied streams has no reason to
            // exit when the protocol ends: `opencode serve` is a server, and
            // nothing closes it because a turn finished. Waiting for a natural
            // exit would hang until the turn deadline, so stopping it *is* the
            // normal shutdown here. A turn that failed has already recorded
            // why, so the exit status this synthesizes is never what decides
            // the outcome.
            process
                .terminate()
                .await
                .map_err(|source| RuntimeError::Transport { provider, source })?;
            match tokio::time::timeout(ATTACHED_SHUTDOWN_GRACE, process.wait()).await {
                Ok(status) => {
                    let status =
                        status.map_err(|source| RuntimeError::Transport { provider, source })?;
                    // An intentional server shutdown can exit by signal (Unix)
                    // or a nonzero termination code (Windows). Only a terminal
                    // protocol event makes that expected; EOF alone is not success.
                    if protocol_completed {
                        TransportExitStatus {
                            success: true,
                            code: None,
                        }
                    } else {
                        status
                    }
                }
                Err(_) => TransportExitStatus {
                    success: protocol_completed,
                    code: None,
                },
            }
        } else if let Some(grace) = exit_grace.filter(|_| protocol_completed) {
            // The protocol decided the turn; an agent that keeps running
            // after end-of-input is stopped instead of holding the turn open
            // until its deadline.
            if let Ok(status) = tokio::time::timeout(grace, process.wait()).await {
                status.map_err(|source| RuntimeError::Transport { provider, source })?;
            } else {
                process
                    .terminate()
                    .await
                    .map_err(|source| RuntimeError::Transport { provider, source })?;
                let _ = tokio::time::timeout(ATTACHED_SHUTDOWN_GRACE, process.wait()).await;
            }
            TransportExitStatus {
                success: true,
                code: None,
            }
        } else if retired {
            // Termination already confirmed retirement. Reaping is best effort:
            // a transport may no longer expose the exited process or its status.
            let _ = tokio::time::timeout(ATTACHED_SHUTDOWN_GRACE, process.wait()).await;
            TransportExitStatus {
                success: true,
                code: None,
            }
        } else {
            process
                .wait()
                .await
                .map_err(|source| RuntimeError::Transport { provider, source })?
        };
        match request.tool_process_policy {
            crate::ToolProcessPolicy::PreserveOnCompletion => process.disarm(),
            crate::ToolProcessPolicy::TerminateOnCompletion if !attached => {
                process
                    .terminate()
                    .await
                    .map_err(|source| RuntimeError::Transport { provider, source })?;
            }
            crate::ToolProcessPolicy::TerminateOnCompletion => {}
        }
        // The process is gone, but a descendant it left behind can still hold
        // stderr open; the finished turn must not wait for it. When the policy
        // leaves descendants running, the reader keeps draining in the
        // background past the grace or a cancelled wait: stopping it would
        // break the pipe under a tool that `PreserveOnCompletion` meant to
        // keep running. Every earlier return stops the reader with the turn.
        if request.tool_process_policy == crate::ToolProcessPolicy::PreserveOnCompletion {
            stderr_task.detach();
        }
        let stderr = stderr_task
            .finish(STDERR_DRAIN_GRACE)
            .await
            .map_err(|source| RuntimeError::ProcessIo {
                provider,
                stream: "stderr read",
                source,
            })?;
        let terminal_failure = state.terminal_failure.take();
        if !status.success
            || terminal_failure.is_some()
            || state.result.status == crate::RunStatus::Failed
        {
            let (diagnostic, explicit_kind, provider_code, delivery) =
                if let Some(failure) = terminal_failure {
                    let diagnostic = if failure.diagnostic.trim().is_empty() {
                        stderr.trim().to_string()
                    } else {
                        failure.diagnostic.trim().to_string()
                    };
                    (
                        diagnostic,
                        Some(failure.kind),
                        failure.provider_code,
                        failure.delivery,
                    )
                } else {
                    let diagnostic = if !stderr.trim().is_empty() {
                        stderr.trim().to_string()
                    } else if !state.result.text.trim().is_empty() {
                        state.result.text.trim().to_string()
                    } else {
                        "provider returned no diagnostic output".to_string()
                    };
                    let delivery = if state.result.status == crate::RunStatus::Failed {
                        crate::lifecycle::DeliveryState::Accepted
                    } else {
                        crate::lifecycle::DeliveryState::PossiblySent
                    };
                    (diagnostic, None, None, delivery)
                };
            let diagnostic = redact_secrets(&diagnostic, &request.environment)
                .chars()
                .take(STDERR_TAIL_BYTES)
                .collect::<String>();
            let provider_code = provider_code.map(|code| {
                redact_secrets(&code, &request.environment)
                    .chars()
                    .take(MAX_PROVIDER_CODE_CHARS)
                    .collect::<String>()
            });
            let classified = classify_provider_failure(&format!(
                "{} {diagnostic}",
                provider_code.as_deref().unwrap_or_default()
            ));
            let kind = explicit_kind
                .filter(|kind| *kind != ProviderProcessErrorKind::Unknown)
                .unwrap_or(classified);
            return Err(RuntimeError::ProcessFailed {
                provider,
                kind,
                exit_code: status.code,
                stderr: diagnostic,
                provider_code,
                delivery,
            });
        }
        if state.result.text.is_empty() && !performed_native_compaction(adapter.as_ref(), request) {
            let _delivery = trace.event_delivery();
            events
                .emit(TurnEvent::Warning {
                    message: format!("{provider} completed without a text response"),
                })
                .await?;
        }
        Ok(state.result)
    }
}

fn redact_transport_error(
    mut error: TransportError,
    environment: &std::collections::BTreeMap<String, crate::SecretString>,
) -> TransportError {
    error.message = redact_secrets(&error.message, environment);
    error
}

fn diagnostic_environment_values(
    environment: &std::collections::BTreeMap<String, crate::SecretString>,
) -> impl Iterator<Item = &crate::SecretString> {
    environment
        .iter()
        .filter(|(name, value)| value.diagnostic_secret(name))
        .map(|(_, value)| value)
}

fn diagnostic_launch_secrets(
    environment: &std::collections::BTreeMap<String, crate::SecretString>,
    launch: &std::collections::BTreeMap<std::ffi::OsString, std::ffi::OsString>,
) -> Vec<crate::SecretString> {
    diagnostic_environment_values(environment)
        .cloned()
        .chain(launch.iter().filter_map(|(name, value)| {
            let name = name.to_string_lossy();
            let value = value.to_string_lossy();
            // Only reuse caller metadata for the exact value actually launched.
            let secret = environment
                .get(name.as_ref())
                .filter(|original| original.expose() == value)
                .cloned()
                .unwrap_or_else(|| crate::SecretString::new(value.as_ref()));
            secret.diagnostic_secret(&name).then_some(secret)
        }))
        .collect()
}

fn redact_secrets(
    value: &str,
    environment: &std::collections::BTreeMap<String, crate::SecretString>,
) -> String {
    crate::diagnostic_scrub::scrub(
        value,
        diagnostic_environment_values(environment).map(crate::SecretString::expose),
    )
}

const fn provider_order(provider: Provider) -> u8 {
    match provider {
        Provider::Claude => 0,
        Provider::Codex => 1,
        Provider::OpenCode => 2,
        Provider::Pi => 3,
        Provider::Acp => 4,
    }
}

fn provider_argument(provider: Provider) -> &'static str {
    match provider {
        Provider::Claude => "claude",
        Provider::Codex => "codex",
        Provider::OpenCode => "open_code",
        Provider::Pi => "pi",
        Provider::Acp => "acp",
    }
}

fn scope_argument(scope: HarnessExtensionScope) -> &'static str {
    match scope {
        HarnessExtensionScope::User => "user",
        HarnessExtensionScope::Project => "project",
    }
}

fn validate_extension_query(
    query: &HarnessExtensionQuery,
    transport: &str,
) -> crate::TransportResult<()> {
    if !(1..=200).contains(&query.limit) {
        return Err(invalid_extension_request(
            transport,
            "discover_harness_extensions",
            "skill result limit must be between 1 and 200",
        ));
    }
    if query
        .skill_query
        .as_ref()
        .is_some_and(|value| value.len() > 256 || value.contains('\0'))
    {
        return Err(invalid_extension_request(
            transport,
            "discover_harness_extensions",
            "skill search must be at most 256 bytes and cannot contain NUL bytes",
        ));
    }
    Ok(())
}

fn validate_extension_name(
    name: &str,
    transport: &str,
    operation: &'static str,
) -> crate::TransportResult<()> {
    let valid = !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
    if valid {
        Ok(())
    } else {
        Err(invalid_extension_request(
            transport,
            operation,
            "extension names must be 1-64 lowercase alphanumeric characters with single hyphen separators",
        ))
    }
}

fn invalid_extension_request(
    transport: &str,
    operation: &'static str,
    message: impl Into<String>,
) -> TransportError {
    TransportError::new(
        TransportErrorKind::InvalidConfiguration,
        transport,
        operation,
        message,
        false,
    )
}

fn extension_transport_error(
    transport: &str,
    operation: &'static str,
    message: impl Into<String>,
    retryable: bool,
) -> TransportError {
    TransportError::new(
        TransportErrorKind::ProcessControlFailed,
        transport,
        operation,
        message,
        retryable,
    )
}

fn denial_from_transport(error: &TransportError) -> HarnessExtensionDenialKind {
    match error.kind {
        TransportErrorKind::PermissionDenied => HarnessExtensionDenialKind::PermissionDenied,
        TransportErrorKind::ExecutableNotFound => HarnessExtensionDenialKind::HarnessUnavailable,
        _ => HarnessExtensionDenialKind::TransportUnsupported,
    }
}

fn parse_skill_probe(
    output: &[u8],
    query: Option<&str>,
    limit: usize,
    transport: &str,
) -> crate::TransportResult<(
    Vec<HarnessSkill>,
    HarnessExtensionAccess,
    HarnessExtensionAccess,
    HarnessExtensionAccess,
    HarnessExtensionAccess,
)> {
    const MARKER: &[u8] = b"\x1eTEMPS_AGENT_RUNTIME_EXTENSIONS\0";
    let marker = output
        .windows(MARKER.len())
        .rposition(|window| window == MARKER)
        .ok_or_else(|| {
            TransportError::new(
                TransportErrorKind::Protocol,
                transport,
                "discover_skills",
                "the execution host omitted its extension response marker",
                false,
            )
        })?;
    let fields = output[marker + MARKER.len()..]
        .split(|byte| *byte == 0)
        .map(|field| String::from_utf8_lossy(field).into_owned())
        .collect::<Vec<_>>();
    let mut index = 0;
    let mut skills = std::collections::BTreeMap::new();
    let mut user_access = None;
    let mut project_access = None;
    let mut user_mcp_access = None;
    let mut project_mcp_access = None;
    while index < fields.len() {
        if fields[index].is_empty() {
            break;
        }
        match fields[index].as_str() {
            "access" if index + 2 < fields.len() => {
                let scope = fields[index + 1].as_str();
                let allowed = fields[index + 2] == "1";
                let reason = fields
                    .get(index + 3)
                    .cloned()
                    .filter(|value| !value.is_empty());
                let access = if allowed {
                    HarnessExtensionAccess::allowed()
                } else {
                    HarnessExtensionAccess::denied(
                        HarnessExtensionDenialKind::PermissionDenied,
                        reason.unwrap_or_else(|| {
                            "The execution identity cannot write this skill scope.".into()
                        }),
                    )
                };
                if scope == "user" {
                    user_access = Some(access);
                } else if scope == "project" {
                    project_access = Some(access);
                } else if scope == "user_mcp" {
                    user_mcp_access = Some(access);
                } else if scope == "project_mcp" {
                    project_mcp_access = Some(access);
                }
                index += 4;
            }
            "skill" if index + 4 < fields.len() => {
                let scope = if fields[index + 1] == "user" {
                    HarnessExtensionScope::User
                } else {
                    HarnessExtensionScope::Project
                };
                let path = PathBuf::from(&fields[index + 3]);
                let id = path
                    .parent()
                    .and_then(std::path::Path::file_name)
                    .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
                let description = fields[index + 4].trim().to_string();
                let matches = query.is_none_or(|needle| {
                    let needle = needle.to_ascii_lowercase();
                    id.to_ascii_lowercase().contains(&needle)
                        || description.to_ascii_lowercase().contains(&needle)
                });
                if matches && !id.is_empty() {
                    skills.insert(
                        id.clone(),
                        HarnessSkill {
                            id,
                            description: (!description.is_empty()).then_some(description),
                            path,
                            scope,
                            source: fields[index + 2].clone(),
                        },
                    );
                }
                index += 5;
            }
            _ => {
                return Err(TransportError::new(
                    TransportErrorKind::Protocol,
                    transport,
                    "discover_skills",
                    "the execution host returned malformed extension metadata",
                    false,
                ));
            }
        }
    }
    Ok((
        skills.into_values().take(limit).collect(),
        user_access.unwrap_or_else(|| {
            HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::PermissionDenied,
                "The execution host did not confirm user skill write access.",
            )
        }),
        project_access.unwrap_or_else(|| {
            HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::PermissionDenied,
                "The execution host did not confirm project skill write access.",
            )
        }),
        user_mcp_access.unwrap_or_else(|| {
            HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::PermissionDenied,
                "The execution host did not confirm user MCP configuration write access.",
            )
        }),
        project_mcp_access.unwrap_or_else(|| {
            HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::PermissionDenied,
                "The execution host did not confirm project MCP configuration write access.",
            )
        }),
    ))
}

fn parse_mcp_servers(
    provider: Provider,
    output: &[u8],
    transport: &str,
) -> crate::TransportResult<Vec<HarnessMcpServer>> {
    if provider == Provider::Codex {
        let values = serde_json::from_slice::<serde_json::Value>(output).map_err(|_| {
            TransportError::new(
                TransportErrorKind::Protocol,
                transport,
                "discover_mcp",
                "Codex returned malformed MCP metadata",
                false,
            )
        })?;
        return Ok(values
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|server| {
                Some(HarnessMcpServer {
                    name: server.get("name")?.as_str()?.to_string(),
                    enabled: server.get("enabled").and_then(serde_json::Value::as_bool),
                    transport: server
                        .pointer("/transport/type")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    detail: server
                        .get("disabled_reason")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                })
            })
            .take(200)
            .collect());
    }
    let text = String::from_utf8_lossy(output);
    Ok(text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("Checking"))
        .filter_map(|line| {
            let name = line
                .split([':', ' ', '\t'])
                .find(|part| !part.is_empty() && part.chars().any(char::is_alphanumeric))?
                .trim_matches(|character: char| {
                    !character.is_alphanumeric() && character != '-' && character != '_'
                })
                .to_string();
            (!name.is_empty()).then_some(HarnessMcpServer {
                name,
                enabled: None,
                transport: None,
                detail: ["connected", "failed", "pending", "disabled"]
                    .into_iter()
                    .find(|status| line.to_ascii_lowercase().contains(status))
                    .map(str::to_string),
            })
        })
        .take(200)
        .collect())
}

fn mcp_management_access(provider: Provider) -> (HarnessExtensionAccess, HarnessExtensionAccess) {
    match provider {
        Provider::Claude => (
            HarnessExtensionAccess::allowed(),
            HarnessExtensionAccess::allowed(),
        ),
        Provider::Codex => (
            HarnessExtensionAccess::allowed(),
            HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::ScopeUnsupported,
                "Codex CLI MCP management writes user configuration and has no project-scope add/remove command.",
            ),
        ),
        Provider::OpenCode => {
            let denied = HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::ProviderUnsupported,
                "OpenCode manages MCP servers through JSON/JSONC configuration; this SDK does not rewrite those files because comments and secrets must be preserved.",
            );
            (denied.clone(), denied)
        }
        Provider::Pi => {
            let denied = HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::ProviderUnsupported,
                "pi MCP management is not supported by this SDK yet; configure servers with `pi mcp add`.",
            );
            (denied.clone(), denied)
        }
        Provider::Acp => {
            let denied = HarnessExtensionAccess::denied(
                HarnessExtensionDenialKind::ProviderUnsupported,
                "ACP agents receive MCP servers per session; configure persistent servers in each agent's own settings.",
            );
            (denied.clone(), denied)
        }
    }
}

fn build_mcp_management_command(
    provider: Provider,
    executable: PathBuf,
    scope: HarnessExtensionScope,
    name: &str,
    definition: Option<HarnessMcpDefinition>,
    transport: &str,
) -> crate::TransportResult<CommandSpec> {
    let mut command = CommandSpec::new(executable);
    match (provider, definition) {
        (Provider::Claude, Some(definition)) => {
            let definition = match definition {
                HarnessMcpDefinition::Stdio {
                    mut command,
                    environment,
                } => {
                    if !environment.is_empty() {
                        return Err(TransportError::new(
                            TransportErrorKind::Unsupported,
                            transport,
                            "manage_mcp_server",
                            "Claude CLI MCP management persists stdio environment values; secret-bearing definitions cannot be added safely",
                            false,
                        ));
                    }
                    if command.is_empty() {
                        return Err(invalid_extension_request(
                            transport,
                            "manage_mcp_server",
                            "an stdio MCP server command cannot be empty",
                        ));
                    }
                    let program = command.remove(0);
                    serde_json::json!({
                        "type": "stdio",
                        "command": program,
                        "args": command,
                        "env": environment,
                    })
                }
                HarnessMcpDefinition::Http {
                    url,
                    bearer_token_env_var,
                } => {
                    let mut definition = serde_json::json!({ "type": "http", "url": url });
                    if let Some(variable) = bearer_token_env_var {
                        definition["headers"] = serde_json::json!({
                            "Authorization": format!("Bearer ${{{variable}}}"),
                        });
                    }
                    definition
                }
            };
            command.args.extend([
                "mcp".into(),
                "add-json".into(),
                name.into(),
                serde_json::to_string(&definition)
                    .map_err(|error| {
                        invalid_extension_request(transport, "manage_mcp_server", error.to_string())
                    })?
                    .into(),
                "--scope".into(),
                scope_argument(scope).into(),
            ]);
        }
        (Provider::Claude, None) => {
            command.args.extend([
                "mcp".into(),
                "remove".into(),
                name.into(),
                "--scope".into(),
                scope_argument(scope).into(),
            ]);
        }
        (Provider::Codex, _) if scope == HarnessExtensionScope::Project => {
            return Err(TransportError::new(
                TransportErrorKind::Unsupported,
                transport,
                "manage_mcp_server",
                "Codex CLI does not expose project-scoped MCP management",
                false,
            ));
        }
        (
            Provider::Codex,
            Some(HarnessMcpDefinition::Stdio {
                command: server,
                environment,
            }),
        ) => {
            if !environment.is_empty() {
                return Err(TransportError::new(
                    TransportErrorKind::Unsupported,
                    transport,
                    "manage_mcp_server",
                    "Codex CLI MCP management persists stdio environment values; secret-bearing definitions cannot be added safely",
                    false,
                ));
            }
            if server.is_empty() {
                return Err(invalid_extension_request(
                    transport,
                    "manage_mcp_server",
                    "an stdio MCP server command cannot be empty",
                ));
            }
            command
                .args
                .extend(["mcp".into(), "add".into(), name.into()]);
            for (key, value) in environment {
                command
                    .args
                    .extend(["--env".into(), format!("{key}={value}").into()]);
            }
            command.args.push("--".into());
            command.args.extend(server.into_iter().map(Into::into));
        }
        (
            Provider::Codex,
            Some(HarnessMcpDefinition::Http {
                url,
                bearer_token_env_var,
            }),
        ) => {
            command.args.extend([
                "mcp".into(),
                "add".into(),
                name.into(),
                "--url".into(),
                url.into(),
            ]);
            if let Some(variable) = bearer_token_env_var {
                command
                    .args
                    .extend(["--bearer-token-env-var".into(), variable.into()]);
            }
        }
        (Provider::Codex, None) => {
            command
                .args
                .extend(["mcp".into(), "remove".into(), name.into()]);
        }
        (Provider::OpenCode, _) => {
            return Err(TransportError::new(
                TransportErrorKind::Unsupported,
                transport,
                "manage_mcp_server",
                "OpenCode MCP JSON/JSONC management is not safely supported",
                false,
            ));
        }
        (Provider::Pi, _) => {
            return Err(TransportError::new(
                TransportErrorKind::Unsupported,
                transport,
                "manage_mcp_server",
                "pi MCP management is not supported by this SDK yet",
                false,
            ));
        }
        (Provider::Acp, _) => {
            return Err(TransportError::new(
                TransportErrorKind::Unsupported,
                transport,
                "manage_mcp_server",
                "ACP agents have no common MCP management command",
                false,
            ));
        }
    }
    Ok(command)
}

fn failed_catalog(
    kind: HarnessCatalogErrorKind,
    message: String,
    retryable: bool,
) -> HarnessModelCatalog {
    HarnessModelCatalog {
        status: HarnessCatalogStatus::Failed,
        source: "runtime_probe".into(),
        models: Vec::new(),
        error: Some(HarnessCatalogError {
            kind,
            message,
            retryable,
        }),
    }
}

/// Forwards a turn's events and remembers whether a compaction is open.
///
/// Adapters close the compactions they open when the provider reports its
/// terminal frame, but a turn can also end without one: the process exits,
/// the deadline passes, or the application cancels. A turn must never end
/// with a compaction still open, or applications keep showing it as running.
struct CompactionGuard<'a> {
    inner: &'a dyn EventSink,
    open: Mutex<Option<crate::CompactionTrigger>>,
}

impl<'a> CompactionGuard<'a> {
    fn new(inner: &'a dyn EventSink) -> Self {
        Self {
            inner,
            open: Mutex::new(None),
        }
    }

    /// Emit `CompactionFailed` for a compaction the turn left open.
    ///
    /// A provider that compacted successfully reports its boundary, which
    /// already closed the compaction; reaching here means no confirmation
    /// arrived, so the compaction is reported as not having finished.
    async fn close_open_compaction(&self, result: &Result<TurnResult>) {
        let trigger = self
            .open
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let Some(trigger) = trigger else {
            return;
        };
        let message = match result {
            Ok(_) => "The provider finished without confirming the compaction.",
            Err(_) => "The turn ended before the compaction finished.",
        };
        let _ = self
            .inner
            .emit(TurnEvent::CompactionFailed {
                trigger,
                message: Some(message.to_owned()),
            })
            .await;
    }
}

#[async_trait::async_trait]
impl EventSink for CompactionGuard<'_> {
    async fn emit(&self, event: TurnEvent) -> Result<()> {
        {
            let mut open = self
                .open
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &event {
                TurnEvent::CompactionStarted { trigger } => {
                    open.get_or_insert(*trigger);
                }
                TurnEvent::CompactionCompleted { .. } | TurnEvent::CompactionFailed { .. } => {
                    *open = None;
                }
                _ => {}
            }
        }
        self.inner.emit(event).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn optional_frames_are_written_in_order_when_the_writer_has_room() {
        use tokio::io::AsyncReadExt;
        let (writer, mut reader) = tokio::io::duplex(1024);
        let mut writer = FrameWriter::new(Box::new(writer));
        write_optional_frames(Some(&mut writer), &[b"one".to_vec(), b"two".to_vec()]).await;
        drop(writer);
        let mut written = String::new();
        reader.read_to_string(&mut written).await.unwrap();
        assert_eq!(written, "one\ntwo\n");
    }

    #[tokio::test]
    async fn an_optional_frame_a_blocked_writer_cannot_take_is_dropped_without_waiting() {
        use tokio::io::AsyncReadExt;
        // Eight bytes of room, filled by a required frame nobody reads.
        let (writer, mut reader) = tokio::io::duplex(8);
        let mut writer = FrameWriter::new(Box::new(writer));
        write_provider_frames(
            Provider::Codex,
            Some(&mut writer),
            &[b"1234567".to_vec()],
            "test write",
        )
        .await
        .unwrap();

        // Would block forever if awaited; it must return at once.
        tokio::time::timeout(
            Duration::from_secs(5),
            write_optional_frames(Some(&mut writer), &[b"cleanup".to_vec()]),
        )
        .await
        .expect("an optional write must not wait for a blocked writer");

        drop(writer);
        let mut written = String::new();
        reader.read_to_string(&mut written).await.unwrap();
        assert_eq!(
            written, "1234567\n",
            "the dropped frame left no partial bytes"
        );
    }

    #[tokio::test]
    async fn empty_completion_writes_leave_interrupt_and_timeout_to_the_driver() {
        let cancellation = tokio_util::sync::CancellationToken::new();
        cancellation.cancel();
        let result = write_completion_frames(
            Provider::Codex,
            None,
            &[],
            Some(tokio::time::Instant::now()),
            &cancellation,
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn completion_writes_obey_deadline_and_stop_when_stdin_stalls() {
        for cancel in [false, true] {
            let (writer, _reader) = tokio::io::duplex(1);
            let mut writer = FrameWriter::new(Box::new(writer));
            let cancellation = tokio_util::sync::CancellationToken::new();
            let start = tokio::time::Instant::now();
            if cancel {
                cancellation.cancel();
            }
            let result = write_completion_frames(
                Provider::Codex,
                Some(&mut writer),
                &[b"probe".to_vec()],
                Some(start + COMPLETION_SETTLEMENT_TIMEOUT),
                &cancellation,
            )
            .await;
            if cancel {
                assert!(matches!(result, Err(RuntimeError::Cancelled { .. })));
                assert_eq!(start.elapsed(), Duration::ZERO);
            } else {
                assert!(matches!(
                    result,
                    Err(RuntimeError::Timeout { seconds: 30, .. })
                ));
                assert_eq!(start.elapsed(), COMPLETION_SETTLEMENT_TIMEOUT);
            }
        }
    }

    #[tokio::test]
    async fn a_partly_accepted_optional_frame_is_finished_before_the_next_frame() {
        use tokio::io::AsyncReadExt;
        // Ten bytes of room for a seventeen-byte frame.
        let (writer, mut reader) = tokio::io::duplex(10);
        let mut writer = FrameWriter::new(Box::new(writer));
        tokio::time::timeout(
            Duration::from_secs(5),
            write_optional_frames(Some(&mut writer), &[b"abcdefghijklmnop".to_vec()]),
        )
        .await
        .expect("an optional write must not wait for a slow writer");
        assert_eq!(writer.tail, b"klmnop\n", "the unsent remainder is kept");

        // A later required frame goes out after the remainder, never inside it.
        let expected = "abcdefghijklmnop\nnext\n";
        let required = [b"next".to_vec()];
        let write =
            write_provider_frames(Provider::Codex, Some(&mut writer), &required, "test write");
        let read = async {
            let mut written = vec![0; expected.len()];
            reader.read_exact(&mut written).await.unwrap();
            String::from_utf8(written).unwrap()
        };
        let (written, received) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(write, read) })
                .await
                .expect("the remainder drains once the reader catches up");
        written.unwrap();
        assert_eq!(received, expected);
        assert_eq!(writer.tail.len(), 0);
    }

    #[tokio::test]
    async fn an_optional_frame_cannot_fail_on_a_closed_writer() {
        let (writer, reader) = tokio::io::duplex(1024);
        drop(reader);
        let mut writer = FrameWriter::new(Box::new(writer));
        write_optional_frames(Some(&mut writer), &[b"cleanup".to_vec()]).await;
        // A required write to the same writer does fail, which is the
        // difference an optional frame exists for.
        let required = write_provider_frames(
            Provider::Codex,
            Some(&mut writer),
            &[b"cleanup".to_vec()],
            "test write",
        )
        .await;
        assert!(matches!(required, Err(RuntimeError::ProcessIo { .. })));
        write_optional_frames(None, &[b"cleanup".to_vec()]).await;
    }

    #[test]
    fn only_native_compaction_silences_the_empty_reply_warning() {
        let compact = TurnRequest::new(Provider::Codex, ".", "/compact");
        let prompt = TurnRequest::new(Provider::Codex, ".", "hello");
        #[cfg(feature = "codex")]
        {
            assert!(performed_native_compaction(
                &crate::providers::Codex::app_server(),
                &compact
            ));
            // `codex exec` sends `/compact` as an ordinary prompt.
            assert!(!performed_native_compaction(
                &crate::providers::Codex::default(),
                &compact
            ));
            assert!(!performed_native_compaction(
                &crate::providers::Codex::app_server(),
                &prompt
            ));
        }
        #[cfg(feature = "opencode")]
        {
            assert!(performed_native_compaction(
                &crate::providers::OpenCode::serve(),
                &compact
            ));
            assert!(!performed_native_compaction(
                &crate::providers::OpenCode::default(),
                &compact
            ));
        }
        #[cfg(feature = "claude")]
        assert!(performed_native_compaction(
            &crate::providers::Claude::default(),
            &compact
        ));
        let _ = (compact, prompt);
    }

    fn claude_args(args: &[&str]) -> Vec<std::ffi::OsString> {
        args.iter().map(std::ffi::OsString::from).collect()
    }

    fn claude_process_settings(args: &[&str]) -> ClaudeProcessSettings {
        let (launch, bypass_allowed) = ClaudeLiveSettings::from_args(&claude_args(args));
        ClaudeProcessSettings {
            current: Mutex::new(Some(launch.clone())),
            launch,
            bypass_allowed,
        }
    }

    fn live(model: Option<&str>, effort: Option<&str>, mode: &str) -> ClaudeLiveSettings {
        ClaudeLiveSettings {
            model: model.map(str::to_owned),
            effort: effort.map(str::to_owned),
            permission_mode: Some(mode.to_owned()),
            fast_mode: None,
            ultracode: None,
        }
    }

    #[test]
    fn claude_switchable_settings_do_not_decide_on_a_new_process() {
        let command = |args: &[&str]| {
            let mut spec = CommandSpec::new("claude");
            spec.args = claude_args(args);
            retained_fingerprint_command(Provider::Claude, spec).args
        };
        assert_eq!(
            command(&[
                "--print",
                "--permission-mode",
                "bypassPermissions",
                "--dangerously-skip-permissions",
                "--effort",
                "high",
                "--model",
                "opus",
                "--resume",
                "session",
            ]),
            command(&["--print", "--permission-mode", "manual", "--model", "haiku"])
        );
        // Turning thinking off is part of the launch, not switched in place.
        assert_ne!(
            command(&["--print", "--thinking", "disabled"]),
            command(&["--print"])
        );
        let (settings, bypass) = ClaudeLiveSettings::from_args(&claude_args(&[
            "--model",
            "opus",
            "--effort",
            "high",
            "--permission-mode",
            "bypassPermissions",
            "--dangerously-skip-permissions",
        ]));
        assert_eq!(
            settings,
            live(Some("opus"), Some("high"), "bypassPermissions")
        );
        assert!(bypass);
    }

    #[test]
    fn claude_settings_switch_with_only_the_requests_that_changed() {
        let settings = claude_process_settings(&[
            "--permission-mode",
            "bypassPermissions",
            "--dangerously-skip-permissions",
        ]);
        assert_eq!(
            settings.switch_to(&live(None, None, "bypassPermissions")),
            Ok(Vec::new())
        );
        assert_eq!(
            settings.switch_to(&live(Some("sonnet"), Some("low"), "manual")),
            Ok(vec![
                serde_json::json!({"subtype": "set_model", "model": "sonnet"}),
                serde_json::json!({"subtype": "apply_flag_settings",
                    "settings": {"effortLevel": "low"}}),
                serde_json::json!({"subtype": "set_permission_mode", "mode": "manual"}),
            ])
        );
        // Launched without a model or effort, clearing them restores the
        // provider's defaults.
        settings.set_current(Some(live(Some("sonnet"), Some("low"), "manual")));
        assert_eq!(
            settings.switch_to(&live(None, None, "bypassPermissions")),
            Ok(vec![
                serde_json::json!({"subtype": "set_model", "model": null}),
                serde_json::json!({"subtype": "apply_flag_settings",
                    "settings": {"effortLevel": null}}),
                serde_json::json!({"subtype": "set_permission_mode",
                    "mode": "bypassPermissions"}),
            ])
        );
        // Unknown settings after a failed switch are all sent again.
        settings.set_current(None);
        assert_eq!(
            settings
                .switch_to(&live(None, None, "bypassPermissions"))
                .map(|requests| requests.len()),
            Ok(5)
        );
    }

    #[test]
    fn claude_continuations_switch_only_the_permission_mode() {
        let mode = |mode: &str| serde_json::json!({"subtype": "set_permission_mode", "mode": mode});
        let settings = claude_process_settings(&["--permission-mode", "manual"]);
        assert_eq!(
            settings.permission_switch(&live(Some("sonnet"), Some("low"), "auto")),
            Ok(Some((Some(live(None, None, "auto")), vec![mode("auto")]))),
            "the model and effort wait for the next prompt"
        );
        assert_eq!(
            settings.permission_switch(&live(Some("sonnet"), None, "manual")),
            Ok(None)
        );
        // Claude left the mode it was given, such as by ending a plan.
        settings.set_current(Some(live(None, None, "plan")));
        settings.note_permission_mode(&crate::PermissionMode::Plan);
        assert_eq!(
            settings.permission_switch(&live(None, None, "plan")),
            Ok(None)
        );
        settings.note_permission_mode(&crate::PermissionMode::Default);
        assert_eq!(settings.permission_mode().as_deref(), Some("manual"));
        assert_eq!(
            settings.permission_switch(&live(None, None, "plan")),
            Ok(Some((Some(live(None, None, "plan")), vec![mode("plan")])))
        );
        // Launched without it, Claude refuses bypass; the host is told.
        assert!(settings
            .permission_switch(&live(None, None, "bypassPermissions"))
            .is_err());
        // Unknown after a failed switch: the mode is sent, the rest stays unknown.
        settings.set_current(None);
        assert_eq!(
            settings.permission_switch(&live(None, None, "manual")),
            Ok(Some((None, vec![mode("manual")])))
        );
    }

    #[test]
    fn host_owned_claude_options_pass_without_a_control_group() {
        assert!(host_owned_option(
            Provider::Claude,
            "permission_ask_tools",
            "CronCreate,ScheduleWakeup"
        ));
        assert!(host_owned_option(
            Provider::Claude,
            "context_breakdown",
            "true"
        ));
        assert!(host_owned_option(
            Provider::Claude,
            "context_breakdown",
            "false"
        ));
        // A value the adapter would not understand still fails validation.
        assert!(!host_owned_option(
            Provider::Claude,
            "context_breakdown",
            "yes"
        ));
        // Only Claude has them, and nothing else is waved through.
        assert!(!host_owned_option(
            Provider::Codex,
            "permission_ask_tools",
            "x"
        ));
        assert!(!host_owned_option(
            Provider::Codex,
            "context_breakdown",
            "true"
        ));
        assert!(!host_owned_option(Provider::Claude, "made_up", "true"));
    }

    #[test]
    fn claude_fast_mode_switches_in_place_and_does_not_decide_on_a_new_process() {
        let command = |args: &[&str]| {
            let mut spec = CommandSpec::new("claude");
            spec.args = claude_args(args);
            retained_fingerprint_command(Provider::Claude, spec).args
        };
        let plain = command(&["--print"]);
        assert_eq!(
            command(&["--print", "--settings", r#"{"fastMode":true}"#]),
            plain
        );
        assert_eq!(
            command(&["--print", "--settings", r#"{"fastMode":false}"#]),
            plain
        );
        // What else the JSON holds still decides.
        assert_ne!(
            command(&[
                "--print",
                "--settings",
                r#"{"ultracode":true,"fastMode":true,"model":"x"}"#
            ]),
            plain
        );
        assert_eq!(
            command(&[
                "--print",
                "--settings",
                r#"{"ultracode":true,"fastMode":true,"model":"x"}"#
            ]),
            command(&["--print", "--settings", r#"{"model":"x"}"#])
        );

        let (settings, _) = ClaudeLiveSettings::from_args(&claude_args(&[
            "--settings",
            r#"{"ultracode":true,"fastMode":true}"#,
        ]));
        assert_eq!(settings.fast_mode, Some(true));
        let process = claude_process_settings(&["--settings", r#"{"fastMode":false}"#]);
        let fast = |on| ClaudeLiveSettings {
            fast_mode: Some(on),
            ..live(None, None, "manual")
        };
        process.set_current(Some(fast(false)));
        assert_eq!(process.switch_to(&fast(false)), Ok(Vec::new()));
        assert_eq!(
            process.switch_to(&fast(true)),
            Ok(vec![serde_json::json!({
                "subtype": "apply_flag_settings",
                "settings": {"fastMode": true},
            })])
        );
        // After a failed switch the live Fast mode is unknown, so it is reset
        // even when the next turn does not mention it.
        let unlaunched = claude_process_settings(&["--print"]);
        unlaunched.set_current(None);
        assert_eq!(
            unlaunched.switch_to(&live(None, None, "manual")),
            Ok(vec![
                serde_json::json!({"subtype": "set_model", "model": null}),
                serde_json::json!({"subtype": "apply_flag_settings",
                    "settings": {"effortLevel": null}}),
                serde_json::json!({"subtype": "apply_flag_settings",
                    "settings": {"fastMode": null}}),
                serde_json::json!({"subtype": "apply_flag_settings",
                    "settings": {"ultracode": null}}),
                serde_json::json!({"subtype": "set_permission_mode", "mode": "manual"}),
            ])
        );
        // A launch with Fast mode set cannot be put back to Claude's default.
        assert_eq!(
            process.switch_to(&live(None, None, "manual")),
            Err("the default Fast mode".to_owned())
        );
        process.set_current(None);
        assert_eq!(
            process.switch_to(&live(None, None, "manual")),
            Err("the default Fast mode".to_owned())
        );
    }

    #[test]
    fn claude_ultracode_switches_in_place_and_does_not_decide_on_a_new_process() {
        let command = |args: &[&str]| {
            let mut spec = CommandSpec::new("claude");
            spec.args = claude_args(args);
            retained_fingerprint_command(Provider::Claude, spec).args
        };
        assert_eq!(
            command(&[
                "--print",
                "--effort",
                "xhigh",
                "--settings",
                r#"{"ultracode":true}"#
            ]),
            command(&["--print", "--effort", "high"])
        );

        let ultra = |on: Option<bool>, effort| ClaudeLiveSettings {
            ultracode: on,
            ..live(None, Some(effort), "manual")
        };
        let flag = |value: serde_json::Value| {
            serde_json::json!({"subtype": "apply_flag_settings",
                "settings": {"ultracode": value}})
        };
        let effort = |level: &str| {
            serde_json::json!({"subtype": "apply_flag_settings",
                "settings": {"effortLevel": level}})
        };
        let launched = claude_process_settings(&[
            "--permission-mode",
            "manual",
            "--effort",
            "xhigh",
            "--settings",
            r#"{"ultracode":true}"#,
        ]);
        assert_eq!(launched.launch.ultracode, Some(true));
        assert_eq!(
            launched.switch_to(&ultra(Some(true), "xhigh")),
            Ok(Vec::new())
        );
        // Clearing the setting would keep the launch's value, so leaving
        // ultracode turns it off explicitly.
        assert_eq!(
            launched.switch_to(&ultra(None, "high")),
            Ok(vec![effort("high"), flag(serde_json::json!(false))])
        );
        launched.set_current(Some(ultra(None, "high")));
        assert_eq!(
            launched.switch_to(&ultra(Some(true), "xhigh")),
            Ok(vec![effort("xhigh"), flag(serde_json::json!(true))])
        );

        // Launched without it, leaving ultracode clears the applied value,
        // which restores what such a launch has.
        let plain = claude_process_settings(&["--permission-mode", "manual", "--effort", "high"]);
        assert_eq!(
            plain.switch_to(&ultra(Some(true), "xhigh")),
            Ok(vec![effort("xhigh"), flag(serde_json::json!(true))])
        );
        plain.set_current(Some(ultra(Some(true), "xhigh")));
        assert_eq!(
            plain.switch_to(&ultra(None, "high")),
            Ok(vec![effort("high"), flag(serde_json::Value::Null)])
        );
        // After a failed switch it is unknown, so it is sent again.
        launched.set_current(None);
        assert!(launched
            .switch_to(&ultra(None, "high"))
            .unwrap()
            .contains(&flag(serde_json::json!(false))));
    }

    #[test]
    fn only_model_reasoning_and_compaction_are_deferred_to_keep_background_work() {
        let fingerprint = |request: &TurnRequest| RetainedCodexFingerprint {
            command: CommandSpec::new("codex"),
            working_directory: request.working_directory.clone(),
            model: request.model.clone(),
            reasoning: request.reasoning.clone(),
            permission_mode: request.permission_mode.clone(),
            harness_options: request.harness_options.clone(),
            launch_context: request.launch_context.clone(),
            auto_compaction: request.auto_compaction,
            required_sandbox_capabilities: request.required_sandbox_capabilities,
        };
        let mut running = TurnRequest::new(Provider::Codex, ".", "first");
        running.model = Some("gpt-5".into());
        running.reasoning = Some("high".into());
        let mut wanted = TurnRequest::new(Provider::Codex, ".", "second");
        wanted.model = Some("gpt-5-mini".into());
        wanted.reasoning = Some("low".into());
        wanted.auto_compaction = crate::AutoCompactionPolicy::Automatic;
        wanted.keep_background_work = true;

        let kept = with_retained_turn_settings(
            &wanted,
            &fingerprint(&running),
            &fingerprint(&wanted),
            None,
        )
        .expect("thinking and compaction are deferred");
        assert_eq!(kept.prompt, "second");
        assert_eq!(kept.model.as_deref(), Some("gpt-5"));
        assert_eq!(kept.reasoning.as_deref(), Some("high"));
        assert_eq!(
            kept.auto_compaction,
            crate::AutoCompactionPolicy::ProviderDefault
        );

        // Anything that decides what the agent can reach is never deferred.
        let mut stricter = wanted.clone();
        stricter.permission_mode = crate::PermissionMode::Plan;
        assert!(with_retained_turn_settings(
            &stricter,
            &fingerprint(&running),
            &fingerprint(&stricter),
            None,
        )
        .is_none());
        let mut elsewhere = wanted.clone();
        elsewhere.working_directory = "/elsewhere".into();
        assert!(with_retained_turn_settings(
            &elsewhere,
            &fingerprint(&running),
            &fingerprint(&elsewhere),
            None,
        )
        .is_none());

        // Claude's fingerprint leaves out the model and effort: they come from
        // the process's live settings.
        let process = claude_process_settings(&[
            "--permission-mode",
            "manual",
            "--model",
            "opus",
            "--effort",
            "high",
        ]);
        let mut claude = TurnRequest::new(Provider::Claude, ".", "second");
        claude.model = None;
        claude.reasoning = None;
        let defaults = live(None, None, "manual");
        let kept = with_retained_turn_settings(
            &claude,
            &fingerprint(&claude),
            &fingerprint(&claude),
            Some((&process, &defaults)),
        )
        .expect("back to the defaults waits for the work");
        assert_eq!(kept.model.as_deref(), Some("opus"));
        assert_eq!(kept.reasoning.as_deref(), Some("high"));
        // A switch the process can make is left alone.
        let mut sonnet = claude.clone();
        sonnet.model = Some("sonnet".into());
        let kept = with_retained_turn_settings(
            &sonnet,
            &fingerprint(&sonnet),
            &fingerprint(&sonnet),
            Some((&process, &live(Some("sonnet"), None, "manual"))),
        )
        .unwrap();
        assert_eq!(kept.model.as_deref(), Some("sonnet"));
        assert_eq!(kept.reasoning.as_deref(), Some("high"));
        // Turning thinking off keeps the process's effort, ultracode included.
        let mut off = claude.clone();
        off.reasoning = Some("off".into());
        let mut not_off = fingerprint(&off);
        not_off.reasoning = None;
        process.set_current(Some(ClaudeLiveSettings {
            ultracode: Some(true),
            ..live(Some("opus"), Some("xhigh"), "manual")
        }));
        let kept = with_retained_turn_settings(
            &off,
            &not_off,
            &fingerprint(&off),
            Some((&process, &live(Some("opus"), None, "manual"))),
        )
        .unwrap();
        assert_eq!(kept.reasoning.as_deref(), Some("ultracode"));
        // After a failed switch the live settings are unknown.
        process.set_current(None);
        assert!(with_retained_turn_settings(
            &claude,
            &fingerprint(&claude),
            &fingerprint(&claude),
            Some((&process, &defaults)),
        )
        .is_none());
    }

    #[test]
    fn claude_settings_it_cannot_switch_to_need_a_new_process() {
        let settings = claude_process_settings(&[
            "--permission-mode",
            "manual",
            "--model",
            "opus",
            "--effort",
            "high",
        ]);
        // Claude would restore the launch model and effort, not its defaults.
        assert_eq!(
            settings.switch_to(&live(None, Some("high"), "manual")),
            Err("the default model".to_owned())
        );
        assert_eq!(
            settings.switch_to(&live(Some("opus"), None, "manual")),
            Err("the default effort".to_owned())
        );
        // Bypass mode needs its launch flag.
        assert_eq!(
            settings.switch_to(&live(Some("opus"), Some("high"), "bypassPermissions")),
            Err("bypass permissions mode".to_owned())
        );
    }

    fn approval_event(id: &str) -> TurnEvent {
        TurnEvent::ApprovalRequested(crate::ApprovalRequest {
            id: id.to_owned(),
            tool_name: "Bash".to_owned(),
            input: serde_json::json!({}),
            description: None,
            reason: None,
        })
    }

    fn text_event(text: &str) -> TurnEvent {
        TurnEvent::TextDelta {
            text: text.to_owned(),
        }
    }

    #[test]
    fn a_full_parked_buffer_keeps_requests_still_waiting_for_an_answer() {
        let mut parked = ParkedOutput::default();
        parked.buffer(vec![approval_event("held")], false);
        parked.buffer(
            (0..MAX_PARKED_EVENTS)
                .map(|n| text_event(&n.to_string()))
                .collect(),
            false,
        );
        assert_eq!(parked.events.len(), MAX_PARKED_EVENTS);
        assert_eq!(parked.dropped_events, 1);
        assert_eq!(parked.events.front(), Some(&approval_event("held")));
        assert_eq!(parked.events.get(1), Some(&text_event("1")));
    }

    #[test]
    fn a_declined_parked_request_is_reported_not_presented_as_waiting() {
        let mut parked = ParkedOutput::default();
        parked.buffer(vec![text_event("before"), approval_event("denied")], true);
        assert_eq!(parked.declined_interactions, 1);
        assert_eq!(
            parked.events.iter().collect::<Vec<_>>(),
            [&text_event("before")]
        );
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_withdrawn_message_is_never_written() {
        use tokio::io::AsyncReadExt;
        let adapter = crate::providers::Claude::default();
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, ".", "build it"),
                &mut state,
            )
            .unwrap();
        adapter.mark_retained_turn(&mut state);
        let (writer, mut reader) = tokio::io::duplex(64 * 1024);
        let mut stdin = FrameWriter::new(Box::new(writer));
        let send = |text: &str, claim: u8| {
            let (reply, delivered) = oneshot::channel();
            (
                TurnMessage {
                    external_id: None,
                    control: None,
                    text: text.to_owned(),
                    reply,
                    claim: Arc::new(AtomicU8::new(claim)),
                },
                delivered,
            )
        };

        let (withdrawn, withdrawn_reply) = send("withdrawn", MESSAGE_WITHDRAWN);
        deliver_turn_message(
            &adapter,
            Provider::Claude,
            &mut stdin,
            &mut state,
            withdrawn,
        )
        .await
        .unwrap();
        // Dropped unanswered: its sender already reported it as not sent.
        assert!(withdrawn_reply.await.is_err());

        let (queued, queued_reply) = send("queued", MESSAGE_QUEUED);
        let claim = Arc::clone(&queued.claim);
        deliver_turn_message(&adapter, Provider::Claude, &mut stdin, &mut state, queued)
            .await
            .unwrap();
        assert_eq!(
            queued_reply.await.unwrap().unwrap(),
            crate::retained::MessageDelivery::Delivered
        );
        assert_eq!(claim.load(Ordering::Acquire), MESSAGE_TAKEN);

        drop(stdin);
        let mut written = String::new();
        reader.read_to_string(&mut written).await.unwrap();
        assert!(written.contains("queued"), "{written}");
        assert!(!written.contains("withdrawn"), "{written}");
    }

    #[tokio::test]
    async fn codex_large_mcp_frames_remain_complete_and_aligned() {
        let runtime = AgentRuntimeBuilder::new().build().unwrap();
        assert_eq!(
            runtime.event_line_limit(Provider::Claude),
            DEFAULT_MAX_EVENT_LINE_BYTES
        );
        let explicit = AgentRuntimeBuilder::new()
            .max_event_line_bytes(1024)
            .build()
            .unwrap();
        assert_eq!(explicit.event_line_limit(Provider::Codex), 1024);
        for frame in [
            serde_json::json!({"type":"item.started","item":{"type":"mcp_tool_call","id":"call","server":"github","tool":"push_files","arguments":{"contents":"x".repeat(3*1024*1024)},"status":"in_progress"}}),
            serde_json::json!({"method":"item/started","params":{"threadId":"thread","turnId":"turn","item":{"type":"mcpToolCall","id":"call","server":"github","tool":"push_files","arguments":{"contents":"x".repeat(3*1024*1024)},"status":"inProgress"}}}),
        ] {
            let input = format!("{frame}\n{{\"type\":\"next\"}}\n");
            let mut reader = BufReader::new(input.as_bytes());
            let first = read_provider_frame(
                &mut reader,
                runtime.event_line_limit(Provider::Codex),
                |_| false,
            )
            .await
            .unwrap()
            .unwrap();
            let ProviderFrame::Line(line) = first else {
                panic!("legitimate MCP frame rejected")
            };
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&line).unwrap(),
                frame
            );
            if frame.get("type").is_some() {
                if let Some(adapter) = runtime.adapters.get(&Provider::Codex) {
                    let output = adapter
                        .parse_line(&line, &mut AdapterState::default())
                        .unwrap();
                    assert!(output.events.iter().any(|event| matches!(event,TurnEvent::ToolCall { id:Some(id), .. } if id=="call")));
                    assert!(adapter
                        .parse_line("{", &mut AdapterState::default())
                        .is_err());
                }
            }
            assert_eq!(
                read_provider_frame(
                    &mut reader,
                    runtime.event_line_limit(Provider::Codex),
                    |_| false
                )
                .await
                .unwrap(),
                Some(ProviderFrame::Line("{\"type\":\"next\"}".into()))
            );
            let mut small = BufReader::new(input.as_bytes());
            assert_eq!(
                read_provider_frame(&mut small, DEFAULT_MAX_EVENT_LINE_BYTES, |_| false)
                    .await
                    .unwrap(),
                Some(ProviderFrame::Rejected)
            );
        }
        let oversized = "x".repeat(DEFAULT_CODEX_MAX_EVENT_LINE_BYTES + 3);
        assert_eq!(
            read_provider_frame(
                &mut BufReader::new(oversized.as_bytes()),
                DEFAULT_CODEX_MAX_EVENT_LINE_BYTES,
                |_| false
            )
            .await
            .unwrap(),
            Some(ProviderFrame::Rejected)
        );
        assert!(read_provider_frame(
            &mut BufReader::new(&b"\xff\n"[..]),
            DEFAULT_CODEX_MAX_EVENT_LINE_BYTES,
            |_| false
        )
        .await
        .is_err());
    }

    #[test]
    fn live_switchable_options_do_not_decide_on_a_new_retained_process() {
        let mut options = std::collections::BTreeMap::new();
        for (key, value) in [
            ("agent", "gemini"),
            ("config", r#"{"effort":"high"}"#),
            ("permission_mode", "plan"),
            ("fast_mode", "on"),
        ] {
            options.insert(key.to_string(), value.to_string());
        }
        // ACP applies a changed `config` in place; its agent still decides.
        let acp = retained_fingerprint_options(Provider::Acp, &options, false);
        assert!(!acp.contains_key("config"));
        assert_eq!(acp.get("agent").map(String::as_str), Some("gemini"));
        assert!(acp.contains_key("permission_mode"));

        // Claude leaves out only what it switches live, and keeps `config`.
        let claude = retained_fingerprint_options(Provider::Claude, &options, true);
        assert!(!claude.contains_key("permission_mode") && !claude.contains_key("fast_mode"));
        assert!(claude.contains_key("config") && claude.contains_key("agent"));

        // Asking for one turn's context report keeps the process; a changed
        // approval rule is a launch setting and needs a new one.
        let mut reported = options.clone();
        reported.insert("context_breakdown".into(), "true".into());
        assert_eq!(
            retained_fingerprint_options(Provider::Claude, &reported, true),
            claude
        );
        reported.insert("permission_ask_tools".into(), "CronCreate".into());
        assert_ne!(
            retained_fingerprint_options(Provider::Claude, &reported, true),
            claude
        );

        // Other providers are compared as given.
        assert_eq!(
            retained_fingerprint_options(Provider::Codex, &options, false),
            options
        );
    }

    #[test]
    fn tool_progress_heartbeats_do_not_count_as_turn_activity() {
        let heartbeat = TurnEvent::ToolProgress {
            id: "toolu_bash".into(),
            name: "Bash".into(),
            elapsed_seconds: 30,
        };
        let silent = AdapterOutput::default();
        assert!(!counts_as_semantic_activity(&silent));

        // A heartbeat alone, however many arrive, never restarts the deadline.
        let only_heartbeats = AdapterOutput {
            events: vec![heartbeat.clone(), heartbeat.clone()],
            ..AdapterOutput::default()
        };
        assert!(!counts_as_semantic_activity(&only_heartbeats));

        // Real progress still does, with or without a heartbeat beside it.
        let text = TurnEvent::TextDelta { text: "x".into() };
        for events in [vec![text.clone()], vec![heartbeat, text]] {
            let output = AdapterOutput {
                events,
                ..AdapterOutput::default()
            };
            assert!(counts_as_semantic_activity(&output));
        }
        for output in [
            AdapterOutput {
                writes: vec![b"{}".to_vec()],
                ..AdapterOutput::default()
            },
            AdapterOutput {
                terminal: true,
                ..AdapterOutput::default()
            },
            AdapterOutput {
                turn_submitted: true,
                ..AdapterOutput::default()
            },
        ] {
            assert!(counts_as_semantic_activity(&output));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn arriving_frame_bytes_extend_the_inactivity_deadline_within_a_total_bound() {
        use tokio::io::AsyncWriteExt;
        let inactivity = Duration::from_secs(5);
        let arrivals = FrameArrivals::new();
        let started = arrivals.started;
        let deadline = started + inactivity;
        // No bytes yet: silence is not extended.
        assert_eq!(
            frame_deadline_after_arrivals(deadline, None, inactivity, started),
            None
        );

        // A frame streamed over longer than the inactivity timeout, with
        // bytes arriving throughout, is read through the wrapper and records
        // the last arrival each time.
        let (mut writer, reader) = tokio::io::duplex(64);
        let mut reader = BufReader::new(reader);
        let mut tracked = ArrivalReader {
            inner: &mut reader,
            arrivals: &arrivals,
        };
        let producer = tokio::spawn(async move {
            for _ in 0..4 {
                writer.write_all(&[b'x'; 16]).await.unwrap();
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            writer.write_all(b"\n").await.unwrap();
        });
        let frame = read_provider_frame(&mut tracked, 1024, |_| false)
            .await
            .unwrap();
        producer.await.unwrap();
        assert!(matches!(frame, Some(ProviderFrame::Line(line)) if line.len() == 64));
        let last = arrivals.last_bytes().expect("arrivals were recorded");
        assert!(last - started >= Duration::from_secs(12));

        // The deadline moves to the last arrival plus the inactivity timeout,
        // never past the total bound, and never earlier than it already is.
        let extended = frame_deadline_after_arrivals(deadline, Some(last), inactivity, started)
            .expect("arrivals extend the deadline");
        assert_eq!(extended, last + inactivity);
        let late = started + FRAME_ARRIVAL_LIMIT + Duration::from_secs(30);
        assert_eq!(
            frame_deadline_after_arrivals(deadline, Some(late), inactivity, started),
            Some(started + FRAME_ARRIVAL_LIMIT)
        );
        assert_eq!(
            frame_deadline_after_arrivals(extended, Some(last), inactivity, started),
            None
        );
    }

    /// Read every frame, accepting all oversized ones.
    async fn frames(input: &[u8], limit: usize) -> Vec<ProviderFrame> {
        let mut reader = BufReader::with_capacity(8, input);
        let mut frames = Vec::new();
        while let Some(frame) = read_provider_frame(&mut reader, limit, |_| true)
            .await
            .unwrap()
        {
            frames.push(frame);
        }
        frames
    }

    #[tokio::test]
    async fn provider_frames_split_on_newline_only() {
        let frames = frames("one\r\n{\"text\":\"a\u{2028}b\"}\nlast".as_bytes(), 64).await;
        assert_eq!(
            frames,
            [
                ProviderFrame::Line("one".into()),
                ProviderFrame::Line("{\"text\":\"a\u{2028}b\"}".into()),
                ProviderFrame::Line("last".into()),
            ]
        );
    }

    #[tokio::test]
    async fn an_oversized_frame_keeps_only_its_edges_and_the_stream_stays_aligned() {
        let large = format!(
            "{{\"type\":\"tool_execution_end\",\"result\":\"{}\",\"isError\":true}}",
            "x".repeat(10_000)
        );
        let input = format!("small\n{large}\r\nafter\n{large}");
        let frames = frames(input.as_bytes(), 1_024).await;
        assert_eq!(frames.len(), 4, "{frames:?}");
        assert_eq!(frames[0], ProviderFrame::Line("small".into()));
        assert_eq!(frames[2], ProviderFrame::Line("after".into()));
        for frame in [&frames[1], &frames[3]] {
            let ProviderFrame::Oversized { prefix, suffix } = frame else {
                panic!("expected an oversized frame, got {frame:?}");
            };
            assert_eq!(prefix.len(), OVERSIZED_FRAME_EDGE_BYTES);
            assert!(prefix.starts_with("{\"type\":\"tool_execution_end\""));
            assert_eq!(suffix.len(), OVERSIZED_FRAME_EDGE_BYTES);
            assert!(suffix.ends_with("x\",\"isError\":true}"), "{suffix}");
        }
    }

    #[tokio::test]
    async fn a_short_oversized_frame_reports_overlapping_edges() {
        let frames = frames(b"{\"type\":\"x\",\"isError\":false}\n", 16).await;
        assert_eq!(
            frames,
            [ProviderFrame::Oversized {
                prefix: "{\"type\":\"x\",\"isError\":false}".into(),
                suffix: "{\"type\":\"x\",\"isError\":false}".into(),
            }]
        );
    }

    #[tokio::test]
    async fn a_limit_smaller_than_the_prefix_still_yields_the_whole_prefix() {
        let frame = format!(
            "{{\"type\":\"agent_end\",\"data\":\"{}\"}}",
            "y".repeat(2_000)
        );
        let frames = frames(format!("{frame}\nnext\n").as_bytes(), 16).await;
        assert_eq!(frames.len(), 2, "{frames:?}");
        let ProviderFrame::Oversized { prefix, suffix } = &frames[0] else {
            panic!("expected an oversized frame, got {:?}", frames[0]);
        };
        assert_eq!(prefix.as_str(), &frame[..OVERSIZED_FRAME_EDGE_BYTES]);
        assert_eq!(
            suffix.as_str(),
            &frame[frame.len() - OVERSIZED_FRAME_EDGE_BYTES..]
        );
        assert_eq!(frames[1], ProviderFrame::Line("next".into()));
    }

    #[tokio::test]
    async fn a_declined_frame_is_rejected_at_the_limit_without_waiting_for_its_end() {
        let (mut writer, reader) = tokio::io::duplex(64 * 1024);
        // Twice the limit and no newline; the writer stays open.
        writer.write_all(&[b'x'; 2_048]).await.unwrap();
        let mut reader = BufReader::with_capacity(256, reader);
        let seen = std::sync::Mutex::new(None);
        let frame = tokio::time::timeout(
            Duration::from_secs(5),
            read_provider_frame(&mut reader, 1_024, |prefix| {
                *seen.lock().unwrap() = Some(prefix.len());
                false
            }),
        )
        .await
        .expect("a declined frame must not wait for its newline")
        .unwrap();
        assert_eq!(frame, Some(ProviderFrame::Rejected));
        assert_eq!(*seen.lock().unwrap(), Some(OVERSIZED_FRAME_EDGE_BYTES));
        drop(writer);
    }

    #[tokio::test]
    async fn a_frame_exactly_at_the_limit_is_not_oversized() {
        let frames = frames(
            b"0123456789\n0123456789\r\n01234567890\n01234567890\r\n01234567890",
            10,
        )
        .await;
        assert_eq!(frames.len(), 5, "{frames:?}");
        assert_eq!(frames[0], ProviderFrame::Line("0123456789".into()));
        assert_eq!(frames[1], ProviderFrame::Line("0123456789".into()));
        // One byte over the limit, whatever terminates the frame.
        for frame in &frames[2..] {
            assert!(
                matches!(frame, ProviderFrame::Oversized { .. }),
                "expected an oversized frame, got {frame:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_retained_reader_still_rejects_oversized_frames() {
        let input: crate::TransportReader =
            Box::new(std::io::Cursor::new(b"0123456789AB\n".to_vec()));
        let mut reader = BufReader::new(input);
        let error = read_bounded_retained_line(&mut reader, 10)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[cfg(feature = "claude")]
    #[test]
    fn drained_parked_work_waits_only_for_the_follow_up_grace() {
        let adapter = crate::providers::Claude::default();
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, ".", "build it"),
                &mut state,
            )
            .unwrap();
        adapter.mark_retained_turn(&mut state);
        for line in [
            r#"{"type":"system","subtype":"task_started","task_id":"agent-bg-1","tool_use_id":"toolu_agent","description":"Wait","task_type":"local_agent","is_backgrounded":true}"#,
            r#"{"type":"result","subtype":"success","is_error":false,"result":"Launched"}"#,
        ] {
            adapter.parse_line(line, &mut state).unwrap();
        }
        assert!(parked_work_remains(
            &adapter,
            &state,
            Duration::from_secs(3_600)
        ));

        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_notification","task_id":"agent-bg-1","status":"completed","summary":"done"}"#,
                &mut state,
            )
            .unwrap();
        let grace = adapter
            .retained_completion_grace(&state)
            .expect("drained work waits for Claude's answer");
        assert!(parked_work_remains(&adapter, &state, Duration::ZERO));
        assert!(!parked_work_remains(&adapter, &state, grace));
    }

    fn all_launch_context_capabilities() -> crate::LaunchContextCapabilities {
        crate::LaunchContextCapabilities {
            system_prompt_append: true,
            allowed_tools: true,
            stdio_mcp: true,
            http_mcp: true,
            strict_mcp_config: true,
        }
    }

    fn http_mcp_launch_context_capabilities() -> crate::LaunchContextCapabilities {
        crate::LaunchContextCapabilities {
            http_mcp: true,
            ..crate::LaunchContextCapabilities::default()
        }
    }

    #[test]
    fn explicit_environment_is_bounded_before_spawn() {
        let runtime = AgentRuntime::builder().build().unwrap();
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request.environment.insert(
            "TOKEN".into(),
            crate::SecretString::new("x".repeat(MAX_ENVIRONMENT_VALUE_BYTES + 1)),
        );

        let error = runtime.validate(&request).unwrap_err();

        assert!(matches!(
            error,
            RuntimeError::InvalidRequest {
                field: "environment",
                ..
            }
        ));
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn retained_terminal_failure_scrubs_launch_and_current_secrets_in_both_fields() {
        let adapter = crate::providers::Claude::default();
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request
            .environment
            .insert("CURRENT_SECRET".into(), crate::SecretString::new("xy"));
        request
            .environment
            .insert("GIT_CONFIG_COUNT".into(), crate::SecretString::new("1"));
        let launch = vec![crate::SecretString::credential("launch-opaque")];
        for complete in [false, true] {
            let mut state = AdapterState {
                terminal_failure: Some(
                    crate::ProviderTerminalFailure::new(
                        ProviderProcessErrorKind::Unknown,
                        "401 launch-opaque xy",
                        crate::lifecycle::DeliveryState::Accepted,
                    )
                    .with_provider_code("401 launch-opaque xy"),
                ),
                ..AdapterState::default()
            };
            let error = if complete {
                match complete_retained_turn(
                    &adapter,
                    &request,
                    &crate::NoopEventSink,
                    state,
                    &launch,
                )
                .await
                {
                    Err(error) => error,
                    Ok(_) => panic!("expected terminal failure"),
                }
            } else {
                finish_retained_turn(
                    &adapter,
                    &request,
                    &crate::NoopEventSink,
                    &mut state,
                    &launch,
                )
                .await
                .unwrap_err()
            };
            assert!(
                matches!(error, RuntimeError::ProcessFailed { stderr, provider_code, .. }
                if stderr == "401 [REDACTED] [REDACTED]" && provider_code.as_deref() == Some("401 [REDACTED] [REDACTED]"))
            );
        }
    }

    #[test]
    fn diagnostic_configuration_preserves_errors_and_fails_closed() {
        use crate::SecretString as S;
        let mut environment = std::collections::BTreeMap::new();
        for name in [
            "CODEX_HOME",
            "CLAUDE_CONFIG_DIR",
            "NO_PROXY",
            "no_proxy",
            "NODE_USE_ENV_PROXY",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
        ] {
            environment.insert(name.into(), S::new("1"));
        }
        environment.insert("GIT_CONFIG_VALUE_0".into(), S::new("*"));
        environment.insert("CALLER_FLAG".into(), S::non_secret_configuration("1"));
        let error = "unexpected status 401 Unauthorized: Missing bearer authentication in header, url: https://api.openai.com/v1/responses *";
        let launch = environment
            .iter()
            .map(|(name, value)| {
                (
                    std::ffi::OsString::from(name),
                    std::ffi::OsString::from(value.expose()),
                )
            })
            .collect();
        assert_eq!(redact_secrets(error, &environment), error);
        assert_eq!(
            crate::diagnostic_scrub::scrub(
                error,
                diagnostic_launch_secrets(&environment, &launch)
                    .iter()
                    .map(S::expose)
            ),
            error
        );
        for name in [
            "UNKNOWN",
            "TEMPS_CODE_FLAG",
            "TEMPS_TAILNET_NAME",
            "HTTP_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "GIT_CONFIG_VALUE_0",
        ] {
            for value in ["xy", "1", "http://user:pass@proxy"] {
                let env = [(name.into(), S::new(value))].into_iter().collect();
                assert_eq!(redact_secrets(value, &env), "[REDACTED]");
            }
        }
        for name in [
            "HTTP_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "GIT_CONFIG_VALUE_0",
            "git_config_value_0",
            "Git_Config_Value_0",
        ] {
            assert!(S::non_secret_configuration("xy").diagnostic_secret(name));
        }
        environment.insert("CODEX_HOME".into(), S::credential("1"));
        assert_eq!(redact_secrets("401", &environment), "40[REDACTED]");
        assert_eq!(
            crate::diagnostic_scrub::scrub(
                "401",
                diagnostic_launch_secrets(&environment, &launch)
                    .iter()
                    .map(S::expose)
            ),
            "40[REDACTED]"
        );
        let changed = [(
            std::ffi::OsString::from("CALLER_FLAG"),
            std::ffi::OsString::from("xy"),
        )]
        .into_iter()
        .collect();
        assert_eq!(
            crate::diagnostic_scrub::scrub(
                "xy",
                diagnostic_launch_secrets(&environment, &changed)
                    .iter()
                    .map(S::expose)
            ),
            "[REDACTED]"
        );
    }

    #[test]
    fn diagnostic_redaction_prefers_longer_overlapping_secrets() {
        let environment = std::collections::BTreeMap::from([
            ("SHORT".into(), crate::SecretString::new("token")),
            ("LONG".into(), crate::SecretString::new("token-sensitive")),
        ]);

        assert_eq!(
            redact_secrets("failed with token-sensitive and token", &environment),
            "failed with [REDACTED] and [REDACTED]"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn project_skill_management_rejects_symlinked_scope_roots() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        symlink(outside.path(), workspace.path().join(".claude")).unwrap();
        let runtime = AgentRuntime::builder().build().unwrap();

        let error = runtime
            .manage_skill(SkillManagementRequest {
                provider: Provider::Claude,
                scope: HarnessExtensionScope::Project,
                name: "review".into(),
                working_directory: workspace.path().to_owned(),
                content: Some("---\ndescription: Review\n---\n".into()),
            })
            .await
            .expect_err("a project-controlled symlink must not redirect skill writes");

        assert_eq!(error.kind, TransportErrorKind::ProcessControlFailed);
        assert!(error.message.contains("symlink component"), "{error:?}");
        assert!(!outside.path().join("skills/review/SKILL.md").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn extension_rejection_preserves_stderr_when_stdin_is_not_consumed() {
        let workspace = tempfile::tempdir().unwrap();
        let runtime = AgentRuntime::builder().build().unwrap();
        let mut command = CommandSpec::new("/bin/sh");
        command.args = vec![
            "-c".into(),
            "printf 'specific rejection' >&2; exit 78".into(),
        ];
        command.initial_stdin = Some(vec![b'x'; 1024 * 1024]);
        let error = runtime
            .execute_extension_command(command, workspace.path().into(), "test_rejection")
            .await
            .expect_err("the command rejects input");
        assert!(error.message.contains("specific rejection"), "{error:?}");
        assert!(!error.retryable);
    }

    #[test]
    fn launch_context_requires_explicit_mcp_secret_sources() {
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request.launch_context.mcp_servers.insert(
            "temps_fleet".into(),
            McpServerConfig::Stdio {
                command: "temps-fleet".into(),
                args: vec!["mcp-server".into()],
                environment_from: std::collections::BTreeMap::from([(
                    "TEMPS_FLEET_TOKEN".into(),
                    "FLEET_SECRET".into(),
                )]),
            },
        );

        let error =
            validate_launch_context(&request, all_launch_context_capabilities()).unwrap_err();

        assert!(matches!(
            &error,
            RuntimeError::InvalidRequest {
                field: "launch_context.mcp_servers.environment_from",
                ..
            }
        ));
        assert!(error.to_string().contains("FLEET_SECRET"));
    }

    #[test]
    fn launch_context_accepts_scoped_mcp_capability_environment() {
        let mut request = TurnRequest::new(Provider::Claude, ".", "test");
        request.environment.insert(
            "FLEET_SECRET".into(),
            crate::SecretString::new("redacted-value"),
        );
        request.launch_context.system_prompt_append = Some("Be concise.".into());
        request.launch_context.allowed_tools = Some(vec!["Read".into()]);
        request.launch_context.mcp_servers.insert(
            "temps_fleet".into(),
            McpServerConfig::Stdio {
                command: "temps-fleet".into(),
                args: vec!["mcp-server".into()],
                environment_from: std::collections::BTreeMap::from([(
                    "TEMPS_FLEET_TOKEN".into(),
                    "FLEET_SECRET".into(),
                )]),
            },
        );

        validate_launch_context(&request, all_launch_context_capabilities()).unwrap();
        assert!(!format!("{request:?}").contains("redacted-value"));
    }

    #[test]
    fn codex_accepts_only_the_launch_context_fields_it_enforces() {
        let capabilities = http_mcp_launch_context_capabilities();
        let mut request = TurnRequest::new(Provider::Codex, ".", "test");
        request.environment.insert(
            "TURN_TOKEN".into(),
            crate::SecretString::new("redacted-value"),
        );
        request.launch_context.mcp_servers.insert(
            "platform".into(),
            McpServerConfig::Http {
                url: "https://relay.example.test/mcp".into(),
                headers_from: std::collections::BTreeMap::from([(
                    "Authorization".into(),
                    "TURN_TOKEN".into(),
                )]),
            },
        );
        validate_launch_context(&request, capabilities).unwrap();

        request.launch_context.system_prompt_append = Some("extra policy".into());
        let error = validate_launch_context(&request, capabilities).unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::InvalidRequest {
                field: "launch_context.system_prompt_append",
                ..
            }
        ));
    }

    #[cfg(feature = "codex")]
    #[tokio::test]
    async fn codex_temps_relay_turn_passes_runtime_control_validation() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = AgentRuntime::builder().build().unwrap();
        let mut request = TurnRequest::new(Provider::Codex, directory.path(), "test");
        request.environment.insert(
            "TEMPS_MODEL_RELAY_TOKEN".into(),
            crate::SecretString::new("test-secret"),
        );
        request.environment.insert(
            "TEMPS_CHAT_MCP_AUTHORIZATION".into(),
            crate::SecretString::new("Bearer test-secret"),
        );
        request.harness_options.insert(
            "model_relay".into(),
            r#"{"base_url":"http://127.0.0.1:8000/v1","token_env":"TEMPS_MODEL_RELAY_TOKEN"}"#
                .into(),
        );
        request.launch_context.mcp_servers.insert(
            "temps-chat".into(),
            McpServerConfig::Http {
                url: "http://127.0.0.1:8000/mcp".into(),
                headers_from: std::collections::BTreeMap::from([(
                    "Authorization".into(),
                    "TEMPS_CHAT_MCP_AUTHORIZATION".into(),
                )]),
            },
        );
        request.cancellation.cancel();
        let error = runtime
            .run(request, &crate::NoopEventSink, None)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::Cancelled {
                provider: Provider::Codex
            }
        ));
    }

    #[cfg(feature = "codex")]
    #[tokio::test]
    async fn codex_mcp_routing_passes_public_runtime_validation_only_for_booleans() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = AgentRuntime::builder().build().unwrap();
        for value in ["true", "false", "yes"] {
            let mut request = TurnRequest::new(Provider::Codex, directory.path(), "test");
            request
                .harness_options
                .insert("mcp_elicitations".into(), value.into());
            // Cancellation is checked after option validation and before any
            // process starts, so this tests the public path without an account.
            request.cancellation.cancel();
            let error = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap_err();
            if value == "yes" {
                assert!(matches!(
                    error,
                    RuntimeError::InvalidRequest {
                        field: "harness_options",
                        ..
                    }
                ));
            } else {
                assert!(matches!(
                    error,
                    RuntimeError::Cancelled {
                        provider: Provider::Codex
                    }
                ));
            }
        }
    }

    #[cfg(feature = "codex")]
    #[tokio::test]
    async fn codex_relay_allowance_does_not_accept_arbitrary_controls() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = AgentRuntime::builder().build().unwrap();
        let mut request = TurnRequest::new(Provider::Codex, directory.path(), "test");
        request
            .harness_options
            .insert("arbitrary_config".into(), "unsafe".into());
        request.cancellation.cancel();
        let error = runtime
            .run(request, &crate::NoopEventSink, None)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::InvalidRequest {
                field: "harness_options",
                ..
            }
        ));
    }

    #[test]
    fn codex_rejects_unsupported_stdio_mcp_precisely() {
        let capabilities = http_mcp_launch_context_capabilities();
        let mut request = TurnRequest::new(Provider::Codex, ".", "test");
        request.launch_context.mcp_servers.insert(
            "local".into(),
            McpServerConfig::Stdio {
                command: "server".into(),
                args: Vec::new(),
                environment_from: std::collections::BTreeMap::new(),
            },
        );

        let error = validate_launch_context(&request, capabilities).unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::InvalidRequest {
                field: "launch_context.mcp_servers",
                ..
            }
        ));
        assert!(error.to_string().contains("stdio MCP"));
    }

    #[test]
    fn parses_host_scoped_skills_and_write_access_without_recursive_scanning() {
        let output = b"startup\n\x1eTEMPS_AGENT_RUNTIME_EXTENSIONS\x00access\x00user\x001\x00\x00access\x00project\x000\x00read only\x00access\x00user_mcp\x001\x00\x00access\x00project_mcp\x000\x00config is read only\x00skill\x00user\x00agents\x00/Users/agent/.agents/skills/review/SKILL.md\x00Review changes\x00skill\x00project\x00claude\x00/work/.claude/skills/deploy/SKILL.md\x00Deploy safely\x00";
        let (skills, user, project, user_mcp, project_mcp) =
            parse_skill_probe(output, Some("deploy"), 20, "ssh").unwrap();

        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].id, "deploy");
        assert_eq!(skills[0].scope, HarnessExtensionScope::Project);
        assert!(user.allowed);
        assert!(!project.allowed);
        assert_eq!(
            project.denial_kind,
            Some(HarnessExtensionDenialKind::PermissionDenied)
        );
        assert_eq!(project.reason.as_deref(), Some("read only"));
        assert!(user_mcp.allowed);
        assert!(!project_mcp.allowed);
        assert_eq!(project_mcp.reason.as_deref(), Some("config is read only"));
    }

    #[test]
    fn codex_mcp_discovery_discards_commands_environment_and_headers() {
        let output = br#"[{"name":"docs","enabled":true,"transport":{"type":"streamable_http","url":"https://example.test?token=secret","http_headers":{"Authorization":"secret"}}}]"#;
        let servers = parse_mcp_servers(Provider::Codex, output, "local").unwrap();

        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].name, "docs");
        assert_eq!(servers[0].transport.as_deref(), Some("streamable_http"));
        assert_eq!(servers[0].detail, None);
        assert!(!format!("{servers:?}").contains("secret"));
    }

    #[test]
    fn codex_project_mcp_management_returns_a_typed_scope_denial() {
        let error = build_mcp_management_command(
            Provider::Codex,
            PathBuf::from("codex"),
            HarnessExtensionScope::Project,
            "docs",
            None,
            "ssh",
        )
        .unwrap_err();

        assert_eq!(error.kind, TransportErrorKind::Unsupported);
        assert!(error.message.contains("project-scoped"));
    }

    #[test]
    fn managed_mcp_command_debug_never_exposes_definition_values() {
        let command = build_mcp_management_command(
            Provider::Codex,
            PathBuf::from("codex"),
            HarnessExtensionScope::User,
            "private-server",
            Some(HarnessMcpDefinition::Http {
                url: "https://example.test/mcp?token=private-value".into(),
                bearer_token_env_var: Some("PRIVATE_TOKEN".into()),
            }),
            "local",
        )
        .unwrap();
        let debug = format!("{command:?}");

        assert!(!debug.contains("private-value"));
        assert!(!debug.contains("PRIVATE_TOKEN"));
        assert!(debug.contains("argument_count"));
    }

    #[test]
    fn stdio_mcp_management_rejects_secret_values_in_persistent_cli_arguments() {
        for provider in [Provider::Claude, Provider::Codex] {
            let error = build_mcp_management_command(
                provider,
                PathBuf::from("provider"),
                HarnessExtensionScope::User,
                "private-server",
                Some(HarnessMcpDefinition::Stdio {
                    command: vec!["server".into()],
                    environment: BTreeMap::from([("TOKEN".into(), "private-value".into())]),
                }),
                "local",
            )
            .unwrap_err();
            assert_eq!(error.kind, TransportErrorKind::Unsupported);
            assert!(!format!("{error:?}").contains("private-value"));
        }
    }

    #[test]
    fn extension_names_cannot_escape_provider_owned_directories() {
        for name in ["../escape", "UPPER", "double--dash", ""] {
            assert!(validate_extension_name(name, "local", "manage_skill").is_err());
        }
        assert!(validate_extension_name("review-pr", "local", "manage_skill").is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn manages_project_skill_inside_the_selected_execution_directory() {
        let runtime = AgentRuntime::builder().build().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let skill_path = directory.path().join(".claude/skills/review-pr/SKILL.md");
        let content = "---\ndescription: Review a pull request\n---\n\nReview the diff.\n";

        runtime
            .manage_skill(SkillManagementRequest {
                provider: Provider::Claude,
                scope: HarnessExtensionScope::Project,
                name: "review-pr".into(),
                working_directory: directory.path().into(),
                content: Some(content.into()),
            })
            .await
            .unwrap();

        assert_eq!(std::fs::read_to_string(&skill_path).unwrap(), content);

        runtime
            .manage_skill(SkillManagementRequest {
                provider: Provider::Claude,
                scope: HarnessExtensionScope::Project,
                name: "review-pr".into(),
                working_directory: directory.path().into(),
                content: None,
            })
            .await
            .unwrap();

        assert!(!skill_path.exists());
    }

    #[test]
    fn classifies_provider_failures_for_recovery_ui() {
        assert_eq!(
            classify_provider_failure("HTTP error: 401 Unauthorized"),
            ProviderProcessErrorKind::AuthenticationFailed
        );
        assert_eq!(
            classify_provider_failure("rate limit exceeded (429)"),
            ProviderProcessErrorKind::RateLimited
        );
        assert_eq!(
            classify_provider_failure("invalid peer certificate: UnknownIssuer"),
            ProviderProcessErrorKind::Network
        );
        assert_eq!(
            catalog_failure_kind(
                "authentication_error: invalid api key",
                HarnessCatalogErrorKind::Protocol,
            ),
            HarnessCatalogErrorKind::Authentication
        );
        assert_eq!(
            catalog_failure_kind("malformed frame", HarnessCatalogErrorKind::Protocol),
            HarnessCatalogErrorKind::Protocol
        );
    }

    #[test]
    fn rejects_zero_concurrency() {
        let error = AgentRuntime::builder().concurrency_limit(0).build();
        assert!(matches!(
            error,
            Err(RuntimeError::InvalidRequest {
                field: "concurrency_limit",
                ..
            })
        ));
    }

    #[cfg(unix)]
    mod unix {
        use std::ffi::OsString;
        use std::path::PathBuf;
        use std::sync::Mutex;
        use std::time::Duration;

        use async_trait::async_trait;
        use serde_json::Value;

        use crate::{
            AdapterOutput, AdapterState, AgentAdapter, ApprovalDecision, ApprovalRequest,
            CommandSpec, PermissionSupport, ProviderReadiness, QuestionAnswer, QuestionRequest,
            ResolvedSandboxProfile, RunStatus, SandboxBackend, SandboxCapabilities, SandboxContext,
            SandboxError, SandboxPathAccess, SandboxProfileChange, SandboxProfileManager,
            SandboxProfileRef, SandboxProfileUpdate, SandboxRecoveryDecision,
            SandboxRecoveryHandler, SandboxRecoveryPolicy, SandboxRecoveryRequest, SandboxRequest,
            SandboxResource, SandboxViolation, ToolCallStatus,
        };

        use super::*;

        #[derive(Clone)]
        struct ShellAdapter {
            script: String,
            args: Vec<OsString>,
        }

        #[async_trait]
        impl AgentAdapter for ShellAdapter {
            fn provider(&self) -> Provider {
                Provider::Claude
            }

            fn permission_support(&self) -> PermissionSupport {
                PermissionSupport {
                    default: true,
                    accept_edits: true,
                    plan: true,
                    full_access: true,
                    custom: true,
                    live_approvals: false,
                    live_questions: false,
                }
            }

            async fn readiness(&self) -> ProviderReadiness {
                ProviderReadiness {
                    provider: Provider::Claude,
                    installed: true,
                    executable: Some(PathBuf::from("/bin/sh")),
                    version: None,
                    detail: "test adapter".into(),
                }
            }

            fn command(&self, _request: &TurnRequest) -> Result<CommandSpec> {
                let mut command = CommandSpec::new("/bin/sh");
                command.args = vec!["-c".into(), self.script.clone().into()];
                command.args.extend(self.args.clone());
                Ok(command)
            }

            fn parse_line(&self, line: &str, state: &mut AdapterState) -> Result<AdapterOutput> {
                let value: Value =
                    serde_json::from_str(line).map_err(|error| RuntimeError::Protocol {
                        provider: Provider::Claude,
                        message: error.to_string(),
                    })?;
                let mut output = AdapterOutput::default();
                if let Some(text) = value.get("text").and_then(Value::as_str) {
                    state.result.text.push_str(text);
                    output
                        .events
                        .push(TurnEvent::TextDelta { text: text.into() });
                }
                if value.get("tool_failed").and_then(Value::as_bool) == Some(true) {
                    output.events.push(TurnEvent::ToolCall {
                        id: Some("step-1".into()),
                        name: "shell".into(),
                        status: ToolCallStatus::Failed,
                        input: None,
                        output: None,
                        error: Some("cat: /private/input: Operation not permitted".into()),
                        task_id: None,
                        images: Vec::new(),
                    });
                }
                if let Some(session_id) = value.get("session").and_then(Value::as_str) {
                    if state.result.session_id.as_deref() != Some(session_id) {
                        state.result.session_id = Some(session_id.to_string());
                        output.events.push(TurnEvent::SessionStarted {
                            session_id: session_id.to_string(),
                            title: value
                                .get("title")
                                .and_then(Value::as_str)
                                .map(str::to_owned),
                        });
                    }
                }
                if value.get("terminal").and_then(Value::as_bool) == Some(true) {
                    output.terminal = true;
                    state.result.status = RunStatus::Succeeded;
                }
                if value.get("failed").and_then(Value::as_bool) == Some(true) {
                    state.result.status = RunStatus::Failed;
                }
                if let Some(diagnostic) = value.get("native_failure").and_then(Value::as_str) {
                    state.terminal_failure = Some(
                        crate::ProviderTerminalFailure::new(
                            classify_provider_failure(diagnostic),
                            diagnostic,
                            crate::lifecycle::DeliveryState::Accepted,
                        )
                        .with_provider_code("test::native_failure"),
                    );
                }
                Ok(output)
            }

            fn approval_response(
                &self,
                _request: &ApprovalRequest,
                _original: &Value,
                _decision: ApprovalDecision,
            ) -> Result<Option<Vec<u8>>> {
                Ok(None)
            }

            fn question_response(
                &self,
                _request: &QuestionRequest,
                _original: &Value,
                _answer: Option<QuestionAnswer>,
            ) -> Result<Option<Vec<u8>>> {
                Ok(None)
            }
        }

        #[derive(Default)]
        struct CollectEvents(Mutex<Vec<TurnEvent>>);

        #[async_trait]
        impl EventSink for CollectEvents {
            async fn emit(&self, event: TurnEvent) -> Result<()> {
                self.0.lock().unwrap().push(event);
                Ok(())
            }
        }

        struct ApprovalAdapter;

        #[async_trait]
        impl AgentAdapter for ApprovalAdapter {
            fn provider(&self) -> Provider {
                Provider::Claude
            }

            fn permission_support(&self) -> PermissionSupport {
                PermissionSupport {
                    default: true,
                    accept_edits: true,
                    plan: true,
                    full_access: true,
                    custom: false,
                    live_approvals: true,
                    live_questions: false,
                }
            }

            async fn readiness(&self) -> ProviderReadiness {
                ProviderReadiness {
                    provider: Provider::Claude,
                    installed: true,
                    executable: Some(PathBuf::from("/bin/sh")),
                    version: None,
                    detail: "approval test adapter".into(),
                }
            }

            fn command(&self, _request: &TurnRequest) -> Result<CommandSpec> {
                let mut command = CommandSpec::new("/bin/sh");
                command.args = vec![
                    "-c".into(),
                    "printf '%s\\n' '{\"approval\":true}'; read response".into(),
                ];
                command.interactive_stdin = true;
                Ok(command)
            }

            fn parse_line(&self, line: &str, _state: &mut AdapterState) -> Result<AdapterOutput> {
                let value: Value = serde_json::from_str(line).unwrap();
                let approval = ApprovalRequest {
                    id: "approval-1".into(),
                    tool_name: "shell".into(),
                    input: Value::Null,
                    description: None,
                    reason: None,
                };
                Ok(AdapterOutput {
                    events: vec![TurnEvent::ApprovalRequested(approval.clone())],
                    interaction: Some(InteractionRequest::Approval {
                        request: approval,
                        original: value,
                    }),
                    writes: Vec::new(),
                    optional_writes: Vec::new(),
                    terminal: false,
                    turn_submitted: false,
                })
            }

            fn approval_response(
                &self,
                _request: &ApprovalRequest,
                _original: &Value,
                _decision: ApprovalDecision,
            ) -> Result<Option<Vec<u8>>> {
                Ok(Some(b"allow".to_vec()))
            }

            fn question_response(
                &self,
                _request: &QuestionRequest,
                _original: &Value,
                _answer: Option<QuestionAnswer>,
            ) -> Result<Option<Vec<u8>>> {
                Ok(None)
            }
        }

        struct PendingApproval {
            entered: Arc<tokio::sync::Notify>,
        }

        #[async_trait]
        impl InteractionHandler for PendingApproval {
            async fn approve(&self, _request: ApprovalRequest) -> ApprovalDecision {
                self.entered.notify_one();
                std::future::pending().await
            }

            async fn answer(&self, _request: QuestionRequest) -> Option<QuestionAnswer> {
                None
            }
        }

        struct EnvironmentSandbox;

        #[async_trait]
        impl SandboxBackend for EnvironmentSandbox {
            fn name(&self) -> &'static str {
                "environment-test"
            }

            fn capabilities(&self) -> SandboxCapabilities {
                SandboxCapabilities {
                    filesystem: true,
                    process_isolation: true,
                    ..SandboxCapabilities::NONE
                }
            }

            async fn prepare(
                &self,
                context: SandboxContext,
                mut command: CommandSpec,
            ) -> std::result::Result<CommandSpec, SandboxError> {
                assert_eq!(context.provider, Provider::Claude);
                command
                    .environment
                    .insert("SANDBOX_MARKER".into(), "prepared".into());
                Ok(command)
            }
        }

        struct PendingSandbox;

        #[async_trait]
        impl SandboxBackend for PendingSandbox {
            fn name(&self) -> &'static str {
                "pending-test"
            }

            fn capabilities(&self) -> SandboxCapabilities {
                SandboxCapabilities::NONE
            }

            async fn prepare(
                &self,
                _context: SandboxContext,
                _command: CommandSpec,
            ) -> std::result::Result<CommandSpec, SandboxError> {
                std::future::pending().await
            }
        }

        #[derive(Clone)]
        struct RecoverableSandbox {
            revision: String,
        }

        #[async_trait]
        impl SandboxBackend for RecoverableSandbox {
            fn name(&self) -> &'static str {
                "recoverable-test"
            }

            fn capabilities(&self) -> SandboxCapabilities {
                SandboxCapabilities {
                    filesystem: true,
                    process_isolation: true,
                    ..SandboxCapabilities::NONE
                }
            }

            async fn prepare(
                &self,
                _context: SandboxContext,
                mut command: CommandSpec,
            ) -> std::result::Result<CommandSpec, SandboxError> {
                command
                    .environment
                    .insert("PROFILE_REVISION".into(), self.revision.clone().into());
                Ok(command)
            }

            fn classify_event(&self, event: &TurnEvent) -> Option<SandboxViolation> {
                let TurnEvent::ToolCall {
                    id,
                    name,
                    status: ToolCallStatus::Failed,
                    ..
                } = event
                else {
                    return None;
                };
                Some(SandboxViolation {
                    step_id: id.clone(),
                    tool_name: Some(name.clone()),
                    resource: SandboxResource::Path {
                        path: PathBuf::from("/private/input"),
                        access: Some(SandboxPathAccess::Read),
                    },
                    message: "sandbox denied /private/input".into(),
                })
            }
        }

        struct TestProfileManager {
            revision: Mutex<String>,
        }

        #[async_trait]
        impl SandboxProfileManager for TestProfileManager {
            fn name(&self) -> &'static str {
                "test-profiles"
            }

            fn capabilities(&self) -> SandboxCapabilities {
                RecoverableSandbox {
                    revision: String::new(),
                }
                .capabilities()
            }

            async fn resolve(
                &self,
                profile: &SandboxProfileRef,
                _context: &SandboxContext,
            ) -> std::result::Result<ResolvedSandboxProfile, SandboxError> {
                let revision = self.revision.lock().unwrap().clone();
                if let Some(expected) = &profile.revision {
                    assert_eq!(expected, &revision);
                }
                Ok(ResolvedSandboxProfile::new(
                    SandboxProfileRef::at_revision(&profile.id, &revision),
                    RecoverableSandbox { revision },
                ))
            }

            async fn update(
                &self,
                request: SandboxProfileUpdate,
                _context: &SandboxContext,
            ) -> std::result::Result<ResolvedSandboxProfile, SandboxError> {
                assert_eq!(request.profile.revision.as_deref(), Some("1"));
                assert!(matches!(
                    request.change,
                    SandboxProfileChange::GrantPath {
                        access: SandboxPathAccess::Read,
                        ..
                    }
                ));
                *self.revision.lock().unwrap() = "2".into();
                Ok(ResolvedSandboxProfile::new(
                    SandboxProfileRef::at_revision(request.profile.id, "2"),
                    RecoverableSandbox {
                        revision: "2".into(),
                    },
                ))
            }
        }

        struct ApproveSandboxRecovery;

        #[async_trait]
        impl SandboxRecoveryHandler for ApproveSandboxRecovery {
            async fn recover(&self, request: SandboxRecoveryRequest) -> SandboxRecoveryDecision {
                let SandboxResource::Path { path, .. } = request.violation.resource else {
                    panic!("expected path violation")
                };
                SandboxRecoveryDecision::Retry {
                    change: SandboxProfileChange::GrantPath {
                        path,
                        access: SandboxPathAccess::Read,
                        bypass_protection: false,
                    },
                }
            }
        }

        #[derive(Default)]
        struct TimingCollector {
            samples: Mutex<Vec<crate::StartupTiming>>,
            waiting: tokio::sync::Notify,
        }

        impl crate::StartupObserver for TimingCollector {
            fn observe(&self, sample: crate::StartupTiming) {
                self.samples.lock().unwrap().push(sample);
                if sample.stage == StartupStage::WaitingForPermit {
                    self.waiting.notify_one();
                }
            }
        }

        impl TimingCollector {
            fn stages(&self) -> Vec<StartupStage> {
                self.samples
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|sample| sample.stage)
                    .collect()
            }
        }

        fn observed_runtime(
            script: &str,
            observer: Arc<dyn crate::StartupObserver>,
        ) -> AgentRuntime {
            let mut builder = AgentRuntime::builder()
                .startup_observer(observer)
                .concurrency_limit(1);
            builder.register(ShellAdapter {
                script: script.into(),
                args: Vec::new(),
            });
            builder.build().unwrap()
        }

        #[tokio::test]
        async fn startup_timings_separate_output_from_text_without_changing_events() {
            let samples = Arc::new(TimingCollector::default());
            let runtime = observed_runtime(
                r#"printf '%s\n' '{"session":"private-session"}' '{"text":""}' '{"text":"hello"}' '{"text":"world"}' '{"terminal":true}'"#,
                samples.clone(),
            );
            let directory = tempfile::tempdir().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "private prompt");
            let events = CollectEvents::default();
            let result = runtime.run(request, &events, None).await.unwrap();
            assert_eq!(result.text, "helloworld");
            assert_eq!(events.0.lock().unwrap().len(), 4);
            assert_eq!(
                samples.stages(),
                vec![
                    StartupStage::Started,
                    StartupStage::Validated,
                    StartupStage::WaitingForPermit,
                    StartupStage::PermitAcquired,
                    StartupStage::CommandPrepared,
                    StartupStage::ProcessSpawned,
                    StartupStage::StreamsAttached,
                    StartupStage::FirstOutput,
                    StartupStage::FirstText,
                    StartupStage::Succeeded,
                ]
            );
            let recorded = samples.samples.lock().unwrap();
            assert!(recorded
                .windows(2)
                .all(|pair| pair[0].elapsed <= pair[1].elapsed));
            assert!(recorded
                .iter()
                .all(|sample| sample.observation_id == recorded[0].observation_id));
            let diagnostic = format!("{recorded:?}");
            for private in [
                "private prompt",
                "private-session",
                "helloworld",
                directory.path().to_str().unwrap(),
            ] {
                assert!(!diagnostic.contains(private));
            }
        }

        #[tokio::test]
        async fn startup_timings_separate_event_delivery_from_first_text_latency() {
            #[derive(Default)]
            struct SlowEvents {
                waited: Mutex<Duration>,
            }
            #[async_trait]
            impl EventSink for SlowEvents {
                async fn emit(&self, event: TurnEvent) -> Result<()> {
                    if matches!(event, TurnEvent::SessionStarted { .. }) {
                        let start = std::time::Instant::now();
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        *self.waited.lock().unwrap() = start.elapsed();
                    }
                    Ok(())
                }
            }
            let samples = Arc::new(TimingCollector::default());
            let runtime = observed_runtime(
                r#"printf '%s\n' '{"session":"test"}' '{"text":"done"}' '{"terminal":true}'"#,
                samples.clone(),
            );
            let directory = tempfile::tempdir().unwrap();
            let events = SlowEvents::default();
            let result = runtime
                .run(
                    TurnRequest::new(Provider::Claude, directory.path(), "test"),
                    &events,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(result.text, "done");
            let recorded = samples.samples.lock().unwrap();
            let output = recorded
                .iter()
                .find(|s| s.stage == StartupStage::FirstOutput)
                .unwrap();
            let text = recorded
                .iter()
                .find(|s| s.stage == StartupStage::FirstText)
                .unwrap();
            let actual_wait = *events.waited.lock().unwrap();
            assert!(actual_wait >= Duration::from_millis(40));
            assert!(text.elapsed.checked_sub(output.elapsed).unwrap() >= actual_wait);
            assert!(
                text.event_delivery_elapsed
                    .checked_sub(output.event_delivery_elapsed)
                    .unwrap()
                    >= actual_wait,
                "first-text latency must separately report time spent delivering earlier events"
            );
            assert!(text.event_delivery_elapsed <= text.elapsed);
        }

        #[tokio::test]
        async fn startup_timings_include_terminal_warning_delivery() {
            #[derive(Default)]
            struct SlowWarning {
                waited: Mutex<Duration>,
            }
            #[async_trait]
            impl EventSink for SlowWarning {
                async fn emit(&self, event: TurnEvent) -> Result<()> {
                    if matches!(event, TurnEvent::Warning { .. }) {
                        let start = std::time::Instant::now();
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        *self.waited.lock().unwrap() = start.elapsed();
                    }
                    Ok(())
                }
            }
            let samples = Arc::new(TimingCollector::default());
            let runtime = observed_runtime(r#"printf '%s\n' '{"terminal":true}'"#, samples.clone());
            let directory = tempfile::tempdir().unwrap();
            let events = SlowWarning::default();
            let result = runtime
                .run(
                    TurnRequest::new(Provider::Claude, directory.path(), "test"),
                    &events,
                    None,
                )
                .await
                .unwrap();
            assert!(result.text.is_empty(), "{:?}", result.text);
            let recorded = samples.samples.lock().unwrap();
            let terminal = recorded.last().unwrap();
            assert_eq!(terminal.stage, StartupStage::Succeeded);
            let actual_wait = *events.waited.lock().unwrap();
            assert!(actual_wait >= Duration::from_millis(40));
            assert!(
                terminal.event_delivery_elapsed >= actual_wait,
                "terminal warning delivery must be included in cumulative sink wait"
            );
            assert!(terminal.event_delivery_elapsed <= terminal.elapsed);
        }

        #[tokio::test]
        async fn startup_timings_distinguish_queue_wait_and_abandoned_execution() {
            let samples = Arc::new(TimingCollector::default());
            let runtime = observed_runtime("exit 0", samples.clone());
            let permit = runtime.permits.clone().acquire_owned().await.unwrap();
            let directory = tempfile::tempdir().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            let task =
                tokio::spawn(
                    async move { runtime.run(request, &crate::NoopEventSink, None).await },
                );
            tokio::time::timeout(Duration::from_secs(5), samples.waiting.notified())
                .await
                .unwrap();
            assert_eq!(
                samples.stages(),
                vec![
                    StartupStage::Started,
                    StartupStage::Validated,
                    StartupStage::WaitingForPermit
                ]
            );
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            drop(permit);
            assert_eq!(samples.stages().last(), Some(&StartupStage::Abandoned));
            assert!(!samples.stages().contains(&StartupStage::ProcessSpawned));
        }

        #[tokio::test]
        async fn startup_timings_report_failure_cancellation_and_timeout_once() {
            let samples = Arc::new(TimingCollector::default());
            let runtime = observed_runtime("exec sleep 60", samples.clone());
            let directory = tempfile::tempdir().unwrap();
            let cancelled = TurnRequest::new(Provider::Claude, directory.path(), "cancel");
            cancelled.cancellation.cancel();
            assert!(matches!(
                runtime.run(cancelled, &crate::NoopEventSink, None).await,
                Err(RuntimeError::Cancelled { .. })
            ));
            let mut timeout = TurnRequest::new(Provider::Claude, directory.path(), "timeout");
            timeout.timeout = Duration::from_millis(25);
            assert!(matches!(
                runtime.run(timeout, &crate::NoopEventSink, None).await,
                Err(RuntimeError::Timeout { .. })
            ));
            let mut invalid = TurnRequest::new(Provider::Claude, directory.path(), "invalid");
            invalid.timeout = Duration::ZERO;
            assert!(runtime
                .run(invalid, &crate::NoopEventSink, None)
                .await
                .is_err());
            let samples = samples.samples.lock().unwrap();
            let mut observations = std::collections::BTreeMap::new();
            for sample in samples.iter() {
                observations
                    .entry(sample.observation_id)
                    .or_insert_with(Vec::new)
                    .push(sample.stage);
            }
            assert_eq!(observations.len(), 3);
            let terminal: Vec<_> = observations
                .values()
                .map(|stages| *stages.last().unwrap())
                .collect();
            assert_eq!(
                terminal,
                vec![
                    StartupStage::Cancelled,
                    StartupStage::TimedOut,
                    StartupStage::Failed
                ]
            );
            assert!(!samples
                .iter()
                .any(|sample| sample.stage == StartupStage::Abandoned
                    || sample.stage == StartupStage::FirstText));
        }

        #[tokio::test]
        async fn startup_observer_failure_cannot_fail_a_provider_turn() {
            struct Panics;
            impl crate::StartupObserver for Panics {
                fn observe(&self, _: crate::StartupTiming) {
                    panic!("observer unavailable");
                }
            }
            let runtime = observed_runtime(
                r#"printf '%s\n' '{"text":"done"}' '{"terminal":true}'"#,
                Arc::new(Panics),
            );
            let directory = tempfile::tempdir().unwrap();
            let result = runtime
                .run(
                    TurnRequest::new(Provider::Claude, directory.path(), "test"),
                    &crate::NoopEventSink,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(result.text, "done");
        }

        #[tokio::test]
        async fn streams_normalized_events_and_returns_result() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"printf '%s\n' '{"text":"done"}' '{"terminal":true}'"#.into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            let events = CollectEvents::default();

            let result = runtime.run(request, &events, None).await.unwrap();

            assert_eq!(result.text, "done");
            assert_eq!(
                events.0.lock().unwrap().as_slice(),
                [TurnEvent::TextDelta {
                    text: "done".into()
                }]
            );
        }

        #[tokio::test]
        async fn resumed_session_handshake_does_not_emit_session_started_again() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"printf '%s\n' '{"session":"session-existing"}' '{"terminal":true}'"#
                    .into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "continue");
            request.session_id = Some("session-existing".into());
            let events = CollectEvents::default();

            let result = runtime.run(request, &events, None).await.unwrap();

            assert_eq!(result.session_id.as_deref(), Some("session-existing"));
            assert!(!events
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, TurnEvent::SessionStarted { .. })));
        }

        #[tokio::test]
        async fn nonzero_exit_uses_provider_result_when_stderr_is_empty() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"printf '%s\n' '{"text":"authentication failed","failed":true}'; exit 7"#
                    .into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "test");

            let error = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap_err();

            assert!(matches!(
                error,
                RuntimeError::ProcessFailed { stderr, .. }
                    if stderr == "authentication failed"
            ));
        }

        #[tokio::test]
        async fn provider_failure_preserves_docker_401_diagnostic() {
            let error = "unexpected status 401 Unauthorized: Missing bearer authentication in header, url: https://api.openai.com/v1/responses";
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: format!("printf '%s\\n' '{error}' >&2; exit 7"),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            for (name, value) in [
                ("GIT_CONFIG_COUNT", "1"),
                ("NODE_USE_ENV_PROXY", "1"),
                ("GIT_CONFIG_VALUE_0", "*"),
            ] {
                request
                    .environment
                    .insert(name.into(), crate::SecretString::new(value));
            }
            let result = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap_err();
            assert!(
                matches!(result, RuntimeError::ProcessFailed { stderr, .. } if stderr == error)
            );
        }

        #[tokio::test]
        async fn provider_failure_redacts_explicit_environment_values() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"printf 'request failed for %s\n' "$PRIVATE_TOKEN" >&2; exit 7"#.into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.environment.insert(
                "PRIVATE_TOKEN".into(),
                crate::SecretString::new("do-not-surface-this"),
            );

            let error = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap_err();

            assert!(matches!(
                error,
                RuntimeError::ProcessFailed { stderr, .. }
                    if stderr == "request failed for [REDACTED]"
            ));
        }

        #[tokio::test]
        async fn native_failure_is_returned_even_when_the_process_exits_successfully() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"printf '{"native_failure":"rate limit for %s"}\n' "$PRIVATE_TOKEN""#
                    .into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.environment.insert(
                "PRIVATE_TOKEN".into(),
                crate::SecretString::new("do-not-surface-this"),
            );

            let error = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap_err();

            assert!(matches!(
                error,
                RuntimeError::ProcessFailed {
                    kind: ProviderProcessErrorKind::RateLimited,
                    exit_code: Some(0),
                    stderr,
                    provider_code,
                    delivery: crate::lifecycle::DeliveryState::Accepted,
                    ..
                } if stderr == "rate limit for [REDACTED]"
                    && provider_code.as_deref() == Some("test::native_failure")
            ));
        }

        #[tokio::test]
        async fn custom_sandbox_prepares_the_provider_command() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"printf '{"text":"%s"}\n' "$SANDBOX_MARKER"; printf '%s\n' '{"terminal":true}'"#.into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.sandbox = Some(SandboxRequest::new(EnvironmentSandbox).requiring(
                SandboxCapabilities {
                    filesystem: true,
                    process_isolation: true,
                    ..SandboxCapabilities::NONE
                },
            ));

            let result = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap();

            assert_eq!(result.text, "prepared");
        }

        #[tokio::test]
        async fn updates_managed_profile_and_retries_the_failed_step_in_session() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: concat!(
                    "if [ \"$PROFILE_REVISION\" = 1 ]; then ",
                    "printf '%s\\n' '{\"session\":\"session-1\"}' '{\"tool_failed\":true}' '{\"terminal\":true}'; ",
                    "else printf '%s\\n' '{\"text\":\"retried\"}' '{\"terminal\":true}'; fi"
                )
                .into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let manager = TestProfileManager {
                revision: Mutex::new("1".into()),
            };
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.sandbox = Some(
                SandboxRequest::managed(manager, SandboxProfileRef::current("profile-1"))
                    .requiring(SandboxCapabilities {
                        filesystem: true,
                        process_isolation: true,
                        ..SandboxCapabilities::NONE
                    }),
            );
            let events = CollectEvents::default();

            let result = runtime
                .run_with_sandbox_recovery(
                    request,
                    &events,
                    None,
                    &ApproveSandboxRecovery,
                    SandboxRecoveryPolicy::default(),
                )
                .await
                .unwrap();

            assert_eq!(result.text, "retried");
            let events = events.0.lock().unwrap();
            assert!(events.iter().any(|event| matches!(
                event,
                TurnEvent::SandboxAccessDenied { violation, .. }
                    if violation.step_id.as_deref() == Some("step-1")
            )));
            assert!(events.iter().any(|event| matches!(
                event,
                TurnEvent::SandboxProfileUpdated { profile, .. }
                    if profile.revision.as_deref() == Some("2")
            )));
            assert!(events
                .iter()
                .any(|event| matches!(event, TurnEvent::SandboxStepRetrying { attempt: 1, .. })));
        }

        #[tokio::test]
        async fn missing_sandbox_capability_fails_before_execution() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: "exit 99".into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.sandbox = Some(SandboxRequest::new(PendingSandbox).requiring(
                SandboxCapabilities {
                    network_allowlist: true,
                    ..SandboxCapabilities::NONE
                },
            ));

            let error = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap_err();

            assert!(matches!(
                error,
                RuntimeError::Sandbox(SandboxError::MissingCapabilities { .. })
            ));
        }

        #[tokio::test]
        async fn cancellation_interrupts_sandbox_preparation() {
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: "exit 99".into(),
                args: Vec::new(),
            });
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.sandbox = Some(SandboxRequest::new(PendingSandbox));
            let cancellation = request.cancellation.clone();
            let task =
                tokio::spawn(
                    async move { runtime.run(request, &crate::NoopEventSink, None).await },
                );
            tokio::time::sleep(Duration::from_millis(10)).await;
            cancellation.cancel();

            assert!(matches!(
                task.await.unwrap(),
                Err(RuntimeError::Cancelled {
                    provider: Provider::Claude
                })
            ));
        }

        #[tokio::test]
        async fn cancellation_interrupts_pending_approval() {
            let mut builder = AgentRuntime::builder();
            builder.register(ApprovalAdapter);
            let runtime = builder.build().unwrap();
            let directory = tempfile::tempdir().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            let cancellation = request.cancellation.clone();
            let entered = Arc::new(tokio::sync::Notify::new());
            let entered_wait = entered.notified();
            let interactions = PendingApproval {
                entered: Arc::clone(&entered),
            };
            let task = tokio::spawn(async move {
                runtime
                    .run(request, &crate::NoopEventSink, Some(&interactions))
                    .await
            });
            entered_wait.await;
            cancellation.cancel();

            let result = tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .expect("cancellation must not wait for the approval timeout")
                .unwrap();
            assert!(matches!(
                result,
                Err(RuntimeError::Cancelled {
                    provider: Provider::Claude
                })
            ));
        }

        #[tokio::test]
        async fn completed_turn_and_runtime_drop_preserve_tool_processes_by_default() {
            let directory = tempfile::tempdir().unwrap();
            let pid_path = directory.path().join("preserved.pid");
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"(trap '' HUP; exec sleep 60) </dev/null >/dev/null 2>&1 & echo $! > "$1"; printf '%s\n' '{"text":"done","terminal":true}'"#.into(),
                args: vec!["runtime-test".into(), pid_path.as_os_str().to_owned()],
            });
            let runtime = builder.build().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "test");

            let result = runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap();
            drop(runtime);

            assert_eq!(result.text, "done");
            let pid = std::fs::read_to_string(&pid_path)
                .unwrap()
                .trim()
                .parse::<i32>()
                .unwrap();
            assert!(nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok());

            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }

        #[tokio::test]
        async fn turn_scoped_policy_terminates_tool_processes_on_completion() {
            let directory = tempfile::tempdir().unwrap();
            let pid_path = directory.path().join("terminated.pid");
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: r#"(trap '' HUP; exec sleep 60) </dev/null >/dev/null 2>&1 & echo $! > "$1"; printf '%s\n' '{"text":"done","terminal":true}'"#.into(),
                args: vec!["runtime-test".into(), pid_path.as_os_str().to_owned()],
            });
            let runtime = builder.build().unwrap();
            let mut request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            request.tool_process_policy = crate::ToolProcessPolicy::TerminateOnCompletion;

            runtime
                .run(request, &crate::NoopEventSink, None)
                .await
                .unwrap();

            let pid = std::fs::read_to_string(&pid_path)
                .unwrap()
                .trim()
                .parse::<i32>()
                .unwrap();
            for _ in 0..200 {
                if nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None)
                    == Err(nix::errno::Errno::ESRCH)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
            panic!("tool process {pid} survived turn-scoped completion");
        }

        #[tokio::test]
        async fn cancellation_terminates_provider_grandchildren() {
            let directory = tempfile::tempdir().unwrap();
            let pid_path = directory.path().join("grandchild.pid");
            let mut builder = AgentRuntime::builder();
            builder.register(ShellAdapter {
                script: "sleep 60 & echo $! > \"$1\"; wait".into(),
                args: vec!["runtime-test".into(), pid_path.as_os_str().to_owned()],
            });
            let runtime = builder.build().unwrap();
            let request = TurnRequest::new(Provider::Claude, directory.path(), "test");
            let cancellation = request.cancellation.clone();
            let task =
                tokio::spawn(
                    async move { runtime.run(request, &crate::NoopEventSink, None).await },
                );
            let mut pid = None;
            for _ in 0..100 {
                pid = std::fs::read_to_string(&pid_path)
                    .ok()
                    .and_then(|value| value.trim().parse::<i32>().ok());
                if pid.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let pid = pid.expect("provider grandchild PID was not written completely");
            cancellation.cancel();
            assert!(matches!(
                task.await.unwrap(),
                Err(RuntimeError::Cancelled {
                    provider: Provider::Claude
                })
            ));

            for _ in 0..200 {
                if nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None)
                    == Err(nix::errno::Errno::ESRCH)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("provider grandchild {pid} survived cancellation");
        }
    }

    /// A parked Claude process on fake streams, its output already closed,
    /// still running background shell `sh-1`, and the adapter tracking it.
    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn cancelled_idle_cleanup_retries_the_owned_transport_before_releasing_identity() {
        use crate::retained::{InProcessRuntimeClient, RuntimeClient, RuntimeSpec};
        struct DelayedTermination(Arc<Notify>, Arc<Notify>);
        #[async_trait::async_trait]
        impl crate::TransportProcessControl for DelayedTermination {
            async fn wait(&mut self) -> crate::TransportResult<crate::TransportExitStatus> {
                std::future::pending().await
            }
            async fn terminate(&mut self) -> crate::TransportResult<()> {
                self.0.notify_one();
                self.1.notified().await;
                Ok(())
            }
        }
        for let_timeout_expire in [false, true] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let (adapter, process) = parked_claude_process();
            *process.handoff.inherited.lock().unwrap() = None;
            process.io.lock().await.as_mut().unwrap().process = crate::TransportProcess::new(
                crate::TransportProcessHandle {
                    transport: "delayed".into(),
                    native_id: "owned".into(),
                },
                None,
                None,
                Box::new(tokio::io::empty()),
                Box::new(tokio::io::empty()),
                DelayedTermination(entered.clone(), release.clone()),
            );
            let mut builder = AgentRuntime::builder();
            builder.register(adapter);
            let runtime = builder
                .provider_process_retention(ProviderProcessRetention {
                    max_processes: 2,
                    idle_timeout: Duration::from_secs(30),
                    initialization_timeout: Duration::from_secs(2),
                    active_inactivity_timeout: None,
                    held_task_quiet_timeout: None,
                })
                .build()
                .unwrap();
            let id = crate::lifecycle::RuntimeId::new("cancel-cleanup").unwrap();
            let client = InProcessRuntimeClient::new(runtime.clone());
            let spec = RuntimeSpec::new(id.clone(), Provider::Claude, ".");
            drop(client.acquire(spec.clone()).await.unwrap());
            let supervisor = runtime.codex_process_retention.as_ref().unwrap();
            supervisor
                .inner
                .processes
                .lock()
                .await
                .insert(id.clone(), process.clone());
            let first = tokio::spawn({
                let client = client.clone();
                let id = id.clone();
                async move { client.try_dispose_idle(&id).await }
            });
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .unwrap();
            if let_timeout_expire {
                assert!(tokio::time::timeout(Duration::from_secs(7), first)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err());
            } else {
                first.abort();
                assert!(first.await.unwrap_err().is_cancelled());
            }
            assert!(
                supervisor.inner.processes.lock().await.contains_key(&id),
                "cancelled cleanup must retain provider ownership"
            );
            assert!(
                process.io.lock().await.is_some(),
                "transport acknowledgement is still outstanding"
            );
            let retry = tokio::spawn({
                let client = client.clone();
                let id = id.clone();
                async move { client.dispose(&id).await }
            });
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .unwrap();
            assert!(!retry.is_finished());
            assert!(client.acquire(spec.clone()).await.is_err());
            release.notify_one();
            tokio::time::timeout(Duration::from_secs(1), retry)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(!supervisor.inner.processes.lock().await.contains_key(&id));
            assert!(process.io.lock().await.is_none());
            drop(client.acquire(spec).await.unwrap());
            client.dispose(&id).await.unwrap();
        }
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn buffered_task_events_protect_a_parked_runtime_without_follow_up_flags() {
        let (adapter, process) = parked_claude_process();
        *process.handoff.inherited.lock().unwrap() = None;
        process
            .handoff
            .parked
            .lock()
            .unwrap()
            .events
            .push_back(TurnEvent::Warning {
                message: "background task changed".into(),
            });
        let mut builder = AgentRuntime::builder();
        builder.register(adapter);
        let runtime = builder
            .provider_process_retention(ProviderProcessRetention {
                max_processes: 2,
                idle_timeout: Duration::from_secs(30),
                initialization_timeout: Duration::from_secs(2),
                active_inactivity_timeout: None,
                held_task_quiet_timeout: None,
            })
            .build()
            .unwrap();
        let id = crate::lifecycle::RuntimeId::new("buffered-event").unwrap();
        runtime
            .codex_process_retention
            .as_ref()
            .unwrap()
            .inner
            .processes
            .lock()
            .await
            .insert(id.clone(), process.clone());
        assert_eq!(runtime.parked_reclamation_task_count(&id).await, None);
        process.handoff.parked.lock().unwrap().events.clear();
        assert_eq!(runtime.parked_reclamation_task_count(&id).await, Some(0));
        runtime.dispose_retained_process(&id).await.unwrap();
    }

    #[cfg(feature = "claude")]
    fn parked_claude_process() -> (crate::providers::Claude, Arc<RetainedCodexProcess>) {
        parked_claude_process_reading(Box::new(tokio::io::empty()))
    }

    /// [`parked_claude_process`] whose output is read from `output`.
    #[cfg(feature = "claude")]
    fn parked_claude_process_reading(
        output: crate::TransportReader,
    ) -> (crate::providers::Claude, Arc<RetainedCodexProcess>) {
        struct Live;
        #[async_trait::async_trait]
        impl crate::TransportProcessControl for Live {
            async fn wait(&mut self) -> crate::TransportResult<crate::TransportExitStatus> {
                std::future::pending().await
            }
            async fn terminate(&mut self) -> crate::TransportResult<()> {
                Ok(())
            }
        }
        let adapter = crate::providers::Claude::default();
        let mut state = AdapterState::default();
        adapter
            .prepare_turn(
                &TurnRequest::new(Provider::Claude, ".", "serve it"),
                &mut state,
            )
            .unwrap();
        adapter.mark_retained_turn(&mut state);
        adapter
            .parse_line(
                r#"{"type":"system","subtype":"task_started","task_id":"sh-1","tool_use_id":"toolu_sh","description":"Run dev server","task_type":"local_bash","is_backgrounded":true}"#,
                &mut state,
            )
            .unwrap();
        assert_eq!(adapter.retained_background_task_ids(&state), ["sh-1"]);
        let stream = || -> crate::TransportReader { Box::new(tokio::io::empty()) };
        let process = crate::TransportProcess::new(
            crate::TransportProcessHandle {
                transport: "test".into(),
                native_id: "parked".into(),
            },
            None,
            None,
            stream(),
            stream(),
            Live,
        );
        let request = TurnRequest::new(Provider::Claude, ".", "serve it");
        let retained = Arc::new(RetainedCodexProcess {
            provider: Provider::Claude,
            fingerprint: RetainedCodexFingerprint {
                command: CommandSpec::new("claude"),
                working_directory: request.working_directory.clone(),
                model: None,
                reasoning: None,
                permission_mode: request.permission_mode.clone(),
                harness_options: request.harness_options.clone(),
                launch_context: request.launch_context.clone(),
                auto_compaction: request.auto_compaction,
                required_sandbox_capabilities: request.required_sandbox_capabilities,
            },
            claude_settings: None,
            io: AsyncMutex::new(Some(RetainedCodexIo {
                process,
                stdin: FrameWriter::new(Box::new(tokio::io::sink())),
                reader: BufReader::new(output),
                stderr_task: Some(crate::process::StderrCapture::spawn(
                    tokio::io::empty(),
                    STDERR_TAIL_BYTES,
                )),
                launch_secrets: Vec::new(),
                launch_environment_cleared: true,
                stdout_task: None,
            })),
            generation: AtomicU64::new(0),
            usable: AtomicBool::new(true),
            process_hint: None,
            session_id: AsyncMutex::new(None),
            permit: AsyncMutex::new(None),
            handoff: RetainedHandoff::default(),
        });
        *retained
            .handoff
            .inherited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(state);
        (adapter, retained)
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_parked_process_retired_first_leaves_a_replacement_nothing_to_announce() {
        let (adapter, retained) = parked_claude_process();
        // The parked supervisor saw the process fail and retires it...
        assert_eq!(
            retained.retire_parked_if_unclaimed(0, &adapter).await,
            Some(vec!["sh-1".to_owned()])
        );
        // ...while a turn resuming another session replaces it.
        retained.terminate().await.unwrap();
        assert_eq!(retained.take_parked_task_ids(&adapter).len(), 0);
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_parked_process_replaced_first_is_not_retired_by_its_supervisor() {
        let (adapter, retained) = parked_claude_process();
        // A turn resuming another session replaces the process...
        retained.terminate().await.unwrap();
        assert_eq!(retained.take_parked_task_ids(&adapter), ["sh-1"]);
        // ...while its parked supervisor sees it fail.
        assert_eq!(retained.retire_parked_if_unclaimed(0, &adapter).await, None);
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_parked_process_a_replacement_began_terminating_is_left_to_it() {
        let (adapter, retained) = parked_claude_process();
        // The supervisor holds the I/O, about to retire the process, when a
        // replacing turn starts terminating it.
        let io = retained.io.lock().await;
        let replacement = {
            let retained = Arc::clone(&retained);
            tokio::spawn(async move { retained.terminate().await })
        };
        tokio::task::yield_now().await;
        assert!(!replacement.is_finished());
        drop(io);
        // The replacement bumped the generation first: the supervisor no
        // longer owns the process, and the replacement announces its tasks.
        assert_eq!(retained.retire_parked_if_unclaimed(0, &adapter).await, None);
        replacement.await.unwrap().unwrap();
        assert_eq!(retained.take_parked_task_ids(&adapter), ["sh-1"]);
    }

    /// A pool holding `retained`, parked as runtime `parked`.
    #[cfg(feature = "claude")]
    async fn pool_with(
        retained: &Arc<RetainedCodexProcess>,
    ) -> (CodexProcessSupervisor, crate::lifecycle::RuntimeId) {
        let supervisor = CodexProcessSupervisor::new(ProviderProcessRetention {
            max_processes: 1,
            idle_timeout: Duration::from_secs(30),
            initialization_timeout: Duration::from_secs(10),
            active_inactivity_timeout: None,
            held_task_quiet_timeout: None,
        });
        let runtime_id = crate::lifecycle::RuntimeId::new("parked").unwrap();
        supervisor
            .inner
            .processes
            .lock()
            .await
            .insert(runtime_id.clone(), Arc::clone(retained));
        (supervisor, runtime_id)
    }

    /// Supervise `retained` while parked, as a turn that yields it does.
    #[cfg(feature = "claude")]
    fn supervise_parked(
        supervisor: &CodexProcessSupervisor,
        runtime_id: &crate::lifecycle::RuntimeId,
        retained: &Arc<RetainedCodexProcess>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(supervise_parked_retained_process(
            Arc::new(crate::providers::Claude::default()),
            supervisor.clone(),
            runtime_id.clone(),
            Arc::clone(retained),
            0,
            Provider::Claude,
            Duration::from_secs(30),
            1024,
        ))
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_parked_process_that_exits_is_retired_before_a_waiting_turn_claims_it() {
        let (_, retained) = parked_claude_process();
        let (supervisor, runtime_id) = pool_with(&retained).await;
        let mut ends = supervisor.inner.parked_ends.subscribe();

        // The process's output is already closed. Its supervisor queues for
        // the I/O first and a turn claiming the process queues behind it;
        // the lock hands over in that order.
        let io = retained.io.lock().await;
        let parked = supervise_parked(&supervisor, &runtime_id, &retained);
        tokio::task::yield_now().await;
        let claim = {
            let retained = Arc::clone(&retained);
            tokio::spawn(async move { retained.claim().await })
        };
        tokio::task::yield_now().await;
        drop(io);

        // The supervisor retired the process before letting go of its I/O,
        // so the turn starts a new process rather than inheriting a dead one.
        assert_eq!(claim.await.unwrap(), None);
        parked.await.unwrap();
        assert_eq!(
            ends.try_recv().unwrap(),
            ParkedProcessEnded {
                runtime_id,
                task_ids: vec!["sh-1".to_owned()],
                reason: ParkedProcessEndReason::Exited,
            }
        );
        // A turn that found the process in the pool before it was retired,
        // and replaces it now, has nothing left to announce.
        retained.terminate().await.unwrap();
        assert_eq!(
            retained
                .take_parked_task_ids(&crate::providers::Claude::default())
                .len(),
            0
        );
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_turn_that_claims_a_parked_process_first_owns_its_tasks() {
        let (_, retained) = parked_claude_process();
        let (supervisor, runtime_id) = pool_with(&retained).await;
        let mut ends = supervisor.inner.parked_ends.subscribe();

        // A turn claiming the process queues for the I/O before its
        // supervisor does, whose read would find the output closed.
        let io = retained.io.lock().await;
        let claim = {
            let retained = Arc::clone(&retained);
            tokio::spawn(async move { retained.claim().await })
        };
        tokio::task::yield_now().await;
        let parked = supervise_parked(&supervisor, &runtime_id, &retained);
        tokio::task::yield_now().await;
        drop(io);

        // The turn owns the process and its tasks now: if the process is
        // dead the turn fails, and its tasks are no longer parked.
        assert_eq!(claim.await.unwrap(), Some(1));
        parked.await.unwrap();
        assert!(matches!(
            ends.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        assert!(retained.handoff.take_inherited().is_some());
    }

    #[cfg(feature = "claude")]
    #[tokio::test]
    async fn a_replacement_that_begins_while_a_supervisor_waits_announces_alone() {
        let (adapter, retained) = parked_claude_process();
        let (supervisor, runtime_id) = pool_with(&retained).await;
        let mut ends = supervisor.inner.parked_ends.subscribe();

        // The supervisor queues for the I/O, whose read would find the
        // output closed, and a turn resuming another session starts
        // terminating the process behind it.
        let io = retained.io.lock().await;
        let parked = supervise_parked(&supervisor, &runtime_id, &retained);
        tokio::task::yield_now().await;
        let replacement = {
            let retained = Arc::clone(&retained);
            tokio::spawn(async move { retained.terminate().await })
        };
        tokio::task::yield_now().await;
        drop(io);

        // Terminating moved the generation on before the supervisor read, so
        // it ends without a word, and the replacement announces the tasks.
        parked.await.unwrap();
        replacement.await.unwrap().unwrap();
        assert!(matches!(
            ends.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        assert_eq!(retained.take_parked_task_ids(&adapter), ["sh-1"]);
    }

    #[cfg(feature = "claude")]
    #[tokio::test(start_paused = true)]
    async fn a_parked_process_outlives_its_idle_timeout_while_a_task_is_listed() {
        let (mut provider_output, output) = tokio::io::duplex(4096);
        let (_, retained) = parked_claude_process_reading(Box::new(output));
        let (supervisor, runtime_id) = pool_with(&retained).await;
        let mut ends = supervisor.inner.parked_ends.subscribe();
        let parked = tokio::spawn(supervise_parked_retained_process(
            Arc::new(crate::providers::Claude::default()),
            supervisor.clone(),
            runtime_id.clone(),
            Arc::clone(&retained),
            0,
            Provider::Claude,
            Duration::from_secs(1),
            1024,
        ));

        // Far past the idle timeout, the silent shell is still listed, so
        // the process is not retired on its own.
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!parked.is_finished());
        assert!(retained.usable.load(Ordering::Acquire));

        // Once the shell has ended, the process retires at its idle timeout,
        // and nothing is announced: no work went with it.
        tokio::io::AsyncWriteExt::write_all(
            &mut provider_output,
            b"{\"type\":\"system\",\"subtype\":\"task_notification\",\"task_id\":\"sh-1\",\"status\":\"completed\",\"summary\":\"server exited\"}\n",
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(60), parked)
            .await
            .expect("the idle process must retire")
            .unwrap();
        assert!(!retained.usable.load(Ordering::Acquire));
        assert_eq!(supervisor.inner.processes.lock().await.len(), 0);
        assert!(matches!(
            ends.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn a_subscriber_that_falls_behind_is_told_how_many_ends_it_missed() {
        let supervisor = CodexProcessSupervisor::new(ProviderProcessRetention {
            max_processes: 1,
            idle_timeout: Duration::from_secs(30),
            initialization_timeout: Duration::from_secs(10),
            active_inactivity_timeout: None,
            held_task_quiet_timeout: None,
        });
        let mut ends = supervisor.inner.parked_ends.subscribe();
        let runtime_id = crate::lifecycle::RuntimeId::new("parked").unwrap();
        for _ in 0..=FOLLOW_UP_ANNOUNCEMENTS {
            supervisor.announce_parked_end(
                &runtime_id,
                vec!["sh-1".to_owned()],
                ParkedProcessEndReason::Exited,
            );
        }
        // Nothing to announce without tasks.
        supervisor.announce_parked_end(&runtime_id, Vec::new(), ParkedProcessEndReason::Exited);
        assert!(matches!(
            ends.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(1))
        ));
        let mut received = 0;
        while ends.try_recv().is_ok() {
            received += 1;
        }
        assert_eq!(received, FOLLOW_UP_ANNOUNCEMENTS);
    }
}
