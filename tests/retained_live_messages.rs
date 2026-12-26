//! Native-process fixtures for messages sent into running Claude turns and
//! cooperative interruption: no provider account, network model, or tools.
//!
//! The fixture models the parts of Claude Code's streaming protocol the SDK
//! relies on: a command queue that keeps reading stdin while it works,
//! `command_lifecycle` frames keyed by each message's UUID, messages that
//! arrive mid-exchange folded into the running reply, a native `interrupt`
//! that cancels only foreground work, and background subagents whose
//! completion wakes the parent agent, and settings switched in place
//! (`set_model`, `apply_flag_settings`, `set_permission_mode`), which it
//! refuses while a `refuse-settings` file exists.
#![cfg(all(unix, feature = "claude"))]

use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

use async_trait::async_trait;
use temps_agent_runtime::{
    lifecycle::{InterruptOutcome, InvocationId, RuntimeFailure, RuntimeFailureKind, RuntimeId},
    providers::Claude,
    retained::{
        InProcessRuntimeClient, RuntimeClient, RuntimeEvent, RuntimeHandle, RuntimeSpec,
        TurnHandle, TurnInput,
    },
    AgentRuntime, AgentTaskActivityKind, ApprovalDecision, ApprovalRequest, AutoCompactionPolicy,
    InteractionHandler, LaunchContext, PermissionMode, Provider, ProviderProcessRetention,
    QuestionAnswer, QuestionRequest, TurnEvent, TurnResult,
};
use tokio::task::JoinHandle;

const SCRIPT: &str = r#"#!/usr/bin/env python3
import collections,json,os,sys,threading,time,subprocess
LOG=LOG_PATH
DIR=DIR_PATH
LOCK=threading.Lock()
WORK=threading.Condition()
QUEUE=collections.deque()
INTERRUPT=threading.Event()
RUNNING=threading.Event()
BACKGROUND_MONITOR=threading.Event()
READ_NOW=threading.Event()
RESPONSES={}
def log(kind, **data):
 with open(LOG,'a') as f:f.write(json.dumps(dict(kind=kind,pid=os.getpid(),**data))+'\n')
def emit(frame):
 with LOCK:print(json.dumps(frame),flush=True)
def lifecycle(uuid,state):
 if uuid:emit({'type':'command_lifecycle','command_uuid':uuid,'state':state})
def released(name):
 return os.path.exists(os.path.join(DIR,name))
def result(text,error=False):
 emit({'type':'result','subtype':'error_during_execution' if error else 'success','is_error':error,'session_id':'fixture-session','result':'' if error else text,'usage':{'input_tokens':1,'output_tokens':1}})
def take_queued():
 with WORK:
  items=list(QUEUE);QUEUE.clear();return items
def subagent(approval):
 log('bg-start')
 if approval:
  while not released('approval-trigger'):time.sleep(.02)
  emit({'type':'control_request','request_id':'perm-bg','request':{'subtype':'can_use_tool','tool_name':'Bash','input':{'command':'make'}}})
  while 'perm-bg' not in RESPONSES:time.sleep(.02)
  log('approval',behavior=RESPONSES['perm-bg'].get('behavior'))
 while not released('bg-release'):
  emit({'type':'system','subtype':'task_progress','task_id':'bg-1','description':'Waiting'})
  time.sleep(.05)
 emit({'type':'system','subtype':'background_tasks_changed','tasks':[]})
 emit({'type':'system','subtype':'task_notification','task_id':'bg-1','status':'completed','summary':'background done'})
 log('bg-finished')
 # The notification wakes the parent agent, which answers it on its own.
 with WORK:
  QUEUE.append(('internal-follow-up','__follow_up__'));WORK.notify()
def start_background(approval=False):
 emit({'type':'system','subtype':'task_started','task_id':'bg-1','tool_use_id':'toolu_bg','description':'Background work','subagent_type':'general-purpose','task_type':'local_agent','is_backgrounded':True})
 emit({'type':'system','subtype':'background_tasks_changed','tasks':[{'task_id':'bg-1','task_type':'local_agent','description':'Background work'}]})
 threading.Thread(target=subagent,args=(approval,),daemon=True).start()
def foreground(uuid):
 # A foreground command: it runs until released or interrupted. Messages
 # that arrive meanwhile are folded into this exchange's reply.
 log('work-start')
 emit({'type':'assistant','parent_tool_use_id':None,'message':{'content':[{'type':'tool_use','id':'toolu_fg','name':'Bash','input':{'command':'build'}}]}})
 emit({'type':'system','subtype':'task_started','task_id':'fg-1','tool_use_id':'toolu_fg','description':'Build','task_type':'local_bash','is_backgrounded':False})
 while not released('fg-release'):
  if INTERRUPT.is_set():
   log('work-stopped')
   emit({'type':'system','subtype':'task_notification','task_id':'fg-1','status':'stopped'})
   emit({'type':'result','is_error':True,'errors':['interrupted']});lifecycle(uuid,'cancelled')
   # Like Claude, the stopped exchange reaches the transcript just after
   # the turn is reported over.
   time.sleep(.05)
   emit({'type':'user','message':{'role':'user','content':[{'type':'tool_result','tool_use_id':'toolu_fg','is_error':True,'content':'Tool use rejected.'}]}})
   emit({'type':'user','message':{'role':'user','content':[{'type':'text','text':'[Request interrupted by user for tool use]'}]}})
   return
  time.sleep(.02)
 log('work-finished')
 emit({'type':'system','subtype':'task_notification','task_id':'fg-1','status':'completed'})
 folded=take_queued()
 for extra,_ in folded:lifecycle(extra,'started')
 text='built'+''.join(' and reply:'+prompt for _,prompt in folded)
 emit({'type':'assistant','parent_tool_use_id':None,'message':{'content':[{'type':'text','text':text}]}})
 result(text)
 for extra,_ in folded:lifecycle(extra,'completed')
 lifecycle(uuid,'completed')
def monitor_sentinel(uuid):
 release=os.path.join(DIR,'sentinel-release');done=os.path.join(DIR,'sentinel-done')
 sentinel=subprocess.Popen(['sh','-c','while [ ! -e "$1" ]; do sleep 0.05; done; printf survived > "$2"','fixture',release,done])
 wrapper=subprocess.Popen(['sh','-c','while [ ! -s "$1" ]; do sleep 0.05; done; cat "$1"','fixture',done],stdout=subprocess.DEVNULL)
 log('sentinel-start',sentinel=sentinel.pid,wrapper=wrapper.pid)
 emit({'type':'assistant','parent_tool_use_id':None,'message':{'content':[{'type':'tool_use','id':'toolu_monitor','name':'Bash','input':{'command':'while [ ! -s sentinel-output ]; do sleep 10; done; cat sentinel-output'}}]}})
 def reap():
  sentinel.wait();log('sentinel-finished')
  wrapper.wait();log('wrapper-finished')
 threading.Thread(target=reap,daemon=True).start()
 while not BACKGROUND_MONITOR.is_set() and not READ_NOW.is_set():time.sleep(.01)
 if READ_NOW.is_set():
  READ_NOW.clear();wrapper.terminate();log('monitor-stopped')
  emit({'type':'result','is_error':True,'errors':['interrupted']});lifecycle(uuid,'cancelled')
 else:
  BACKGROUND_MONITOR.clear();log('monitor-backgrounded')
  emit({'type':'user','message':{'role':'user','content':[{'type':'tool_result','tool_use_id':'toolu_monitor','content':'Monitoring continues in the background.'}]}})
  result('monitor yielded');lifecycle(uuid,'completed')
def run(uuid,prompt):
 lifecycle(uuid,'started')
 emit({'type':'system','subtype':'init','session_id':'fixture-session'})
 if prompt=='__follow_up__':
  emit({'type':'assistant','parent_tool_use_id':None,'message':{'content':[{'type':'text','text':'FOLLOWUP'}]}})
  result('FOLLOWUP');return
 log('prompt',prompt=prompt)
 if INTERRUPT.is_set():
  # Claude runs messages queued behind an interrupted exchange; the SDK
  # stops each one as it starts.
  time.sleep(.2)
 if INTERRUPT.is_set():
  log('cancelled',prompt=prompt)
  emit({'type':'result','is_error':True,'errors':['interrupted']});lifecycle(uuid,'cancelled');return
 if prompt in('spawn-bg','spawn-bg-approval'):
  start_background(approval=prompt=='spawn-bg-approval')
  emit({'type':'assistant','parent_tool_use_id':None,'message':{'content':[{'type':'text','text':'LAUNCHED'}]}})
  result('LAUNCHED');lifecycle(uuid,'completed');return
 if prompt=='spawn-bg-then-work':
  start_background()
  foreground(uuid);return
 if prompt=='monitor-sentinel':
  monitor_sentinel(uuid);return
 if prompt=='work':
  foreground(uuid);return
 result('reply:'+prompt);lifecycle(uuid,'completed')
 log('replied',prompt=prompt)
def worker():
 while True:
  with WORK:
   while not QUEUE:WORK.wait()
   uuid,prompt=QUEUE.popleft()
  RUNNING.set()
  run(uuid,prompt)
  RUNNING.clear()
  # An interrupt applies to the exchange that was running when it arrived.
  if not QUEUE:INTERRUPT.clear()
log('spawn')
threading.Thread(target=worker,daemon=True).start()
for line in sys.stdin:
 frame=json.loads(line)
 kind=frame.get('type')
 if kind=='control_request':
  subtype=frame['request'].get('subtype')
  log('control',subtype=subtype)
  if subtype=='background_tasks':
   if not released('ack-only-background'):BACKGROUND_MONITOR.set()
   log('monitor-background-ack')
   emit({'type':'control_response','response':{'request_id':frame['request_id'],'subtype':'success','response':{}}})
  elif subtype=='interrupt':
   # A read-now interrupt releases only foreground work, retaining inputs.
   if RUNNING.is_set():
    if frame['request'].get('cancel_queued')==False:READ_NOW.set()
    else:INTERRUPT.set()
   with WORK:queued=[uuid for uuid,_ in QUEUE]
   emit({'type':'control_response','response':{'request_id':frame['request_id'],'subtype':'success','response':{'still_queued':queued}}})
  elif subtype=='get_context_usage':
   log('context-asked')
   def answer(request_id=frame['request_id']):
    while not released('context-release'):time.sleep(.01)
    emit({'type':'control_response','response':{'request_id':request_id,'subtype':'success','response':{'totalTokens':1}}})
    log('context-answered')
   threading.Thread(target=answer,daemon=True).start()
  elif subtype in('set_model','apply_flag_settings','set_permission_mode'):
   log('setting',request=frame['request'])
   if released('refuse-settings'):
    emit({'type':'control_response','response':{'request_id':frame['request_id'],'subtype':'error','error':'not now'}})
   else:
    # A permission change is announced; while `announce-early` exists, before
    # its answer, so the frame arrives between the switch's answers.
    announce={'type':'system','subtype':'status','status':None,'permissionMode':frame['request'].get('mode')}
    early=subtype=='set_permission_mode' and released('announce-early')
    if early:emit(announce)
    emit({'type':'control_response','response':{'request_id':frame['request_id'],'subtype':'success','response':{}}})
    if subtype=='set_permission_mode' and not early:emit(announce)
  else:
   emit({'type':'control_response','response':{'request_id':frame['request_id'],'subtype':'success','response':{}}})
 elif kind=='control_response':
  response=frame['response']
  RESPONSES[response['request_id']]=response.get('response',{})
 elif kind=='user':
  uuid=frame.get('uuid');text=frame['message']['content'][0]['text']
  log('received',prompt=text)
  lifecycle(uuid,'queued')
  with WORK:
   QUEUE.append((uuid,text));WORK.notify()
"#;

/// Records approvals and answers them from a fixed decision.
struct Approver;

#[async_trait]
impl InteractionHandler for Approver {
    async fn approve(&self, request: ApprovalRequest) -> ApprovalDecision {
        assert_eq!(request.tool_name, "Bash");
        ApprovalDecision::Allow
    }

    async fn answer(&self, _request: QuestionRequest) -> Option<QuestionAnswer> {
        None
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    log: std::path::PathBuf,
    client: InProcessRuntimeClient,
    handle: RuntimeHandle,
}

/// A started turn whose events are drained concurrently, as an application
/// does; an unread event stream would apply backpressure to the provider.
struct Running {
    turn_messages: temps_agent_runtime::retained::TurnMessageHandle,
    interrupt: temps_agent_runtime::retained::TurnInterruptHandle,
    events: JoinHandle<Vec<TurnEvent>>,
    completion: JoinHandle<Result<TurnResult, RuntimeFailure>>,
}

impl Running {
    fn new(turn: TurnHandle) -> Self {
        let turn_messages = turn.message_handle();
        let interrupt = turn.interrupt_handle();
        let (mut stream, completion) = turn.into_parts();
        Self {
            turn_messages,
            interrupt,
            events: tokio::spawn(async move {
                let mut events = Vec::new();
                while let Some(envelope) = stream.next().await {
                    if let RuntimeEvent::ProviderEvent { event } = envelope.event {
                        events.push(event);
                    }
                }
                events
            }),
            completion: tokio::spawn(completion.wait()),
        }
    }

    async fn finish(self) -> (Vec<TurnEvent>, Result<TurnResult, RuntimeFailure>) {
        tokio::time::timeout(Duration::from_secs(15), async {
            let result = self.completion.await.unwrap();
            (self.events.await.unwrap(), result)
        })
        .await
        .expect("turn must be bounded")
    }
}

impl Fixture {
    async fn new(retained: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("claude-fixture");
        let log = dir.path().join("events.jsonl");
        fs::write(
            &executable,
            SCRIPT
                .replace("LOG_PATH", &serde_json::to_string(&log).unwrap())
                .replace("DIR_PATH", &serde_json::to_string(dir.path()).unwrap()),
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let mut builder = AgentRuntime::builder();
        builder.register(Claude::with_executable(executable));
        if retained {
            builder = builder.provider_process_retention(ProviderProcessRetention {
                max_processes: 1,
                idle_timeout: Duration::from_secs(30),
                initialization_timeout: Duration::from_secs(10),
                active_inactivity_timeout: Some(Duration::from_secs(10)),
                held_task_quiet_timeout: None,
            });
        }
        let client = InProcessRuntimeClient::new(builder.build().unwrap());
        let handle = client
            .acquire(RuntimeSpec::new(
                RuntimeId::new("claude-live-messages").unwrap(),
                Provider::Claude,
                dir.path(),
            ))
            .await
            .unwrap();
        Self {
            dir,
            log,
            client,
            handle,
        }
    }

    fn input(id: &str, prompt: &str) -> TurnInput {
        TurnInput::new(InvocationId::new(id).unwrap(), prompt)
    }

    async fn start(&self, id: &str, prompt: &str) -> Running {
        Running::new(
            self.handle
                .start_turn(Self::input(id, prompt))
                .await
                .unwrap(),
        )
    }

    async fn start_input(&self, input: TurnInput) -> Result<Running, RuntimeFailure> {
        Ok(Running::new(self.handle.start_turn(input).await?))
    }

    /// Settings requests the fixture received, as `subtype` plus value.
    fn settings(&self) -> Vec<String> {
        self.events()
            .iter()
            .filter(|v| v["kind"] == "setting")
            .map(|v| {
                let request = &v["request"];
                let value = match request["subtype"].as_str() {
                    Some("set_model") => request["model"].to_string(),
                    // Each request carries one setting.
                    Some("apply_flag_settings") => request["settings"]
                        .as_object()
                        .and_then(|settings| settings.values().next())
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    _ => request["mode"].to_string(),
                };
                format!(
                    "{} {value}",
                    request["subtype"].as_str().unwrap_or_default()
                )
            })
            .collect()
    }

    async fn start_with_approver(&self, id: &str, prompt: &str) -> Running {
        Running::new(
            self.handle
                .start_turn_with_interactions(Self::input(id, prompt), Arc::new(Approver))
                .await
                .unwrap(),
        )
    }

    fn release(&self, name: &str) {
        fs::write(self.dir.path().join(name), b"done").unwrap();
    }

    fn events(&self) -> Vec<serde_json::Value> {
        fs::read_to_string(&self.log)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn logged(&self, kind: &str) -> usize {
        self.events().iter().filter(|v| v["kind"] == kind).count()
    }

    fn spawns(&self) -> usize {
        self.logged("spawn")
    }

    async fn wait_for_prompt(&self, prompt: &str) {
        self.wait_for_prompt_event("prompt", prompt).await;
    }

    /// Wait until Claude has answered `prompt`, before ending background work
    /// whose follow-up the same turn should carry: work that ends before the
    /// answer leaves its follow-up to a later turn.
    async fn wait_for_reply(&self, prompt: &str) {
        self.wait_for_prompt_event("replied", prompt).await;
    }

    async fn wait_for_prompt_event(&self, kind: &str, prompt: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self
                .events()
                .iter()
                .any(|v| v["kind"] == kind && v["prompt"] == prompt)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "fixture never logged {kind} for {prompt}: {:?}",
                self.events()
            )
        });
    }

    async fn wait_for_log(&self, kind: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.logged(kind) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("fixture never logged {kind}: {:?}", self.events()));
    }

    async fn dispose(&self) {
        self.client
            .dispose(&RuntimeId::new("claude-live-messages").unwrap())
            .await
            .unwrap();
    }
}

fn task_activity(events: &[TurnEvent], task: &str, kind: AgentTaskActivityKind) -> bool {
    events.iter().any(|event| {
        matches!(
            event,
            TurnEvent::TaskActivity { activity }
                if activity.task_id == task && activity.kind == kind
        )
    })
}

#[tokio::test]
async fn read_now_yields_real_monitor_without_killing_independent_sentinel_or_replaying_input() {
    for ack_only in [false, true] {
        let f = Fixture::new(true).await;
        if ack_only {
            f.release("ack-only-background");
        }
        let running = f.start("monitor-turn", "monitor-sentinel").await;
        f.wait_for_log("sentinel-start").await;
        running
            .turn_messages
            .send_identified("original-followup", "original input")
            .await
            .unwrap();
        running
            .turn_messages
            .read_now("original-followup", true)
            .await
            .unwrap();
        if ack_only {
            // A control ACK alone does not advance queued input. Explicit stop
            // is a distinct action, and still never resends the original text.
            f.wait_for_log("monitor-background-ack").await;
            assert!(!f
                .events()
                .iter()
                .any(|e| e["kind"] == "prompt" && e["prompt"] == "original input"));
            running
                .turn_messages
                .read_now("original-followup", false)
                .await
                .unwrap();
            f.wait_for_log("monitor-stopped").await;
        } else {
            f.wait_for_log("monitor-backgrounded").await;
        }
        f.wait_for_prompt("original input").await;
        let marker = f
            .events()
            .into_iter()
            .find(|e| e["kind"] == "sentinel-start")
            .unwrap();
        let pid = marker["sentinel"].as_i64().unwrap();
        assert!(
            std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .status()
                .unwrap()
                .success(),
            "independent background work must remain alive"
        );
        assert!(!f.dir.path().join("sentinel-done").exists());
        f.release("sentinel-release");
        f.wait_for_log("sentinel-finished").await;
        f.wait_for_log("wrapper-finished").await;
        assert_eq!(
            fs::read_to_string(f.dir.path().join("sentinel-done")).unwrap(),
            "survived"
        );
        let events = running.events.await.unwrap();
        assert_eq!(events.iter().filter(|e| matches!(e, TurnEvent::InputMessageState {id,state} if id == "original-followup" && state == "started")).count(), 1);
        running.completion.await.unwrap().unwrap();
        assert_eq!(
            f.events()
                .iter()
                .filter(|e| e["kind"] == "received" && e["prompt"] == "original input")
                .count(),
            1
        );
        f.dispose().await;
    }
}

#[tokio::test]
async fn a_message_sent_mid_turn_is_answered_by_the_same_turn() {
    let f = Fixture::new(true).await;
    assert!(f.handle.driver_capabilities().live_messages);
    let turn = f.start("one", "work").await;
    f.wait_for_log("work-start").await;

    turn.turn_messages
        .send("also check the tests")
        .await
        .expect("a running turn accepts messages");
    f.wait_for_log("received").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !turn.completion.is_finished(),
        "the turn stays open while its foreground work runs"
    );

    f.release("fg-release");
    let (_, result) = turn.finish().await;
    assert_eq!(
        result.unwrap().text,
        "built and reply:also check the tests",
        "the message is answered within the same turn"
    );
    assert_eq!(f.turn_count_received(), 2);
    assert_eq!(f.spawns(), 1);
    f.dispose().await;
}

#[tokio::test]
async fn a_finished_turn_rejects_further_messages() {
    let f = Fixture::new(true).await;
    let turn = f
        .handle
        .start_turn(Fixture::input("one", "hello"))
        .await
        .unwrap();
    let messages = turn.message_handle();
    assert_eq!(turn.wait().await.unwrap().text, "reply:hello");
    let error = messages
        .send("too late")
        .await
        .expect_err("a finished turn accepts no messages");
    assert_eq!(error.kind, RuntimeFailureKind::InvalidRequest);
    assert!(
        error.message.contains("start a new turn"),
        "{}",
        error.message
    );
    assert!(f.events().iter().all(|v| v["prompt"] != "too late"));
    f.dispose().await;
}

#[tokio::test]
async fn messages_need_a_retained_process() {
    let f = Fixture::new(false).await;
    assert!(!f.handle.driver_capabilities().live_messages);
    let turn = f.start("one", "work").await;
    f.wait_for_log("work-start").await;
    let error = turn
        .turn_messages
        .send("not deliverable")
        .await
        .expect_err("a one-shot process cannot accept messages");
    assert_eq!(error.kind, RuntimeFailureKind::CapabilityUnavailable);
    f.release("fg-release");
    assert_eq!(turn.finish().await.1.unwrap().text, "built");
    f.dispose().await;
}

#[tokio::test]
async fn interrupting_stops_foreground_work_and_keeps_background_work() {
    let f = Fixture::new(true).await;
    let turn = f.start("one", "spawn-bg-then-work").await;
    f.wait_for_log("work-start").await;
    f.wait_for_log("bg-start").await;

    assert_eq!(
        turn.interrupt.interrupt().await,
        InterruptOutcome::Interrupted
    );
    let (_, result) = turn.finish().await;
    assert_eq!(result.unwrap_err().kind, RuntimeFailureKind::Cancelled);
    assert_eq!(
        f.logged("work-stopped"),
        1,
        "the foreground command stopped"
    );
    assert_eq!(f.logged("bg-finished"), 0, "the subagent is still running");

    // Output the subagent produced while no turn ran reaches the next turn,
    // which also inherits its completion and the parent's answer to it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let next = f.start("two", "second").await;
    f.wait_for_reply("second").await;
    f.release("bg-release");
    let (events, result) = next.finish().await;
    let text = result.unwrap().text;
    assert!(
        text.contains("reply:second") && text.contains("FOLLOWUP"),
        "{text}"
    );
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Progress
    ));
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    assert_eq!(f.logged("bg-finished"), 1);
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn a_context_report_arriving_between_turns_is_not_given_to_the_next_turn() {
    let f = Fixture::new(true).await;
    let mut input = Fixture::input("one", "spawn-bg-then-work");
    input.harness_options = Some([("context_breakdown".into(), "true".into())].into());
    let turn = f.start_input(input).await.unwrap();
    f.wait_for_log("work-start").await;
    f.wait_for_log("context-asked").await;
    assert_eq!(
        turn.interrupt.interrupt().await,
        InterruptOutcome::Interrupted
    );
    let (_, interrupted) = turn.finish().await;
    assert_eq!(
        interrupted.expect_err("interrupted").kind,
        RuntimeFailureKind::Cancelled
    );

    // Claude answers while its background work keeps the process parked.
    f.release("context-release");
    f.wait_for_log("context-answered").await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The next turn did not ask for a report, and keeps the same process.
    let next = f.start("two", "second").await;
    f.wait_for_reply("second").await;
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, TurnEvent::ContextBreakdown { .. })),
        "{events:?}"
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn background_work_finishing_between_turns_reaches_the_next_turn() {
    let f = Fixture::new(true).await;
    let turn = f.start("one", "spawn-bg-then-work").await;
    f.wait_for_log("work-start").await;
    assert_eq!(
        turn.interrupt.interrupt().await,
        InterruptOutcome::Interrupted
    );
    let (_, interrupted) = turn.finish().await;
    assert_eq!(
        interrupted.expect_err("interrupted").kind,
        RuntimeFailureKind::Cancelled
    );

    // The subagent finishes and Claude answers its notification while no
    // turn runs. The parked process keeps that output for the next turn,
    // which must still wait for its own answer rather than end on it.
    f.release("bg-release");
    f.wait_for_log("bg-finished").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let next = f.start("two", "second").await;
    let (events, result) = next.finish().await;
    assert_eq!(result.unwrap().text, "reply:second");
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    assert!(events
        .iter()
        .any(|event| matches!(event, TurnEvent::TextDelta { text } if text == "FOLLOWUP")));
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn interrupting_without_background_work_keeps_the_process() {
    let f = Fixture::new(true).await;
    let turn = f.start("one", "work").await;
    f.wait_for_log("work-start").await;
    assert_eq!(
        turn.interrupt.interrupt().await,
        InterruptOutcome::Interrupted
    );
    assert_eq!(f.logged("work-stopped"), 1);

    let next = f.start("two", "second").await;
    assert_eq!(next.finish().await.1.unwrap().text, "reply:second");
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn interrupting_also_stops_messages_queued_behind_the_work() {
    let f = Fixture::new(true).await;
    let turn = f.start("one", "work").await;
    f.wait_for_log("work-start").await;
    turn.turn_messages.send("queued").await.unwrap();
    f.wait_for_log("received").await;

    assert_eq!(
        turn.interrupt.interrupt().await,
        InterruptOutcome::Interrupted
    );
    assert_eq!(
        f.events()
            .iter()
            .filter(|v| v["kind"] == "cancelled" && v["prompt"] == "queued")
            .count(),
        1,
        "{:?}",
        f.events()
    );

    let next = f.start("two", "second").await;
    assert_eq!(next.finish().await.1.unwrap().text, "reply:second");
    assert_eq!(f.spawns(), 1);
    f.dispose().await;
}

#[tokio::test]
async fn a_background_approval_waits_for_the_next_turn() {
    let f = Fixture::new(true).await;
    let turn = f.start("one", "spawn-bg-approval").await;
    f.wait_for_log("bg-start").await;
    // The user stops the turn; its subagent keeps running and later asks for
    // approval while no turn is running. The request is held for the next
    // turn instead of being refused.
    assert_eq!(
        turn.interrupt.interrupt().await,
        InterruptOutcome::Interrupted
    );
    f.release("approval-trigger");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(f.logged("approval"), 0, "{:?}", f.events());

    let next = f.start_with_approver("two", "second").await;
    f.wait_for_log("approval").await;
    assert!(f
        .events()
        .iter()
        .any(|v| v["kind"] == "approval" && v["behavior"] == "allow"));
    f.release("bg-release");
    let (_, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    assert_eq!(f.spawns(), 1);
    f.dispose().await;
}

impl Fixture {
    fn turn_count_received(&self) -> usize {
        self.logged("received")
    }
}

/// Start background work and let its turn end, leaving the process parked.
async fn park_with_background_work(f: &Fixture) {
    let turn = f.start("one", "spawn-bg").await;
    f.wait_for_log("bg-start").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(turn);
}

#[tokio::test]
async fn switching_model_effort_and_permission_keeps_background_work() {
    let f = Fixture::new(true).await;
    park_with_background_work(&f).await;

    let mut input = Fixture::input("two", "second");
    input.model = Some("other-model".into());
    input.reasoning = Some("low".into());
    input.permission_mode = Some(PermissionMode::Plan);
    let next = f
        .start_input(input)
        .await
        .expect("the switch keeps the process");
    f.wait_for_reply("second").await;
    assert_eq!(f.logged("bg-finished"), 0, "the subagent is still running");
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    assert_eq!(
        f.settings(),
        [
            r#"set_model "other-model""#,
            r#"apply_flag_settings "low""#,
            r#"set_permission_mode "plan""#,
        ]
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            TurnEvent::PermissionModeChanged { mode } if *mode == PermissionMode::Plan
        )),
        "the switched mode reaches the turn: {events:?}"
    );

    // Back to the runtime's own settings, with nothing running: still the
    // same process, which is not mistaken for a stuck one by the frame
    // announcing the permission change.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let last = f.start("three", "third").await;
    assert_eq!(last.finish().await.1.unwrap().text, "reply:third");
    assert_eq!(
        f.settings()[3..],
        [
            "set_model null",
            "apply_flag_settings null",
            r#"set_permission_mode "manual""#,
        ]
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn switching_fast_mode_keeps_background_work() {
    let f = Fixture::new(true).await;
    park_with_background_work(&f).await;

    let mut input = Fixture::input("two", "second");
    input.harness_options = Some(BTreeMap::from([("fast_mode".into(), "true".into())]));
    let next = f
        .start_input(input)
        .await
        .expect("Fast mode switches in the live process");
    f.wait_for_reply("second").await;
    assert_eq!(f.logged("bg-finished"), 0, "the subagent is still running");
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    assert!(
        f.settings()
            .iter()
            .any(|setting| setting == "apply_flag_settings true"),
        "{:?}",
        f.settings()
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn leaving_ultracode_keeps_background_work() {
    let f = Fixture::new(true).await;
    // A turn on ultracode starts background work (as a workflow would)...
    let mut input = Fixture::input("one", "spawn-bg");
    input.reasoning = Some("ultracode".into());
    let turn = f.start_input(input).await.unwrap();
    f.wait_for_log("bg-start").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(turn);

    // ...and the next one, on another effort, switches in place.
    let mut input = Fixture::input("two", "second");
    input.reasoning = Some("high".into());
    let next = f
        .start_input(input)
        .await
        .expect("ultracode switches off in the live process");
    f.wait_for_reply("second").await;
    assert_eq!(f.logged("bg-finished"), 0, "the subagent is still running");
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    assert_eq!(
        f.settings(),
        [r#"apply_flag_settings "high""#, "apply_flag_settings false"]
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());

    // Back on ultracode, again in place.
    let mut input = Fixture::input("three", "third");
    input.reasoning = Some("ultracode".into());
    let (_, result) = f.start_input(input).await.unwrap().finish().await;
    assert_eq!(result.unwrap().text, "reply:third");
    assert_eq!(
        f.settings()[2..],
        [r#"apply_flag_settings "xhigh""#, "apply_flag_settings true"]
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn a_change_that_needs_a_new_process_waits_for_background_work() {
    let f = Fixture::new(true).await;
    park_with_background_work(&f).await;

    // Turning thinking off needs a new process, which would stop the
    // subagent: the turn is refused and nothing is stopped.
    let mut input = Fixture::input("two", "second");
    input.reasoning = Some("off".into());
    let (_, result) = f.start_input(input).await.unwrap().finish().await;
    let error = result.expect_err("the change would stop background work");
    assert_eq!(error.kind, RuntimeFailureKind::RuntimeBusy);
    assert!(
        error.message.contains("subagent bg-1") && error.message.contains("Wait for it"),
        "{}",
        error.message
    );
    assert_eq!(f.spawns(), 1);
    assert!(f.events().iter().all(|v| v["prompt"] != "second"));

    // The parked process still delivers the subagent's completion.
    f.release("bg-release");
    f.wait_for_log("bg-finished").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let next = f.start("three", "third").await;
    let (events, result) = next.finish().await;
    assert_eq!(result.unwrap().text, "reply:third");
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));

    // With nothing running, the change replaces the process.
    let mut input = Fixture::input("four", "fourth");
    input.reasoning = Some("off".into());
    let last = f.start_input(input).await.expect("nothing to stop now");
    assert_eq!(last.finish().await.1.unwrap().text, "reply:fourth");
    assert_eq!(f.spawns(), 2, "{:?}", f.events());
    f.dispose().await;
}

fn settings_deferred(events: &[TurnEvent]) -> Vec<(String, Vec<String>)> {
    events
        .iter()
        .filter_map(|event| match event {
            TurnEvent::SettingsDeferred { change, tasks } => Some((change.clone(), tasks.clone())),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn keep_background_work_defers_what_needs_a_new_process() {
    let f = Fixture::new(true).await;
    park_with_background_work(&f).await;
    let threshold = AutoCompactionPolicy::TokenThreshold { tokens: 200_000 };

    // The new policy needs a new process, which would stop the subagent: the
    // turn runs on the process as it is and says what it kept.
    let mut input = Fixture::input("two", "second");
    input.auto_compaction = Some(threshold);
    input.keep_background_work = true;
    let next = f
        .start_input(input)
        .await
        .expect("the turn runs on the settings the process has");
    f.wait_for_reply("second").await;
    assert_eq!(f.logged("bg-finished"), 0, "the subagent is still running");
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    let deferred = settings_deferred(&events);
    assert_eq!(deferred.len(), 1, "{events:?}");
    assert!(
        deferred[0].0.contains("auto-compaction"),
        "{:?}",
        deferred[0]
    );
    assert!(
        deferred[0].1.iter().any(|task| task.contains("bg-1")),
        "{:?}",
        deferred[0]
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());

    // With the work finished, the same turn gets its new process.
    let mut input = Fixture::input("three", "third");
    input.auto_compaction = Some(threshold);
    input.keep_background_work = true;
    let (events, result) = f.start_input(input).await.unwrap().finish().await;
    assert_eq!(result.unwrap().text, "reply:third");
    assert_eq!(settings_deferred(&events).len(), 0, "{events:?}");
    assert_eq!(f.spawns(), 2, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn keep_background_work_defers_going_back_to_the_default_model_and_effort() {
    let f = Fixture::new(true).await;
    // Launched with a model and effort, so Claude cannot switch back to its
    // defaults in place.
    let mut input = Fixture::input("one", "spawn-bg");
    input.model = Some("first-model".into());
    input.reasoning = Some("high".into());
    let turn = f.start_input(input).await.unwrap();
    f.wait_for_log("bg-start").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(turn);

    let mut input = Fixture::input("two", "second");
    input.keep_background_work = true;
    let next = f
        .start_input(input)
        .await
        .expect("the turn runs on the model and effort the process has");
    f.wait_for_reply("second").await;
    assert_eq!(f.logged("bg-finished"), 0, "the subagent is still running");
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:second"));
    let deferred = settings_deferred(&events);
    assert_eq!(deferred.len(), 1, "{events:?}");
    // The first setting it could not switch to.
    assert_eq!(deferred[0].0, "the default model");
    assert_eq!(
        f.settings().len(),
        0,
        "nothing was switched: {:?}",
        f.settings()
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn keep_background_work_never_runs_a_turn_with_looser_permissions() {
    let f = Fixture::new(true).await;
    let mut input = Fixture::input("one", "spawn-bg");
    input.model = Some("first-model".into());
    let turn = f.start_input(input).await.unwrap();
    f.wait_for_log("bg-start").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(turn);

    // Going back to the default model could wait for the work, but bypass
    // mode on a process launched without it cannot: the turn is refused with
    // what it asked for first, and runs on nothing.
    let mut input = Fixture::input("two", "second");
    input.permission_mode = Some(PermissionMode::FullAccess);
    input.keep_background_work = true;
    let (events, result) = f.start_input(input).await.unwrap().finish().await;
    let error = result.expect_err("bypass mode needs a new process");
    assert_eq!(error.kind, RuntimeFailureKind::RuntimeBusy);
    assert!(
        error.message.contains("the default model") && error.message.contains("subagent bg-1"),
        "{}",
        error.message
    );
    assert_eq!(settings_deferred(&events).len(), 0, "{events:?}");
    assert!(f.events().iter().all(|v| v["prompt"] != "second"));
    assert_eq!(f.settings().len(), 0, "{:?}", f.settings());
    assert_eq!(f.spawns(), 1);

    f.release("bg-release");
    f.wait_for_log("bg-finished").await;
    f.dispose().await;
}

#[tokio::test]
async fn keep_background_work_never_defers_what_the_agent_can_reach() {
    let f = Fixture::new(true).await;
    park_with_background_work(&f).await;

    // A different launch context (MCP servers, tools, instructions) still
    // waits for the work, even alongside a change that could be deferred.
    let mut input = Fixture::input("two", "second");
    input.launch_context = Some(LaunchContext {
        system_prompt_append: Some("Only read files.".into()),
        ..LaunchContext::default()
    });
    input.auto_compaction = Some(AutoCompactionPolicy::Automatic);
    input.keep_background_work = true;
    let (events, result) = f.start_input(input).await.unwrap().finish().await;
    let error = result.expect_err("the change would stop background work");
    assert_eq!(error.kind, RuntimeFailureKind::RuntimeBusy);
    assert!(
        error.message.contains("launch context") && error.message.contains("subagent bg-1"),
        "{}",
        error.message
    );
    assert_eq!(settings_deferred(&events).len(), 0, "{events:?}");
    assert!(f.events().iter().all(|v| v["prompt"] != "second"));
    assert_eq!(f.spawns(), 1);

    f.release("bg-release");
    f.wait_for_log("bg-finished").await;
    f.dispose().await;
}

#[tokio::test]
async fn a_refused_switch_keeps_background_work() {
    let f = Fixture::new(true).await;
    park_with_background_work(&f).await;
    f.release("refuse-settings");

    let mut input = Fixture::input("two", "second");
    input.model = Some("other-model".into());
    let (_, result) = f.start_input(input).await.unwrap().finish().await;
    let error = result.expect_err("a refused switch would need a new process");
    assert_eq!(error.kind, RuntimeFailureKind::RuntimeBusy);
    assert!(error.message.contains("not now"), "{}", error.message);
    assert_eq!(f.spawns(), 1);

    // The process went back to its background work, whose completion the
    // next turn receives. Its settings are unknown now, so they are sent
    // again in full.
    fs::remove_file(f.dir.path().join("refuse-settings")).unwrap();
    let next = f.start("three", "third").await;
    f.wait_for_reply("third").await;
    f.release("bg-release");
    let (events, result) = next.finish().await;
    assert!(result.unwrap().text.contains("reply:third"));
    assert!(task_activity(
        &events,
        "bg-1",
        AgentTaskActivityKind::Completed
    ));
    assert_eq!(
        f.settings()[1..],
        [
            "set_model null",
            "apply_flag_settings null",
            // Fast mode and ultracode too: after a refused switch their live
            // values are unknown.
            "apply_flag_settings null",
            "apply_flag_settings null",
            r#"set_permission_mode "manual""#,
        ]
    );
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}

#[tokio::test]
async fn a_switch_keeps_what_an_idle_process_writes_between_answers() {
    let f = Fixture::new(true).await;
    assert_eq!(
        f.start("one", "first").await.finish().await.1.unwrap().text,
        "reply:first"
    );
    f.release("announce-early");

    let mut input = Fixture::input("two", "second");
    input.permission_mode = Some(PermissionMode::AcceptEdits);
    let (events, result) = f.start_input(input).await.unwrap().finish().await;
    assert_eq!(result.unwrap().text, "reply:second");
    assert!(
        events.iter().any(|event| matches!(
            event,
            TurnEvent::PermissionModeChanged { mode } if *mode == PermissionMode::AcceptEdits
        )),
        "Claude's announcement reaches the turn: {events:?}"
    );
    assert_eq!(f.settings(), [r#"set_permission_mode "acceptEdits""#]);
    assert_eq!(f.spawns(), 1, "{:?}", f.events());
    f.dispose().await;
}
