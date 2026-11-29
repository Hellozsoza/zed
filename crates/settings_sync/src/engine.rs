use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::{Context as _, Result};
use cloud_api_client::{
    ClientApiError, GetSyncedSettingsResponse, JoinSyncedSettingsGroupBody,
    SYNCED_SETTINGS_KIND_SETTINGS, SyncedSettings, SyncedSettingsErasureScope,
    SyncedSettingsGroupTarget, SyncedSettingsHost, SyncedSettingsRevision,
    UpdateSyncedSettingsBody, UpdateSyncedSettingsHostBody, UpdateSyncedSettingsResponse,
    UpdateSyncedSettingsResult,
};
use feature_flags::{FeatureFlagAppExt as _, FeatureFlagStore, SettingsSyncFeatureFlag};
use fs::{FileLockKind, Fs, RenameOptions};
use futures::channel::{mpsc, oneshot};
use futures::lock::Mutex;
use futures::{FutureExt as _, StreamExt};
use gpui::{App, AppContext as _, AsyncApp, Context, EventEmitter, Subscription, Task, WeakEntity};
use http_client::StatusCode;
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use settings::{SettingsStore, watch_config_file};
use settings_json::parse_json_with_comments;

use crate::merge::{
    ExclusionSet, MAX_EXCLUSIONS, PathMap, SETTINGS_SYNC_ENABLED_KEY, SETTINGS_SYNC_KEY, SyncOp,
    ThreeWayMerge, diff_paths, invalid_exclusion_list, merge_three_way, merged_exclusion_list,
    union_exclusion_list, value_under,
};
use crate::server::{SettingsSyncServer, SyncNotImplementedError};
use crate::strategy::{SettingsJsonStrategy, SyncStrategy};
use crate::sync_path::SyncPath;
use crate::{set_sync_enabled, sync_enabled};

pub(crate) const MAX_PUSH_ATTEMPTS: usize = 3;
pub(crate) const SYNC_DEBOUNCE: Duration = Duration::from_secs(1);
pub(crate) const SYNC_RETRY_INITIAL_DELAY: Duration = Duration::from_secs(10);
const HISTORY_LIMIT: u32 = 20;
const SYNC_RETRY_MAX_DELAY: Duration = Duration::from_secs(600);
const PUSH_RETRY_BACKOFF: Duration = Duration::from_millis(500);
const PUSH_RETRY_MAX_JITTER_MILLIS: u64 = 250;

const SYNC_STATE_FORMAT_VERSION: u64 = 1;
const MAX_STATE_WRITE_ATTEMPTS: usize = 3;
const PRE_APPLY_BACKUP_SLOTS: usize = 3;
const PRE_APPLY_BACKUP_LOCK_FILE: &str = "settings_pre_apply_backup.lock";
const OTHER_ACCOUNT_ERROR: &str =
    "no longer signed into the account these devices belong to, not changing settings sync";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SyncState {
    pub format_version: u64,
    pub user_id: Option<u32>,
    #[serde(default)]
    pub consented: bool,
    pub group_id: Option<String>,
    pub base: Option<SyncBase>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyncBase {
    pub server_version: u64,
    pub schema_epoch: u64,
    pub doc: Value,
}

pub struct SyncedDocument {
    pub kind: &'static str,
    pub file_path: PathBuf,
    pub build_strategy: fn() -> Arc<dyn SyncStrategy>,
}

impl SyncedDocument {
    pub fn user_settings() -> Self {
        Self {
            kind: SYNCED_SETTINGS_KIND_SETTINGS,
            file_path: paths::settings_file().clone(),
            build_strategy: SettingsJsonStrategy::user_settings,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstSyncChoice {
    Merge,
    ReplaceLocal,
    ReplaceRemote,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FirstSyncPreview {
    pub account_id: u32,
    pub group_id: String,
    pub remote_version: Option<u64>,
    pub local: PathMap,
    pub remote: PathMap,
}

impl FirstSyncPreview {
    pub fn choices(&self) -> Vec<FirstSyncChoice> {
        if self.remote_version.is_none() {
            return Vec::from([FirstSyncChoice::ReplaceRemote]);
        }
        Vec::from([
            FirstSyncChoice::Merge,
            FirstSyncChoice::ReplaceLocal,
            FirstSyncChoice::ReplaceRemote,
        ])
    }

    pub fn changes(&self, choice: FirstSyncChoice) -> (Vec<SyncOp>, Vec<SyncOp>) {
        let merged = self.merge(choice).merged;
        (
            diff_paths(&self.local, &merged),
            diff_paths(&self.remote, &merged),
        )
    }

    pub(crate) fn merge(&self, choice: FirstSyncChoice) -> ThreeWayMerge {
        first_sync_merge(&self.local, &self.remote, choice)
    }
}

pub struct SyncedSettingsHistory {
    pub account_id: u32,
    pub group_id: Option<String>,
    pub revisions: Vec<SyncedSettingsRevision>,
}

pub struct SyncedSettingsHosts {
    pub account_id: u32,
    pub hosts: Vec<SyncedSettingsHost>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PendingDecision {
    Consent,
    JoinGroup {
        account_id: u32,
        hosts: Vec<SyncedSettingsHost>,
    },
    FirstSync(FirstSyncPreview),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Conflict {
    pub path: SyncPath,
    pub local: Option<Value>,
    pub local_unredacted: Option<Value>,
    pub remote: Option<Value>,
    pub changed_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConflictBatch {
    pub account_id: u32,
    pub group_id: String,
    pub conflicts: Vec<Conflict>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncActivity {
    Off,
    FeatureUnavailable,
    SignedOut,
    Paused,
    WaitingForDecision,
    Failing,
    On,
}

#[derive(Debug, Clone)]
pub enum SettingsSyncEvent {
    ConflictsResolved,
    Paused,
    UpdateRequired,
    MigrationRequired,
    DecisionRequired,
    SyncFailed,
    Erased,
}

#[derive(Default)]
pub struct SettingsSyncStatus {
    pub last_error: Option<String>,
    last_synced: BTreeMap<u32, SystemTime>,
}

pub struct SettingsSyncEngine {
    fs: Arc<dyn Fs>,
    server: Arc<dyn SettingsSyncServer>,
    document: SyncedDocument,
    state_file_path: PathBuf,
    strategy: Option<Arc<dyn SyncStrategy>>,
    state: Option<SyncState>,
    last_seen_text: Option<String>,
    paused: bool,
    pending_decision: Option<PendingDecision>,
    approved_first_sync: Option<ApprovedFirstSync>,
    unstored_state: Option<UnstoredState>,
    recent_conflicts: Option<ConflictBatch>,
    status: SettingsSyncStatus,
    update_required_notified: bool,
    migration_required_notified: bool,
    cloud_unavailable: bool,
    flag_gate_notified: bool,
    syncing_account: Option<u32>,
    failure_notified: bool,
    hosts_revision: u64,
    state_generation: u64,
    state_write_lock: Arc<Mutex<()>>,
    erase_in_flight: bool,
    state_load_task: Task<()>,
    membership_changes_in_flight: usize,
    owned_tasks: BTreeMap<usize, Task<()>>,
    next_owned_task_id: usize,
    sync_tx: mpsc::UnboundedSender<SyncTrigger>,
    _tasks: Vec<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<SettingsSyncEvent> for SettingsSyncEngine {}

impl SettingsSyncEngine {
    pub fn retry(&mut self, cx: &mut Context<Self>) {
        self.failure_notified = false;
        self.update_required_notified = false;
        self.migration_required_notified = false;
        self.sync_now();
        cx.notify();
    }

    pub fn paused(&self) -> bool {
        self.paused
    }

    pub fn update_required_notified(&self) -> bool {
        self.update_required_notified
    }

    pub fn migration_required_notified(&self) -> bool {
        self.migration_required_notified
    }

    pub fn state(&self) -> Option<&SyncState> {
        let account_id = self.server.account_id()?;
        self.state
            .as_ref()
            .filter(|state| state.user_id == Some(account_id))
    }

    pub fn ensure_state_loaded(&mut self, cx: &mut Context<Self>) {
        if self.state.is_some() {
            return;
        }
        let fs = self.fs.clone();
        let state_file_path = self.state_file_path.clone();
        let generation = self.state_generation;
        self.state_load_task = cx.spawn(async move |engine, cx| {
            let loaded_state = match load_state_file(fs.as_ref(), &state_file_path).await {
                Ok(loaded_state) => loaded_state,
                Err(error) => {
                    log::warn!("settings sync: failed to load the sync state: {error:#}");
                    return;
                }
            };
            engine
                .update(cx, |engine, cx| {
                    if engine.state.is_none() && engine.state_generation == generation {
                        engine.state = loaded_state.state;
                        cx.notify();
                    }
                })
                .ok();
        });
    }

    pub fn status(&self) -> &SettingsSyncStatus {
        &self.status
    }

    pub fn last_synced_at(&self) -> Option<SystemTime> {
        let account_id = self.server.account_id()?;
        self.status.last_synced.get(&account_id).copied()
    }

    pub fn activity(&self, cx: &App) -> SyncActivity {
        if !sync_enabled(cx) {
            SyncActivity::Off
        } else if !cx.has_flag::<SettingsSyncFeatureFlag>() || self.cloud_unavailable {
            SyncActivity::FeatureUnavailable
        } else if !self.server.is_ready() {
            SyncActivity::SignedOut
        } else if self.paused {
            SyncActivity::Paused
        } else if self.pending_decision.is_some() {
            SyncActivity::WaitingForDecision
        } else if self.status.last_error.is_some() {
            SyncActivity::Failing
        } else {
            SyncActivity::On
        }
    }

    pub fn pending_decision(&self) -> Option<&PendingDecision> {
        self.pending_decision.as_ref()
    }

    pub fn recent_conflicts(&self) -> Option<&ConflictBatch> {
        self.recent_conflicts
            .as_ref()
            .filter(|recent| self.in_group(recent.account_id, &recent.group_id))
    }

    pub fn this_system_id(&self) -> Option<String> {
        self.server.system_id()
    }

    pub fn account_id(&self) -> Option<u32> {
        self.server.account_id()
    }

    pub fn hosts_revision(&self) -> u64 {
        self.hosts_revision
    }

    pub fn accept_consent(&mut self, cx: &mut Context<Self>) -> Task<Result<()>> {
        let Some(account_id) = self.server.account_id() else {
            return Task::ready(Err(anyhow::anyhow!("not signed in")));
        };
        let fs = self.fs.clone();
        let state_file_path = self.state_file_path.clone();
        let state_write_lock = self.state_write_lock.clone();
        self.spawn_owned(cx, async move |engine, cx| {
            let _state_write_guard = state_write_lock.lock().await;
            let state = update_state(&engine, cx, fs.as_ref(), &state_file_path, |state| {
                if state.user_id != Some(account_id) {
                    *state = SyncState {
                        user_id: Some(account_id),
                        ..SyncState::default()
                    };
                }
                state.format_version = SYNC_STATE_FORMAT_VERSION;
                state.consented = true;
                true
            })
            .await?
            .context("settings sync state is unavailable")?;
            engine.update(cx, |engine, cx| {
                engine.state_generation += 1;
                engine.state = Some(state);
                engine.pending_decision = None;
                cx.notify();
                engine.sync_now();
            })
        })
    }

    pub fn choose_first_sync(
        &mut self,
        preview: FirstSyncPreview,
        choice: FirstSyncChoice,
        cx: &mut Context<Self>,
    ) {
        self.approved_first_sync = Some(ApprovedFirstSync { preview, choice });
        self.pending_decision = None;
        cx.notify();
        self.sync_now();
    }

    pub fn join_group(
        &mut self,
        account_id: u32,
        group: SyncedSettingsGroupTarget,
        label: String,
        cx: &mut Context<Self>,
    ) -> Task<Result<SyncedSettingsHost>> {
        if self.server.account_id() != Some(account_id) {
            return Task::ready(Err(anyhow::anyhow!(OTHER_ACCOUNT_ERROR)));
        }
        self.membership_changes_in_flight += 1;
        let server = self.server.clone();
        self.spawn_owned(cx, async move |engine, cx| {
            let result = server
                .join_group(account_id, JoinSyncedSettingsGroupBody { label, group })
                .await;
            if result.is_ok() {
                engine.update(cx, |engine, cx| {
                    engine.state_generation += 1;
                    engine.bump_hosts_revision(cx)
                })?;
            }
            let new_group_id = result.as_ref().ok().map(|host| host.group_id.clone());
            Self::finish_membership_change(&engine, cx, account_id, new_group_id).await?;
            result
        })
    }

    pub fn list_hosts(&self, cx: &mut Context<Self>) -> Task<Result<SyncedSettingsHosts>> {
        let server = self.server.clone();
        cx.background_spawn(async move {
            let account_id = server.account_id().context("not signed in")?;
            let hosts = server.list_hosts(account_id).await?;
            Ok(SyncedSettingsHosts { account_id, hosts })
        })
    }

    pub fn update_host(
        &mut self,
        account_id: u32,
        host_system_id: String,
        body: UpdateSyncedSettingsHostBody,
        cx: &mut Context<Self>,
    ) -> Task<Result<SyncedSettingsHost>> {
        self.host_operation(account_id, cx, async move |server| {
            server.update_host(account_id, &host_system_id, body).await
        })
    }

    pub fn remove_host(
        &mut self,
        account_id: u32,
        host_system_id: String,
        cx: &mut Context<Self>,
    ) -> Task<Result<()>> {
        self.host_operation(account_id, cx, async move |server| {
            server.delete_host(account_id, &host_system_id).await
        })
    }

    pub fn list_history(&self, cx: &mut Context<Self>) -> Task<Result<SyncedSettingsHistory>> {
        let server = self.server.clone();
        let kind = self.document.kind;
        cx.background_spawn(async move {
            let account_id = server.account_id().context("not signed in")?;
            let history = server.list_history(account_id, kind, HISTORY_LIMIT).await?;
            Ok(SyncedSettingsHistory {
                account_id,
                group_id: history.group_id,
                revisions: history.revisions,
            })
        })
    }

    pub fn restore_revision(
        &mut self,
        revision: SyncedSettingsRevision,
        account_id: u32,
        group_id: String,
        cx: &mut Context<Self>,
    ) -> Task<Result<()>> {
        if !self.in_group(account_id, &group_id) {
            return Task::ready(Err(anyhow::anyhow!(
                "this history belongs to another account or sync group, not restoring it"
            )));
        }
        let generation = self.state_generation;
        self.spawn_owned(cx, async move |engine, cx| {
            Self::write_local_target(
                &engine,
                cx,
                generation,
                account_id,
                group_id,
                move |strategy, local_full, exclusions| {
                    anyhow::ensure!(
                        revision.schema_epoch <= strategy.schema_epoch(),
                        "version {} was saved by a newer version of Zed, update Zed to restore it",
                        revision.version
                    );
                    let doc = if revision.schema_epoch < strategy.schema_epoch() {
                        strategy.migrate_doc(&revision.doc)?
                    } else {
                        revision.doc
                    };
                    anyhow::ensure!(
                        doc.is_object(),
                        "version {} is not a settings document, not restoring it",
                        revision.version
                    );
                    if let Some(problem) = invalid_exclusion_list(&doc) {
                        anyhow::bail!(
                            "version {} is not valid, not restoring it: {problem}",
                            revision.version
                        );
                    }
                    let mut exclusions = exclusions.clone();
                    exclusions.extend_from_doc(&doc);
                    let mut revision_paths = strategy.flatten(&doc);
                    exclusions.strip_remote(&mut revision_paths);
                    let (mut target, dropped) =
                        exclusions.restore_reporting_drops(local_full, &revision_paths);
                    if let Some(path) = dropped.first() {
                        anyhow::bail!(
                            "version {} replaces or removes {path}, which holds settings excluded on this device, not restoring it",
                            revision.version
                        );
                    }
                    union_exclusion_list(&mut target, local_full, &revision_paths);
                    Ok(target)
                },
            )
            .await
        })
    }

    pub fn revert_conflicts(
        &mut self,
        paths: &[SyncPath],
        cx: &mut Context<Self>,
    ) -> Task<Result<()>> {
        let Some(recent) = &self.recent_conflicts else {
            return Task::ready(Ok(()));
        };
        if !self.in_group(recent.account_id, &recent.group_id) {
            return Task::ready(Err(anyhow::anyhow!(
                "these conflicts belong to another account or sync group, not reverting them"
            )));
        }
        let paths = paths.iter().collect::<BTreeSet<_>>();
        let conflicts = recent
            .conflicts
            .iter()
            .filter(|conflict| paths.contains(&conflict.path))
            .cloned()
            .collect::<Vec<_>>();
        let reverted_paths = conflicts
            .iter()
            .map(|conflict| conflict.path.clone())
            .collect::<BTreeSet<_>>();
        let (account_id, group_id) = (recent.account_id, recent.group_id.clone());
        let generation = self.state_generation;
        self.spawn_owned(cx, async move |engine, cx| {
            Self::write_local_target(
                &engine,
                cx,
                generation,
                account_id,
                group_id,
                move |_, local_full, exclusions| {
                    let kept_values = conflicts
                        .iter()
                        .filter_map(|conflict| {
                            Some((conflict.path.clone(), conflict.remote.clone()?))
                        })
                        .collect::<PathMap>();
                    let synced_local = exclusions.local_view(local_full, kept_values.keys());
                    for conflict in &conflicts {
                        let current = value_under(&synced_local, &conflict.path);
                        anyhow::ensure!(
                            current != conflict.local,
                            "the cloud value of {} is not applied on this device yet, not reverting it",
                            conflict.path
                        );
                        anyhow::ensure!(
                            current == conflict.remote,
                            "{} changed since the conflict, not reverting it",
                            conflict.path
                        );
                    }
                    let mut target = local_full.clone();
                    let mut excluded_source = local_full.clone();
                    for conflict in conflicts {
                        let overlaps = |path: &SyncPath| {
                            path.starts_with(&conflict.path) || conflict.path.starts_with(path)
                        };
                        target.retain(|path, _| !overlaps(path));
                        if let Some(value) = conflict.local {
                            target.insert(conflict.path.clone(), value);
                        }
                        let current = local_full.get(&conflict.path);
                        let excluded = if synced_local.get(&conflict.path) == current {
                            conflict.local_unredacted
                        } else {
                            current.and_then(|current| {
                                exclusions.excluded_parts(&conflict.path, current)
                            })
                        };
                        if let Some(value) = excluded {
                            excluded_source.retain(|path, _| !overlaps(path));
                            excluded_source.insert(conflict.path.clone(), value);
                        }
                    }
                    exclusions.strip(&mut target);
                    Ok(exclusions.restore(&excluded_source, &target))
                },
            )
            .await?;
            engine.update(cx, |engine, cx| {
                if let Some(recent) = &mut engine.recent_conflicts {
                    recent
                        .conflicts
                        .retain(|conflict| !reverted_paths.contains(&conflict.path));
                    if recent.conflicts.is_empty() {
                        engine.recent_conflicts = None;
                    }
                }
                cx.notify();
            })
        })
    }

    pub fn erase_cloud_data(
        &mut self,
        scope: SyncedSettingsErasureScope,
        account_id: u32,
        expected_group_id: Option<String>,
        cx: &mut Context<Self>,
    ) -> Task<Result<()>> {
        if self.erase_in_flight {
            return Task::ready(Err(anyhow::anyhow!("an erase is already in progress")));
        }
        if self.server.account_id() != Some(account_id) {
            return Task::ready(Err(anyhow::anyhow!(OTHER_ACCOUNT_ERROR)));
        }
        if scope == SyncedSettingsErasureScope::Group && expected_group_id.is_none() {
            return Task::ready(Err(anyhow::anyhow!(
                "this device is not in a sync group, nothing to erase"
            )));
        }
        self.erase_in_flight = true;
        let server = self.server.clone();
        let fs = self.fs.clone();
        let state_file_path = self.state_file_path.clone();
        let state_write_lock = self.state_write_lock.clone();
        self.spawn_owned(cx, async move |engine, cx| {
            let result = async {
                server.erase(account_id, scope, expected_group_id).await?;
                let state = SyncState {
                    format_version: SYNC_STATE_FORMAT_VERSION,
                    user_id: Some(account_id),
                    ..SyncState::default()
                };
                let _state_write_guard = state_write_lock.lock().await;
                persist_state(fs.as_ref(), &state_file_path, None, &state)
                    .await
                    .context(
                        "the cloud copy is erased, but the sync state could not be saved on this device",
                    )?;
                let switched_off = engine.update(cx, |engine, cx| {
                    engine.state_generation += 1;
                    engine.state = Some(state);
                    engine.pending_decision = None;
                    engine.approved_first_sync = None;
                    engine.recent_conflicts = None;
                    engine.status = SettingsSyncStatus::default();
                    cx.notify();
                    set_sync_enabled(false, fs.clone(), cx)
                })?;
                switched_off.await.context(
                    "the cloud copy is erased, but settings sync could not be turned off on this device",
                )?;
                engine.update(cx, |_, cx| cx.emit(SettingsSyncEvent::Erased))
            }
            .await;
            engine.update(cx, |engine, _| {
                engine.erase_in_flight = false;
                if result.is_err() {
                    engine.sync_now();
                }
            })?;
            result
        })
    }

    pub(crate) fn new(
        server: Arc<dyn SettingsSyncServer>,
        fs: Arc<dyn Fs>,
        document: SyncedDocument,
        state_file_path: PathBuf,
        cx: &mut Context<Self>,
    ) -> Self {
        let (sync_tx, mut sync_rx) = mpsc::unbounded();

        let (mut document_file_rx, document_file_watcher) = watch_config_file(
            cx.background_executor(),
            fs.clone(),
            document.file_path.clone(),
        );
        let watch_task = cx.spawn(async move |engine, cx| {
            let _document_file_watcher = document_file_watcher;
            while let Some(content) = document_file_rx.next().await {
                let update_result = engine.update(cx, |engine, cx| {
                    if engine.see_text(&content) {
                        if engine.paused {
                            engine.paused = false;
                            cx.notify();
                        }
                        engine.schedule_sync();
                    }
                });
                if update_result.is_err() {
                    break;
                }
            }
        });

        let sync_task = cx.spawn(async move |engine, cx| {
            let mut retry_delay = None;
            loop {
                let trigger = match retry_delay {
                    Some(retry_delay) => {
                        let mut retry_timer = cx.background_executor().timer(retry_delay).fuse();
                        futures::select_biased! {
                            trigger = sync_rx.next() => trigger,
                            _ = retry_timer => Some(SyncTrigger::Immediate),
                        }
                    }
                    None => sync_rx.next().await,
                };
                let Some(trigger) = trigger else {
                    break;
                };
                let mut triggers = Vec::from([trigger]);
                while let Ok(trigger) = sync_rx.try_recv() {
                    triggers.push(trigger);
                }
                if !triggers.contains(&SyncTrigger::Immediate) {
                    cx.background_executor().timer(SYNC_DEBOUNCE).await;
                    while let Ok(trigger) = sync_rx.try_recv() {
                        triggers.push(trigger);
                    }
                }
                let Ok(already_synced) = engine.read_with(cx, |engine, _| {
                    triggers
                        .iter()
                        .all(|trigger| engine.already_synced(trigger))
                }) else {
                    break;
                };
                if already_synced {
                    continue;
                }
                let result = Self::run_sync(&engine, cx).await;
                retry_delay = match &result {
                    Err(error) if is_transient_failure(error) => Some(
                        retry_delay.map_or(SYNC_RETRY_INITIAL_DELAY, |previous_delay: Duration| {
                            (previous_delay * 2).min(SYNC_RETRY_MAX_DELAY)
                        }),
                    ),
                    _ => None,
                };
                if let Err(error) = &result {
                    log::error!("settings sync: sync cycle failed: {error:#}");
                }
                if engine
                    .update(cx, |engine, cx| engine.record_cycle_result(result, cx))
                    .is_err()
                {
                    break;
                }
            }
        });

        let syncing_account = syncing_account(server.as_ref(), cx);
        Self {
            fs,
            server,
            document,
            state_file_path,
            strategy: None,
            state: None,
            last_seen_text: None,
            paused: false,
            pending_decision: None,
            approved_first_sync: None,
            unstored_state: None,
            recent_conflicts: None,
            status: SettingsSyncStatus::default(),
            update_required_notified: false,
            migration_required_notified: false,
            cloud_unavailable: false,
            flag_gate_notified: false,
            syncing_account,
            failure_notified: false,
            hosts_revision: 0,
            state_generation: 0,
            state_write_lock: Arc::default(),
            erase_in_flight: false,
            state_load_task: Task::ready(()),
            membership_changes_in_flight: 0,
            owned_tasks: BTreeMap::new(),
            next_owned_task_id: 0,
            sync_tx,
            _tasks: Vec::from([watch_task, sync_task]),
            _subscriptions: Vec::from([
                cx.observe_global::<FeatureFlagStore>(Self::handle_inputs_changed),
                cx.observe_global::<SettingsStore>(Self::handle_inputs_changed),
            ]),
        }
    }

    pub(crate) fn handle_inputs_changed(&mut self, cx: &mut Context<Self>) {
        cx.notify();
        let syncing_account = syncing_account(self.server.as_ref(), cx);
        if syncing_account == self.syncing_account {
            return;
        }
        self.syncing_account = syncing_account;
        self.paused = false;
        self.approved_first_sync = None;
        self.pending_decision = None;
        self.clear_failure();
        if syncing_account.is_some() {
            self.schedule_sync();
        }
    }

    pub(crate) fn handle_remote_invalidated(&mut self, cx: &mut Context<Self>) {
        self.bump_hosts_revision(cx);
        self.schedule_sync();
    }

    pub(crate) fn schedule_sync(&mut self) {
        self.send_trigger(SyncTrigger::Debounced);
    }

    pub(crate) fn pause(&mut self, cx: &mut Context<Self>) {
        self.paused = true;
        cx.emit(SettingsSyncEvent::Paused);
        cx.notify();
    }

    pub(crate) fn handle_remote_changed(&mut self, group_id: &str, kind: &str, version: u64) {
        if kind != self.document.kind {
            return;
        }
        if self.state.as_ref().is_some_and(|state| {
            state
                .group_id
                .as_deref()
                .is_some_and(|our_group_id| our_group_id != group_id)
        }) {
            return;
        }
        self.send_trigger(SyncTrigger::RemoteChanged { version });
    }

    fn sync_now(&mut self) {
        self.send_trigger(SyncTrigger::Immediate);
    }

    fn host_operation<T: Send + 'static>(
        &mut self,
        account_id: u32,
        cx: &mut Context<Self>,
        request: impl AsyncFnOnce(Arc<dyn SettingsSyncServer>) -> Result<T> + 'static,
    ) -> Task<Result<T>> {
        if self.server.account_id() != Some(account_id) {
            return Task::ready(Err(anyhow::anyhow!(OTHER_ACCOUNT_ERROR)));
        }
        let server = self.server.clone();
        self.spawn_owned(cx, async move |engine, cx| {
            let result = request(server).await;
            if result.is_ok() {
                engine.update(cx, |engine, cx| engine.bump_hosts_revision(cx))?;
            }
            result
        })
    }

    fn bump_hosts_revision(&mut self, cx: &mut Context<Self>) {
        self.hosts_revision += 1;
        cx.notify();
    }

    fn already_synced(&self, trigger: &SyncTrigger) -> bool {
        let SyncTrigger::RemoteChanged { version } = trigger else {
            return false;
        };
        self.state
            .as_ref()
            .and_then(|state| state.base.as_ref())
            .is_some_and(|base| base.server_version >= *version)
    }

    fn fence_holds(&self, generation: u64) -> bool {
        self.state_generation == generation
            && !self.erase_in_flight
            && self.membership_changes_in_flight == 0
    }

    fn cycle_may_proceed(&self, generation: u64, account_id: u32, cx: &App) -> bool {
        self.fence_holds(generation)
            && syncing_account(self.server.as_ref(), cx) == Some(account_id)
    }

    async fn finish_membership_change(
        engine: &WeakEntity<Self>,
        cx: &mut AsyncApp,
        account_id: u32,
        new_group_id: Option<String>,
    ) -> Result<()> {
        let (fs, server, state_file_path, state_write_lock) =
            engine.read_with(cx, |engine, _| {
                (
                    engine.fs.clone(),
                    engine.server.clone(),
                    engine.state_file_path.clone(),
                    engine.state_write_lock.clone(),
                )
            })?;
        let result = async {
            let Some(new_group_id) = new_group_id else {
                return Ok(());
            };
            let _state_write_guard = state_write_lock.lock().await;
            let Some(state) = update_state(engine, cx, fs.as_ref(), &state_file_path, |state| {
                if server.account_id() != Some(account_id) || state.user_id != Some(account_id) {
                    return false;
                }
                state.group_id = Some(new_group_id.clone());
                state.base = None;
                true
            })
            .await?
            else {
                return Ok(());
            };
            engine.update(cx, |engine, _| {
                engine.state = Some(state);
                engine.pending_decision = None;
                engine.approved_first_sync = None;
            })
        }
        .await;
        engine.update(cx, |engine, cx| {
            engine.membership_changes_in_flight -= 1;
            cx.notify();
            engine.sync_now();
        })?;
        result
    }

    fn spawn_owned<T: Send + 'static>(
        &mut self,
        cx: &mut Context<Self>,
        operation: impl AsyncFnOnce(WeakEntity<Self>, &mut AsyncApp) -> Result<T> + 'static,
    ) -> Task<Result<T>> {
        let task_id = self.next_owned_task_id;
        self.next_owned_task_id += 1;
        let (result_tx, result_rx) = oneshot::channel();
        let task = cx.spawn(async move |engine, cx| {
            let result = operation(engine.clone(), cx).await;
            result_tx.send(result).ok();
            engine
                .update(cx, |engine, _| engine.owned_tasks.remove(&task_id))
                .ok();
        });
        self.owned_tasks.insert(task_id, task);
        cx.background_spawn(async move {
            result_rx
                .await
                .context("the settings sync operation was interrupted")?
        })
    }

    fn send_trigger(&mut self, trigger: SyncTrigger) {
        self.sync_tx.unbounded_send(trigger).ok();
    }

    fn record_cycle_result(&mut self, result: Result<CycleEnd>, cx: &mut Context<Self>) {
        match result {
            Ok(CycleEnd::Abandoned) => return,
            Ok(CycleEnd::Completed) => self.clear_failure(),
            Err(error) => {
                self.status.last_error = Some(format!("{error:#}"));
                self.cloud_unavailable = error.is::<SyncNotImplementedError>();
                let update_required = error.is::<UpdateRequired>();
                let migration_required = error.is::<MigrationRequired>();
                if update_required {
                    self.pending_decision = None;
                    if !self.update_required_notified {
                        cx.emit(SettingsSyncEvent::UpdateRequired);
                    }
                }
                if migration_required && !self.migration_required_notified {
                    cx.emit(SettingsSyncEvent::MigrationRequired);
                }
                self.update_required_notified = update_required;
                self.migration_required_notified = migration_required;
                let reported_elsewhere = self.cloud_unavailable
                    || update_required
                    || migration_required
                    || error.is::<InvalidLocalDocument>()
                    || error.downcast_ref::<ClientApiError>().is_some_and(|error| {
                        matches!(error, ClientApiError::ConnectionFailed { .. })
                    });
                if !self.failure_notified && !reported_elsewhere {
                    self.failure_notified = true;
                    cx.emit(SettingsSyncEvent::SyncFailed);
                }
            }
        }
        cx.notify();
    }

    fn see_text(&mut self, text: &str) -> bool {
        let is_new = self.last_seen_text.as_deref() != Some(text);
        if is_new {
            self.last_seen_text = Some(text.to_owned());
            self.failure_notified = false;
        }
        is_new
    }

    fn clear_failure(&mut self) {
        self.status.last_error = None;
        self.cloud_unavailable = false;
        self.failure_notified = false;
        self.update_required_notified = false;
        self.migration_required_notified = false;
    }

    async fn ensure_strategy(
        engine: &WeakEntity<Self>,
        cx: &mut AsyncApp,
    ) -> Result<Arc<dyn SyncStrategy>> {
        let (strategy, build_strategy) = engine.read_with(cx, |engine, _| {
            (engine.strategy.clone(), engine.document.build_strategy)
        })?;
        if let Some(strategy) = strategy {
            return Ok(strategy);
        }
        let strategy = cx.background_spawn(async move { build_strategy() }).await;
        engine.update(cx, |engine, _| {
            engine.strategy = Some(strategy.clone());
        })?;
        Ok(strategy)
    }

    async fn write_local_target(
        engine: &WeakEntity<Self>,
        cx: &mut AsyncApp,
        generation: u64,
        account_id: u32,
        group_id: String,
        build_target: impl 'static
        + Send
        + FnOnce(&dyn SyncStrategy, &PathMap, &ExclusionSet) -> Result<PathMap>,
    ) -> Result<()> {
        let strategy = Self::ensure_strategy(engine, cx).await?;
        let (fs, document_path) = engine.read_with(cx, |engine, _| {
            (engine.fs.clone(), engine.document.file_path.clone())
        })?;
        let text = fs
            .load(&document_path)
            .await
            .context("loading the settings file")?;
        let (text, new_text) = cx
            .background_spawn(async move {
                let local_doc = parse_local_document(&text)?;
                if let Some(problem) = invalid_exclusion_list(&local_doc)
                    .or_else(|| strategy.partial_exclusion(&local_doc))
                {
                    anyhow::bail!("{problem}, not changing the settings until it is fixed");
                }
                let local_full = strategy.flatten(&local_doc);
                let exclusions = exclusions_for(strategy.as_ref(), &local_doc);
                let target = build_target(strategy.as_ref(), &local_full, &exclusions)?;
                let new_text = strategy.apply(&text, &local_full, &target)?;
                anyhow::Ok((text, new_text))
            })
            .await?;
        if new_text != text {
            anyhow::ensure!(
                Self::write_document_if_unchanged(
                    engine,
                    cx,
                    document_path,
                    text,
                    new_text,
                    move |engine, _| {
                        engine.fence_holds(generation) && engine.in_group(account_id, &group_id)
                    }
                )
                .await?,
                "the settings file or the sync group changed while writing synced settings, try again"
            );
        }
        engine.update(cx, |engine, _| engine.sync_now())
    }

    async fn write_document_if_unchanged(
        engine: &WeakEntity<Self>,
        cx: &mut AsyncApp,
        document_path: PathBuf,
        expected_text: String,
        new_text: String,
        still_valid: impl 'static + FnOnce(&Self, &App) -> bool,
    ) -> Result<bool> {
        let (fs, state_file_path) = engine.read_with(cx, |engine, _| {
            (engine.fs.clone(), engine.state_file_path.clone())
        })?;
        let (result_tx, result_rx) = oneshot::channel();
        let engine = engine.clone();
        cx.update(|cx| {
            cx.global::<SettingsStore>()
                .enqueue_settings_file_job(move |mut cx| {
                    async move {
                        let result = async {
                            if !engine.read_with(&cx, |engine, cx| still_valid(engine, cx))? {
                                return Ok(false);
                            }
                            let written = fs
                                .atomic_write_if_unchanged(
                                    document_path,
                                    expected_text.clone(),
                                    new_text.clone(),
                                )
                                .await
                                .context("writing the settings file");
                            if written.as_ref().is_ok_and(|written| *written) {
                                engine.update(&mut cx, |engine, _| {
                                    engine.last_seen_text = Some(new_text);
                                })?;
                                write_pre_apply_backup(
                                    fs.as_ref(),
                                    &state_file_path,
                                    &expected_text,
                                )
                                .await;
                            }
                            written
                        }
                        .await;
                        result_tx.send(result).ok();
                        Ok(())
                    }
                    .boxed_local()
                })
        });
        result_rx
            .await
            .context("the settings file write was dropped")?
    }

    fn in_group(&self, account_id: u32, group_id: &str) -> bool {
        self.server.account_id() == Some(account_id)
            && self.state.as_ref().is_some_and(|state| {
                state.user_id == Some(account_id) && state.group_id.as_deref() == Some(group_id)
            })
    }

    async fn run_sync(engine: &WeakEntity<Self>, cx: &mut AsyncApp) -> Result<CycleEnd> {
        let (generation, enabled, paused, flag_enabled, account_id) =
            engine.read_with(cx, |engine, cx| {
                let generation = engine.state_generation;
                (
                    engine.fence_holds(generation).then_some(generation),
                    sync_enabled(cx),
                    engine.paused,
                    cx.has_flag::<SettingsSyncFeatureFlag>(),
                    syncing_account(engine.server.as_ref(), cx),
                )
            })?;
        let Some(generation) = generation else {
            return Ok(CycleEnd::Abandoned);
        };
        // TODO kb cloud: remove the feature flag gate at GA; until then
        // enabled-but-flag-off is a warn-once no-op.
        if !flag_enabled {
            if enabled {
                engine.update(cx, |engine, _| {
                    if !engine.flag_gate_notified {
                        engine.flag_gate_notified = true;
                        log::warn!(
                            "settings sync: enabled in settings, but the feature flag is off; \
                             not syncing"
                        );
                    }
                })?;
            }
            return Ok(CycleEnd::Completed);
        }
        if paused {
            return Ok(CycleEnd::Abandoned);
        }
        let Some(account_id) = account_id else {
            return Ok(CycleEnd::Completed);
        };
        match Self::run_cycle(engine, cx, generation, account_id).await {
            Err(error)
                if !engine.read_with(cx, |engine, cx| {
                    engine.cycle_may_proceed(generation, account_id, cx)
                })? =>
            {
                log::info!("settings sync: a cycle that may no longer proceed failed: {error:#}");
                Ok(CycleEnd::Abandoned)
            }
            result => result,
        }
    }

    async fn run_cycle(
        engine: &WeakEntity<Self>,
        cx: &mut AsyncApp,
        generation: u64,
        account_id: u32,
    ) -> Result<CycleEnd> {
        let (fs, server, state_file_path, document_kind, document_path) =
            engine.read_with(cx, |engine, _| {
                (
                    engine.fs.clone(),
                    engine.server.clone(),
                    engine.state_file_path.clone(),
                    engine.document.kind,
                    engine.document.file_path.clone(),
                )
            })?;
        let strategy = Self::ensure_strategy(engine, cx).await?;
        let schema_epoch = strategy.schema_epoch();

        let loaded_state = load_state_file(fs.as_ref(), &state_file_path).await?;
        let (memory_state, unstored_state) = engine.read_with(cx, |engine, _| {
            let unstored_state = engine
                .unstored_state
                .as_ref()
                .filter(|unstored| {
                    unstored.generation == generation && unstored.text_on_disk == loaded_state.text
                })
                .map(|unstored| (unstored.state.clone(), unstored.unanswered_push.clone()));
            (engine.state.clone(), unstored_state)
        })?;
        let stored_state = current_state(memory_state, loaded_state.state);
        let (mut state, unanswered_push) =
            unstored_state.unwrap_or_else(|| (stored_state.clone(), None));
        let cycle_state = CycleState {
            engine,
            fs: fs.as_ref(),
            state_file_path: &state_file_path,
            state_before_sync: stored_state,
            text_before_sync: loaded_state.text,
            generation,
            account_id,
        };
        if state.user_id != Some(account_id) {
            if state.user_id.is_some() {
                log::info!("settings sync: signed into another account, starting over");
            }
            state = SyncState {
                user_id: Some(account_id),
                ..SyncState::default()
            };
        }
        state.format_version = SYNC_STATE_FORMAT_VERSION;

        if !state.consented {
            return cycle_state.ask(cx, PendingDecision::Consent, state).await;
        }
        if state
            .base
            .as_ref()
            .is_some_and(|base| base.schema_epoch > schema_epoch)
        {
            return Err(anyhow::Error::new(UpdateRequired));
        }

        let local_text = fs.load(&document_path).await;
        engine.update(cx, |engine, _| match &local_text {
            Ok(local_text) => {
                engine.see_text(local_text);
            }
            Err(_) => engine.last_seen_text = None,
        })?;
        let local_text = local_text.context("reading the settings file")?;
        let local_doc = parse_local_document(&local_text).context(InvalidLocalDocument)?;
        let enabled_in_file = local_doc
            .get(SETTINGS_SYNC_KEY)
            .and_then(|settings_sync| settings_sync.get(SETTINGS_SYNC_ENABLED_KEY))
            == Some(&Value::Bool(true));
        if !enabled_in_file {
            return Ok(CycleEnd::Abandoned);
        }
        let migration_required = cx
            .background_spawn({
                let strategy = strategy.clone();
                let local_text = local_text.clone();
                async move { strategy.migrate(&local_text) }
            })
            .await
            .context("checking the settings file for deprecated settings")?
            .is_some();
        if migration_required {
            return Err(anyhow::Error::new(MigrationRequired));
        }
        if let Some(problem) =
            invalid_exclusion_list(&local_doc).or_else(|| strategy.partial_exclusion(&local_doc))
        {
            anyhow::bail!("{problem}, not syncing until it is fixed");
        }
        let local_full = Arc::new(strategy.flatten(&local_doc));

        let mut attempts = 0;
        let outcome = loop {
            let GetSyncedSettingsResponse {
                group_id,
                synced_settings: remote,
            } = server
                .fetch(account_id, document_kind)
                .await
                .context("fetching synced settings")?;
            if let Some(UnansweredPush { doc, base }) = &unanswered_push
                && state.group_id == group_id
                && remote.as_ref().is_some_and(|remote| remote.doc == *doc)
            {
                log::info!("settings sync: the cloud holds a push that got no answer");
                state.base = Some(base.clone());
                engine.update(cx, |engine, _| {
                    engine.unstored_state = Some(cycle_state.unstored(state.clone(), None));
                })?;
            }
            if !cycle_state.may_proceed(cx)? {
                return Ok(CycleEnd::Abandoned);
            }
            let cloud_copy_lost = match (&state.group_id, &group_id) {
                (Some(known_group_id), Some(group_id)) if known_group_id != group_id => true,
                _ => state.base.is_some() && (group_id.is_none() || remote.is_none()),
            };
            state.group_id.clone_from(&group_id);
            if cloud_copy_lost {
                log::warn!(
                    "settings sync: this device left its sync group or the cloud copy was erased, asking before syncing again"
                );
                state.base = None;
                state.consented = false;
                return cycle_state.ask(cx, PendingDecision::Consent, state).await;
            }
            let Some(group_id) = group_id else {
                let hosts = server
                    .list_hosts(account_id)
                    .await
                    .context("listing settings sync devices")?;
                return cycle_state
                    .ask(cx, PendingDecision::JoinGroup { account_id, hosts }, state)
                    .await;
            };

            let remote = match remote {
                Some(remote) if remote.schema_epoch > schema_epoch => {
                    cycle_state.store(cx, state).await?;
                    return Err(anyhow::Error::new(UpdateRequired));
                }
                Some(remote) => Some(migrate_remote(&strategy, remote, cx).await?),
                None => None,
            };
            if let Some(remote) = &remote {
                anyhow::ensure!(
                    remote.doc.is_object(),
                    "the cloud copy of the settings is not a settings document, not syncing"
                );
                if let Some(problem) = invalid_exclusion_list(&remote.doc) {
                    anyhow::bail!(
                        "the cloud copy of the settings is not valid, erase it to sync again: {problem}"
                    );
                }
            }

            let remote_full = remote
                .as_ref()
                .map(|remote| strategy.flatten(&remote.doc))
                .unwrap_or_default();
            let base_full =
                match &state.base {
                    Some(base) if base.schema_epoch < schema_epoch => Some(strategy.flatten(
                        &migrate_doc_in_background(&strategy, base.doc.clone(), cx).await?,
                    )),
                    Some(base) => Some(strategy.flatten(&base.doc)),
                    None => None,
                };
            let mut missed_exclusions = ExclusionSet::default();
            if let (Some(base), Some(remote)) = (&state.base, &remote)
                && let missed_versions = remote.version.saturating_sub(base.server_version)
                && missed_versions > 1
                && lacks_part(&base.doc, Some(&remote.doc))
            {
                let (history_group_id, newest_listed_version, listed_exclusions) = cx
                    .background_spawn({
                        let server = server.clone();
                        async move {
                            let history = server
                                .list_history(
                                    account_id,
                                    document_kind,
                                    u32::try_from(missed_versions).unwrap_or(u32::MAX),
                                )
                                .await?;
                            let mut listed_exclusions = ExclusionSet::default();
                            for revision in &history.revisions {
                                listed_exclusions.extend_from_doc(&revision.doc);
                            }
                            anyhow::Ok((
                                history.group_id,
                                history.revisions.first().map(|revision| revision.version),
                                listed_exclusions,
                            ))
                        }
                    })
                    .await
                    .context("listing the synced versions that this device missed")?;
                if history_group_id.as_ref() != Some(&group_id)
                    || newest_listed_version != Some(remote.version)
                {
                    log::info!(
                        "settings sync: the cloud copy changed before its missed versions were listed, fetching again"
                    );
                    wait_before_next_attempt(&mut attempts, cx).await?;
                    continue;
                }
                missed_exclusions = listed_exclusions;
            }
            let (remote_full, views) = cx
                .background_spawn({
                    let strategy = strategy.clone();
                    let local_full = local_full.clone();
                    async move {
                        let views = cycle_views(
                            strategy.as_ref(),
                            base_full.as_ref(),
                            &local_full,
                            &remote_full,
                            &missed_exclusions,
                        );
                        (remote_full, views)
                    }
                })
                .await;
            let CycleViews {
                exclusions,
                local: local_view,
                remote: remote_paths,
                base: base_paths,
            } = views;

            let needs_first_sync_choice = match &remote {
                Some(_) => local_view != remote_paths,
                None => !local_view.is_empty(),
            };
            let merge = match (&base_paths, &remote) {
                (Some(base_paths), _) => merge_three_way(base_paths, &local_view, &remote_paths),
                (None, remote) if needs_first_sync_choice => {
                    let preview = FirstSyncPreview {
                        account_id,
                        group_id: group_id.clone(),
                        remote_version: remote.as_ref().map(|remote| remote.version),
                        local: local_view.clone(),
                        remote: remote_paths.clone(),
                    };
                    let choice = engine.update(cx, |engine, _| {
                        let approved = engine.approved_first_sync.as_ref()?;
                        (approved.preview == preview).then_some(approved.choice)
                    })?;
                    let Some(choice) = choice else {
                        engine.update(cx, |engine, _| engine.approved_first_sync = None)?;
                        return cycle_state
                            .ask(cx, PendingDecision::FirstSync(preview), state)
                            .await;
                    };
                    preview.merge(choice)
                }
                (None, _) => merge_three_way(&PathMap::new(), &local_view, &remote_paths),
            };
            set_pending_decision(engine, None, cx)?;

            if let Some(current_remote) = &remote
                && remote_full == merge.merged
            {
                break CycleOutcome {
                    group_id,
                    new_base: base_from_remote(current_remote),
                    pushed: false,
                    remote,
                    local_view,
                    merged: merge.merged,
                    conflicts: merge.conflicts,
                    exclusions,
                };
            }

            let pointers = exclusions.pointers();
            anyhow::ensure!(
                pointers.len() <= MAX_EXCLUSIONS,
                "the settings exclude {} paths from the sync, the built-in ones included, and the cloud accepts {MAX_EXCLUSIONS}; not uploading until some are removed",
                pointers.len()
            );
            if !cycle_state
                .inputs_unchanged(cx, &document_path, &local_text)
                .await?
            {
                log::info!("settings sync: inputs changed mid-cycle, skipping the push");
                cycle_state.reschedule(cx)?;
                return Ok(CycleEnd::Abandoned);
            }
            let doc = strategy.unflatten(&merge.merged);
            let push_result = match server
                .push(
                    account_id,
                    UpdateSyncedSettingsBody {
                        kind: document_kind.to_string(),
                        base_version: remote.as_ref().map(|remote| remote.version),
                        schema_epoch,
                        doc: doc.clone(),
                        expected_group_id: group_id.clone(),
                        exclusions: pointers,
                    },
                )
                .await
            {
                Ok(push_result) => push_result,
                Err(error) => {
                    if let (Some(base_paths), Some(remote)) = (&base_paths, &remote) {
                        let unanswered_push = UnansweredPush {
                            base: SyncBase {
                                server_version: remote.version + 1,
                                schema_epoch,
                                doc: strategy.unflatten(&base_after_push(
                                    base_paths,
                                    &local_view,
                                    &merge.merged,
                                )),
                            },
                            doc,
                        };
                        engine.update(cx, |engine, _| {
                            engine.unstored_state =
                                Some(cycle_state.unstored(state, Some(unanswered_push)));
                        })?;
                    }
                    return Err(error).context("pushing synced settings");
                }
            };

            match push_result {
                UpdateSyncedSettingsResult::Written(UpdateSyncedSettingsResponse { version }) => {
                    break CycleOutcome {
                        group_id,
                        remote,
                        local_view,
                        merged: merge.merged,
                        conflicts: merge.conflicts,
                        new_base: SyncBase {
                            server_version: version,
                            schema_epoch,
                            doc,
                        },
                        pushed: true,
                        exclusions,
                    };
                }
                UpdateSyncedSettingsResult::Conflict => {
                    wait_before_next_attempt(&mut attempts, cx).await?
                }
                UpdateSyncedSettingsResult::HostNotRegistered => {
                    log::info!("settings sync: this device left its sync group, restarting");
                    cycle_state.reschedule(cx)?;
                    return Ok(CycleEnd::Abandoned);
                }
                UpdateSyncedSettingsResult::Busy => {
                    log::info!(
                        "settings sync: another change of the account is in progress, rescheduling"
                    );
                    cx.background_executor().timer(push_retry_jitter()).await;
                    cycle_state.reschedule(cx)?;
                    return Ok(CycleEnd::Abandoned);
                }
            }
        };

        let CycleOutcome {
            group_id,
            remote,
            local_view,
            merged,
            conflicts,
            new_base,
            pushed,
            exclusions,
        } = outcome;

        let conflicts = conflicts
            .into_iter()
            .filter(|path| local_view.get(path) != merged.get(path))
            .collect::<Vec<_>>();
        let mut host_labels = BTreeMap::new();
        if !conflicts.is_empty() {
            match server.list_hosts(account_id).await {
                Ok(hosts) => {
                    host_labels.extend(hosts.into_iter().map(|host| (host.system_id, host.label)))
                }
                Err(error) => {
                    log::warn!("settings sync: could not name the devices of a conflict: {error:#}")
                }
            }
            if let Some(this_system_id) = server.system_id() {
                host_labels.remove(&this_system_id);
            }
        }
        let conflicts = conflicts
            .into_iter()
            .map(|path| Conflict {
                local: local_view.get(&path).cloned(),
                local_unredacted: local_full.get(&path).cloned(),
                remote: value_under(&merged, &path),
                changed_by: remote
                    .as_ref()
                    .and_then(|remote| host_labels.get(conflict_author(remote, &path)).cloned()),
                path,
            })
            .collect::<Vec<_>>();

        let (synced_view, new_text) = cx
            .background_spawn({
                let strategy = strategy.clone();
                let local_text = local_text.clone();
                let merged = merged.clone();
                async move {
                    let target = exclusions.restore(&local_full, &merged);
                    let new_text = if target == *local_full {
                        Ok(local_text)
                    } else {
                        strategy.apply(&local_text, &local_full, &target)
                    };
                    (exclusions.local_view(&target, merged.keys()), new_text)
                }
            })
            .await;
        let inputs_unchanged = cycle_state
            .inputs_unchanged(cx, &document_path, &local_text)
            .await?;
        let mut applied_view = None;
        let mut write_error = None;
        let mut paused = false;
        match new_text {
            Ok(new_text) if inputs_unchanged && new_text == local_text => {
                applied_view = Some(synced_view)
            }
            Ok(new_text) => {
                let written = if inputs_unchanged {
                    Self::write_document_if_unchanged(
                        engine,
                        cx,
                        document_path.clone(),
                        local_text,
                        new_text.clone(),
                        move |engine, cx| engine.cycle_may_proceed(generation, account_id, cx),
                    )
                    .await
                } else {
                    Ok(false)
                };
                match written {
                    Ok(true) => applied_view = Some(synced_view),
                    Ok(false)
                        if pushed
                            && fs
                                .load(&document_path)
                                .await
                                .is_ok_and(|text_on_disk| text_on_disk == new_text) =>
                    {
                        applied_view = Some(synced_view)
                    }
                    Ok(false) => {
                        log::info!(
                            "settings sync: settings file or sync state changed mid-cycle, rescheduling"
                        );
                        cycle_state.reschedule(cx)?;
                    }
                    Err(error) => write_error = Some(error),
                }
            }
            Err(error) if inputs_unchanged => {
                log::error!("settings sync: pausing, could not apply synced settings: {error:#}");
                engine.update(cx, |engine, cx| engine.pause(cx))?;
                paused = true;
            }
            Err(_) => {
                log::info!("settings sync: inputs changed mid-cycle, skipping the apply");
                cycle_state.reschedule(cx)?;
            }
        }

        let applied = applied_view.is_some();
        if let Some(synced_view) = applied_view {
            state.base = Some(if synced_view == merged {
                new_base
            } else {
                SyncBase {
                    schema_epoch,
                    doc: strategy.unflatten(&synced_view),
                    ..new_base
                }
            });
        } else if pushed {
            state.base = Some(SyncBase {
                schema_epoch,
                doc: strategy.unflatten(&local_view),
                ..new_base
            });
        }
        let stored = match (cycle_state.store(cx, state).await, write_error) {
            (Err(store_error), Some(write_error)) => {
                log::error!("settings sync: could not write synced settings: {write_error:#}");
                Err(store_error)
            }
            (Ok(_), Some(write_error)) => Err(write_error),
            (stored, None) => stored,
        };
        if !applied && !pushed {
            return if paused {
                stored
            } else {
                stored.map(|_| CycleEnd::Abandoned)
            };
        }
        engine.update(cx, |engine, cx| {
            if engine.state_generation != generation {
                return;
            }
            if applied {
                engine.approved_first_sync = None;
                engine
                    .status
                    .last_synced
                    .insert(account_id, SystemTime::now());
            }
            let mut retained = engine
                .recent_conflicts
                .take()
                .filter(|recent| recent.account_id == account_id && recent.group_id == group_id)
                .map(|recent| recent.conflicts)
                .unwrap_or_default();
            let conflict_paths = conflicts
                .iter()
                .map(|conflict| &conflict.path)
                .collect::<BTreeSet<_>>();
            retained.retain(|recent| {
                value_under(&merged, &recent.path) == recent.remote
                    && !conflict_paths.contains(&recent.path)
            });
            retained.extend(conflicts.iter().cloned());
            retained.sort_by(|left, right| left.path.cmp(&right.path));
            engine.recent_conflicts = (!retained.is_empty()).then(|| ConflictBatch {
                account_id,
                group_id,
                conflicts: retained,
            });
            if !conflicts.is_empty() {
                for conflict in &conflicts {
                    log::warn!(
                        "settings sync: conflict at {}, kept the remote side from {}",
                        conflict.path,
                        conflict.changed_by.as_deref().unwrap_or("another device")
                    );
                }
                cx.emit(SettingsSyncEvent::ConflictsResolved);
            }
            cx.notify();
        })?;

        stored
    }
}

pub(crate) async fn write_pre_apply_backup(
    fs: &dyn Fs,
    state_file_path: &Path,
    settings_text: &str,
) {
    let Some(parent) = state_file_path.parent() else {
        return;
    };
    if let Err(error) = fs.create_dir(parent).await {
        log::warn!("settings sync: failed to create the backup directory: {error:#}");
        return;
    }
    let rotation_lock = fs
        .lock_file(
            &parent.join(PRE_APPLY_BACKUP_LOCK_FILE),
            FileLockKind::Exclusive,
        )
        .await;
    if let Err(error) = &rotation_lock {
        log::warn!("settings sync: rotating the pre-apply backups without a lock: {error:#}");
    }
    let newest_backup = parent.join(pre_apply_backup_file_name(0));
    if fs
        .load(&newest_backup)
        .await
        .is_ok_and(|backup| backup == settings_text)
    {
        return;
    }
    for slot in (1..PRE_APPLY_BACKUP_SLOTS).rev() {
        let source = parent.join(pre_apply_backup_file_name(slot - 1));
        let target = parent.join(pre_apply_backup_file_name(slot));
        if fs.is_file(&source).await
            && let Err(error) = fs
                .rename(
                    &source,
                    &target,
                    RenameOptions {
                        overwrite: true,
                        ..RenameOptions::default()
                    },
                )
                .await
        {
            log::warn!("settings sync: failed to rotate a pre-apply backup: {error:#}");
        }
    }
    if let Err(error) = fs
        .atomic_write(newest_backup, settings_text.to_string())
        .await
    {
        log::warn!("settings sync: failed to write the pre-apply backup: {error:#}");
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the settings file cannot be synced until it parses")]
struct InvalidLocalDocument;

#[derive(Debug, thiserror::Error)]
#[error("settings.json uses deprecated settings, update it to the current format to sync")]
struct MigrationRequired;

#[derive(Debug, thiserror::Error)]
#[error("the synced settings were saved by a newer version of Zed, update Zed to sync")]
struct UpdateRequired;

#[derive(Debug, thiserror::Error)]
#[error(
    "other devices changed the synced settings during {MAX_PUSH_ATTEMPTS} attempts in a row, trying again later"
)]
struct RepeatedConflicts;

struct LoadedState {
    state: Option<SyncState>,
    text: Option<String>,
}

#[derive(PartialEq)]
enum SyncTrigger {
    Debounced,
    Immediate,
    RemoteChanged { version: u64 },
}

#[derive(PartialEq)]
enum CycleEnd {
    Completed,
    Abandoned,
}

struct CycleState<'a> {
    engine: &'a WeakEntity<SettingsSyncEngine>,
    fs: &'a dyn Fs,
    state_file_path: &'a Path,
    state_before_sync: SyncState,
    text_before_sync: Option<String>,
    generation: u64,
    account_id: u32,
}

impl CycleState<'_> {
    fn may_proceed(&self, cx: &AsyncApp) -> Result<bool> {
        self.engine.read_with(cx, |engine, cx| {
            engine.cycle_may_proceed(self.generation, self.account_id, cx)
        })
    }

    async fn inputs_unchanged(
        &self,
        cx: &AsyncApp,
        document_path: &Path,
        local_text: &str,
    ) -> Result<bool> {
        let settings_unchanged = self
            .fs
            .load(document_path)
            .await
            .is_ok_and(|text_on_disk| text_on_disk == local_text);
        let state_unchanged = read_state_text(self.fs, self.state_file_path)
            .await
            .is_ok_and(|text_on_disk| text_on_disk == self.text_before_sync);
        Ok(settings_unchanged && state_unchanged && self.may_proceed(cx)?)
    }

    fn reschedule(&self, cx: &mut AsyncApp) -> Result<()> {
        self.engine.update(cx, |engine, _| engine.schedule_sync())
    }

    async fn ask(
        &self,
        cx: &mut AsyncApp,
        decision: PendingDecision,
        state: SyncState,
    ) -> Result<CycleEnd> {
        if self.store(cx, state).await? == CycleEnd::Abandoned || !self.may_proceed(cx)? {
            return Ok(CycleEnd::Abandoned);
        }
        set_pending_decision(self.engine, Some(decision), cx)?;
        Ok(CycleEnd::Completed)
    }

    async fn store(&self, cx: &mut AsyncApp, state: SyncState) -> Result<CycleEnd> {
        let state_write_lock = self
            .engine
            .read_with(cx, |engine, _| engine.state_write_lock.clone())?;
        let _state_write_guard = state_write_lock.lock().await;
        let stored = if state == self.state_before_sync {
            read_state_text(self.fs, self.state_file_path)
                .await
                .map(|text_on_disk| text_on_disk == self.text_before_sync)
        } else {
            persist_state(
                self.fs,
                self.state_file_path,
                self.text_before_sync.as_deref(),
                &state,
            )
            .await
        };
        match stored {
            Ok(true) => {}
            Ok(false) => {
                log::info!(
                    "settings sync: another Zed process changed the sync state mid-cycle, rescheduling"
                );
                self.reschedule(cx)?;
                return Ok(CycleEnd::Abandoned);
            }
            Err(error) => {
                self.engine.update(cx, |engine, _| {
                    engine.unstored_state = Some(self.unstored(state, None));
                })?;
                return Err(error).context("persisting sync state");
            }
        }
        self.engine.update(cx, |engine, _| {
            engine.state = Some(state);
            engine.unstored_state = None;
        })?;
        Ok(CycleEnd::Completed)
    }

    fn unstored(&self, state: SyncState, unanswered_push: Option<UnansweredPush>) -> UnstoredState {
        UnstoredState {
            generation: self.generation,
            text_on_disk: self.text_before_sync.clone(),
            state,
            unanswered_push,
        }
    }
}

struct ApprovedFirstSync {
    preview: FirstSyncPreview,
    choice: FirstSyncChoice,
}

struct UnstoredState {
    generation: u64,
    text_on_disk: Option<String>,
    state: SyncState,
    unanswered_push: Option<UnansweredPush>,
}

#[derive(Clone)]
struct UnansweredPush {
    doc: Value,
    base: SyncBase,
}

struct CycleOutcome {
    group_id: String,
    remote: Option<SyncedSettings>,
    local_view: PathMap,
    merged: PathMap,
    conflicts: Vec<SyncPath>,
    new_base: SyncBase,
    pushed: bool,
    exclusions: ExclusionSet,
}

struct CycleViews {
    exclusions: ExclusionSet,
    local: PathMap,
    remote: PathMap,
    base: Option<PathMap>,
}

async fn read_state_text(fs: &dyn Fs, state_file_path: &Path) -> Result<Option<String>> {
    match fs.load_bytes(state_file_path).await {
        Ok(bytes) => Ok(String::from_utf8(bytes).ok()),
        Err(error) => {
            let missing = error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::NotFound);
            if missing {
                Ok(Some(String::new()))
            } else {
                Err(error).context("reading the settings sync state file")
            }
        }
    }
}

async fn load_state_file(fs: &dyn Fs, state_file_path: &Path) -> Result<LoadedState> {
    let text = read_state_text(fs, state_file_path).await?;
    let state = match text.as_deref() {
        None => {
            log::warn!("settings sync: the state file is not valid UTF-8, starting fresh");
            None
        }
        Some("") => Some(SyncState::default()),
        Some(text) => match serde_json::from_str::<SyncState>(text) {
            Ok(state) if state.format_version <= SYNC_STATE_FORMAT_VERSION => Some(state),
            Ok(state) => {
                log::warn!(
                    "settings sync: state file has a newer format ({}), not syncing",
                    state.format_version
                );
                return Err(anyhow::Error::new(UpdateRequired));
            }
            Err(error) => {
                log::warn!("settings sync: failed to parse state file, starting fresh: {error:#}");
                None
            }
        },
    };
    Ok(LoadedState { state, text })
}

fn current_state(memory: Option<SyncState>, disk: Option<SyncState>) -> SyncState {
    disk.or(memory).unwrap_or_default()
}

async fn update_state(
    engine: &WeakEntity<SettingsSyncEngine>,
    cx: &mut AsyncApp,
    fs: &dyn Fs,
    state_file_path: &Path,
    mut update: impl FnMut(&mut SyncState) -> bool,
) -> Result<Option<SyncState>> {
    for _ in 0..MAX_STATE_WRITE_ATTEMPTS {
        let loaded_state = load_state_file(fs, state_file_path).await?;
        let memory_state = engine.read_with(cx, |engine, _| engine.state.clone())?;
        let mut state = current_state(memory_state, loaded_state.state);
        if !update(&mut state) {
            return Ok(None);
        }
        if persist_state(fs, state_file_path, loaded_state.text.as_deref(), &state).await? {
            return Ok(Some(state));
        }
    }
    anyhow::bail!("another Zed process kept changing the settings sync state, try again")
}

fn base_after_push(base: &PathMap, local_view: &PathMap, uploaded: &PathMap) -> PathMap {
    let mut rebased = base.clone();
    rebased.retain(|path, _| local_view.contains_key(path) || uploaded.contains_key(path));
    rebased.extend(
        uploaded
            .iter()
            .filter(|(path, value)| local_view.get(*path) == Some(*value))
            .map(|(path, value)| (path.clone(), value.clone())),
    );
    rebased
}

fn base_from_remote(remote: &SyncedSettings) -> SyncBase {
    SyncBase {
        server_version: remote.version,
        schema_epoch: remote.schema_epoch,
        doc: remote.doc.clone(),
    }
}

async fn migrate_doc_in_background(
    strategy: &Arc<dyn SyncStrategy>,
    doc: Value,
    cx: &AsyncApp,
) -> Result<Value> {
    let strategy = strategy.clone();
    cx.background_spawn(async move { strategy.migrate_doc(&doc) })
        .await
        .context("migrating a synced settings document")
}

async fn migrate_remote(
    strategy: &Arc<dyn SyncStrategy>,
    mut remote: SyncedSettings,
    cx: &AsyncApp,
) -> Result<SyncedSettings> {
    if remote.schema_epoch < strategy.schema_epoch() {
        let migrated_doc = migrate_doc_in_background(strategy, remote.doc.clone(), cx).await?;
        if migrated_doc != remote.doc {
            remote.doc = migrated_doc;
            remote.schema_epoch = strategy.schema_epoch();
        }
    }
    Ok(remote)
}

async fn wait_before_next_attempt(attempts: &mut usize, cx: &AsyncApp) -> Result<()> {
    *attempts += 1;
    if *attempts >= MAX_PUSH_ATTEMPTS {
        return Err(anyhow::Error::new(RepeatedConflicts));
    }
    cx.background_executor()
        .timer(PUSH_RETRY_BACKOFF * *attempts as u32 + push_retry_jitter())
        .await;
    Ok(())
}

fn push_retry_jitter() -> Duration {
    Duration::from_millis(rand::rng().random_range(0..=PUSH_RETRY_MAX_JITTER_MILLIS))
}

fn is_transient_failure(error: &anyhow::Error) -> bool {
    match error.downcast_ref::<ClientApiError>() {
        Some(ClientApiError::ConnectionFailed { .. } | ClientApiError::InvalidResponse(_)) => true,
        Some(ClientApiError::ServerError { status, .. }) => {
            status.is_server_error()
                || *status == StatusCode::TOO_MANY_REQUESTS
                || *status == StatusCode::REQUEST_TIMEOUT
        }
        _ => error.is::<RepeatedConflicts>(),
    }
}

fn conflict_author<'a>(remote: &'a SyncedSettings, path: &SyncPath) -> &'a str {
    let pointer = path.to_string();
    let descendant_prefix = format!("{pointer}/");
    let descendants = remote
        .provenance
        .range::<str, _>((
            Bound::Included(descendant_prefix.as_str()),
            Bound::Unbounded,
        ))
        .take_while(|(provenance_path, _)| provenance_path.starts_with(&descendant_prefix))
        .map(|(_, provenance)| provenance);
    let newest_at_or_below = remote
        .provenance
        .get(&pointer)
        .into_iter()
        .chain(descendants)
        .max_by_key(|provenance| provenance.version);
    let nearest_ancestor = || {
        let mut ancestor = pointer.as_str();
        while let Some((parent, _)) = ancestor.rsplit_once('/') {
            if let Some(provenance) = remote.provenance.get(parent) {
                return Some(provenance);
            }
            ancestor = parent;
        }
        None
    };
    newest_at_or_below
        .or_else(nearest_ancestor)
        .map_or(&remote.updated_by_system_id, |provenance| {
            &provenance.system_id
        })
}

fn parse_local_document(text: &str) -> Result<Value> {
    let doc = parse_json_with_comments::<Value>(text).context("settings file failed to parse")?;
    anyhow::ensure!(doc.is_object(), "settings file root is not an object");
    Ok(doc)
}

fn syncing_account(server: &dyn SettingsSyncServer, cx: &App) -> Option<u32> {
    let device_syncs =
        sync_enabled(cx) && cx.has_flag::<SettingsSyncFeatureFlag>() && server.is_ready();
    server.account_id().filter(|_| device_syncs)
}

fn exclusions_for(strategy: &dyn SyncStrategy, doc: &Value) -> ExclusionSet {
    let mut exclusions = strategy.built_in_exclusions();
    exclusions.extend_from_doc(doc);
    exclusions
}

fn cycle_views(
    strategy: &dyn SyncStrategy,
    base: Option<&PathMap>,
    local: &PathMap,
    remote: &PathMap,
    missed_exclusions: &ExclusionSet,
) -> CycleViews {
    let mut exclusions = strategy.built_in_exclusions();
    if let Some(exclusion_list) = merged_exclusion_list(base, local, remote) {
        exclusions.extend_from_list(&exclusion_list);
    }
    let stripped = |paths: &PathMap| {
        let mut paths = paths.clone();
        exclusions.strip_remote(&mut paths);
        paths
    };
    let remote = stripped(remote);
    let base = base.map(|base| {
        stripped(base)
            .into_iter()
            .filter_map(|(path, value)| {
                let remote_value = remote.get(&path);
                let value = if missed_exclusions.strips_to(&path, &value, remote_value) {
                    remote_value?.clone()
                } else {
                    value
                };
                Some((path, value))
            })
            .collect::<PathMap>()
    });
    let synced_paths = remote
        .keys()
        .filter(|path| base.as_ref().is_none_or(|base| base.contains_key(*path)));
    CycleViews {
        local: exclusions.local_view(local, synced_paths),
        remote,
        base,
        exclusions,
    }
}

fn lacks_part(value: &Value, other: Option<&Value>) -> bool {
    match (value, other) {
        (_, None) => true,
        (Value::Object(object), Some(Value::Object(other))) => object
            .iter()
            .any(|(key, child)| lacks_part(child, other.get(key))),
        _ => false,
    }
}

fn first_sync_merge(local: &PathMap, remote: &PathMap, choice: FirstSyncChoice) -> ThreeWayMerge {
    let replaced_with = match choice {
        FirstSyncChoice::ReplaceRemote => local,
        FirstSyncChoice::ReplaceLocal => remote,
        FirstSyncChoice::Merge => return merge_three_way(&PathMap::new(), local, remote),
    };
    let mut merged = replaced_with.clone();
    union_exclusion_list(&mut merged, local, remote);
    ThreeWayMerge {
        merged,
        conflicts: Vec::new(),
    }
}

fn set_pending_decision(
    engine: &WeakEntity<SettingsSyncEngine>,
    decision: Option<PendingDecision>,
    cx: &mut AsyncApp,
) -> Result<()> {
    engine.update(cx, |engine, cx| {
        if engine.pending_decision != decision {
            let announce = decision.as_ref().is_some_and(|decision| {
                engine
                    .pending_decision
                    .as_ref()
                    .is_none_or(|pending| !same_decision_context(pending, decision))
            });
            engine.pending_decision = decision;
            if announce {
                cx.emit(SettingsSyncEvent::DecisionRequired);
            }
            cx.notify();
        }
    })
}

fn same_decision_context(left: &PendingDecision, right: &PendingDecision) -> bool {
    match (left, right) {
        (PendingDecision::Consent, PendingDecision::Consent) => true,
        (
            PendingDecision::JoinGroup {
                account_id: left, ..
            },
            PendingDecision::JoinGroup {
                account_id: right, ..
            },
        ) => left == right,
        (PendingDecision::FirstSync(left), PendingDecision::FirstSync(right)) => {
            left.account_id == right.account_id && left.group_id == right.group_id
        }
        _ => false,
    }
}

fn pre_apply_backup_file_name(slot: usize) -> String {
    if slot == 0 {
        "settings_pre_apply_backup.json".to_string()
    } else {
        format!("settings_pre_apply_backup.{slot}.json")
    }
}

async fn persist_state(
    fs: &dyn Fs,
    state_file_path: &Path,
    expected_text: Option<&str>,
    state: &SyncState,
) -> Result<bool> {
    if let Some(parent) = state_file_path.parent() {
        fs.create_dir(parent).await?;
    }
    let text = serde_json::to_string_pretty(state)?;
    match expected_text {
        Some(expected_text) => {
            fs.atomic_write_if_unchanged(
                state_file_path.to_path_buf(),
                expected_text.to_string(),
                text,
            )
            .await
        }
        None => {
            fs.atomic_write(state_file_path.to_path_buf(), text).await?;
            Ok(true)
        }
    }
}
