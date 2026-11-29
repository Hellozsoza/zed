mod classifier;
mod engine;
mod merge;
mod server;
mod strategy;
mod sync_path;

#[cfg(test)]
mod settings_sync_tests;

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use client::Client;
use cloud_api_client::websocket_protocol::MessageToClient;
use fs::Fs;
use futures::StreamExt as _;
use gpui::{App, AppContext as _, Entity, Global, Task};
use settings::SettingsStore;

pub use engine::{
    Conflict, FirstSyncChoice, PendingDecision, SettingsSyncEngine, SettingsSyncEvent,
    SyncActivity, SyncedSettingsHistory, SyncedSettingsHosts,
};
use merge::{BUILT_IN_EXCLUSIONS, ExclusionPattern, ExclusionSet};
pub use merge::{PathMap, SyncOp};
use server::SettingsSyncServer;
#[cfg(any(test, feature = "test-support"))]
pub use server::{FakeSettingsSyncBackend, FakeSettingsSyncServer};
pub use strategy::ensure_migration_keeps_exclusions;

const MIGRATION_SCHEMA_EPOCH_BUMPS: u64 = 39;
const NON_MIGRATION_SCHEMA_EPOCH_BUMPS: u64 = 8;
const MAX_HOST_LABEL_CHARS: usize = 128;

pub fn init(client: &Arc<Client>, fs: Arc<dyn Fs>, cx: &mut App) {
    let server = Arc::new(server::CloudSettingsSyncServer::new(client.clone()));
    let engine = new_engine(
        server,
        fs,
        paths::settings_sync_dir().join("state.json"),
        cx,
    );

    client.add_message_to_client_handler({
        let engine = engine.downgrade();
        move |message, cx| match message {
            MessageToClient::SyncedSettingsChanged {
                group_id,
                kind,
                version,
            } => {
                engine
                    .update(cx, |engine, _| {
                        engine.handle_remote_changed(group_id, kind, *version)
                    })
                    .ok();
            }
            MessageToClient::SyncedSettingsInvalidated => {
                engine
                    .update(cx, |engine, cx| engine.handle_remote_invalidated(cx))
                    .ok();
            }
            MessageToClient::UserUpdated
            | MessageToClient::NotificationsUpdated
            | MessageToClient::SettingsUpdated => {}
        }
    });

    let mut cloud_connection_id = client.cloud_connection_id();
    let connection_task = cx.spawn({
        let engine = engine.downgrade();
        async move |cx| {
            while let Some(connection_id) = cloud_connection_id.next().await {
                if connection_id > 0
                    && engine
                        .update(cx, |engine, _| engine.schedule_sync())
                        .is_err()
                {
                    break;
                }
            }
        }
    });

    let mut status = client.status();
    let status_task = cx.spawn({
        let engine = engine.downgrade();
        async move |cx| {
            while status.next().await.is_some() {
                if engine
                    .update(cx, |engine, cx| engine.handle_inputs_changed(cx))
                    .is_err()
                {
                    break;
                }
            }
        }
    });

    cx.set_global(GlobalSettingsSyncEngine {
        engine,
        _client_tasks: Vec::from([connection_task, status_task]),
    });
}

#[cfg(any(test, feature = "test-support"))]
pub fn init_test(
    server: Arc<FakeSettingsSyncServer>,
    fs: Arc<dyn Fs>,
    state_file_path: PathBuf,
    cx: &mut App,
) -> Entity<SettingsSyncEngine> {
    let engine = new_engine(server, fs, state_file_path, cx);
    cx.set_global(GlobalSettingsSyncEngine {
        engine: engine.clone(),
        _client_tasks: Vec::new(),
    });
    engine
}

pub fn engine(cx: &App) -> Option<Entity<SettingsSyncEngine>> {
    cx.try_global::<GlobalSettingsSyncEngine>()
        .map(|global| global.engine.clone())
}

pub fn default_host_label() -> String {
    host_label(sysinfo::System::host_name())
}

pub fn set_sync_enabled(enabled: bool, fs: Arc<dyn Fs>, cx: &mut App) -> Task<Result<()>> {
    let written = settings::update_settings_file_with_completion(fs, cx, move |content, _| {
        content.settings_sync.get_or_insert_default().enabled = Some(enabled);
    });
    cx.spawn(async move |cx| {
        let written = written
            .await
            .context("the settings file write was dropped")?;
        if cx.update(|cx| sync_switch(cx)) == Some(enabled) {
            return Ok(());
        }
        written.context("writing settings_sync.enabled to the settings file")?;
        anyhow::bail!("settings.json still holds another value of settings_sync.enabled")
    })
}

pub fn effective_exclusions(cx: &App) -> Vec<String> {
    let mut exclusions = ExclusionSet::default();
    for exclusion in BUILT_IN_EXCLUSIONS {
        exclusions.insert(ExclusionPattern::from_segments(exclusion.iter().copied()));
    }
    let user_exclusions = cx
        .global::<SettingsStore>()
        .raw_user_settings()
        .and_then(|settings| settings.content.settings_sync.as_ref()?.exclude.as_ref());
    exclusions.extend_from_pointers(user_exclusions.into_iter().flatten().map(String::as_str));
    exclusions.pointers()
}

pub(crate) fn settings_schema_epoch() -> u64 {
    MIGRATION_SCHEMA_EPOCH_BUMPS + NON_MIGRATION_SCHEMA_EPOCH_BUMPS
}

pub(crate) fn sync_enabled(cx: &App) -> bool {
    sync_switch(cx).unwrap_or(false)
}

struct GlobalSettingsSyncEngine {
    engine: Entity<SettingsSyncEngine>,
    _client_tasks: Vec<Task<()>>,
}

impl Global for GlobalSettingsSyncEngine {}

fn new_engine(
    server: Arc<dyn SettingsSyncServer>,
    fs: Arc<dyn Fs>,
    state_file_path: PathBuf,
    cx: &mut App,
) -> Entity<SettingsSyncEngine> {
    cx.new(|cx| {
        SettingsSyncEngine::new(
            server,
            fs,
            engine::SyncedDocument::user_settings(),
            state_file_path,
            cx,
        )
    })
}

fn sync_switch(cx: &App) -> Option<bool> {
    let settings = cx.global::<SettingsStore>().raw_user_settings()?;
    let settings_sync = settings.content.settings_sync.as_ref();
    let enabled = settings_sync.and_then(|settings_sync| settings_sync.enabled);
    Some(enabled.unwrap_or(false))
}

fn host_label(host_name: Option<String>) -> String {
    host_name
        .map(|name| {
            name.replace(char::is_control, "")
                .trim()
                .chars()
                .take(MAX_HOST_LABEL_CHARS)
                .collect::<String>()
        })
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "Unnamed device".to_string())
}
