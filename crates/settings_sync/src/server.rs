use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use client::Client;
use cloud_api_client::{
    ClientApiError, GetSyncedSettingsResponse, JoinSyncedSettingsGroupBody,
    ListSyncedSettingsHistoryResponse, SyncedSettingsErasureScope, SyncedSettingsHost,
    UpdateSyncedSettingsBody, UpdateSyncedSettingsHostBody, UpdateSyncedSettingsResult,
};
use http_client::StatusCode;
use serde::Deserialize;

#[cfg(test)]
pub use fake::{FAKE_ACCOUNT_ID, FakeRequest};
#[cfg(any(test, feature = "test-support"))]
pub use fake::{FakeSettingsSyncBackend, FakeSettingsSyncServer};

#[derive(Debug, thiserror::Error)]
#[error("Zed Cloud does not serve settings sync for this account")]
pub struct SyncNotImplementedError;

#[async_trait]
pub trait SettingsSyncServer: Send + Sync {
    fn account_id(&self) -> Option<u32>;
    fn system_id(&self) -> Option<String>;
    async fn fetch(&self, account_id: u32, kind: &str) -> Result<GetSyncedSettingsResponse>;
    async fn push(
        &self,
        account_id: u32,
        body: UpdateSyncedSettingsBody,
    ) -> Result<UpdateSyncedSettingsResult>;
    async fn list_hosts(&self, account_id: u32) -> Result<Vec<SyncedSettingsHost>>;
    async fn join_group(
        &self,
        account_id: u32,
        body: JoinSyncedSettingsGroupBody,
    ) -> Result<SyncedSettingsHost>;
    async fn update_host(
        &self,
        account_id: u32,
        host_system_id: &str,
        body: UpdateSyncedSettingsHostBody,
    ) -> Result<SyncedSettingsHost>;
    async fn delete_host(&self, account_id: u32, host_system_id: &str) -> Result<()>;
    async fn list_history(
        &self,
        account_id: u32,
        kind: &str,
        limit: u32,
    ) -> Result<ListSyncedSettingsHistoryResponse>;
    async fn erase(
        &self,
        account_id: u32,
        scope: SyncedSettingsErasureScope,
        expected_group_id: Option<String>,
    ) -> Result<()>;

    fn is_ready(&self) -> bool {
        self.account_id().is_some() && self.system_id().is_some()
    }
}

pub struct CloudSettingsSyncServer {
    client: Arc<Client>,
}

impl CloudSettingsSyncServer {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SettingsSyncServer for CloudSettingsSyncServer {
    fn account_id(&self) -> Option<u32> {
        self.client.cloud_client().user_id()
    }

    fn system_id(&self) -> Option<String> {
        self.client
            .telemetry()
            .system_id()
            .map(|system_id| system_id.to_string())
    }

    async fn fetch(&self, account_id: u32, kind: &str) -> Result<GetSyncedSettingsResponse> {
        self.client
            .cloud_client()
            .get_synced_settings(account_id, self.system_id(), kind)
            .await
            .map_err(map_server_error)
    }

    async fn push(
        &self,
        account_id: u32,
        body: UpdateSyncedSettingsBody,
    ) -> Result<UpdateSyncedSettingsResult> {
        self.client
            .cloud_client()
            .update_synced_settings(account_id, self.system_id(), body)
            .await
            .map_err(map_push_error)
    }

    async fn list_hosts(&self, account_id: u32) -> Result<Vec<SyncedSettingsHost>> {
        let response = self
            .client
            .cloud_client()
            .list_synced_settings_hosts(account_id, self.system_id())
            .await
            .map_err(map_server_error)?;
        Ok(response.hosts)
    }

    async fn join_group(
        &self,
        account_id: u32,
        body: JoinSyncedSettingsGroupBody,
    ) -> Result<SyncedSettingsHost> {
        self.client
            .cloud_client()
            .join_synced_settings_group(account_id, self.system_id(), body)
            .await
            .map_err(map_server_error)
    }

    async fn update_host(
        &self,
        account_id: u32,
        host_system_id: &str,
        body: UpdateSyncedSettingsHostBody,
    ) -> Result<SyncedSettingsHost> {
        self.client
            .cloud_client()
            .update_synced_settings_host(account_id, self.system_id(), host_system_id, body)
            .await
            .map_err(map_server_error)
    }

    async fn delete_host(&self, account_id: u32, host_system_id: &str) -> Result<()> {
        self.client
            .cloud_client()
            .delete_synced_settings_host(account_id, self.system_id(), host_system_id)
            .await
            .map_err(map_server_error)
    }

    async fn list_history(
        &self,
        account_id: u32,
        kind: &str,
        limit: u32,
    ) -> Result<ListSyncedSettingsHistoryResponse> {
        self.client
            .cloud_client()
            .list_synced_settings_history(account_id, self.system_id(), kind, limit)
            .await
            .map_err(map_server_error)
    }

    async fn erase(
        &self,
        account_id: u32,
        scope: SyncedSettingsErasureScope,
        expected_group_id: Option<String>,
    ) -> Result<()> {
        match self
            .client
            .cloud_client()
            .erase_synced_settings(account_id, self.system_id(), scope, expected_group_id)
            .await
        {
            Ok(()) => Ok(()),
            Err(ClientApiError::ServerError { status, .. }) if status == StatusCode::CONFLICT => {
                Err(anyhow::anyhow!(
                    "this device moved to another sync group, review the sync status and try again"
                ))
            }
            Err(error) => Err(map_server_error(error)),
        }
    }
}

pub(crate) fn map_server_error(error: ClientApiError) -> anyhow::Error {
    let ClientApiError::ServerError { status, body, .. } = &error else {
        return anyhow::Error::from(error);
    };
    match serde_json::from_str::<ServerErrorResponse>(body) {
        Ok(response) => {
            let message = response.message.trim_end_matches('.').to_string();
            anyhow::Error::from(error).context(message)
        }
        Err(_) if *status == StatusCode::NOT_FOUND => anyhow::Error::new(SyncNotImplementedError),
        Err(_) => anyhow::Error::from(error),
    }
}

pub(crate) fn map_push_error(error: ClientApiError) -> anyhow::Error {
    match &error {
        ClientApiError::ServerError { status, body, .. }
            if *status == StatusCode::PAYLOAD_TOO_LARGE
                && serde_json::from_str::<ServerErrorResponse>(body).is_err() =>
        {
            anyhow::Error::from(error).context("the synced settings are too large for the cloud")
        }
        _ => map_server_error(error),
    }
}

#[derive(Deserialize)]
struct ServerErrorResponse {
    message: String,
}

#[cfg(any(test, feature = "test-support"))]
mod fake {
    use std::collections::{BTreeMap, HashMap};

    use anyhow::anyhow;
    use cloud_api_client::{
        SyncedSettings, SyncedSettingsGroupTarget, SyncedSettingsRevision, Timestamp,
        UpdateSyncedSettingsResponse,
    };
    use futures::channel::oneshot;
    use parking_lot::Mutex;

    use super::*;
    use crate::merge::{ExclusionSet, MAX_EXCLUSIONS};

    pub const FAKE_ACCOUNT_ID: u32 = 1;

    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    pub enum FakeRequest {
        Fetch,
        Push,
        ListHosts,
        EraseOrJoin,
        History,
    }

    #[derive(Default)]
    pub struct FakeSettingsSyncBackend {
        state: Mutex<BackendState>,
    }

    pub struct FakeSettingsSyncServer {
        backend: Arc<FakeSettingsSyncBackend>,
        system_id: String,
        account_id: Mutex<Option<u32>>,
        groups_by_account: Mutex<HashMap<u32, Option<String>>>,
    }

    impl FakeSettingsSyncServer {
        pub fn new() -> Arc<Self> {
            Self::in_group(Arc::new(FakeSettingsSyncBackend::default()), "fake-group")
        }

        pub fn in_group(backend: Arc<FakeSettingsSyncBackend>, group_id: &str) -> Arc<Self> {
            Self::with_group(backend, Some(group_id))
        }

        pub fn unregistered(backend: Arc<FakeSettingsSyncBackend>) -> Arc<Self> {
            Self::with_group(backend, None)
        }

        fn with_group(backend: Arc<FakeSettingsSyncBackend>, group_id: Option<&str>) -> Arc<Self> {
            let mut state = backend.state.lock();
            let system_id = format!("system-{}", state.next_device);
            state.next_device += 1;
            if let Some(group_id) = group_id {
                state.hosts.push(SyncedSettingsHost {
                    system_id: system_id.clone(),
                    label: system_id.clone(),
                    group_id: group_id.to_string(),
                    last_synced_at: None,
                    last_synced_version: None,
                });
            }
            drop(state);
            Arc::new(Self {
                backend,
                system_id,
                account_id: Mutex::new(Some(FAKE_ACCOUNT_ID)),
                groups_by_account: Mutex::new(HashMap::from_iter([(
                    FAKE_ACCOUNT_ID,
                    group_id.map(ToString::to_string),
                )])),
            })
        }

        pub fn group_id(&self) -> Option<String> {
            let account_id = (*self.account_id.lock())?;
            self.account_group(account_id)
        }

        pub fn doc(&self) -> Option<SyncedSettings> {
            let group_id = self.group_id()?;
            self.backend.state.lock().docs.get(&group_id).cloned()
        }

        pub fn set_doc(&self, doc: SyncedSettings) {
            let group_id = self.group_id().expect("the fake device is in no group");
            self.set_doc_in(&group_id, doc);
        }

        pub fn set_doc_in(&self, group_id: &str, doc: SyncedSettings) {
            self.backend.state.lock().store_head(group_id, doc);
        }

        pub fn set_account(&self, account_id: Option<u32>, group_id: Option<&str>) {
            *self.account_id.lock() = account_id;
            if let Some(account_id) = account_id {
                self.groups_by_account
                    .lock()
                    .insert(account_id, group_id.map(ToString::to_string));
            }
        }

        pub fn fetch_count(&self) -> usize {
            self.backend.state.lock().fetch_count
        }

        pub fn push_count(&self) -> usize {
            self.backend.state.lock().push_count
        }

        pub fn history_count(&self) -> usize {
            self.backend.state.lock().history_count
        }

        pub fn queue_racing_doc(&self, doc: SyncedSettings) {
            let group_id = self.group_id().expect("the fake device is in no group");
            self.backend.state.lock().racing_docs.insert(group_id, doc);
        }

        pub fn other_devices_win_the_next_pushes(&self, count: usize) {
            self.backend.state.lock().racing_pushes = count;
        }

        pub fn answer_busy_to_pushes(&self, count: usize) {
            self.backend.state.lock().busy_pushes = count;
        }

        pub fn set_unimplemented(&self, unimplemented: bool) {
            self.backend.state.lock().unimplemented = unimplemented;
        }

        pub fn set_fetch_failure(&self, status: Option<StatusCode>) {
            self.backend.state.lock().fetch_failure = status;
        }

        pub fn lose_next_push_response(&self) {
            self.backend.state.lock().lose_next_push_response = true;
        }

        pub fn gate_next(&self, request: FakeRequest) -> oneshot::Sender<()> {
            let (tx, rx) = oneshot::channel();
            self.backend.state.lock().gates.insert(request, rx);
            tx
        }

        async fn wait_at_gate(&self, request: FakeRequest) {
            let gate = self.backend.state.lock().gates.remove(&request);
            if let Some(gate) = gate {
                gate.await.ok();
            }
        }

        fn check_account(&self, account_id: u32) -> Result<()> {
            if *self.account_id.lock() == Some(account_id) {
                Ok(())
            } else {
                Err(anyhow::Error::from(ClientApiError::NotSignedIn))
            }
        }

        fn account_group(&self, account_id: u32) -> Option<String> {
            let mut group_id = self
                .groups_by_account
                .lock()
                .get(&account_id)
                .cloned()
                .flatten()?;
            let state = self.backend.state.lock();
            while let Some(rotated) = state.rotated_groups.get(&group_id) {
                group_id = rotated.clone();
            }
            Some(group_id)
        }

        fn set_account_group(&self, account_id: u32, group_id: Option<String>) {
            self.groups_by_account.lock().insert(account_id, group_id);
        }
    }

    #[async_trait]
    impl SettingsSyncServer for FakeSettingsSyncServer {
        fn account_id(&self) -> Option<u32> {
            *self.account_id.lock()
        }

        fn system_id(&self) -> Option<String> {
            Some(self.system_id.clone())
        }

        async fn fetch(&self, account_id: u32, _kind: &str) -> Result<GetSyncedSettingsResponse> {
            self.check_account(account_id)?;
            self.wait_at_gate(FakeRequest::Fetch).await;
            let group_id = self.account_group(account_id);
            let mut state = self.backend.state.lock();
            if state.unimplemented {
                return Err(anyhow::Error::new(SyncNotImplementedError));
            }
            if let Some(status) = state.fetch_failure {
                return Err(server_error(status));
            }
            state.fetch_count += 1;
            let synced_settings = group_id
                .as_ref()
                .and_then(|group_id| state.docs.get(group_id))
                .cloned();
            Ok(GetSyncedSettingsResponse {
                group_id,
                synced_settings,
            })
        }

        async fn push(
            &self,
            account_id: u32,
            body: UpdateSyncedSettingsBody,
        ) -> Result<UpdateSyncedSettingsResult> {
            self.check_account(account_id)?;
            self.wait_at_gate(FakeRequest::Push).await;
            let group_id = self.account_group(account_id);
            let mut state = self.backend.state.lock();
            if state.unimplemented {
                return Err(anyhow::Error::new(SyncNotImplementedError));
            }
            state.push_count += 1;
            if state.busy_pushes > 0 {
                state.busy_pushes -= 1;
                return Ok(UpdateSyncedSettingsResult::Busy);
            }
            let Some(group_id) = group_id else {
                return Ok(UpdateSyncedSettingsResult::HostNotRegistered);
            };
            if body.expected_group_id == group_id
                && let Some(racing_doc) = state.racing_docs.remove(&group_id)
            {
                state.store_head(&group_id, racing_doc);
            }
            if state.racing_pushes > 0 {
                state.racing_pushes -= 1;
                if let Some(mut head) = state.docs.get(&group_id).cloned() {
                    head.version += 1;
                    state.store_head(&group_id, head);
                }
            }
            let current = state
                .docs
                .get(&group_id)
                .map(|synced_settings| synced_settings.version);
            if body.expected_group_id != group_id || body.base_version != current {
                return Ok(UpdateSyncedSettingsResult::Conflict);
            }
            anyhow::ensure!(
                body.exclusions.len() <= MAX_EXCLUSIONS,
                "the push sends more exclusions than the cloud accepts"
            );
            let mut applied_exclusions = ExclusionSet::default();
            applied_exclusions.extend_from_pointers(body.exclusions.iter().map(String::as_str));
            let mut stored_exclusions = applied_exclusions.clone();
            stored_exclusions.extend_from_doc(&body.doc);
            anyhow::ensure!(
                stored_exclusions == applied_exclusions,
                "the pushed settings list exclusions that the push did not apply"
            );
            let mut stripped_doc = body.doc.clone();
            applied_exclusions.remove_from_doc(&mut stripped_doc);
            anyhow::ensure!(
                stripped_doc == body.doc,
                "the pushed settings hold values that the push excludes"
            );
            let version = current.map_or(1, |version| version + 1);
            state.store_head(
                &group_id,
                SyncedSettings {
                    version,
                    schema_epoch: body.schema_epoch,
                    doc: body.doc,
                    updated_by_system_id: self.system_id.clone(),
                    provenance: BTreeMap::new(),
                },
            );
            if std::mem::take(&mut state.lose_next_push_response) {
                return Err(server_error(StatusCode::GATEWAY_TIMEOUT));
            }
            Ok(UpdateSyncedSettingsResult::Written(
                UpdateSyncedSettingsResponse { version },
            ))
        }

        async fn list_hosts(&self, account_id: u32) -> Result<Vec<SyncedSettingsHost>> {
            self.check_account(account_id)?;
            self.wait_at_gate(FakeRequest::ListHosts).await;
            Ok(self.backend.state.lock().hosts.clone())
        }

        async fn join_group(
            &self,
            account_id: u32,
            body: JoinSyncedSettingsGroupBody,
        ) -> Result<SyncedSettingsHost> {
            self.wait_at_gate(FakeRequest::EraseOrJoin).await;
            self.check_account(account_id)?;
            let mut state = self.backend.state.lock();
            let group_id = match body.group {
                SyncedSettingsGroupTarget::Existing { group_id } => group_id,
                SyncedSettingsGroupTarget::New => {
                    state.next_group += 1;
                    format!("group-{}", state.next_group)
                }
            };
            state.hosts.retain(|host| host.system_id != self.system_id);
            let host = SyncedSettingsHost {
                system_id: self.system_id.clone(),
                label: body.label,
                group_id: group_id.clone(),
                last_synced_at: None,
                last_synced_version: None,
            };
            state.hosts.push(host.clone());
            drop(state);
            self.set_account_group(account_id, Some(group_id));
            Ok(host)
        }

        async fn update_host(
            &self,
            account_id: u32,
            host_system_id: &str,
            body: UpdateSyncedSettingsHostBody,
        ) -> Result<SyncedSettingsHost> {
            self.check_account(account_id)?;
            anyhow::ensure!(
                body.group.is_none(),
                "the fake server does not move devices"
            );
            let mut state = self.backend.state.lock();
            let host = state
                .hosts
                .iter_mut()
                .find(|host| host.system_id == host_system_id)
                .ok_or_else(|| anyhow!("unknown host {host_system_id}"))?;
            if let Some(label) = body.label {
                host.label = label;
            }
            Ok(host.clone())
        }

        async fn delete_host(&self, account_id: u32, host_system_id: &str) -> Result<()> {
            self.check_account(account_id)?;
            self.backend
                .state
                .lock()
                .hosts
                .retain(|host| host.system_id != host_system_id);
            Ok(())
        }

        async fn list_history(
            &self,
            account_id: u32,
            _kind: &str,
            limit: u32,
        ) -> Result<ListSyncedSettingsHistoryResponse> {
            self.check_account(account_id)?;
            self.wait_at_gate(FakeRequest::History).await;
            let group_id = self.account_group(account_id);
            let mut state = self.backend.state.lock();
            if let Some(status) = state.fetch_failure {
                return Err(server_error(status));
            }
            state.history_count += 1;
            let revisions = group_id
                .as_ref()
                .and_then(|group_id| state.revisions.get(group_id))
                .map(|revisions| {
                    revisions
                        .iter()
                        .rev()
                        .take(limit as usize)
                        .cloned()
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            Ok(ListSyncedSettingsHistoryResponse {
                group_id,
                revisions,
            })
        }

        async fn erase(
            &self,
            account_id: u32,
            scope: SyncedSettingsErasureScope,
            expected_group_id: Option<String>,
        ) -> Result<()> {
            self.wait_at_gate(FakeRequest::EraseOrJoin).await;
            self.check_account(account_id)?;
            let group_id = self.account_group(account_id);
            let mut state = self.backend.state.lock();
            match scope {
                SyncedSettingsErasureScope::Group => {
                    let Some(group_id) =
                        group_id.filter(|group_id| expected_group_id.as_ref() == Some(group_id))
                    else {
                        return Err(anyhow!("this device moved to another sync group"));
                    };
                    state.docs.remove(&group_id);
                    state.revisions.remove(&group_id);
                    state.next_group += 1;
                    let rotated_group_id = format!("group-{}", state.next_group);
                    for host in &mut state.hosts {
                        if host.group_id == group_id {
                            host.group_id = rotated_group_id.clone();
                        }
                    }
                    state.rotated_groups.insert(group_id, rotated_group_id);
                }
                SyncedSettingsErasureScope::Account => {
                    state.docs.clear();
                    state.revisions.clear();
                    state.hosts.clear();
                    drop(state);
                    self.set_account_group(account_id, None);
                }
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct BackendState {
        docs: HashMap<String, SyncedSettings>,
        revisions: HashMap<String, Vec<SyncedSettingsRevision>>,
        hosts: Vec<SyncedSettingsHost>,
        racing_docs: HashMap<String, SyncedSettings>,
        rotated_groups: HashMap<String, String>,
        next_group: usize,
        next_device: usize,
        fetch_count: usize,
        push_count: usize,
        history_count: usize,
        racing_pushes: usize,
        busy_pushes: usize,
        unimplemented: bool,
        fetch_failure: Option<StatusCode>,
        lose_next_push_response: bool,
        gates: HashMap<FakeRequest, oneshot::Receiver<()>>,
    }

    impl BackendState {
        fn store_head(&mut self, group_id: &str, head: SyncedSettings) {
            self.revisions
                .entry(group_id.to_string())
                .or_default()
                .push(SyncedSettingsRevision {
                    version: head.version,
                    created_at: Timestamp(std::time::UNIX_EPOCH.into()),
                    system_id: head.updated_by_system_id.clone(),
                    schema_epoch: head.schema_epoch,
                    doc: head.doc.clone(),
                });
            self.docs.insert(group_id.to_string(), head);
        }
    }

    fn server_error(status: StatusCode) -> anyhow::Error {
        anyhow::Error::from(ClientApiError::ServerError {
            host: "fake".to_string(),
            status,
            body: String::new(),
        })
    }
}
