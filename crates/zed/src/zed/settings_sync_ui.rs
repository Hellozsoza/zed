use std::collections::BTreeMap;

use anyhow::Result;
use cloud_api_client::{
    SyncedSettingsErasureScope, SyncedSettingsGroupTarget, SyncedSettingsHost, Timestamp,
    UpdateSyncedSettingsHostBody,
};
use editor::Editor;
use feature_flags::{FeatureFlagAppExt as _, SettingsSyncFeatureFlag};
use fs::Fs;
use gpui::{
    AnyWindowHandle, AsyncApp, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    PromptLevel, ScrollHandle, Stateful, Subscription, Task, WeakEntity, actions,
};
use settings::SettingsStore;
use settings_sync::{
    Conflict, FirstSyncChoice, PathMap, PendingDecision, SettingsSyncEngine, SyncActivity, SyncOp,
    SyncedSettingsHistory, SyncedSettingsHosts, set_sync_enabled,
};
use time::{OffsetDateTime, UtcOffset};
use time_format::TimestampFormat;
use ui::{
    ModalFooter, ModalHeader, Section, SectionHeader, Tooltip, prelude::*, utils::capitalize,
};
use workspace::notifications::{
    NotificationId, dismiss_app_notification, show_app_notification,
    simple_message_notification::MessageNotification,
};
use workspace::{
    ModalView, MultiWorkspace, MultiWorkspaceEvent, Workspace, with_active_or_new_workspace,
};

const MAX_VALUE_CHARS: usize = 80;
const MAX_CHANGE_LINES: usize = 200;
const PRIVACY_POLICY_URL: &str = "https://zed.dev/privacy-policy";

actions!(settings_sync, [OpenStatus]);

pub(super) struct SettingsSyncDecisionNotification;

pub(super) fn init(cx: &mut App) {
    cx.observe_flag::<SettingsSyncFeatureFlag, _>({
        let mut registered = false;
        move |flag, cx| {
            if registered || !*flag {
                return;
            }
            registered = true;
            cx.on_action(|_: &OpenStatus, cx| {
                with_active_or_new_workspace(cx, |_, window, cx| {
                    cx.defer_in(window, SettingsSyncStatusModal::toggle);
                });
            });
        }
    })
    .detach();
}

pub(super) fn open_decision_modal(
    engine: Entity<SettingsSyncEngine>,
    window: Option<AnyWindowHandle>,
    cx: &mut App,
) {
    let Some(window) = window.and_then(|window| window.downcast::<MultiWorkspace>()) else {
        show_decision_notification(engine.downgrade(), cx);
        return;
    };
    cx.defer(move |cx| {
        let shown = window.update(cx, {
            let engine = engine.clone();
            |multi_workspace, window, cx| {
                multi_workspace
                    .workspace()
                    .clone()
                    .update(cx, |workspace, cx| {
                        show_decision_modal(workspace, engine, window, cx);
                    });
            }
        });
        if shown.is_err() {
            show_decision_notification(engine.downgrade(), cx);
        }
    });
}

pub(super) fn format_conflict(conflict: &Conflict) -> String {
    let kept = match &conflict.remote {
        Some(value) => format!("kept {}", format_sync_value(value)),
        None => String::from("removed"),
    };
    let changed_by = conflict
        .changed_by
        .as_ref()
        .map(|host| format!(" (changed on {host})"))
        .unwrap_or_default();
    let yours = match &conflict.local {
        Some(value) => format!("yours was {}", format_sync_value(value)),
        None => String::from("you had it unset"),
    };
    format!("{kept}{changed_by}; {yours}")
}

pub(super) fn show_operation_failure(error: &anyhow::Error, cx: &mut App) {
    log::error!("settings sync: {error:#}");
    let message = format!("Settings sync: {error:#}");
    show_app_notification(
        NotificationId::unique::<SettingsSyncOperationFailedNotification>(),
        cx,
        move |cx| {
            let message = message.clone();
            cx.new(|cx| MessageNotification::new(message.clone(), cx).copy_text(message))
        },
    );
}

struct SettingsSyncOperationFailedNotification;

fn format_sync_value(value: &serde_json::Value) -> String {
    util::truncate_and_trailoff(&value.to_string(), MAX_VALUE_CHARS)
}

fn show_decision_notification(engine: WeakEntity<SettingsSyncEngine>, cx: &mut App) {
    show_app_notification(
        NotificationId::unique::<SettingsSyncDecisionNotification>(),
        cx,
        move |cx| {
            let engine = engine.clone();
            cx.new(|cx| {
                MessageNotification::new("Settings sync is waiting for your choice", cx)
                    .primary_message("Review")
                    .primary_on_click(move |window, cx| {
                        if let Some(engine) = engine.upgrade() {
                            open_decision_modal(engine, Some(window.window_handle()), cx);
                        }
                    })
            })
        },
    );
}

fn show_decision_modal(
    workspace: &mut Workspace,
    engine: Entity<SettingsSyncEngine>,
    window: &mut Window,
    cx: &mut Context<Workspace>,
) {
    if engine.read(cx).pending_decision().is_none()
        || workspace
            .active_modal::<SettingsSyncDecisionModal>(cx)
            .is_some()
    {
        return;
    }
    let status_modal = workspace.active_modal::<SettingsSyncStatusModal>(cx);
    if workspace.has_active_modal(window, cx) && status_modal.is_none() {
        show_decision_notification(engine.downgrade(), cx);
        return;
    }
    if let Some(error) = status_modal.and_then(|modal| modal.read(cx).operation_error.clone()) {
        show_operation_failure(&anyhow::Error::msg(error), cx);
    }
    dismiss_app_notification(
        &NotificationId::unique::<SettingsSyncDecisionNotification>(),
        cx,
    );
    workspace.toggle_modal(window, cx, |window, cx| {
        SettingsSyncDecisionModal::new(engine, window, cx)
    });
}

fn watch_exclusions<M: 'static>(
    cx: &mut Context<M>,
    exclusions: impl Fn(&mut M) -> &mut Vec<String> + 'static,
) -> (Vec<String>, Subscription) {
    let subscription = cx.observe_global::<SettingsStore>(move |modal, cx| {
        *exclusions(modal) = settings_sync::effective_exclusions(cx);
        cx.notify();
    });
    (settings_sync::effective_exclusions(cx), subscription)
}

fn dismiss_when_workspace_is_hidden<M: EventEmitter<DismissEvent>>(
    window: &Window,
    cx: &mut Context<M>,
) -> Option<Subscription> {
    let multi_workspace = window.root::<MultiWorkspace>().flatten()?;
    Some(cx.subscribe(&multi_workspace, |_, _, event, cx| {
        if let MultiWorkspaceEvent::ActiveWorkspaceChanged { .. } = event {
            cx.emit(DismissEvent);
        }
    }))
}

fn finish_operation<M: 'static>(
    modal: &WeakEntity<M>,
    error: Option<anyhow::Error>,
    cx: &mut AsyncApp,
    show_in_modal: impl FnOnce(&mut M, Option<SharedString>, &mut Context<M>),
) {
    let message = error
        .as_ref()
        .map(|error| SharedString::from(capitalize(&format!("{error:#}"))));
    let shown_in_modal = modal
        .update(cx, |modal, cx| show_in_modal(modal, message, cx))
        .is_ok();
    if let Some(error) = error {
        if shown_in_modal {
            log::error!("settings sync: {error:#}");
        } else {
            cx.update(|cx| show_operation_failure(&error, cx));
        }
    }
}

fn hosts_by_group(hosts: &[SyncedSettingsHost]) -> BTreeMap<&str, Vec<&SyncedSettingsHost>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for host in hosts {
        groups.entry(host.group_id.as_str()).or_default().push(host);
    }
    groups
}

fn group_label(hosts: &[&SyncedSettingsHost]) -> String {
    hosts
        .iter()
        .map(|host| host.label.as_str())
        .collect::<Vec<_>>()
        .join(" + ")
}

fn format_change(op: &SyncOp, previous: &PathMap) -> SharedString {
    SharedString::from(match op {
        SyncOp::Set { path, value } => {
            let value = format_sync_value(value);
            match previous.get(path).map(format_sync_value) {
                Some(previous_value) => format!("change {path}: {previous_value} → {value}"),
                None => format!("add {path} = {value}"),
            }
        }
        SyncOp::Delete { path } => {
            let previous_value = previous.get(path).map(format_sync_value);
            format!("remove {path} (was {})", previous_value.unwrap_or_default())
        }
    })
}

fn format_changes(ops: &[SyncOp], previous: &PathMap) -> Vec<SharedString> {
    ops.iter()
        .take(MAX_CHANGE_LINES)
        .map(|op| format_change(op, previous))
        .chain(hidden_lines(ops.len()))
        .collect()
}

fn hidden_lines(lines: usize) -> Option<SharedString> {
    let hidden = lines
        .checked_sub(MAX_CHANGE_LINES)
        .filter(|hidden| *hidden > 0)?;
    Some(SharedString::from(format!("and {hidden} more")))
}

fn format_timestamp(timestamp: OffsetDateTime) -> String {
    time_format::format_localized_timestamp(
        timestamp,
        OffsetDateTime::now_utc(),
        UtcOffset::current_local_offset().unwrap_or(UtcOffset::UTC),
        TimestampFormat::EnhancedAbsolute,
    )
}

fn format_cloud_timestamp(timestamp: &Timestamp) -> String {
    OffsetDateTime::from_unix_timestamp(timestamp.0.timestamp())
        .map(format_timestamp)
        .unwrap_or_else(|_| timestamp.0.to_rfc3339())
}

fn format_last_synced(last_synced_at: Option<&Timestamp>) -> String {
    match last_synced_at {
        Some(time) => format!("last synced {}", format_cloud_timestamp(time)),
        None => String::from("never synced"),
    }
}

fn muted_label(text: impl Into<SharedString>) -> Label {
    Label::new(text).size(LabelSize::Small).color(Color::Muted)
}

fn modal_shell(id: &'static str, width: Rems, window: &Window, cx: &App) -> Stateful<Div> {
    let margin = window.client_inset().unwrap_or_default() * 2. + px(20.);
    let viewport = window.viewport_size();
    let rem_size = window.rem_size();
    v_flex()
        .id(id)
        .elevation_3(cx)
        .w(width.to_pixels(rem_size).min(viewport.width - margin))
        .max_h(viewport.height - margin - rems(5.).to_pixels(rem_size))
        .overflow_y_scroll()
        .debug_selector(|| String::from(id))
}

fn modal_body(id: &'static str, scroll_handle: &ScrollHandle, cx: &App) -> Stateful<Div> {
    v_flex()
        .id(id)
        .w_full()
        .min_h(rems(4.))
        .gap(DynamicSpacing::Base08.rems(cx))
        .overflow_y_scroll()
        .track_scroll(scroll_handle)
}

fn render_errors(errors: impl IntoIterator<Item = SharedString>, cx: &App) -> Option<Div> {
    let errors = errors
        .into_iter()
        .map(|error| Label::new(error).size(LabelSize::Small).color(Color::Error))
        .collect::<Vec<_>>();
    (!errors.is_empty()).then(|| {
        v_flex()
            .px(DynamicSpacing::Base12.rems(cx))
            .pb(DynamicSpacing::Base08.rems(cx))
            .debug_selector(|| String::from("settings-sync-errors"))
            .children(errors)
    })
}

fn unavailable_text(loading: bool) -> &'static str {
    if loading {
        "Loading…"
    } else {
        "Not available"
    }
}

fn render_changes(title: &'static str, changes: &[SharedString], cx: &App) -> impl IntoElement {
    v_flex()
        .gap_0p5()
        .child(muted_label(title))
        .when(changes.is_empty(), |container| {
            container.child(Label::new("No changes").size(LabelSize::Small))
        })
        .children(changes.iter().map(|change| {
            Label::new(change.clone())
                .size(LabelSize::Small)
                .buffer_font(cx)
        }))
}

fn render_property(name: &'static str, value: impl Into<SharedString>) -> Div {
    h_flex()
        .gap_2()
        .items_start()
        .child(div().w(rems(9.)).flex_none().child(muted_label(name)))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .child(Label::new(value).size(LabelSize::Small)),
        )
}

fn render_exclusions(exclusions: &[String]) -> impl IntoElement {
    render_property("Excluded settings", exclusions.join("\n"))
        .debug_selector(|| String::from("settings-sync-exclusions"))
}

struct FirstSyncOption {
    choice: FirstSyncChoice,
    local_changes: Vec<SharedString>,
    remote_changes: Vec<SharedString>,
}

struct SettingsSyncDecisionModal {
    engine: Entity<SettingsSyncEngine>,
    decision: Option<PendingDecision>,
    first_sync_options: Vec<FirstSyncOption>,
    exclusions: Vec<String>,
    host_label: String,
    focus_handle: FocusHandle,
    scroll_handle: ScrollHandle,
    error: Option<SharedString>,
    operation_in_flight: bool,
    accepting_consent: bool,
    _engine_subscription: Subscription,
    _settings_subscription: Subscription,
    _workspace_subscription: Option<Subscription>,
}

impl SettingsSyncDecisionModal {
    fn new(engine: Entity<SettingsSyncEngine>, window: &Window, cx: &mut Context<Self>) -> Self {
        let engine_subscription = cx.observe(&engine, |modal, engine, cx| {
            if engine.read(cx).pending_decision().is_none() {
                cx.emit(DismissEvent);
            } else {
                modal.refresh(cx);
            }
        });
        let (exclusions, settings_subscription) =
            watch_exclusions(cx, |modal: &mut Self| &mut modal.exclusions);
        cx.on_release(|modal, cx| {
            if modal.engine.read(cx).pending_decision().is_some() {
                show_decision_notification(modal.engine.downgrade(), cx);
            }
        })
        .detach();
        let mut modal = Self {
            engine,
            decision: None,
            first_sync_options: Vec::new(),
            exclusions,
            host_label: settings_sync::default_host_label(),
            focus_handle: cx.focus_handle(),
            scroll_handle: ScrollHandle::new(),
            error: None,
            operation_in_flight: false,
            accepting_consent: false,
            _engine_subscription: engine_subscription,
            _settings_subscription: settings_subscription,
            _workspace_subscription: dismiss_when_workspace_is_hidden(window, cx),
        };
        modal.refresh(cx);
        modal
    }

    fn refresh(&mut self, cx: &mut Context<Self>) {
        let decision = self.engine.read(cx).pending_decision();
        if decision == self.decision.as_ref() {
            return;
        }
        let decision = decision.cloned();
        self.first_sync_options = match &decision {
            Some(PendingDecision::FirstSync(preview)) => preview
                .choices()
                .into_iter()
                .map(|choice| {
                    let (local_changes, remote_changes) = preview.changes(choice);
                    FirstSyncOption {
                        choice,
                        local_changes: format_changes(&local_changes, &preview.local),
                        remote_changes: format_changes(&remote_changes, &preview.remote),
                    }
                })
                .collect(),
            _ => Vec::new(),
        };
        self.decision = decision;
        cx.notify();
    }

    fn cancel(&mut self, _: &menu::Cancel, _: &mut Window, cx: &mut Context<Self>) {
        cx.emit(DismissEvent);
    }

    fn turn_off(&mut self, cx: &mut Context<Self>) {
        let task = set_sync_enabled(false, <dyn Fs>::global(cx), cx);
        self.track_operation(task, cx);
    }

    fn accept_consent(&mut self, cx: &mut Context<Self>) {
        let task = self
            .engine
            .update(cx, |engine, cx| engine.accept_consent(cx));
        self.accepting_consent = true;
        self.track_operation(task, cx);
    }

    fn join_group(&mut self, target: SyncedSettingsGroupTarget, cx: &mut Context<Self>) {
        let Some(PendingDecision::JoinGroup { account_id, .. }) = self.decision else {
            return;
        };
        let label = self.host_label.clone();
        let task = self.engine.update(cx, |engine, cx| {
            engine.join_group(account_id, target, label, cx)
        });
        self.track_operation(task, cx);
    }

    fn choose_first_sync(&mut self, choice: FirstSyncChoice, cx: &mut Context<Self>) {
        let Some(PendingDecision::FirstSync(preview)) = self.decision.clone() else {
            return;
        };
        self.engine.update(cx, |engine, cx| {
            engine.choose_first_sync(preview, choice, cx)
        });
    }

    fn track_operation<T: 'static>(&mut self, task: Task<Result<T>>, cx: &mut Context<Self>) {
        self.operation_in_flight = true;
        self.error = None;
        cx.spawn(async move |modal, cx| {
            let error = task.await.err();
            finish_operation(&modal, error, cx, |modal, error, cx| {
                modal.operation_in_flight = false;
                modal.accepting_consent = false;
                modal.error = error;
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    fn render_consent(&self, cx: &mut Context<Self>) -> (ModalHeader, Section, AnyElement) {
        let header = ModalHeader::new()
            .headline("Enable Settings Sync")
            .show_dismiss_button(true);
        let asked_again = self
            .engine
            .read(cx)
            .state()
            .is_some_and(|state| !state.consented && state.group_id.is_some());
        let section = Section::new()
            .when(asked_again, |section| {
                section.child(Label::new(
                    "Settings sync asks again because the cloud copy was erased, \
                     or this device was moved to another sync group.",
                ))
            })
            .child(Label::new(
                "Settings sync uploads your settings.json, minus excluded settings, to Zed Cloud, \
                 where it is stored under your Zed account and synced to the other devices in \
                 this device's sync group.",
            ))
            .child(Label::new(
                "Your settings may contain values you consider sensitive, such as server \
                 addresses, file paths, or tokens. Add their JSON pointers, such as \
                 \"/lsp/rust-analyzer/initialization_options\", to settings_sync.exclude to \
                 keep them on this device.",
            ))
            .child(Label::new(
                "Secrets stored in your system keychain are never synced.",
            ))
            .child(Label::new(
                "Zed identifies this device by its existing per-machine system ID, \
                 the same ID that telemetry uses.",
            ))
            .child(
                h_flex().child(
                    Button::new("settings-sync-privacy-policy", "Privacy Policy")
                        .style(ButtonStyle::Subtle)
                        .end_icon(
                            Icon::new(IconName::ArrowUpRight)
                                .size(IconSize::XSmall)
                                .color(Color::Muted),
                        )
                        .on_click(|_, _, cx| cx.open_url(PRIVACY_POLICY_URL)),
                ),
            )
            .child(render_exclusions(&self.exclusions));
        let buttons = h_flex()
            .gap_2()
            .child(
                Button::new("settings-sync-consent-cancel", "Cancel")
                    .style(ButtonStyle::Filled)
                    .disabled(self.operation_in_flight)
                    .on_click(cx.listener(|modal, _, _, cx| modal.turn_off(cx))),
            )
            .child(
                Button::new("settings-sync-consent-enable", "Enable Settings Sync")
                    .style(ButtonStyle::Filled)
                    .loading(self.accepting_consent)
                    .disabled(self.operation_in_flight)
                    .on_click(cx.listener(|modal, _, _, cx| modal.accept_consent(cx))),
            )
            .into_any_element();
        (header, section, buttons)
    }

    fn render_join_group(
        &self,
        hosts: &[SyncedSettingsHost],
        cx: &mut Context<Self>,
    ) -> (ModalHeader, Section, AnyElement) {
        let groups = hosts_by_group(hosts)
            .into_iter()
            .map(|(group_id, group_hosts)| {
                let last_synced_at = group_hosts
                    .iter()
                    .filter_map(|host| host.last_synced_at)
                    .max_by_key(|time| time.0);
                (group_id, group_label(&group_hosts), last_synced_at)
            })
            .collect::<Vec<_>>();
        let description = if groups.is_empty() {
            "No other device of your account syncs settings yet. \
             Start a sync group for this device."
        } else {
            "Settings sync already runs on other devices of your account. \
             Choose which devices this one syncs with."
        };
        let header = ModalHeader::new()
            .headline("Choose a Sync Group")
            .show_dismiss_button(true);
        let this_label = &self.host_label;
        let mut section = Section::new()
            .child(Label::new(description).color(Color::Muted))
            .child(muted_label(format!(
                "Your other devices will list this device as \"{this_label}\". \
                 You can rename it later in the settings sync status."
            )));
        for (index, (group_id, labels, last_synced_at)) in groups.iter().enumerate() {
            let same_labels = groups
                .iter()
                .filter(|(_, other_labels, _)| other_labels == labels)
                .count();
            let text = if same_labels == 1 {
                format!("Sync with {labels}")
            } else {
                let position = groups
                    .iter()
                    .take(index)
                    .filter(|(_, other_labels, _)| other_labels == labels)
                    .count()
                    + 1;
                let last_synced = format_last_synced(last_synced_at.as_ref());
                format!("Sync with group {position} of {same_labels}, {last_synced}: {labels}")
            };
            let text = SharedString::from(text);
            let group_id = group_id.to_string();
            section = section.child(
                Button::new(("settings-sync-join-group", index), text.clone())
                    .style(ButtonStyle::Outlined)
                    .full_width()
                    .truncate(true)
                    .tooltip(Tooltip::text(text))
                    .disabled(self.operation_in_flight)
                    .on_click(cx.listener(move |modal, _, _, cx| {
                        modal.join_group(
                            SyncedSettingsGroupTarget::Existing {
                                group_id: group_id.clone(),
                            },
                            cx,
                        );
                    })),
            );
        }
        section = section.child(
            Button::new("settings-sync-new-group", "Start a New Sync Group")
                .style(ButtonStyle::Outlined)
                .full_width()
                .disabled(self.operation_in_flight)
                .on_click(cx.listener(|modal, _, _, cx| {
                    modal.join_group(SyncedSettingsGroupTarget::New, cx);
                })),
        );
        (header, section, self.render_turn_off(cx))
    }

    fn render_first_sync(&self, cx: &mut Context<Self>) -> (ModalHeader, Section, AnyElement) {
        let empty_group = matches!(
            &self.decision,
            Some(PendingDecision::FirstSync(preview)) if preview.remote_version.is_none()
        );
        let (headline, description) = if empty_group {
            (
                "Upload Your Settings",
                "This sync group has no cloud copy yet. \
                 Nothing is uploaded until you review and confirm what this device uploads.",
            )
        } else {
            (
                "Combine Your Settings",
                "Both this device and Zed Cloud have settings. \
                 Nothing changes until you choose how to combine them.",
            )
        };
        let header = ModalHeader::new()
            .headline(headline)
            .show_dismiss_button(true);
        let mut section = Section::new().child(Label::new(description).color(Color::Muted));
        for (index, option) in self.first_sync_options.iter().enumerate() {
            let (title, description) = match option.choice {
                FirstSyncChoice::ReplaceRemote if empty_group => (
                    "Upload This Device's Settings",
                    "Start this sync group with this device's settings.",
                ),
                FirstSyncChoice::Merge => (
                    "Merge",
                    "Keep settings from both; where both set a different value, \
                     the cloud value wins.",
                ),
                FirstSyncChoice::ReplaceLocal => (
                    "Replace This Device's Settings",
                    "Use the cloud copy on this device. Excluded settings stay as they are, \
                     except inside a setting that the preview removes.",
                ),
                FirstSyncChoice::ReplaceRemote => (
                    "Replace Cloud Copy",
                    "Upload this device's settings, replacing what your other devices sync.",
                ),
            };
            let choice = option.choice;
            section = section.child(
                v_flex()
                    .gap_1()
                    .p_2()
                    .rounded_sm()
                    .border_1()
                    .border_color(cx.theme().colors().border_variant)
                    .child(
                        h_flex()
                            .justify_between()
                            .gap_2()
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .debug_selector(move || {
                                        format!("settings-sync-first-sync-title-{index}")
                                    })
                                    .child(Label::new(title)),
                            )
                            .child(
                                Button::new(("settings-sync-first-sync", index), "Choose")
                                    .style(ButtonStyle::Filled)
                                    .on_click(cx.listener(move |modal, _, _, cx| {
                                        modal.choose_first_sync(choice, cx);
                                    })),
                            ),
                    )
                    .child(muted_label(description))
                    .child(render_changes(
                        "Changes to this device's settings.json:",
                        &option.local_changes,
                        cx,
                    ))
                    .child(render_changes(
                        "Changes to the cloud copy:",
                        &option.remote_changes,
                        cx,
                    )),
            );
        }
        (header, section, self.render_turn_off(cx))
    }

    fn render_turn_off(&self, cx: &mut Context<Self>) -> AnyElement {
        h_flex()
            .gap_2()
            .when(self.operation_in_flight, |footer| {
                footer.child(muted_label("Working…"))
            })
            .child(
                Button::new("settings-sync-turn-off", "Turn Off Settings Sync")
                    .style(ButtonStyle::Outlined)
                    .disabled(self.operation_in_flight)
                    .on_click(cx.listener(|modal, _, _, cx| modal.turn_off(cx))),
            )
            .into_any_element()
    }
}

impl EventEmitter<DismissEvent> for SettingsSyncDecisionModal {}

impl Focusable for SettingsSyncDecisionModal {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl ModalView for SettingsSyncDecisionModal {}

impl Render for SettingsSyncDecisionModal {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let (header, section, end_slot) = match &self.decision {
            Some(PendingDecision::Consent) | None => self.render_consent(cx),
            Some(PendingDecision::JoinGroup { hosts, .. }) => self.render_join_group(hosts, cx),
            Some(PendingDecision::FirstSync(_)) => self.render_first_sync(cx),
        };
        modal_shell("settings-sync-decision-modal", rems(36.), window, cx)
            .key_context("SettingsSyncDecisionModal")
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::cancel))
            .child(header)
            .child(
                modal_body("settings-sync-decision-body", &self.scroll_handle, cx).child(section),
            )
            .children(render_errors(self.error.clone(), cx))
            .child(ModalFooter::new().end_slot(end_slot))
    }
}

struct Confirmation {
    message: String,
    detail: String,
    confirm: &'static str,
}

struct MoveTarget {
    group: SyncedSettingsGroupTarget,
    button: String,
    question: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LoadedFor {
    account_id: Option<u32>,
    group_id: Option<String>,
    server_version: Option<u64>,
    hosts_revision: u64,
}

impl LoadedFor {
    fn current(engine: &Entity<SettingsSyncEngine>, cx: &App) -> Self {
        let engine = engine.read(cx);
        Self {
            account_id: engine.account_id(),
            group_id: engine.state().and_then(|state| state.group_id.clone()),
            server_version: engine
                .state()
                .and_then(|state| state.base.as_ref())
                .map(|base| base.server_version),
            hosts_revision: engine.hosts_revision(),
        }
    }
}

struct SettingsSyncStatusModal {
    engine: Entity<SettingsSyncEngine>,
    focus_handle: FocusHandle,
    scroll_handle: ScrollHandle,
    label_editor: Entity<Editor>,
    hosts: Option<SyncedSettingsHosts>,
    history: Option<SyncedSettingsHistory>,
    exclusions: Vec<String>,
    loaded_for: Option<LoadedFor>,
    load_error: Option<SharedString>,
    operation_error: Option<SharedString>,
    loading: bool,
    operation_in_flight: bool,
    load_task: Task<()>,
    _engine_subscription: Subscription,
    _settings_subscription: Subscription,
    _workspace_subscription: Option<Subscription>,
}

impl SettingsSyncStatusModal {
    fn toggle(workspace: &mut Workspace, window: &mut Window, cx: &mut Context<Workspace>) {
        let Some(engine) = settings_sync::engine(cx) else {
            return;
        };
        workspace.toggle_modal(window, cx, |window, cx| Self::new(engine, window, cx));
    }

    fn new(
        engine: Entity<SettingsSyncEngine>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let label_editor = cx.new(|cx| {
            let mut editor = Editor::single_line(window, cx);
            editor.set_placeholder_text("Name for this device", window, cx);
            editor
        });
        let engine_subscription = cx.observe_in(&engine, window, |modal, _, window, cx| {
            if !modal.loading
                && !modal.operation_in_flight
                && modal.loaded_for != Some(LoadedFor::current(&modal.engine, cx))
            {
                modal.reload(window, cx);
            }
            cx.notify();
        });
        let (exclusions, settings_subscription) =
            watch_exclusions(cx, |modal: &mut Self| &mut modal.exclusions);
        engine.update(cx, |engine, cx| engine.ensure_state_loaded(cx));
        let mut modal = Self {
            engine,
            focus_handle: cx.focus_handle(),
            scroll_handle: ScrollHandle::new(),
            label_editor,
            hosts: None,
            history: None,
            exclusions,
            loaded_for: None,
            load_error: None,
            operation_error: None,
            loading: false,
            operation_in_flight: false,
            load_task: Task::ready(()),
            _engine_subscription: engine_subscription,
            _settings_subscription: settings_subscription,
            _workspace_subscription: dismiss_when_workspace_is_hidden(window, cx),
        };
        modal.reload(window, cx);
        modal
    }

    fn reload(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let hosts = self.engine.update(cx, |engine, cx| engine.list_hosts(cx));
        let history = self.engine.update(cx, |engine, cx| engine.list_history(cx));
        let requested_for = LoadedFor::current(&self.engine, cx);
        self.loaded_for = Some(requested_for.clone());
        self.loading = true;
        self.load_task = cx.spawn_in(window, async move |modal, cx| {
            let (hosts, history) = futures::join!(hosts, history);
            modal
                .update_in(cx, |modal, window, cx| {
                    modal.loading = false;
                    if LoadedFor::current(&modal.engine, cx) != requested_for {
                        modal.reload(window, cx);
                        return;
                    }
                    let mut errors = Vec::new();
                    match hosts {
                        Ok(hosts) => modal.set_hosts(Some(hosts), window, cx),
                        Err(error) => {
                            modal.set_hosts(None, window, cx);
                            errors.push(format!("Could not load devices: {error:#}"));
                        }
                    }
                    match history {
                        Ok(history) => {
                            modal.history = Some(history);
                        }
                        Err(error) => {
                            modal.history = None;
                            errors.push(format!("Could not load history: {error:#}"));
                        }
                    }
                    modal.load_error =
                        (!errors.is_empty()).then(|| SharedString::from(errors.join("\n")));
                    cx.notify();
                })
                .ok();
        });
        cx.notify();
    }

    fn hosts_account_id(&self) -> Option<u32> {
        Some(self.hosts.as_ref()?.account_id)
    }

    fn this_host(&self, cx: &App) -> Option<&SyncedSettingsHost> {
        let this_system_id = self.engine.read(cx).this_system_id()?;
        let hosts = &self.hosts.as_ref()?.hosts;
        hosts.iter().find(|host| host.system_id == this_system_id)
    }

    fn set_hosts(
        &mut self,
        hosts: Option<SyncedSettingsHosts>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let previous_label = self.this_host(cx).map(|host| host.label.clone());
        self.hosts = hosts;
        let label = self
            .this_host(cx)
            .map(|host| host.label.clone())
            .unwrap_or_default();
        self.label_editor.update(cx, |editor, cx| {
            let text = editor.text(cx);
            if text != label && (text.is_empty() || Some(text) == previous_label) {
                editor.set_text(label, window, cx);
            }
        });
    }

    fn cancel(&mut self, _: &menu::Cancel, _: &mut Window, cx: &mut Context<Self>) {
        cx.emit(DismissEvent);
    }

    fn confirm(&mut self, _: &menu::Confirm, window: &mut Window, cx: &mut Context<Self>) {
        if self.label_editor.focus_handle(cx).is_focused(window) {
            self.rename_this_device(window, cx);
        }
    }

    fn run_operation<T: 'static>(
        &mut self,
        confirmation: Option<Confirmation>,
        window: &mut Window,
        cx: &mut Context<Self>,
        start: impl FnOnce(&mut SettingsSyncEngine, &mut Context<SettingsSyncEngine>) -> Task<Result<T>>
        + 'static,
    ) {
        if self.operation_in_flight {
            return;
        }
        let answer = confirmation.map(|confirmation| {
            window.prompt(
                PromptLevel::Warning,
                &confirmation.message,
                Some(&confirmation.detail),
                &[confirmation.confirm, "Cancel"],
                cx,
            )
        });
        let engine = self.engine.clone();
        self.operation_in_flight = answer.is_none();
        self.operation_error = None;
        cx.spawn_in(window, async move |modal, cx| {
            if let Some(answer) = answer {
                if answer.await.ok() != Some(0) {
                    return;
                }
                modal
                    .update(cx, |modal, cx| {
                        modal.operation_in_flight = true;
                        cx.notify();
                    })
                    .ok();
            }
            let error = engine.update(cx, start).await.err();
            finish_operation(&modal, error, cx, |modal, error, _| {
                modal.operation_in_flight = false;
                modal.operation_error = error;
            });
            modal
                .update_in(cx, |modal, window, cx| modal.reload(window, cx))
                .ok();
        })
        .detach();
        cx.notify();
    }

    fn rename_this_device(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(system_id) = self.engine.read(cx).this_system_id() else {
            return;
        };
        let Some(account_id) = self.hosts_account_id() else {
            return;
        };
        let text = self.label_editor.read(cx).text(cx);
        let label = text.trim().to_string();
        if label.is_empty() {
            self.operation_error = Some(SharedString::from("Enter a name for this device"));
            cx.notify();
            return;
        }
        if label != text {
            self.label_editor.update(cx, |editor, cx| {
                editor.set_text(label.clone(), window, cx);
            });
        }
        self.run_operation(None, window, cx, move |engine, cx| {
            engine.update_host(
                account_id,
                system_id,
                UpdateSyncedSettingsHostBody {
                    label: Some(label),
                    group: None,
                },
                cx,
            )
        });
    }

    fn move_host(
        &mut self,
        host: SyncedSettingsHost,
        group_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(account_id) = self.hosts_account_id() else {
            return;
        };
        let label = &host.label;
        let confirmation = Confirmation {
            message: format!("Move {label} to this device's sync group?"),
            detail: format!(
                "That device stops syncing with its current group and asks for consent before it \
                 syncs with this group.{}",
                self.last_device_note(&host)
            ),
            confirm: "Move",
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.update_host(
                account_id,
                host.system_id,
                UpdateSyncedSettingsHostBody {
                    label: None,
                    group: Some(SyncedSettingsGroupTarget::Existing { group_id }),
                },
                cx,
            )
        });
    }

    fn move_this_device(
        &mut self,
        target: SyncedSettingsGroupTarget,
        question: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(account_id) = self.hosts_account_id() else {
            return;
        };
        let Some(this_host) = self.this_host(cx) else {
            return;
        };
        let last_device_note = self.last_device_note(this_host);
        let confirmation = Confirmation {
            message: question,
            detail: format!(
                "This device stops syncing with its current group. If its settings differ from \
                 the new group's, you choose how to combine them before anything changes.\
                 {last_device_note}"
            ),
            confirm: "Move",
        };
        let label = this_host.label.clone();
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.join_group(account_id, target, label, cx)
        });
    }

    fn remove_host(
        &mut self,
        host: SyncedSettingsHost,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(account_id) = self.hosts_account_id() else {
            return;
        };
        let label = &host.label;
        let confirmation = Confirmation {
            message: format!("Remove {label} from settings sync?"),
            detail: format!(
                "That device stops syncing until it joins a sync group again. \
                 Its settings file is not changed.{}",
                self.last_device_note(&host)
            ),
            confirm: "Remove",
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.remove_host(account_id, host.system_id, cx)
        });
    }

    fn restore_revision(&mut self, version: u64, window: &mut Window, cx: &mut Context<Self>) {
        let Some((account_id, group_id, revision)) = self.history.as_ref().and_then(|history| {
            let revision = history
                .revisions
                .iter()
                .find(|revision| revision.version == version)?;
            Some((
                history.account_id,
                history.group_id.clone()?,
                revision.clone(),
            ))
        }) else {
            return;
        };
        let confirmation = Confirmation {
            message: format!("Restore settings from version {version}?"),
            detail: String::from(
                "Synced settings in your settings.json are replaced with that version; \
                 excluded settings stay as they are. The result then syncs to your other devices.",
            ),
            confirm: "Restore",
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.restore_revision(revision, account_id, group_id, cx)
        });
    }

    fn last_device_note(&self, host: &SyncedSettingsHost) -> &'static str {
        let group_size = self
            .hosts
            .iter()
            .flat_map(|hosts| &hosts.hosts)
            .filter(|other| other.group_id == host.group_id)
            .count();
        if group_size == 1 {
            " It is the last device in its sync group, so that group's cloud copy and history \
             are deleted."
        } else {
            " If no other device is left in its sync group by then, that group's cloud copy \
             and history are deleted."
        }
    }

    fn erase(
        &mut self,
        scope: SyncedSettingsErasureScope,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let engine = self.engine.read(cx);
        let Some(account_id) = engine.account_id() else {
            self.operation_error = Some(SharedString::from("Sign in to Zed to erase cloud copies"));
            cx.notify();
            return;
        };
        let expected_group_id = engine.state().and_then(|state| state.group_id.clone());
        let confirmation = match scope {
            SyncedSettingsErasureScope::Group => Confirmation {
                message: String::from("Erase this sync group's cloud copy?"),
                detail: String::from(
                    "The cloud copy and history of this sync group are deleted. \
                     Settings sync turns off on this device; your local settings stay in place. \
                     The other devices of this group ask before they sync again, \
                     and upload their settings again if you accept there.",
                ),
                confirm: "Erase",
            },
            SyncedSettingsErasureScope::Account => Confirmation {
                message: String::from("Erase all your cloud copies?"),
                detail: String::from(
                    "The cloud copies and history of every sync group on your account are deleted. \
                     Settings sync turns off on this device; your local settings stay in place. \
                     Your other devices ask before they sync again, \
                     and upload their settings again if you accept there.",
                ),
                confirm: "Erase All",
            },
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.erase_cloud_data(scope, account_id, expected_group_id, cx)
        });
    }

    fn set_enabled(&mut self, enabled: bool, window: &mut Window, cx: &mut Context<Self>) {
        self.run_operation(None, window, cx, move |_, cx| {
            set_sync_enabled(enabled, <dyn Fs>::global(cx), cx)
        });
    }

    fn render_status(&self, cx: &mut Context<Self>) -> Section {
        let engine = self.engine.read(cx);
        let last_error = engine.status().last_error.clone();
        let activity = engine.activity(cx);
        let has_pending_decision = engine.pending_decision().is_some();
        let group_id = engine.state().and_then(|state| state.group_id.clone());
        let server_version = engine
            .state()
            .and_then(|state| state.base.as_ref())
            .map(|base| base.server_version);
        let enabled = activity != SyncActivity::Off;
        let can_retry = activity == SyncActivity::Failing;
        let state = match activity {
            SyncActivity::Off => "Off",
            SyncActivity::FeatureUnavailable => "Not available for this account yet",
            SyncActivity::SignedOut => "Waiting for sign-in",
            SyncActivity::Paused => "Paused, fix settings.json to resume",
            SyncActivity::WaitingForDecision => "Waiting for your choice",
            SyncActivity::Failing => "Failing, see the last error",
            SyncActivity::On => "On",
        };
        let last_synced = engine
            .last_synced_at()
            .map(|time| format_timestamp(OffsetDateTime::from(time)))
            .unwrap_or_else(|| String::from("Not since Zed started"));
        let version = server_version
            .map(|version| version.to_string())
            .unwrap_or_else(|| String::from("Unknown"));
        let sync_group = match (&group_id, &self.hosts) {
            (None, _) => String::from("None"),
            (Some(group_id), Some(hosts)) => hosts_by_group(&hosts.hosts)
                .get(group_id.as_str())
                .map_or_else(
                    || String::from("Joined"),
                    |group_hosts| group_label(group_hosts),
                ),
            (Some(_), None) => String::from(unavailable_text(self.loading)),
        };
        Section::new()
            .header(SectionHeader::new("Status"))
            .child(render_property("Settings sync", state))
            .child(render_property("Last synced", last_synced))
            .child(render_property("Cloud version", version))
            .child(render_property("Sync group", sync_group))
            .when_some(last_error, |section, error| {
                section.child(render_property("Last error", error))
            })
            .child(
                h_flex()
                    .debug_selector(|| String::from("settings-sync-status-buttons"))
                    .flex_wrap()
                    .gap_2()
                    .child(
                        Button::new(
                            "settings-sync-toggle",
                            if enabled {
                                "Turn Off Settings Sync"
                            } else {
                                "Turn On Settings Sync"
                            },
                        )
                        .style(ButtonStyle::Outlined)
                        .disabled(self.operation_in_flight)
                        .on_click(cx.listener(
                            move |modal, _, window, cx| modal.set_enabled(!enabled, window, cx),
                        )),
                    )
                    .when(can_retry, |buttons| {
                        buttons.child(
                            Button::new("settings-sync-retry", "Retry")
                                .style(ButtonStyle::Filled)
                                .on_click(cx.listener(|modal, _, _, cx| {
                                    modal.engine.update(cx, |engine, cx| engine.retry(cx))
                                })),
                        )
                    })
                    .when(has_pending_decision, |buttons| {
                        buttons.child(
                            Button::new("settings-sync-review-decision", "Review Pending Choice")
                                .style(ButtonStyle::Filled)
                                .on_click(cx.listener(|modal, _, window, cx| {
                                    let window = window.window_handle();
                                    open_decision_modal(modal.engine.clone(), Some(window), cx)
                                })),
                        )
                    }),
            )
    }

    fn render_conflicts(&self, cx: &mut Context<Self>) -> Option<Section> {
        let batch = self.engine.read(cx).recent_conflicts()?;
        let disabled = self.operation_in_flight;
        let mut section = Section::new().header(SectionHeader::new("Recent Conflicts"));
        for (index, conflict) in batch.conflicts.iter().take(MAX_CHANGE_LINES).enumerate() {
            let path = conflict.path.clone();
            section = section.child(
                h_flex()
                    .justify_between()
                    .gap_2()
                    .child(
                        v_flex()
                            .min_w_0()
                            .child(
                                Label::new(conflict.path.to_string())
                                    .size(LabelSize::Small)
                                    .buffer_font(cx),
                            )
                            .child(
                                Label::new(format_conflict(conflict))
                                    .size(LabelSize::XSmall)
                                    .color(Color::Muted),
                            ),
                    )
                    .child(
                        Button::new(("settings-sync-use-mine", index), "Use Mine")
                            .style(ButtonStyle::Outlined)
                            .label_size(LabelSize::Small)
                            .disabled(disabled)
                            .on_click(cx.listener(move |modal, _, window, cx| {
                                let path = path.clone();
                                modal.run_operation(None, window, cx, move |engine, cx| {
                                    engine.revert_conflicts(&[path], cx)
                                })
                            })),
                    ),
            );
        }
        Some(section.children(hidden_lines(batch.conflicts.len()).map(muted_label)))
    }

    fn render_devices(&self, this_system_id: Option<&str>, cx: &mut Context<Self>) -> Section {
        let section = Section::new().header(SectionHeader::new("Devices"));
        let Some(hosts) = self.hosts.as_ref().map(|hosts| &hosts.hosts) else {
            return section.child(muted_label(unavailable_text(self.loading)));
        };
        if hosts.is_empty() {
            return section.child(muted_label("No devices sync settings yet."));
        }
        let this_group = hosts
            .iter()
            .find(|host| Some(host.system_id.as_str()) == this_system_id)
            .map(|host| host.group_id.as_str());
        let mut other_groups = 0;
        let groups = hosts_by_group(hosts)
            .into_iter()
            .map(|(group_id, group_hosts)| {
                let number = (this_group != Some(group_id)).then(|| {
                    other_groups += 1;
                    other_groups
                });
                (group_id, number, group_hosts)
            })
            .collect::<Vec<_>>();
        let move_targets = groups
            .iter()
            .filter_map(|(group_id, number, _)| {
                let number = (*number)?;
                Some(MoveTarget {
                    group: SyncedSettingsGroupTarget::Existing {
                        group_id: group_id.to_string(),
                    },
                    button: format!("Move to Other Sync Group {number}"),
                    question: format!("Move this device to other sync group {number}?"),
                })
            })
            .chain([MoveTarget {
                group: SyncedSettingsGroupTarget::New,
                button: String::from("Move to a New Sync Group"),
                question: String::from("Move this device to a new sync group?"),
            }])
            .collect::<Vec<_>>();
        let mut section = section;
        let mut host_index = 0;
        for (_, number, group_hosts) in groups {
            let heading = match number {
                Some(number) => format!("Other sync group {number}"),
                None => String::from("This device's sync group"),
            };
            section = section.child(muted_label(heading).mt_1());
            for host in group_hosts {
                section = section.child(self.render_host(
                    host_index,
                    host,
                    this_system_id,
                    this_group,
                    &move_targets,
                    cx,
                ));
                host_index += 1;
            }
        }
        section
    }

    fn render_host(
        &self,
        index: usize,
        host: &SyncedSettingsHost,
        this_system_id: Option<&str>,
        this_group: Option<&str>,
        move_targets: &[MoveTarget],
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let is_this_device = this_system_id == Some(host.system_id.as_str());
        let label = &host.label;
        let name = if is_this_device {
            format!("{label} (this device)")
        } else {
            label.clone()
        };
        let last_synced = capitalize(&format_last_synced(host.last_synced_at.as_ref()));
        let details = match host.last_synced_version {
            Some(version) => format!("{last_synced}, version {version}"),
            None => last_synced,
        };
        let this_group_id = this_group
            .filter(|group_id| !is_this_device && *group_id != host.group_id)
            .map(String::from);
        let disabled = self.operation_in_flight || self.loading;

        let row = h_flex()
            .justify_between()
            .gap_2()
            .child(
                v_flex()
                    .min_w_0()
                    .child(Label::new(name).size(LabelSize::Small))
                    .child(
                        Label::new(details)
                            .size(LabelSize::XSmall)
                            .color(Color::Muted),
                    ),
            )
            .child(
                h_flex()
                    .gap_1()
                    .flex_none()
                    .when_some(this_group_id, |buttons, group_id| {
                        let host = host.clone();
                        buttons.child(
                            Button::new(("settings-sync-move-host", index), "Move to This Group")
                                .style(ButtonStyle::Outlined)
                                .label_size(LabelSize::Small)
                                .disabled(disabled)
                                .on_click(cx.listener(move |modal, _, window, cx| {
                                    modal.move_host(host.clone(), group_id.clone(), window, cx)
                                })),
                        )
                    })
                    .when(!is_this_device, |buttons| {
                        let host = host.clone();
                        buttons.child(
                            Button::new(("settings-sync-remove-host", index), "Remove")
                                .style(ButtonStyle::Outlined)
                                .label_size(LabelSize::Small)
                                .disabled(disabled)
                                .on_click(cx.listener(move |modal, _, window, cx| {
                                    modal.remove_host(host.clone(), window, cx)
                                })),
                        )
                    }),
            );
        let move_buttons = move_targets
            .iter()
            .enumerate()
            .map(|(target_index, target)| {
                let group = target.group.clone();
                let question = target.question.clone();
                Button::new(
                    ("settings-sync-move-this-device", target_index),
                    target.button.clone(),
                )
                .style(ButtonStyle::Outlined)
                .label_size(LabelSize::Small)
                .disabled(disabled)
                .on_click(cx.listener(move |modal, _, window, cx| {
                    modal.move_this_device(group.clone(), question.clone(), window, cx)
                }))
            });

        v_flex()
            .gap_1()
            .py_1()
            .child(row)
            .when(is_this_device, |container| {
                container
                    .child(
                        h_flex()
                            .gap_2()
                            .child(
                                div()
                                    .flex_1()
                                    .px_2()
                                    .py_1()
                                    .rounded_sm()
                                    .border_1()
                                    .border_color(cx.theme().colors().border)
                                    .child(self.label_editor.clone()),
                            )
                            .child(
                                Button::new("settings-sync-rename-device", "Rename")
                                    .style(ButtonStyle::Outlined)
                                    .label_size(LabelSize::Small)
                                    .disabled(disabled)
                                    .on_click(cx.listener(|modal, _, window, cx| {
                                        modal.rename_this_device(window, cx)
                                    })),
                            ),
                    )
                    .child(h_flex().flex_wrap().gap_1().children(move_buttons))
            })
            .into_any_element()
    }

    fn render_history(&self, this_system_id: Option<&str>, cx: &mut Context<Self>) -> Section {
        let section = Section::new().header(SectionHeader::new("Recent History"));
        let Some(history) = self.history.as_ref().map(|history| &history.revisions) else {
            return section.child(muted_label(unavailable_text(self.loading)));
        };
        if history.is_empty() {
            return section.child(muted_label("No synced versions yet."));
        }
        let labels = self
            .hosts
            .iter()
            .flat_map(|hosts| &hosts.hosts)
            .map(|host| (host.system_id.as_str(), host.label.as_str()))
            .collect::<BTreeMap<_, _>>();
        let disabled = self.operation_in_flight
            || self.loading
            || self.engine.read(cx).activity(cx) != SyncActivity::On;
        let mut section = section;
        for (index, revision) in history.iter().enumerate() {
            let system_id = revision.system_id.as_str();
            let device = if Some(system_id) == this_system_id {
                "this device"
            } else {
                labels.get(system_id).copied().unwrap_or("unknown device")
            };
            let version = revision.version;
            let time = format_cloud_timestamp(&revision.created_at);
            section = section.child(
                h_flex()
                    .justify_between()
                    .gap_2()
                    .child(
                        Label::new(format!("Version {version}, {time}, from {device}"))
                            .size(LabelSize::Small)
                            .truncate(),
                    )
                    .child(
                        Button::new(("settings-sync-restore", index), "Restore")
                            .style(ButtonStyle::Outlined)
                            .label_size(LabelSize::Small)
                            .disabled(disabled)
                            .on_click(cx.listener(move |modal, _, window, cx| {
                                modal.restore_revision(version, window, cx)
                            })),
                    ),
            );
        }
        section
    }

    fn render_erase(&self, has_group: bool, cx: &mut Context<Self>) -> Section {
        let disabled = self.operation_in_flight || self.loading;
        Section::new()
            .header(SectionHeader::new("Cloud Data"))
            .child(
                h_flex()
                    .flex_wrap()
                    .gap_2()
                    .when(has_group, |buttons| {
                        buttons.child(
                            Button::new(
                                "settings-sync-erase-group",
                                "Erase This Group's Cloud Copy",
                            )
                            .style(ButtonStyle::Outlined)
                            .color(Color::Error)
                            .disabled(disabled)
                            .on_click(cx.listener(
                                |modal, _, window, cx| {
                                    modal.erase(SyncedSettingsErasureScope::Group, window, cx)
                                },
                            )),
                        )
                    })
                    .child(
                        Button::new("settings-sync-erase-account", "Erase All My Cloud Copies")
                            .style(ButtonStyle::Outlined)
                            .color(Color::Error)
                            .disabled(disabled)
                            .on_click(cx.listener(|modal, _, window, cx| {
                                modal.erase(SyncedSettingsErasureScope::Account, window, cx)
                            })),
                    ),
            )
    }
}

impl EventEmitter<DismissEvent> for SettingsSyncStatusModal {}

impl Focusable for SettingsSyncStatusModal {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl ModalView for SettingsSyncStatusModal {}

impl Render for SettingsSyncStatusModal {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let this_system_id = self.engine.read(cx).this_system_id();
        let has_group = self
            .engine
            .read(cx)
            .state()
            .is_some_and(|state| state.group_id.is_some());
        let errors = self
            .operation_error
            .iter()
            .chain(self.load_error.iter())
            .cloned();
        let busy = self.loading || self.operation_in_flight;

        modal_shell("settings-sync-status-modal", rems(40.), window, cx)
            .key_context("SettingsSyncStatusModal")
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::cancel))
            .on_action(cx.listener(Self::confirm))
            .child(
                ModalHeader::new()
                    .headline("Settings Sync")
                    .show_dismiss_button(true),
            )
            .child(
                modal_body("settings-sync-status-body", &self.scroll_handle, cx)
                    .child(self.render_status(cx))
                    .children(self.render_conflicts(cx))
                    .child(self.render_devices(this_system_id.as_deref(), cx))
                    .child(self.render_history(this_system_id.as_deref(), cx))
                    .child(self.render_erase(has_group, cx))
                    .child(Section::new().child(render_exclusions(&self.exclusions))),
            )
            .children(render_errors(errors, cx))
            .child(ModalFooter::new().end_slot::<Label>(busy.then(|| muted_label("Working…"))))
    }
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, sync::Arc, time::Duration};

    use cloud_api_client::SyncedSettings;
    use fs::FakeFs;
    use futures::channel::oneshot;
    use gpui::{
        Bounds, Decorations, Point, ScrollDelta, ScrollEvent, TestAppContext, Tiling,
        UpdateGlobal as _, VisualTestContext, size,
    };
    use http_client::StatusCode;
    use parking_lot::{Mutex, MutexGuard};
    use project::Project;
    use semver::Version;
    use serde_json::json;
    use settings_sync::{FakeSettingsSyncBackend, FakeSettingsSyncServer};
    use workspace::AppState;

    use super::*;
    use crate::zed::open_url_modal::OpenUrlModal;
    use crate::zed::settings_sync_notifications::{
        self, SettingsSyncConflictsNotification, SettingsSyncErasedNotification,
        SettingsSyncFailedNotification, SettingsSyncMigrationRequiredNotification,
        SettingsSyncPausedNotification, SettingsSyncUpdateRequiredNotification,
    };

    static PROCESS_WIDE_APP_NOTIFICATIONS: Mutex<()> = Mutex::new(());

    thread_local! {
        static ONE_TEST_AT_A_TIME: MutexGuard<'static, ()> = PROCESS_WIDE_APP_NOTIFICATIONS.lock();
    }

    #[gpui::test]
    async fn test_open_status_action_opens_a_new_window_or_toggles_the_status_view(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let dispatch_and_list_status_views = |cx: &mut TestAppContext| {
            cx.update(|cx| cx.dispatch_action(&OpenStatus));
            settle(cx);
            cx.windows()
                .into_iter()
                .filter_map(|window| window.downcast::<MultiWorkspace>())
                .map(|window| {
                    window
                        .read_with(cx, |multi_workspace, cx| {
                            let workspace = multi_workspace.workspace().read(cx);
                            workspace
                                .active_modal::<SettingsSyncStatusModal>(cx)
                                .is_some()
                        })
                        .unwrap()
                })
                .collect::<Vec<_>>()
        };
        let opened_in_a_new_window = dispatch_and_list_status_views(cx);

        let other_project = Project::test(fs.clone(), [], cx).await;
        let window = cx
            .windows()
            .into_iter()
            .find_map(|window| window.downcast::<MultiWorkspace>())
            .unwrap();
        let first_workspace = window
            .update(cx, |multi_workspace, window, cx| {
                let workspace = multi_workspace.workspace().clone();
                multi_workspace.test_add_workspace(other_project, window, cx);
                workspace
            })
            .unwrap();
        settle(cx);
        let stays_in_the_hidden_workspace = first_workspace.read_with(cx, |workspace, cx| {
            workspace
                .active_modal::<SettingsSyncStatusModal>(cx)
                .is_some()
        });

        assert_eq!(
            (
                opened_in_a_new_window,
                stays_in_the_hidden_workspace,
                dispatch_and_list_status_views(cx),
                dispatch_and_list_status_views(cx),
            ),
            (vec![true], false, vec![true], vec![false])
        );
    }

    #[gpui::test]
    async fn test_turning_sync_on_opens_consent_and_escape_only_dismisses_it(
        cx: &mut TestAppContext,
    ) {
        let (fs, engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        open_status_modal(&workspace, cx)
            .update_in(cx, |modal, window, cx| modal.set_enabled(true, window, cx));
        settle(cx);
        assert_eq!(
            shown_decision(&workspace, cx),
            Some(PendingDecision::Consent)
        );

        decision_modal(&workspace, cx).update(cx, |modal, cx| modal.turn_off(cx));
        settle(cx);
        assert_eq!(
            (shown_decision(&workspace, cx), read_settings(&fs).await),
            (None, json!({ "settings_sync": { "enabled": false } }))
        );

        turn_sync_on(cx).await;
        cx.dispatch_action(menu::Cancel);
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                engine.read_with(cx, |engine, _| engine.pending_decision().cloned()),
                has_notification::<SettingsSyncDecisionNotification>(&workspace, cx),
                read_settings(&fs).await,
            ),
            (
                None,
                Some(PendingDecision::Consent),
                true,
                json!({ "settings_sync": { "enabled": true } }),
            )
        );

        cx.deactivate_window();
        cx.update(|window, cx| {
            open_decision_modal(engine.clone(), Some(window.window_handle()), cx)
        });
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                has_notification::<SettingsSyncDecisionNotification>(&workspace, cx),
            ),
            (Some(PendingDecision::Consent), false)
        );

        cx.dispatch_action(menu::Cancel);
        settle(cx);
        cx.update(|_, cx| set_sync_enabled(false, <dyn Fs>::global(cx), cx))
            .await
            .unwrap();
        settle(cx);
        assert_eq!(
            (
                engine.read_with(cx, |engine, _| engine.pending_decision().cloned()),
                has_notification::<SettingsSyncDecisionNotification>(&workspace, cx),
            ),
            (None, false)
        );
    }

    #[gpui::test]
    async fn test_decision_raised_while_no_window_is_active_is_offered_in_every_workspace(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let mut first_cx = cx.clone();
        let mut later_cx = cx.clone();
        let (first_workspace, first_cx) = add_workspace(&fs, &mut first_cx).await;
        let (second_workspace, cx) = add_workspace(&fs, cx).await;
        cx.deactivate_window();
        turn_sync_on(cx).await;
        let (later_workspace, later_cx) = add_workspace(&fs, &mut later_cx).await;
        assert_eq!(
            [
                (&first_workspace, first_cx),
                (&second_workspace, cx),
                (&later_workspace, later_cx),
            ]
            .map(|(workspace, cx)| {
                (
                    shown_decision(workspace, cx),
                    has_notification::<SettingsSyncDecisionNotification>(workspace, cx),
                )
            }),
            [(None, true), (None, true), (None, true)]
        );
    }

    #[gpui::test]
    async fn test_decision_raised_behind_another_modal_is_offered_as_a_notification(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        workspace.update_in(cx, |workspace, window, cx| {
            workspace.toggle_modal(window, cx, |window, cx| OpenUrlModal::new(window, cx))
        });
        turn_sync_on(cx).await;
        assert_eq!(
            (
                workspace.read_with(cx, |workspace, cx| {
                    workspace.active_modal::<OpenUrlModal>(cx).is_some()
                }),
                shown_decision(&workspace, cx),
                has_notification::<SettingsSyncDecisionNotification>(&workspace, cx),
            ),
            (true, None, true)
        );
    }

    #[gpui::test]
    async fn test_pending_decision_is_offered_after_its_window_closes(cx: &mut TestAppContext) {
        let (fs, engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let mut other_cx = cx.clone();
        let (other_workspace, other_cx) = add_workspace(&fs, &mut other_cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        turn_sync_on(cx).await;
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                has_notification::<SettingsSyncDecisionNotification>(&other_workspace, other_cx),
            ),
            (Some(PendingDecision::Consent), false)
        );

        drop(workspace);
        cx.update(|window, _| window.remove_window());
        settle(other_cx);
        assert_eq!(
            (
                engine.read_with(other_cx, |engine, _| engine.pending_decision().cloned()),
                shown_decision(&other_workspace, other_cx),
                has_notification::<SettingsSyncDecisionNotification>(&other_workspace, other_cx),
            ),
            (Some(PendingDecision::Consent), None, true)
        );
    }

    #[gpui::test]
    async fn test_pending_decision_is_offered_after_its_workspace_is_hidden(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let other_project = Project::test(fs.clone(), [], cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        turn_sync_on(cx).await;
        assert_eq!(
            shown_decision(&workspace, cx),
            Some(PendingDecision::Consent)
        );

        let other_workspace = cx
            .update(|window, _| window.root::<MultiWorkspace>().flatten())
            .unwrap()
            .update_in(cx, |multi_workspace, window, cx| {
                multi_workspace.test_add_workspace(other_project, window, cx)
            });
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                shown_decision(&other_workspace, cx),
                has_notification::<SettingsSyncDecisionNotification>(&other_workspace, cx),
            ),
            (None, None, true)
        );
    }

    #[gpui::test]
    async fn test_paused_and_erased_notifications_are_dismissed(cx: &mut TestAppContext) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        let synced = server.doc().unwrap();
        server.set_doc(SyncedSettings {
            version: synced.version + 1,
            doc: json!({ "tab_size": 8 }),
            ..synced
        });
        fs.atomic_write(
            paths::settings_file().clone(),
            r#"{ "settings_sync": { "enabled": true }, "tab_size": 2, "tab_size": 5 }"#.to_string(),
        )
        .await
        .unwrap();
        settle(cx);
        assert_eq!(paused_and_erased_shown(&workspace, cx), (true, false));

        set_flag_override("off", cx);
        cx.run_until_parked();
        let shown_without_the_flag = paused_and_erased_shown(&workspace, cx);
        set_flag_override("on", cx);
        settle(cx);
        assert_eq!(
            (
                shown_without_the_flag,
                paused_and_erased_shown(&workspace, cx)
            ),
            ((false, false), (true, false))
        );

        let account_id = engine
            .read_with(cx, |engine, _| engine.account_id())
            .unwrap();
        engine
            .update(cx, |engine, cx| {
                engine.erase_cloud_data(SyncedSettingsErasureScope::Account, account_id, None, cx)
            })
            .await
            .unwrap();
        settle(cx);
        assert_eq!(paused_and_erased_shown(&workspace, cx), (false, true));

        turn_sync_on(cx).await;
        assert_eq!(paused_and_erased_shown(&workspace, cx), (false, false));
    }

    #[gpui::test]
    async fn test_failure_and_conflict_notifications_are_shown_until_their_cause_is_gone(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        let synced = server.doc().unwrap();
        server.set_doc(SyncedSettings {
            version: synced.version + 1,
            doc: json!({ "tab_size": 8 }),
            ..synced
        });
        server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 2 }),
        )
        .await;
        settle(cx);
        assert_eq!(failed_and_conflicts_shown(&workspace, cx), (true, false));

        server.set_fetch_failure(Some(StatusCode::FORBIDDEN));
        settle(cx);
        settle(cx);
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert_eq!(
            cx.debug_bounds(
                "Settings sync failed: fetching synced settings: fake returned 403 Forbidden"
            )
            .map(|bounds| bounds.size.height > px(0.)),
            Some(true)
        );

        server.set_fetch_failure(None);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        let conflicts = engine.read_with(cx, |engine, _| {
            engine
                .recent_conflicts()
                .map(|batch| batch.conflicts.clone())
                .unwrap_or_default()
        });
        assert_eq!(
            (
                conflicts.iter().map(format_conflict).collect::<Vec<_>>(),
                failed_and_conflicts_shown(&workspace, cx),
            ),
            (vec![String::from("kept 8; yours was 2")], (false, true))
        );

        let paths = conflicts
            .into_iter()
            .map(|conflict| conflict.path)
            .collect::<Vec<_>>();
        engine
            .update(cx, |engine, cx| engine.revert_conflicts(&paths, cx))
            .await
            .unwrap();
        settle(cx);
        assert_eq!(failed_and_conflicts_shown(&workspace, cx), (false, false));

        let synced = server.doc().unwrap();
        server.set_doc(SyncedSettings {
            version: synced.version + 1,
            schema_epoch: synced.schema_epoch + 1,
            ..synced
        });
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        let update_required_shown =
            has_notification::<SettingsSyncUpdateRequiredNotification>(&workspace, cx);
        server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 4 }),
        )
        .await;
        settle(cx);
        assert_eq!(
            (
                update_required_shown,
                has_notification::<SettingsSyncUpdateRequiredNotification>(&workspace, cx),
                has_notification::<SettingsSyncFailedNotification>(&workspace, cx),
            ),
            (true, false, true)
        );
    }

    #[gpui::test]
    async fn test_deprecated_settings_notification_returns_after_a_refused_update_and_goes_with_its_cause(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, _engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        let legacy_settings = json!({
            "settings_sync": {
                "enabled": true,
                "exclude": ["/context_servers/private/command/args"]
            },
            "context_servers": {
                "private": { "command": { "path": "server", "args": ["--token=SECRET"] } }
            }
        });
        write_settings(&fs, legacy_settings.clone()).await;
        settle(cx);
        let shown = has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx);

        cx.update(|_, cx| {
            dismiss_app_notification(
                &NotificationId::unique::<SettingsSyncMigrationRequiredNotification>(),
                cx,
            );
            settings_sync_notifications::migrate_settings_file(cx);
        });
        settle(cx);
        let legacy_text = fs.load(paths::settings_file()).await.unwrap();
        let refusal = settings_sync::ensure_migration_keeps_exclusions(
            &legacy_text,
            &migrator::migrate_settings(&legacy_text).unwrap().unwrap(),
        )
        .unwrap_err();
        let after_refused_update = (
            has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx),
            copyable_messages(&workspace, cx),
            read_settings(&fs).await == legacy_settings,
        );

        server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 2 }),
        )
        .await;
        settle(cx);
        assert_eq!(
            (
                shown,
                after_refused_update,
                has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx),
                has_notification::<SettingsSyncFailedNotification>(&workspace, cx),
            ),
            (
                true,
                (
                    true,
                    vec![SharedString::from(format!("Settings sync: {refusal}"))],
                    true
                ),
                false,
                true
            )
        );
    }

    #[gpui::test]
    async fn test_status_view_error_becomes_a_notification_when_a_decision_replaces_the_view(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        start_failing_operation(&open_status_modal(&workspace, cx), cx)
            .send(())
            .unwrap();
        settle(cx);
        let notified_before_the_decision =
            has_notification::<SettingsSyncOperationFailedNotification>(&workspace, cx);

        turn_sync_on(cx).await;
        assert_eq!(
            (
                notified_before_the_decision,
                shown_decision(&workspace, cx),
                has_notification::<SettingsSyncOperationFailedNotification>(&workspace, cx),
            ),
            (false, Some(PendingDecision::Consent), true)
        );
    }

    #[gpui::test]
    async fn test_erase_failure_stays_visible_when_a_decision_replaces_the_status_view(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, _engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        let synced = server.doc().is_some();
        fs.atomic_write(
            paths::settings_file().clone(),
            String::from("{ \"settings_sync\": { \"enabled\": true }, unfinished"),
        )
        .await
        .unwrap();
        settle(cx);

        open_status_modal(&workspace, cx).update_in(cx, |modal, window, cx| {
            modal.erase(SyncedSettingsErasureScope::Account, window, cx)
        });
        answer_prompt("Erase All", cx);
        assert_eq!(
            (
                synced,
                server.doc(),
                shown_decision(&workspace, cx),
                has_notification::<SettingsSyncOperationFailedNotification>(&workspace, cx),
            ),
            (true, None, Some(PendingDecision::Consent), true)
        );
    }

    #[gpui::test]
    async fn test_operation_failure_is_shown_in_the_remaining_window_after_its_window_closes(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let mut other_cx = cx.clone();
        let (other_workspace, other_cx) = add_workspace(&fs, &mut other_cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        let fail_tx = start_failing_operation(&open_status_modal(&workspace, cx), cx);

        drop(workspace);
        cx.update(|window, _| window.remove_window());
        settle(other_cx);
        let operation_outlived_its_window = fail_tx.send(()).is_ok();
        settle(other_cx);
        assert_eq!(
            (
                operation_outlived_its_window,
                has_notification::<SettingsSyncOperationFailedNotification>(
                    &other_workspace,
                    other_cx
                ),
            ),
            (true, true)
        );
    }

    #[gpui::test]
    async fn test_operation_failure_is_shown_once_and_as_a_notification_if_its_workspace_is_hidden(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let other_project = Project::test(fs.clone(), [], cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        let modal = open_status_modal(&workspace, cx);
        start_failing_operation(&modal, cx).send(()).unwrap();
        settle(cx);
        assert_eq!(
            (
                modal.read_with(cx, |modal, _| modal.operation_error.clone()),
                has_notification::<SettingsSyncOperationFailedNotification>(&workspace, cx),
            ),
            (Some(SharedString::from("Operation failed")), false)
        );

        let fail_tx = start_failing_operation(&modal, cx);
        drop(modal);
        let other_workspace = cx
            .update(|window, _| window.root::<MultiWorkspace>().flatten())
            .unwrap()
            .update_in(cx, |multi_workspace, window, cx| {
                multi_workspace.test_add_workspace(other_project, window, cx)
            });
        settle(cx);
        let status_view_stayed_open = workspace.read_with(cx, |workspace, cx| {
            workspace
                .active_modal::<SettingsSyncStatusModal>(cx)
                .is_some()
        });
        fail_tx.send(()).unwrap();
        settle(cx);
        assert_eq!(
            (
                status_view_stayed_open,
                has_notification::<SettingsSyncOperationFailedNotification>(&other_workspace, cx),
            ),
            (false, true)
        );
    }

    #[gpui::test]
    async fn test_join_failure_stays_visible_when_the_device_list_changes(cx: &mut TestAppContext) {
        let backend = Arc::<FakeSettingsSyncBackend>::default();
        let server = FakeSettingsSyncServer::unregistered(Arc::clone(&backend));
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        let account_id = engine.read_with(cx, |engine, _| engine.account_id());
        decision_modal(&workspace, cx).update(cx, |modal, cx| {
            modal.join_group(SyncedSettingsGroupTarget::New, cx)
        });
        server.set_account(None, None);
        settle(cx);

        let _other_device = FakeSettingsSyncServer::in_group(backend, "home");
        server.set_account(account_id, None);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert_eq!(
            decision_modal(&workspace, cx).read_with(cx, |modal, _| {
                let Some(PendingDecision::JoinGroup { hosts, .. }) = &modal.decision else {
                    return None;
                };
                Some((hosts.len(), modal.error.clone()))
            }),
            Some((1, Some(SharedString::from("Not signed in"))))
        );
    }

    #[gpui::test]
    async fn test_a_long_error_wraps_inside_the_status_view_and_the_decision_dialog(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        let window = Bounds::new(Point::default(), gpui::size(px(1100.), px(560.)));
        cx.simulate_resize(window.size);
        let errors = [4, 8].map(|repetitions| {
            SharedString::from(
                "Another change of this account is in progress, try again: cloud.zed.dev returned 423 Locked. "
                    .repeat(repetitions),
            )
        });

        let smallest_window = size(px(360.), px(240.));

        let status_view = open_status_modal(&workspace, cx);
        let status_view_rows = errors.clone().map(|error| {
            status_view.update(cx, |modal, cx| {
                modal.operation_error = Some(error);
                cx.notify();
            });
            modal_and_error_bounds("settings-sync-status-modal", cx)
        });
        cx.simulate_resize(smallest_window);
        let (smallest_status_view, _) = modal_and_error_bounds("settings-sync-status-modal", cx);
        cx.simulate_resize(window.size);
        turn_sync_on(cx).await;
        let decision_dialog = decision_modal(&workspace, cx);
        let decision_dialog_rows = errors.map(|error| {
            decision_dialog.update(cx, |modal, cx| {
                modal.error = Some(error);
                cx.notify();
            });
            modal_and_error_bounds("settings-sync-decision-modal", cx)
        });
        cx.simulate_resize(smallest_window);
        let window_handle = cx.update(|window, _| window.window_handle());
        cx.simulate_window_decorations_change(
            window_handle,
            Decorations::Client {
                tiling: Tiling::default(),
            },
        );
        cx.run_until_parked();
        let (decorated_decision_dialog, _) =
            modal_and_error_bounds("settings-sync-decision-modal", cx);

        assert_eq!(
            [status_view_rows, decision_dialog_rows].map(
                |[(_, shorter_error), (modal, longer_error)]| {
                    (
                        window.intersect(&modal) == modal,
                        window.bottom() - modal.bottom(),
                        modal.intersect(&longer_error) == longer_error,
                        longer_error.size.height > shorter_error.size.height,
                    )
                }
            ),
            [(true, px(20.), true, true); 2]
        );
        assert_eq!(
            [smallest_status_view, decorated_decision_dialog]
                .map(|modal| (modal.origin, modal.size)),
            [
                (gpui::point(px(10.), px(70.)), size(px(340.), px(150.))),
                (gpui::point(px(20.), px(81.)), size(px(320.), px(130.))),
            ]
        );
    }

    #[gpui::test]
    async fn test_each_excluded_setting_has_its_lines_in_the_status_view_and_the_consent_dialog(
        cx: &mut TestAppContext,
    ) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        cx.simulate_resize(gpui::size(px(1100.), px(560.)));
        let user_exclusions = [
            Vec::new(),
            Vec::from(["/zzz/a".to_string()]),
            Vec::from(["/zzz/a".to_string(), "/zzz/b".to_string()]),
            Vec::from([format!("/zzz/{}", "a".repeat(240))]),
            (0..=MAX_CHANGE_LINES)
                .map(|index| format!("/zzz/{index}"))
                .collect(),
        ];
        let scroll_ranges = |scroll_handle: ScrollHandle, cx: &mut VisualTestContext| {
            let ranges = user_exclusions.clone().map(|exclusions| {
                cx.update(|_, cx| {
                    SettingsStore::update_global(cx, |store, cx| {
                        store.update_user_settings(cx, |content| {
                            content.settings_sync.get_or_insert_default().exclude =
                                Some(exclusions);
                        });
                    });
                });
                cx.update(|window, cx| window.draw(cx).clear(cx));
                scroll_handle.max_offset().y
            });
            scroll_handle.scroll_to_bottom();
            cx.update(|window, cx| window.draw(cx).clear(cx));
            let list = cx.debug_bounds("settings-sync-exclusions").unwrap();
            (ranges, scroll_handle.bounds().bottom() - list.bottom())
        };

        let status_view = open_status_modal(&workspace, cx);
        let status_view_body = status_view.read_with(cx, |modal, _| modal.scroll_handle.clone());
        cx.update(|window, cx| window.draw(cx).clear(cx));
        let buttons = cx.debug_bounds("settings-sync-status-buttons").unwrap();
        assert_eq!(status_view_body.bounds().intersect(&buttons), buttons);
        let status_view_ranges = scroll_ranges(status_view_body, cx);
        turn_sync_on(cx).await;
        let consent_dialog = decision_modal(&workspace, cx);
        let consent_dialog_ranges = scroll_ranges(
            consent_dialog.read_with(cx, |modal, _| modal.scroll_handle.clone()),
            cx,
        );

        assert_eq!(
            [status_view_ranges, consent_dialog_ranges].map(
                |(
                    [
                        no_user_exclusion,
                        one_exclusion,
                        two_exclusions,
                        long_exclusion,
                        many_exclusions,
                    ],
                    space_below_the_list,
                )| {
                    let line = one_exclusion - no_user_exclusion;
                    (
                        line > px(0.),
                        two_exclusions - one_exclusion == line,
                        long_exclusion - no_user_exclusion > line,
                        many_exclusions - no_user_exclusion > line * MAX_CHANGE_LINES as f32,
                        space_below_the_list < line,
                    )
                }
            ),
            [(true, true, true, true, true); 2]
        );
    }

    #[gpui::test]
    async fn test_decision_dialog_joins_the_chosen_group_and_replaces_local_settings(
        cx: &mut TestAppContext,
    ) {
        let backend = Arc::<FakeSettingsSyncBackend>::default();
        let other_device = FakeSettingsSyncServer::in_group(Arc::clone(&backend), "home");
        other_device.set_doc(SyncedSettings {
            version: 1,
            schema_epoch: 0,
            doc: json!({ "tab_size": 8, "base_keymap": "Atom" }),
            updated_by_system_id: String::from("system-0"),
            provenance: BTreeMap::new(),
        });
        let server = FakeSettingsSyncServer::unregistered(backend);
        let (fs, _engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        write_settings(&fs, json!({ "tab_size": 2, "vim_mode": true })).await;
        cx.simulate_resize(size(px(360.), px(240.)));
        let body_height = |cx: &mut VisualTestContext| {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            decision_modal(&workspace, cx)
                .read_with(cx, |modal, _| modal.scroll_handle.bounds().size.height)
        };
        turn_sync_on(cx).await;
        let consent_body = body_height(cx);
        decision_modal(&workspace, cx).update(cx, |modal, cx| modal.accept_consent(cx));
        settle(cx);
        let join_body = body_height(cx);
        decision_modal(&workspace, cx).update(cx, |modal, cx| {
            modal.join_group(
                SyncedSettingsGroupTarget::Existing {
                    group_id: String::from("home"),
                },
                cx,
            )
        });
        settle(cx);
        assert_eq!(
            (join_body, body_height(cx), consent_body > px(0.)),
            (consent_body, consent_body, true)
        );
        cx.update(|_, cx| {
            SettingsStore::update_global(cx, |store, cx| {
                store.update_user_settings(cx, |content| {
                    content.theme.ui_font_size = Some(24.0.into());
                });
            });
        });
        let title_margins = |cx: &mut VisualTestContext| {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            let dialog = cx.debug_bounds("settings-sync-decision-modal").unwrap();
            [
                "settings-sync-first-sync-title-0",
                "settings-sync-first-sync-title-1",
                "settings-sync-first-sync-title-2",
            ]
            .map(|title| dialog.right() - cx.debug_bounds(title).unwrap().right())
        };
        cx.simulate_resize(size(px(1100.), px(560.)));
        let wide_title_margins = title_margins(cx);
        cx.simulate_resize(size(px(360.), px(240.)));
        assert_eq!(title_margins(cx), wide_title_margins);
        for _ in 0..2 {
            cx.simulate_event(ScrollEvent {
                position: gpui::point(px(180.), px(130.)),
                delta: ScrollDelta::Pixels(gpui::point(px(0.), px(-10000.))),
                ..ScrollEvent::default()
            });
            cx.update(|window, cx| window.draw(cx).clear(cx));
        }
        let dialog = cx.debug_bounds("settings-sync-decision-modal").unwrap();
        let body =
            decision_modal(&workspace, cx).read_with(cx, |modal, _| modal.scroll_handle.clone());
        assert_eq!(
            (
                dialog.size.height,
                body.bounds().size.height,
                body.offset().y < px(0.),
                body.offset().y,
                dialog.bottom() - body.bounds().bottom(),
            ),
            (px(100.), px(96.), true, -body.max_offset().y, px(57.))
        );
        decision_modal(&workspace, cx).update(cx, |modal, cx| {
            modal.choose_first_sync(FirstSyncChoice::ReplaceLocal, cx)
        });
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                read_settings(&fs).await,
                server.group_id(),
                server.doc().map(|synced| (synced.version, synced.doc)),
            ),
            (
                None,
                json!({
                    "settings_sync": { "enabled": true },
                    "tab_size": 8,
                    "base_keymap": "Atom",
                }),
                Some(String::from("home")),
                Some((1, json!({ "tab_size": 8, "base_keymap": "Atom" }))),
            )
        );
    }

    #[gpui::test]
    async fn test_first_sync_preview_lists_at_most_200_changes(cx: &mut TestAppContext) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        let languages = (0..=MAX_CHANGE_LINES)
            .map(|index| (format!("Language{index:03}"), json!({ "tab_size": 2 })))
            .collect::<serde_json::Map<_, _>>();
        write_settings(&fs, json!({ "languages": languages })).await;
        enable_and_consent(&workspace, cx).await;

        let options = workspace.read_with(cx, |workspace, cx| {
            let modal = workspace.active_modal::<SettingsSyncDecisionModal>(cx)?;
            let options = &modal.read(cx).first_sync_options;
            Some(
                options
                    .iter()
                    .map(|option| {
                        (
                            option.choice,
                            option.local_changes.clone(),
                            option.remote_changes.clone(),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
        });
        let mut uploads = (0..MAX_CHANGE_LINES)
            .map(|index| {
                SharedString::from(format!("add /languages/Language{index:03}/tab_size = 2"))
            })
            .collect::<Vec<_>>();
        uploads.push(SharedString::from("and 1 more"));
        assert_eq!(
            options,
            Some(vec![(FirstSyncChoice::ReplaceRemote, Vec::new(), uploads)])
        );
    }

    #[gpui::test]
    async fn test_rename_shows_the_trimmed_device_name(cx: &mut TestAppContext) {
        let (fs, _engine) = init_test(FakeSettingsSyncServer::new(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        let modal = open_status_modal(&workspace, cx);
        modal.update_in(cx, |modal, window, cx| {
            modal
                .label_editor
                .update(cx, |editor, cx| editor.set_text(" laptop ", window, cx));
            modal.rename_this_device(window, cx);
        });
        settle(cx);
        assert_eq!(
            modal.read_with(cx, |modal, cx| {
                (
                    modal.this_host(cx).map(|host| host.label.clone()),
                    modal.label_editor.read(cx).text(cx),
                )
            }),
            (Some(String::from("laptop")), String::from("laptop"))
        );
    }

    #[gpui::test]
    async fn test_status_view_loads_the_devices_of_an_account_that_signs_in_while_the_sync_is_off(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        let modal = open_status_modal(&workspace, cx);
        let first_account = engine.read_with(cx, |engine, _| engine.account_id());
        let loaded_for_the_first_account =
            modal.read_with(cx, |modal, _| modal.hosts_account_id()) == first_account;
        let other_account = first_account.map(|account_id| account_id + 1);

        server.set_account(other_account, None);
        cx.update(|_, cx| cx.update_flags(true, Vec::new()));
        settle(cx);

        assert_eq!(
            (
                loaded_for_the_first_account,
                modal.read_with(cx, |modal, _| modal.hosts_account_id())
            ),
            (true, other_account)
        );
    }

    #[gpui::test]
    async fn test_status_view_operations_send_their_device_version_and_scope(
        cx: &mut TestAppContext,
    ) {
        let backend = Arc::<FakeSettingsSyncBackend>::default();
        let server = FakeSettingsSyncServer::in_group(Arc::clone(&backend), "home");
        for _ in 0..2 {
            FakeSettingsSyncServer::in_group(Arc::clone(&backend), "work");
        }
        let (fs, _engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&workspace, cx).await;
        for tab_size in [2, 4] {
            write_settings(
                &fs,
                json!({ "settings_sync": { "enabled": true }, "tab_size": tab_size }),
            )
            .await;
            settle(cx);
        }
        let modal = open_status_modal(&workspace, cx);
        let rows = modal.read_with(cx, |modal, _| modal.hosts.as_ref().unwrap().hosts.clone());
        let cloud_hosts = |cx: &mut VisualTestContext| {
            modal.read_with(cx, |modal, _| {
                let hosts = &modal.hosts.as_ref().unwrap().hosts;
                hosts
                    .iter()
                    .map(|host| format!("{} in {}", host.system_id, host.group_id))
                    .collect::<Vec<_>>()
            })
        };

        modal.update_in(cx, |modal, window, cx| {
            modal.remove_host(rows[2].clone(), window, cx)
        });
        answer_prompt("Remove", cx);
        assert_eq!(cloud_hosts(cx), ["system-0 in home", "system-1 in work"]);

        modal.update_in(cx, |modal, window, cx| {
            modal.move_host(rows[1].clone(), String::from("home"), window, cx)
        });
        answer_prompt("Move", cx);
        assert_eq!(
            modal.read_with(cx, |modal, _| modal.operation_error.clone()),
            Some(SharedString::from("The fake server does not move devices"))
        );

        modal.update_in(cx, |modal, window, cx| {
            modal.restore_revision(2, window, cx)
        });
        answer_prompt("Restore", cx);
        assert_eq!(
            server.doc().map(|synced| (synced.version, synced.doc)),
            Some((4, json!({ "tab_size": 2 })))
        );

        modal.update_in(cx, |modal, window, cx| {
            modal.erase(SyncedSettingsErasureScope::Group, window, cx)
        });
        answer_prompt("Erase", cx);
        assert_eq!(cloud_hosts(cx), ["system-0 in group-1", "system-1 in work"]);

        modal.update_in(cx, |modal, window, cx| {
            let work = SyncedSettingsGroupTarget::Existing {
                group_id: String::from("work"),
            };
            modal.move_this_device(work, String::from("Move this device?"), window, cx)
        });
        answer_prompt("Move", cx);
        assert_eq!(cloud_hosts(cx), ["system-1 in work", "system-0 in work"]);

        modal.update_in(cx, |modal, window, cx| {
            modal.erase(SyncedSettingsErasureScope::Account, window, cx)
        });
        answer_prompt("Erase All", cx);
        assert_eq!(cloud_hosts(cx), Vec::<String>::new());
    }

    async fn init_test(
        server: Arc<FakeSettingsSyncServer>,
        cx: &mut TestAppContext,
    ) -> (Arc<FakeFs>, Entity<SettingsSyncEngine>) {
        ONE_TEST_AT_A_TIME.with(|_| ());
        let fs = cx.update(|cx| {
            cx.set_global(db::AppDatabase::test_new());
            let app_state = AppState::test(cx);
            AppState::set_global(app_state.clone(), cx);
            release_channel::init(Version::new(0, 0, 0), cx);
            editor::init(cx);
            dismiss_app_notification(
                &NotificationId::unique::<SettingsSyncOperationFailedNotification>(),
                cx,
            );
            app_state.fs.as_fake()
        });
        fs.insert_tree(paths::config_dir(), json!({ "settings.json": "{}" }))
            .await;
        let engine = cx.update(|cx| {
            let state_file_path = PathBuf::from("/settings_sync/state.json");
            let engine = settings_sync::init_test(server, fs.clone(), state_file_path, cx);
            settings_sync_notifications::init(cx);
            cx.set_staff(true);
            engine
        });
        (fs, engine)
    }

    async fn add_workspace<'a>(
        fs: &Arc<FakeFs>,
        cx: &'a mut TestAppContext,
    ) -> (Entity<Workspace>, &'a mut VisualTestContext) {
        let project = Project::test(fs.clone(), [], cx).await;
        let (multi_workspace, cx) =
            cx.add_window_view(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace =
            multi_workspace.read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone());
        (workspace, cx)
    }

    fn settle(cx: &mut TestAppContext) {
        for _ in 0..3 {
            cx.run_until_parked();
            cx.executor().advance_clock(Duration::from_secs(2));
        }
        cx.run_until_parked();
    }

    fn shown_decision(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Option<PendingDecision> {
        workspace.read_with(cx, |workspace, cx| {
            let modal = workspace.active_modal::<SettingsSyncDecisionModal>(cx)?;
            let decision = modal.read(cx).decision.clone();
            Some(decision.expect("the open dialog has no decision"))
        })
    }

    fn has_notification<T: 'static>(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> bool {
        workspace.read_with(cx, |workspace, _| {
            workspace.has_notification(&NotificationId::unique::<T>())
        })
    }

    fn copyable_messages(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Vec<SharedString> {
        workspace.read_with(cx, |workspace, cx| {
            workspace
                .notification_views()
                .into_iter()
                .filter_map(|view| view.downcast::<MessageNotification>().ok())
                .filter_map(|notification| notification.read(cx).copied_text().cloned())
                .collect()
        })
    }

    fn paused_and_erased_shown(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> (bool, bool) {
        (
            has_notification::<SettingsSyncPausedNotification>(workspace, cx),
            has_notification::<SettingsSyncErasedNotification>(workspace, cx),
        )
    }

    fn failed_and_conflicts_shown(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> (bool, bool) {
        (
            has_notification::<SettingsSyncFailedNotification>(workspace, cx),
            has_notification::<SettingsSyncConflictsNotification>(workspace, cx),
        )
    }

    fn set_flag_override(value: &str, cx: &mut VisualTestContext) {
        cx.update(|_, cx| {
            SettingsStore::update_global(cx, |store, cx| {
                store.update_user_settings(cx, |content| {
                    content.feature_flags = Some(settings::FeatureFlagsMap(
                        [("settings-sync".to_string(), value.to_string())]
                            .into_iter()
                            .collect(),
                    ));
                });
            });
        });
    }

    async fn turn_sync_on(cx: &mut VisualTestContext) {
        cx.update(|_, cx| set_sync_enabled(true, <dyn Fs>::global(cx), cx))
            .await
            .unwrap();
        settle(cx);
    }

    async fn enable_and_consent(workspace: &Entity<Workspace>, cx: &mut VisualTestContext) {
        turn_sync_on(cx).await;
        decision_modal(workspace, cx).update(cx, |modal, cx| modal.accept_consent(cx));
        settle(cx);
    }

    fn decision_modal(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Entity<SettingsSyncDecisionModal> {
        workspace
            .read_with(cx, |workspace, cx| {
                workspace.active_modal::<SettingsSyncDecisionModal>(cx)
            })
            .unwrap()
    }

    fn open_status_modal(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Entity<SettingsSyncStatusModal> {
        workspace.update_in(cx, SettingsSyncStatusModal::toggle);
        settle(cx);
        workspace
            .read_with(cx, |workspace, cx| {
                workspace.active_modal::<SettingsSyncStatusModal>(cx)
            })
            .unwrap()
    }

    fn modal_and_error_bounds(
        modal: &'static str,
        cx: &mut VisualTestContext,
    ) -> (Bounds<Pixels>, Bounds<Pixels>) {
        cx.update(|window, cx| window.draw(cx).clear(cx));
        (
            cx.debug_bounds(modal).unwrap(),
            cx.debug_bounds("settings-sync-errors").unwrap(),
        )
    }

    fn start_failing_operation(
        modal: &Entity<SettingsSyncStatusModal>,
        cx: &mut VisualTestContext,
    ) -> oneshot::Sender<()> {
        let (fail_tx, fail_rx) = oneshot::channel::<()>();
        modal.update_in(cx, |modal, window, cx| {
            modal.run_operation(None, window, cx, move |_, cx| {
                cx.background_spawn(async move {
                    fail_rx.await.ok();
                    Err::<(), _>(anyhow::anyhow!("operation failed"))
                })
            })
        });
        cx.run_until_parked();
        fail_tx
    }

    async fn write_settings(fs: &Arc<FakeFs>, settings: serde_json::Value) {
        fs.atomic_write(
            paths::settings_file().clone(),
            serde_json::to_string_pretty(&settings).unwrap(),
        )
        .await
        .unwrap();
    }

    async fn read_settings(fs: &Arc<FakeFs>) -> serde_json::Value {
        let text = fs.load(paths::settings_file()).await.unwrap();
        settings::parse_json_with_comments(&text).unwrap()
    }

    fn answer_prompt(answer: &str, cx: &mut VisualTestContext) {
        cx.run_until_parked();
        cx.simulate_prompt_answer(answer);
        settle(cx);
    }
}
