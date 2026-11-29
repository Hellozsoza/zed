use anyhow::Result;
use fs::Fs;
use gpui::{Action as _, App, AppContext as _, Context, Entity, Task, Window};
use settings_sync::{Conflict, SettingsSyncEngine, SettingsSyncEvent, SyncActivity};
use ui::{Label, prelude::*};
use workspace::notifications::{
    NotificationId, dismiss_app_notification, show_app_notification,
    simple_message_notification::MessageNotification,
};

use super::migrate::write_settings_migration;
use super::settings_sync_ui::{
    self, SettingsSyncDecisionNotification, format_conflict, show_operation_failure,
};

pub fn init(cx: &mut App) {
    let Some(engine) = settings_sync::engine(cx) else {
        return;
    };
    settings_sync_ui::init(cx);
    cx.observe(&engine, |engine, cx| {
        let engine = engine.read(cx);
        let notifications = [
            (
                engine.pending_decision().is_none(),
                NotificationId::unique::<SettingsSyncDecisionNotification>(),
            ),
            (
                engine.activity(cx) != SyncActivity::Off,
                NotificationId::unique::<SettingsSyncErasedNotification>(),
            ),
            (
                engine.status().last_error.is_none(),
                NotificationId::unique::<SettingsSyncFailedNotification>(),
            ),
            (
                !engine.update_required_notified(),
                NotificationId::unique::<SettingsSyncUpdateRequiredNotification>(),
            ),
            (
                !engine.migration_required_notified(),
                NotificationId::unique::<SettingsSyncMigrationRequiredNotification>(),
            ),
            (
                !engine.paused(),
                NotificationId::unique::<SettingsSyncPausedNotification>(),
            ),
            (
                engine.recent_conflicts().is_none(),
                NotificationId::unique::<SettingsSyncConflictsNotification>(),
            ),
        ];
        for (cause_is_gone, notification_id) in notifications {
            if cause_is_gone {
                dismiss_app_notification(&notification_id, cx);
            }
        }
    })
    .detach();
    cx.subscribe(&engine, move |engine, event, cx| match event {
        SettingsSyncEvent::ConflictsResolved => {
            show_conflicts_notification(&engine, cx);
        }
        SettingsSyncEvent::SyncFailed => {
            show_app_notification(
                NotificationId::unique::<SettingsSyncFailedNotification>(),
                cx,
                |cx| {
                    cx.new(|cx| {
                        MessageNotification::new_from_builder(cx, |_, cx| {
                            let error = settings_sync::engine(cx)
                                .and_then(|engine| engine.read(cx).status().last_error.clone())
                                .unwrap_or_default();
                            let text = format!("Settings sync failed: {error}");
                            div()
                                .debug_selector(|| text.clone())
                                .child(Label::new(text))
                                .into_any_element()
                        })
                        .primary_message("Retry")
                        .primary_on_click(|_, cx| {
                            if let Some(engine) = settings_sync::engine(cx) {
                                engine.update(cx, |engine, cx| engine.retry(cx));
                            }
                        })
                        .secondary_message("Open Status")
                        .secondary_on_click(|window, cx| {
                            window.dispatch_action(settings_sync_ui::OpenStatus.boxed_clone(), cx);
                        })
                    })
                },
            );
        }
        SettingsSyncEvent::Paused => {
            show_app_notification(
                NotificationId::unique::<SettingsSyncPausedNotification>(),
                cx,
                move |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Settings sync is paused: synced changes could not be applied safely \
                             to settings.json, for example because it has duplicate keys. \
                             Fix the file to resume.",
                            cx,
                        )
                        .primary_message("Open Settings")
                        .primary_on_click(|window, cx| {
                            window.dispatch_action(zed_actions::OpenSettingsFile.boxed_clone(), cx);
                        })
                    })
                },
            );
        }
        SettingsSyncEvent::UpdateRequired => {
            show_app_notification(
                NotificationId::unique::<SettingsSyncUpdateRequiredNotification>(),
                cx,
                move |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Settings sync stopped: a newer version of Zed saved the synced \
                             settings. Update Zed to keep syncing.",
                            cx,
                        )
                        .primary_message("Check for Updates")
                        .primary_on_click(|window, cx| {
                            window.dispatch_action(auto_update::Check.boxed_clone(), cx);
                        })
                    })
                },
            );
        }
        SettingsSyncEvent::MigrationRequired => {
            show_app_notification(
                NotificationId::unique::<SettingsSyncMigrationRequiredNotification>(),
                cx,
                move |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Settings sync stopped: settings.json uses deprecated settings. \
                             Update it to keep syncing; a backup is saved first.",
                            cx,
                        )
                        .primary_message("Backup and Update")
                        .primary_on_click(|_, cx| migrate_settings_file(cx))
                        .secondary_message("Open Settings")
                        .secondary_on_click(|window, cx| {
                            window.dispatch_action(zed_actions::OpenSettingsFile.boxed_clone(), cx);
                        })
                    })
                },
            );
        }
        SettingsSyncEvent::DecisionRequired => {
            settings_sync_ui::open_decision_modal(engine, cx.active_window(), cx);
        }
        SettingsSyncEvent::Erased => {
            show_app_notification(
                NotificationId::unique::<SettingsSyncErasedNotification>(),
                cx,
                move |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Cloud copy erased; settings sync is now off on this device",
                            cx,
                        )
                    })
                },
            );
        }
    })
    .detach();
}

pub(super) struct SettingsSyncPausedNotification;
pub(super) struct SettingsSyncErasedNotification;
pub(super) struct SettingsSyncConflictsNotification;
pub(super) struct SettingsSyncFailedNotification;
pub(super) struct SettingsSyncMigrationRequiredNotification;
pub(super) struct SettingsSyncUpdateRequiredNotification;

pub(super) fn migrate_settings_file(cx: &mut App) {
    let migration = cx.background_spawn(write_settings_migration(<dyn Fs>::global(cx)));
    let task = cx.spawn(async move |cx| {
        let result = migration.await;
        if result.is_err() {
            cx.update(|cx| {
                if let Some(engine) = settings_sync::engine(cx) {
                    engine.update(cx, |engine, cx| engine.retry(cx));
                }
            });
        }
        result
    });
    detach_and_show_failure(task, cx);
}

fn show_conflicts_notification(engine: &Entity<SettingsSyncEngine>, cx: &mut App) {
    let Some(batch) = engine.read(cx).recent_conflicts() else {
        return;
    };
    let message = conflicts_message(&batch.conflicts);
    let single_conflict = batch.conflicts.len() == 1;
    let paths = batch
        .conflicts
        .iter()
        .map(|conflict| conflict.path.clone())
        .collect::<Vec<_>>();
    let engine = engine.downgrade();
    show_app_notification(
        NotificationId::unique::<SettingsSyncConflictsNotification>(),
        cx,
        move |cx| {
            let paths = paths.clone();
            let engine = engine.clone();
            cx.new(|cx| {
                let notification = MessageNotification::new(message.clone(), cx);
                let use_mine = move |_: &mut Window, cx: &mut Context<MessageNotification>| {
                    if let Some(engine) = engine.upgrade() {
                        let task =
                            engine.update(cx, |engine, cx| engine.revert_conflicts(&paths, cx));
                        detach_and_show_failure(task, cx);
                    }
                };
                if single_conflict {
                    notification
                        .primary_message("Use Mine")
                        .primary_on_click(use_mine)
                } else {
                    notification
                        .primary_message("Review")
                        .primary_on_click(|window, cx| {
                            window.dispatch_action(settings_sync_ui::OpenStatus.boxed_clone(), cx);
                        })
                        .secondary_message("Use Mine for All")
                        .secondary_on_click(use_mine)
                }
            })
        },
    );
}

fn conflicts_message(conflicts: &[Conflict]) -> String {
    let [conflict] = conflicts else {
        let count = conflicts.len();
        return format!("Settings sync kept the cloud values for {count} conflicting settings");
    };
    let path = &conflict.path;
    let summary = format_conflict(conflict);
    format!("Settings sync conflict at {path}: {summary}")
}

fn detach_and_show_failure(task: Task<Result<()>>, cx: &mut App) {
    cx.spawn(async move |cx| {
        if let Err(error) = task.await {
            cx.update(|cx| show_operation_failure(&error, cx));
        }
    })
    .detach();
}
