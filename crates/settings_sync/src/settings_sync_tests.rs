use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cloud_api_client::{
    ClientApiError, SYNCED_SETTINGS_KIND_SETTINGS, SyncedSettings, SyncedSettingsErasureScope,
    SyncedSettingsGroupTarget, SyncedSettingsPathProvenance, SyncedSettingsRevision,
    UpdateSyncedSettingsBody, UpdateSyncedSettingsHostBody,
};
use feature_flags::FeatureFlagAppExt as _;
use fs::fs_watcher::poll_interval;
use fs::{FakeFs, Fs as _, RemoveOptions, RenameOptions};
use futures::FutureExt as _;
use futures::channel::oneshot;
use gpui::{AppContext as _, Entity, TestAppContext};
use http_client::StatusCode;
use parking_lot::Mutex;
use serde_json::json;
use settings::SettingsStore;

use crate::classifier::DocumentClassifier;
use crate::engine::{
    Conflict, FirstSyncChoice, FirstSyncPreview, MAX_PUSH_ATTEMPTS, PendingDecision, SYNC_DEBOUNCE,
    SYNC_RETRY_INITIAL_DELAY, SettingsSyncEngine, SettingsSyncEvent, SyncActivity, SyncBase,
    SyncState, SyncedDocument, write_pre_apply_backup,
};
use crate::merge::{
    BUILT_IN_EXCLUSIONS, ExclusionPattern, ExclusionSet, MAX_EXCLUSIONS, PathMap, SyncOp,
    apply_target_to_text, flatten_doc, is_valid_exclusion_pointer, merge_three_way, unflatten,
    value_under,
};
use crate::server::{
    FAKE_ACCOUNT_ID, FakeRequest, FakeSettingsSyncBackend, FakeSettingsSyncServer,
    SettingsSyncServer as _, SyncNotImplementedError, map_push_error, map_server_error,
};
use crate::strategy::ensure_migration_keeps_exclusions;
use crate::sync_path::SyncPath;

const STRIP_PARITY_TABLE: &str = r#"[
  {
    "document": {"terminal": {"env": {"TOKEN": "secret"}}, "theme": "One Dark"},
    "pointers": ["/terminal/env"],
    "stored_document": {"terminal": {}, "theme": "One Dark"}
  },
  {
    "document": {"file_types": {"JSON": ["*.json", "*.jsonc"], "Rust": ["*.rs"]}},
    "pointers": ["/file_types/JSON/0"],
    "stored_document": {"file_types": {"Rust": ["*.rs"]}}
  },
  {
    "document": {"terminal": {"font_size": 12}},
    "pointers": ["/terminal/font_size/unit"],
    "stored_document": {"terminal": {"font_size": 12}}
  },
  {
    "document": {"lsp": {"env": {"KEEP": "1"}, "gopls": {"env": {"A": "2"}, "nested": {"env": {"KEEP": "3"}}}}},
    "pointers": ["/lsp/*/env"],
    "stored_document": {"lsp": {"env": {"KEEP": "1"}, "gopls": {"nested": {"env": {"KEEP": "3"}}}}}
  },
  {
    "document": {"a/b": {"~c": 1, "d": 2}},
    "pointers": ["/a~1b/~0c"],
    "stored_document": {"a/b": {"d": 2}}
  },
  {
    "document": {"terminal": {"font_size": 12, "shell": "zsh"}},
    "pointers": ["terminal/shell"],
    "stored_document": {"terminal": {"font_size": 12}}
  },
  {
    "document": {"settings_sync": {"enabled": true, "exclude": ["/"]}, "theme": "One Dark"},
    "pointers": ["/"],
    "stored_document": {"settings_sync": {"exclude": ["/"]}}
  },
  {
    "document": {"settings_sync": {"enabled": true, "exclude": ["/settings_sync"]}, "theme": "One Dark"},
    "pointers": ["/settings_sync"],
    "stored_document": {"settings_sync": {"exclude": ["/settings_sync"]}, "theme": "One Dark"}
  }
]
"#;

#[test]
fn test_flatten_descends_into_schema_containers() {
    let classifier = DocumentClassifier::for_user_settings();
    let doc = json!({
        "buffer_font_size": 15,
        "macos": { "buffer_font_size": 16 },
        "windows": { "buffer_font_size": 14 },
        "languages": { "Rust": { "tab_size": 4 } },
        "profiles": { "Presenting": { "settings": { "buffer_font_size": 22 } } },
        "preview": { "telemetry": { "metrics": false } },
        "log": { "client": "warn" },
        "some_future_setting": { "nested": { "a": 1 } },
        "ui_font_fallbacks": ["Menlo", "Monaco"],
    });
    let paths = flatten_doc(&classifier, &doc);
    assert_eq!(unflatten(&paths), doc);
    let flattened = paths
        .iter()
        .map(|(path, value)| (path.to_string(), value.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        flattened,
        vec![
            ("/buffer_font_size".to_string(), json!(15)),
            ("/languages/Rust/tab_size".to_string(), json!(4)),
            ("/log/client".to_string(), json!("warn")),
            ("/macos/buffer_font_size".to_string(), json!(16)),
            ("/preview/telemetry/metrics".to_string(), json!(false)),
            (
                "/profiles/Presenting/settings/buffer_font_size".to_string(),
                json!(22)
            ),
            (
                "/some_future_setting".to_string(),
                json!({ "nested": { "a": 1 } })
            ),
            ("/ui_font_fallbacks".to_string(), json!(["Menlo", "Monaco"])),
            ("/windows/buffer_font_size".to_string(), json!(14)),
        ]
    );
}

#[test]
fn test_flatten_keeps_enum_objects_atomic() {
    let classifier = DocumentClassifier::for_user_settings();
    let doc = json!({
        "languages": {
            "Rust": {
                "formatter": { "external": { "command": "rustfmt", "arguments": [] } }
            }
        }
    });
    let paths = flatten_doc(&classifier, &doc);
    assert_eq!(
        paths.get(&SyncPath::from_segments(["languages", "Rust", "formatter"])),
        Some(&json!({ "external": { "command": "rustfmt", "arguments": [] } }))
    );

    let doc = json!({
        "agent": {
            "default_model": { "provider": "anthropic", "model": "m1" },
            "profiles": { "review": { "name": "Review", "tools": { "terminal": true } } }
        }
    });
    let paths = flatten_doc(&classifier, &doc);
    assert_eq!(
        (
            paths.get(&SyncPath::from_segments(["agent", "default_model"])),
            paths.get(&SyncPath::from_segments(["agent", "profiles", "review"])),
        ),
        (
            Some(&json!({ "provider": "anthropic", "model": "m1" })),
            Some(&json!({ "name": "Review", "tools": { "terminal": true } })),
        )
    );
}

#[test]
fn test_flatten_holds_a_whole_float_as_the_integer_that_the_cloud_returns() {
    let classifier = DocumentClassifier::for_user_settings();
    let doc = json!({
        "some_future_setting": { "numbers": [
            1e16,
            -1e16,
            1.2345678901234568e18,
            1e20,
            -1e19,
            5.0,
            9999999999999998.0,
            1e15,
            1e19,
            12345678901234567u64
        ] }
    });
    assert_eq!(
        flatten_doc(&classifier, &doc).get(&SyncPath::from_segments(["some_future_setting"])),
        Some(&json!({ "numbers": [
            10000000000000000u64,
            -10000000000000000i64,
            1234567890123456800u64,
            1e20,
            -1e19,
            5.0,
            9999999999999998.0,
            1e15,
            10000000000000000000u64,
            12345678901234567u64
        ] }))
    );
}

#[test]
fn test_a_pointer_splits_a_setting_only_below_a_typed_value() {
    let classifier = DocumentClassifier::for_user_settings();
    let split_settings = [
        "/tab_size/unit",
        "/command_aliases/W/0",
        "/profiles/Work/settings/terminal/shell/program",
        "/language_models/openai_compatible/corp/api_url",
        "/lsp/ra/settings/python/venv",
        "/prettier/some_option/x",
        "/some_future_setting/nested/token",
        "/terminal/some_future_setting/token",
    ]
    .map(|pointer| {
        classifier
            .setting_split_by(&SyncPath::parse(pointer).unwrap())
            .map(|covering| covering.to_string())
    });
    assert_eq!(
        split_settings
            .each_ref()
            .map(|covering| covering.as_deref()),
        [
            Some("/tab_size"),
            Some("/command_aliases/W"),
            Some("/profiles/Work/settings/terminal/shell"),
            Some("/language_models/openai_compatible/corp"),
            None,
            None,
            None,
            None,
        ]
    );
}

#[test]
fn test_merge_three_way_table() {
    let base = path_map(&[
        ("/a", json!(1)),
        ("/b", json!(1)),
        ("/c", json!(1)),
        ("/d", json!(1)),
        ("/e", json!(1)),
        ("/f", json!(1)),
        ("/g", json!(1)),
        ("/j", json!(1)),
    ]);
    let local = path_map(&[
        ("/a", json!(1)),
        ("/b", json!(2)),
        ("/c", json!(1)),
        ("/d", json!(3)),
        ("/e", json!(4)),
        ("/g", json!(2)),
        ("/h", json!(9)),
        ("/k", json!(6)),
    ]);
    let remote = path_map(&[
        ("/a", json!(1)),
        ("/b", json!(1)),
        ("/c", json!(2)),
        ("/d", json!(3)),
        ("/e", json!(5)),
        ("/f", json!(1)),
        ("/i", json!(8)),
        ("/j", json!(2)),
        ("/k", json!(7)),
    ]);

    let merge = merge_three_way(&base, &local, &remote);

    assert_eq!(
        merge.merged,
        path_map(&[
            ("/a", json!(1)),
            ("/b", json!(2)),
            ("/c", json!(2)),
            ("/d", json!(3)),
            ("/e", json!(5)),
            ("/h", json!(9)),
            ("/i", json!(8)),
            ("/j", json!(2)),
            ("/k", json!(7)),
        ])
    );
    assert_eq!(merge.conflicts, sync_paths(&["/e", "/g", "/j", "/k"]));
}

#[test]
fn test_exclusion_pointer_validation_matches_the_settings_schema() {
    let schema_pattern =
        regex::Regex::new(settings_content::SETTINGS_SYNC_EXCLUDE_POINTER_PATTERN).unwrap();
    let pointers = [
        ("/", true),
        ("/theme", true),
        ("theme", true),
        ("/lsp/*/binary", false),
        ("/*a/a*/***", true),
        ("/**", false),
        ("/lsp/**/env", false),
        ("/a b/c", true),
        ("/a~1b", true),
        ("", false),
        ("/terminal/font_family/", false),
        ("//", false),
        ("/a//b", false),
        ("/ a", false),
        ("/a ", false),
        ("/a/\tb", false),
        ("/a\r", false),
        ("/a\n/b", false),
        ("/a\u{0}b", false),
        ("/a\u{a0}", true),
        ("/a\u{85}", true),
        ("/\u{feff}a", true),
        ("a/", false),
        (" ", false),
    ];
    assert_eq!(
        pointers.map(|(pointer, _)| (
            is_valid_exclusion_pointer(pointer),
            schema_pattern.is_match(pointer)
        )),
        pointers.map(|(_, valid)| (valid, valid))
    );
}

#[test]
fn test_built_in_exclusions_cover_wildcards_and_profiles() {
    let exclusions = ExclusionSet::built_in();

    let excluded = [
        "/lsp/rust-analyzer/binary/env",
        "/lsp/rust-analyzer/initialization_options",
        "/terminal/env",
        "/terminal/font_size",
        "/profiles/Work/settings/proxy",
        "/profiles/Work/settings/ssh_connections",
        "/profiles/Work/settings/terminal/env",
        "/profiles/Work/settings/lsp/rust-analyzer/binary/env",
        "/profiles/Work/settings/buffer_font_size",
        "/profiles/Work/base",
    ]
    .map(|pointer| exclusions.is_excluded(&SyncPath::parse(pointer).unwrap()));
    assert_eq!(
        excluded,
        [
            true, false, true, false, true, true, true, true, false, false
        ]
    );

    let mut paths = path_map(&[
        (
            "/context_servers/some-mcp",
            json!({ "source": "custom", "command": "server", "env": { "API_KEY": "secret" } }),
        ),
        ("/dap/lldb/env", json!({ "TOKEN": "secret" })),
        (
            "/agent_servers/custom-agent/env",
            json!({ "KEY": "secret" }),
        ),
        ("/theme", json!("One Dark")),
    ]);
    exclusions.strip(&mut paths);
    assert_eq!(
        paths,
        path_map(&[
            (
                "/context_servers/some-mcp",
                json!({ "source": "custom", "command": "server" }),
            ),
            ("/theme", json!("One Dark")),
        ])
    );
}

#[test]
fn test_built_in_exclusions_redact_legacy_context_server_secrets() {
    let classifier = DocumentClassifier::for_user_settings();
    let text = r#"{
        "context_servers": {
            "escaped": {
                "comm\u0061nd": { "path": "server", "args": ["--flag"], "env": { "TOKEN": "SECRET" } }
            }
        },
        "macos": {
            "context_servers": {
                "legacy": {
                    "command": { "path": "server", "env": { "TOKEN": "SECRET" } }
                }
            }
        }
    }"#;
    let doc = settings_json::parse_json_with_comments::<serde_json::Value>(text).unwrap();
    let mut paths = flatten_doc(&classifier, &doc);
    ExclusionSet::built_in().strip(&mut paths);

    assert_eq!(
        unflatten(&paths),
        json!({
            "context_servers": {
                "escaped": { "command": { "path": "server", "args": ["--flag"] } }
            },
            "macos": {
                "context_servers": {
                    "legacy": { "command": { "path": "server" } }
                }
            }
        })
    );
}

#[test]
fn test_changing_built_in_exclusions_or_migrations_requires_schema_epoch_bump() {
    let rendered = BUILT_IN_EXCLUSIONS
        .iter()
        .map(|segments| format!("/{}", segments.join("/")))
        .collect::<Vec<_>>();
    assert_eq!(
        (
            rendered.iter().map(String::as_str).collect::<Vec<_>>(),
            crate::NON_MIGRATION_SCHEMA_EPOCH_BUMPS,
            migrator::settings_migrations_count(),
            crate::MIGRATION_SCHEMA_EPOCH_BUMPS,
        ),
        (
            vec![
                "/settings_sync/enabled",
                "/proxy",
                "/edit_predictions/copilot/proxy",
                "/edit_predictions/copilot/proxy_no_verify",
                "/server_url",
                "/credentials_url",
                "/ssh_connections",
                "/wsl_connections",
                "/dev_container_connections",
                "/audio/experimental.input_audio_device",
                "/audio/experimental.output_audio_device",
                "/terminal/env",
                "/lsp/*/binary/env",
                "/dap/*/env",
                "/context_servers/*/env",
                "/context_servers/*/command/env",
                "/context_servers/*/headers",
                "/context_servers/*/oauth",
                "/context_servers/*/settings",
                "/agent_servers/*/env",
                "/language_models/lmstudio/api_key",
                "/language_models/*/custom_headers",
                "/language_models/openai_compatible/*/custom_headers",
                "/language_models/anthropic_compatible/*/custom_headers",
            ],
            8,
            39,
            39,
        ),
        "the built-in exclusions or the settings migrations changed: raise \
         NON_MIGRATION_SCHEMA_EPOCH_BUMPS for an exclusion change and \
         MIGRATION_SCHEMA_EPOCH_BUMPS for a migration change, never lower either one, \
         then update this test"
    );
}

#[test]
fn test_built_in_exclusions_redact_secrets_and_keep_model_lists() {
    let classifier = DocumentClassifier::for_user_settings();
    let mut paths = flatten_doc(
        &classifier,
        &json!({
            "context_servers": {
                "mcp-server-github": {
                    "enabled": true,
                    "settings": { "github_personal_access_token": "SECRET" }
                }
            },
            "language_models": {
                "openai": {
                    "available_models": [{ "name": "gpt-x", "max_tokens": 1000 }],
                    "custom_headers": { "Authorization": "SECRET" }
                },
                "openai_compatible": {
                    "Local": {
                        "api_url": "http://localhost:1234",
                        "available_models": [{ "name": "local-x", "max_tokens": 1000 }],
                        "custom_headers": { "Authorization": "SECRET" }
                    }
                },
                "anthropic_compatible": {
                    "Proxy": {
                        "api_url": "http://localhost:4321",
                        "custom_headers": { "Authorization": "SECRET" }
                    }
                }
            },
            "macos": {
                "language_models": {
                    "google": { "available_models": [{ "name": "gemini-x", "max_tokens": 1000 }] }
                }
            }
        }),
    );
    ExclusionSet::built_in().strip(&mut paths);

    assert_eq!(
        unflatten(&paths),
        json!({
            "context_servers": { "mcp-server-github": { "enabled": true } },
            "language_models": {
                "openai": {
                    "available_models": [{ "name": "gpt-x", "max_tokens": 1000 }]
                },
                "openai_compatible": {
                    "Local": {
                        "api_url": "http://localhost:1234",
                        "available_models": [{ "name": "local-x", "max_tokens": 1000 }]
                    }
                },
                "anthropic_compatible": {
                    "Proxy": { "api_url": "http://localhost:4321" }
                }
            },
            "macos": {
                "language_models": {
                    "google": { "available_models": [{ "name": "gemini-x", "max_tokens": 1000 }] }
                }
            }
        })
    );
}

#[test]
fn test_exclusions_cover_arrays_carriers_and_replaced_parents() {
    let classifier = DocumentClassifier::for_user_settings();
    let flatten = |doc: serde_json::Value| flatten_doc(&classifier, &doc);
    let mut exclusions = ExclusionSet::built_in();
    exclusions.extend_from_pointers([
        "/context_servers/x/args/0",
        "/some_future_setting/nested/token",
        "/settings_sync/exclude",
        "/settings_sync/exclude/0",
        "/settings_sync",
    ]);
    assert_eq!(
        ["/settings_sync/exclude", "/theme"]
            .map(|pointer| exclusions.is_excluded(&SyncPath::parse(pointer).unwrap())),
        [false, false]
    );
    let mut everything = ExclusionSet::default();
    everything.extend_from_pointers(["/"]);
    let mut everything_upload = flatten(json!({
        "theme": "One Dark",
        "settings_sync": { "exclude": ["/"] },
        "macos": { "theme": "One Light" },
    }));
    everything.strip(&mut everything_upload);
    assert_eq!(
        unflatten(&everything_upload),
        json!({ "settings_sync": { "exclude": ["/"] } })
    );
    assert_eq!(everything.pointers(), vec!["/".to_string()]);

    let local = flatten(json!({
        "context_servers": { "x": { "command": "server", "args": ["SECRET"] }, "y": {} },
        "terminal": { "font_size": 14, "env": { "TOKEN": "LOCAL" } },
        "some_future_setting": { "nested": { "token": "LOCAL" }, "public": 1 },
        "settings_sync": { "exclude": ["/settings_sync/exclude"] },
    }));
    let mut upload = local.clone();
    exclusions.strip(&mut upload);
    assert_eq!(
        unflatten(&upload),
        json!({
            "context_servers": { "x": { "command": "server" }, "y": {} },
            "terminal": { "font_size": 14 },
            "some_future_setting": { "public": 1 },
            "settings_sync": { "exclude": ["/settings_sync/exclude"] },
        })
    );

    let merged = flatten(json!({
        "context_servers": { "x": { "command": "other" } },
        "terminal": {},
        "some_future_setting": { "public": 2 },
    }));
    assert_eq!(
        exclusions.restore(&local, &merged),
        flatten(json!({
            "context_servers": { "x": { "command": "other", "args": ["SECRET"] } },
            "terminal": { "env": { "TOKEN": "LOCAL" } },
            "some_future_setting": { "nested": { "token": "LOCAL" }, "public": 2 },
        }))
    );

    assert_eq!(
        exclusions.restore(&local, &PathMap::new()),
        flatten(json!({ "terminal": { "env": { "TOKEN": "LOCAL" } } }))
    );
    assert_eq!(
        exclusions.restore(
            &flatten(json!({ "some_future_setting": { "nested": { "token": "LOCAL" } } })),
            &PathMap::new(),
        ),
        flatten(json!({ "some_future_setting": { "nested": { "token": "LOCAL" } } }))
    );
    assert_eq!(
        exclusions.restore(
            &flatten(json!({ "some_future_setting": { "nested": { "token": null } } })),
            &flatten(json!({ "some_future_setting": { "public": 2 } })),
        ),
        flatten(json!({
            "some_future_setting": { "nested": { "token": null }, "public": 2 }
        }))
    );

    let merged = flatten(json!({ "some_future_setting": 3 }));
    let restored = exclusions.restore(&local, &merged);
    assert_eq!(
        restored,
        flatten(json!({
            "terminal": { "env": { "TOKEN": "LOCAL" } },
            "some_future_setting": 3,
        }))
    );
    let mut next_upload = restored;
    exclusions.strip(&mut next_upload);
    assert_eq!(next_upload, merged);
    assert_eq!(
        exclusions.restore_reporting_drops(&local, &merged).1,
        vec![
            SyncPath::parse("/context_servers/x").unwrap(),
            SyncPath::parse("/some_future_setting").unwrap()
        ]
    );
    let mut two_parts = ExclusionSet::default();
    two_parts.extend_from_pointers([
        "/some_future_setting/nested/token",
        "/some_future_setting/flag/x",
    ]);
    assert_eq!(
        two_parts.restore_reporting_drops(
            &flatten(json!({
                "some_future_setting": { "nested": { "token": "LOCAL" }, "flag": { "x": 1 } }
            })),
            &flatten(json!({ "some_future_setting": { "nested": {}, "flag": 5 } })),
        ),
        (
            flatten(json!({
                "some_future_setting": { "nested": { "token": "LOCAL" }, "flag": 5 }
            })),
            vec![SyncPath::parse("/some_future_setting").unwrap()]
        )
    );
    let mut array_part = ExclusionSet::default();
    array_part.extend_from_pointers(["/another_future_setting/hosts/name"]);
    assert_eq!(
        array_part.restore_reporting_drops(
            &flatten(json!({
                "another_future_setting": { "hosts": ["h1", "h2"], "mode": "cloud" }
            })),
            &flatten(json!({
                "another_future_setting": { "hosts": { "primary": {} }, "mode": "cloud" }
            })),
        ),
        (
            flatten(json!({
                "another_future_setting": { "hosts": { "primary": {} }, "mode": "cloud" }
            })),
            sync_paths(&["/another_future_setting"])
        )
    );
    assert_eq!(
        exclusions.restore_reporting_drops(
            &flatten(json!({ "some_future_setting": { "nested": { "token": "LOCAL" } } })),
            &flatten(json!({ "some_future_setting": { "nested": {} } })),
        ),
        (
            flatten(json!({ "some_future_setting": { "nested": { "token": "LOCAL" } } })),
            Vec::new()
        )
    );
    let excluded_array = flatten(json!({ "some_future_setting": ["LOCAL"] }));
    let excluded_array_view = exclusions.local_view(&excluded_array, excluded_array.keys());
    assert_eq!(
        excluded_array_view,
        flatten(json!({ "some_future_setting": {} }))
    );
    assert_eq!(
        exclusions.restore_reporting_drops(&excluded_array, &excluded_array_view),
        (excluded_array.clone(), Vec::new())
    );
    let mut cloud_view = excluded_array;
    cloud_view.extend(flatten(json!({
        "context_servers": { "x": { "args": ["SECRET"] } },
        "terminal": { "env": {} },
    })));
    exclusions.strip_remote(&mut cloud_view);
    assert_eq!(
        cloud_view,
        flatten(json!({ "context_servers": { "x": {} } }))
    );
}

#[test]
fn test_exclusions_remove_every_row_of_the_strip_table_shared_with_the_cloud() {
    let rows = serde_json::from_str::<Vec<serde_json::Value>>(STRIP_PARITY_TABLE).unwrap();
    let stored_documents = rows
        .iter()
        .map(|row| {
            let mut exclusions = ExclusionSet::default();
            for pointer in row["pointers"].as_array().unwrap() {
                exclusions.insert(ExclusionPattern::parse(pointer.as_str().unwrap()).unwrap());
            }
            let mut document = row["document"].clone();
            exclusions.remove_from_doc(&mut document);
            document
        })
        .collect::<Vec<_>>();
    assert_eq!(
        stored_documents,
        rows.iter()
            .map(|row| row["stored_document"].clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn test_merge_resolves_structural_conflicts_for_the_remote() {
    let local = path_map(&[("/telemetry/metrics", json!(false)), ("/ab", json!(1))]);
    let remote = path_map(&[("/telemetry", json!(null))]);
    let merge = merge_three_way(&PathMap::default(), &local, &remote);
    assert_eq!(
        merge.merged,
        path_map(&[("/telemetry", json!(null)), ("/ab", json!(1))])
    );
    assert_eq!(merge.conflicts, sync_paths(&["/telemetry/metrics"]));

    let merge = merge_three_way(&PathMap::default(), &remote, &local);
    assert_eq!(
        merge.merged,
        path_map(&[("/telemetry/metrics", json!(false)), ("/ab", json!(1))])
    );
    assert_eq!(merge.conflicts, sync_paths(&["/telemetry"]));

    let local = path_map(&[("/profiles/Work", json!({}))]);
    let remote = path_map(&[("/profiles/Work/settings/tab_size", json!(4))]);
    let merge = merge_three_way(&PathMap::default(), &local, &remote);
    assert_eq!(merge.merged, remote);
    assert_eq!(merge.conflicts, Vec::new());

    let base = path_map(&[
        ("/telemetry/diagnostics", json!(false)),
        ("/telemetry/metrics", json!(false)),
    ]);
    let local = path_map(&[("/telemetry", json!(null))]);
    let remote = path_map(&[
        ("/telemetry/diagnostics", json!(false)),
        ("/telemetry/metrics", json!(true)),
    ]);
    assert_eq!(merge_three_way(&base, &local, &remote).merged, remote);

    let base = path_map(&[("/lsp/ra/binary/path", json!("old"))]);
    let local = path_map(&[("/lsp/ra", json!(null))]);
    let remote = path_map(&[
        ("/lsp/ra/binary/path", json!("new")),
        ("/lsp/ra/settings", json!({ "check": true })),
    ]);
    let merge = merge_three_way(&base, &local, &remote);
    let replaced = SyncPath::parse("/lsp/ra").unwrap();
    assert_eq!(
        (
            value_under(&merge.merged, &replaced),
            merge.conflicts,
            merge.merged
        ),
        (
            Some(json!({ "binary": { "path": "new" }, "settings": { "check": true } })),
            Vec::from([replaced.clone()]),
            remote
        )
    );
}

#[test]
fn test_exclusion_lists_merge_as_sets() {
    let exclude = |items: &[&str]| path_map(&[("/settings_sync/exclude", json!(items))]);
    let base = exclude(&["/a", "/b"]);
    let local = exclude(&["/a", "/b", "/local"]);
    let remote = exclude(&["/b", "/remote"]);
    let merge = merge_three_way(&base, &local, &remote);
    assert_eq!(merge.merged, exclude(&["/b", "/remote", "/local"]));
    let pushed = merge_three_way(&PathMap::new(), &exclude(&["/y"]), &exclude(&["/x"])).merged;
    assert_eq!(pushed, exclude(&["/x", "/y"]));
    assert_eq!(
        merge_three_way(&exclude(&["/x"]), &exclude(&["/x"]), &pushed).merged,
        pushed
    );
    assert_eq!(merge.conflicts, Vec::new());

    let merge = merge_three_way(&base, &PathMap::new(), &base);
    assert_eq!(merge.merged, PathMap::new());

    let reordered = exclude(&["/c", "/a", "/b"]);
    assert_eq!(merge_three_way(&base, &reordered, &base).merged, reordered);
    let swapped = exclude(&["/b", "/a"]);
    assert_eq!(merge_three_way(&base, &base, &swapped).merged, swapped);
    assert_eq!(merge_three_way(&base, &swapped, &base).merged, swapped);
    assert_eq!(
        merge_three_way(&base, &exclude(&["/a", "/b", "/c"]), &exclude(&["/a"])).merged,
        exclude(&["/a", "/c"])
    );
    let duplicated = exclude(&["/a", "/a"]);
    assert_eq!(
        merge_three_way(&duplicated, &duplicated, &duplicated).merged,
        duplicated
    );

    let empty = exclude(&[]);
    assert_eq!(
        merge_three_way(&PathMap::new(), &empty, &PathMap::new()).merged,
        empty
    );
    assert_eq!(
        merge_three_way(&PathMap::new(), &PathMap::new(), &empty).merged,
        empty
    );
    assert_eq!(
        merge_three_way(&empty, &empty, &PathMap::new()).merged,
        PathMap::new()
    );
}

#[test]
fn test_flatten_merges_pattern_property_maps_and_keeps_empty_containers() {
    let classifier = DocumentClassifier::for_user_settings();
    let flatten = |doc: serde_json::Value| flatten_doc(&classifier, &doc);
    let base = flatten(json!({ "buffer_font_features": { "liga": true, "calt": true } }));
    let local = flatten(json!({ "buffer_font_features": { "liga": false, "calt": true } }));
    let remote = flatten(json!({ "buffer_font_features": { "liga": true, "calt": false } }));
    let merge = merge_three_way(&base, &local, &remote);
    assert_eq!(
        unflatten(&merge.merged),
        json!({ "buffer_font_features": { "liga": false, "calt": false } })
    );
    assert_eq!(merge.conflicts, Vec::new());

    let doc = json!({ "profiles": { "Work": {} }, "languages": {} });
    assert_eq!(
        flatten(doc.clone()),
        path_map(&[("/languages", json!({})), ("/profiles/Work", json!({}))])
    );
    assert_eq!(unflatten(&flatten(doc.clone())), doc);
}

#[test]
fn test_apply_target_edits_literal_keys_prunes_and_verifies() {
    let classifier = DocumentClassifier::for_user_settings();
    let apply = |text: &str, target: serde_json::Value| {
        let current = flatten_doc(
            &classifier,
            &settings_json::parse_json_with_comments::<serde_json::Value>(text).unwrap(),
        );
        apply_target_to_text(
            &classifier,
            text,
            &current,
            &flatten_doc(&classifier, &target),
        )
        .map(|text| settings_json::parse_json_with_comments::<serde_json::Value>(&text).unwrap())
    };

    assert_eq!(
        apply(
            r#"{ "theme": "One Dark", "profiles": { "Work": { "settings": { "tab_size": 4 } } } }"#,
            json!({ "theme": "One Dark" }),
        )
        .unwrap(),
        json!({ "theme": "One Dark" })
    );
    let with_hash_profile = json!({
        "profiles": {
            "Work": { "settings": { "tab_size": 4 } },
            "#0": { "settings": { "tab_size": 8 } }
        }
    });
    assert_eq!(
        apply(
            r#"{ "profiles": { "Work": { "settings": { "tab_size": 4 } } } }"#,
            with_hash_profile.clone(),
        )
        .unwrap(),
        with_hash_profile
    );
    assert_eq!(
        apply(
            r#"{ "tab_size": 2, "tab_size": 4 }"#,
            json!({ "tab_size": 8 })
        )
        .unwrap_err()
        .to_string(),
        "applying synced settings produced unexpected values at /tab_size"
    );

    let text = r#"{ "theme": { /* retained */ "mode": "system", "light": "One Light", "dark": "One Dark", "old": 1 } }"#;
    let current = flatten_doc(
        &classifier,
        &settings_json::parse_json_with_comments::<serde_json::Value>(text).unwrap(),
    );
    let target = flatten_doc(
        &classifier,
        &json!({ "theme": { "mode": "dark", "light": "One Light", "dark": "One Dark" } }),
    );
    assert_eq!(
        apply_target_to_text(&classifier, text, &current, &target).unwrap(),
        r#"{ "theme": { /* retained */ "mode": "dark", "light": "One Light", "dark": "One Dark" } }"#
    );

    assert_eq!(
        apply(
            r#"{ "future": { "nested": { "option": 1 } } }"#,
            json!({ "future": { "nested": {} } }),
        )
        .unwrap(),
        json!({ "future": { "nested": {} } })
    );
    assert_eq!(
        apply("{\n  /*\n  // */\n  \"a\": 1\n}", json!({ "a": 1, "b": 2 })).unwrap(),
        json!({ "a": 1, "b": 2 })
    );
    assert_eq!(
        apply("{}", json!({ "ratio": 1.8747893167646126 })).unwrap(),
        json!({ "ratio": 1.8747893167646126 })
    );

    let target = json!({ "buffer_font_size": 15, "languages": { "Rust": { "tab_size": 4 } } });
    let new_text = apply_target_to_text(
        &classifier,
        "",
        &PathMap::new(),
        &flatten_doc(&classifier, &target),
    )
    .unwrap();
    assert_eq!(
        settings_json::parse_json_with_comments::<serde_json::Value>(&new_text).unwrap(),
        target
    );
}

#[test]
fn test_apply_target_keeps_comments_of_empty_containers() {
    let classifier = DocumentClassifier::for_user_settings();
    let apply = |text: &str, target: serde_json::Value| {
        let current = flatten_doc(
            &classifier,
            &settings_json::parse_json_with_comments::<serde_json::Value>(text).unwrap(),
        );
        apply_target_to_text(
            &classifier,
            text,
            &current,
            &flatten_doc(&classifier, &target),
        )
        .unwrap()
    };

    assert_eq!(
        apply(
            "{\n  \"telemetry\": {\n    // KEEP\n  }\n}",
            json!({ "telemetry": { "metrics": false } }),
        ),
        "{\n  \"telemetry\": {\n    // KEEP\n    \"metrics\": false\n  }\n}"
    );
    assert_eq!(
        apply(
            "{\n  \"telemetry\": {\n    // KEEP\n    \"metrics\": false\n  }\n}",
            json!({ "telemetry": {} }),
        ),
        "{\n  \"telemetry\": {\n    // KEEP\n    \n  }\n}"
    );
}

#[test]
fn test_first_sync_replacements_keep_both_exclusion_lists() {
    let preview = FirstSyncPreview {
        account_id: FAKE_ACCOUNT_ID,
        group_id: "group".to_string(),
        remote_version: Some(1),
        local: path_map(&[
            ("/settings_sync/exclude", json!(["/local_secret"])),
            ("/tab_size", json!(4)),
        ]),
        remote: path_map(&[
            ("/settings_sync/exclude", json!(["/remote_secret"])),
            ("/tab_size", json!(8)),
        ]),
    };
    let exclusions = json!(["/remote_secret", "/local_secret"]);
    assert_eq!(
        preview.merge(FirstSyncChoice::ReplaceLocal).merged,
        path_map(&[
            ("/settings_sync/exclude", exclusions.clone()),
            ("/tab_size", json!(8))
        ])
    );
    assert_eq!(
        preview.merge(FirstSyncChoice::ReplaceRemote).merged,
        path_map(&[
            ("/settings_sync/exclude", exclusions),
            ("/tab_size", json!(4))
        ])
    );

    let local = path_map(&[("/settings_sync/exclude", json!(["/local_secret"]))]);
    let preview = FirstSyncPreview {
        local: local.clone(),
        remote: path_map(&[("/settings_sync", json!("not an object"))]),
        ..preview
    };
    assert_eq!(preview.merge(FirstSyncChoice::ReplaceLocal).merged, local);
}

#[test]
fn test_migration_is_refused_when_it_moves_excluded_settings_out_of_the_exclusions() {
    let check = |legacy_text: &str| {
        let migrated_text = migrator::migrate_settings(legacy_text).unwrap().unwrap();
        ensure_migration_keeps_exclusions(legacy_text, &migrated_text)
            .map_err(|error| error.to_string())
    };
    let refusal = |paths: &str| {
        Err(format!(
            "the result of this update at {paths} depends on settings excluded from the sync, and settings_sync.exclude does not cover these paths; add them to the list (a parent path covers them too) or remove the deprecated settings that the list excludes, save the file and update again"
        ))
    };

    let duplicated_key_text = indoc::indoc! {r#"
        {
          "relative_line_numbers": true,
          "relative_line_numbers": false
        }
    "#};
    assert_eq!(check(duplicated_key_text), Ok(()));

    let commented_text = indoc::indoc! {r#"
        {
          "settings_sync": {
            "exclude": [
              // Tokens.
              "/context_servers/private/command/args",
            ]
          },
          "context_servers": {
            "private": {
              "command": {
                "path": "server",
                "args": ["--token=SECRET"]
              }
            }
          }
        }
    "#};
    assert_eq!(
        check(commented_text),
        refusal(r#""/context_servers/private""#)
    );

    let unnamed_key_text = indoc::indoc! {r#"
        {
          "settings_sync": { "exclude": ["/buffer_font_size"] },
          "workspace ": { "\u0072estore_on_startup": "welcome" },
          "features": { "inline_completion_provider": "copilot" }
        }
    "#};
    assert_eq!(check(unnamed_key_text), Ok(()));

    let unnamed_and_named_keys_text = indoc::indoc! {r#"
        {
          "settings_sync": { "exclude": ["/context_servers/private/command/args"] },
          " workspace": { "\u0072estore_on_startup": "welcome" },
          "context_servers": {
            "private": {
              "command": {
                "path": "server",
                "args": ["--token=SECRET"]
              }
            }
          }
        }
    "#};
    assert_eq!(
        check(unnamed_and_named_keys_text),
        refusal(r#""/context_servers/private""#)
    );

    let legacy_server = json!({ "command": {
        "path": "server",
        "args": ["--token=SECRET"],
        "env": { "TOKEN": "SECRET" },
    } });
    let results = [
        json!({
            "settings_sync": { "exclude": [
                "/context_servers/a/command/args",
                "/context_servers/a/command/env",
                "/context_servers/a/args"
            ] },
            "context_servers": { "a": legacy_server },
        }),
        json!({
            "settings_sync": { "exclude": [
                "/context_servers/a/command",
                "/context_servers/b/command",
                "/context_servers/c/command",
                "/context_servers/d/command",
                "/context_servers/e/command",
                "/context_servers/f/command"
            ] },
            "context_servers": {
                "a": legacy_server,
                "b": legacy_server,
                "c": legacy_server,
                "d": legacy_server,
                "e": legacy_server,
                "f": legacy_server,
            },
        }),
        json!({
            "settings_sync": { "exclude": [
                "/profiles/x~1y/tab_size",
                "/profiles/say \"hi\"/tab_size"
            ] },
            "profiles": {
                "x/y": { "tab_size": 2 },
                "say \"hi\"": { "tab_size": 3 },
            },
        }),
        json!({
            "settings_sync": { "exclude": ["/assistant"] },
            "assistant": { "profiles": {
                " Work ": { "name": "Work" },
                "x/y": { "name": "Other" },
            } },
        }),
        json!({
            "settings_sync": { "exclude": [
                "/agent/tool_permissions/tools/web_search",
                "/macos/agent/tool_permissions/tools/web_search",
                "/linux/agent/tool_permissions/tools/web_search",
                "/windows/agent/tool_permissions/tools/web_search/default",
                "/windows/agent/tool_permissions/tools/search_web/default",
            ] },
            "agent": { "tool_permissions": { "tools": {
                "web_search": {},
                "search_web": { "default": "deny" },
            } } },
            "macos": { "agent": { "tool_permissions": { "tools": { "web_search": {} } } } },
            "linux": { "agent": { "tool_permissions": { "tools": {
                "web_search": { "default": "deny" },
                "search_web": { "default": "deny", "always_deny": [{ "pattern": "internal" }] },
            } } } },
            "windows": { "agent": { "tool_permissions": { "tools": {
                "web_search": { "default": "allow" },
                "search_web": { "default": "deny", "always_deny": [{ "pattern": "internal" }] },
            } } } },
        }),
        json!({
            "settings_sync": { "exclude": ["/proxy"] },
            "proxy": "http://localhost:8080",
            "inline_completions": { "disabled_globs": ["*.env"] },
            "edit_predictions": { "provider": "zed" },
            "terminal": {},
            "agent_servers": { "claude-acp-custom": { "env": { "KEY": "value" } } },
            "context_servers": { "a": legacy_server },
        }),
        json!({
            "settings_sync": { "exclude": ["/agent/default_profile", "/some_future_setting/token"] },
            "agent": { "version": "2", "default_profile": "work" },
            "some_future_setting": { "token": "SECRET" },
        }),
        json!({
            "settings_sync": { "exclude": ["/features/edit_prediction_provider"] },
            "features": { "edit_prediction_provider": "copilot" },
            "edit_predictions": {},
        }),
        json!({
            "settings_sync": { "exclude": ["/markdown_preview_font_size"] },
            "markdown_preview_font_size": 16,
            "markdown_preview": null,
        }),
        json!({
            "settings_sync": { "exclude": [
                "/agent_servers/private/command",
                "/agent_servers/private/args"
            ] },
            "agent_servers": { "private": { "command": "agent", "args": ["--acp"] } },
        }),
    ]
    .map(|legacy_doc| check(&serde_json::to_string_pretty(&legacy_doc).unwrap()));
    assert_eq!(
        results,
        [
            Ok(()),
            refusal(
                r#""/context_servers/a", "/context_servers/b", "/context_servers/c", "/context_servers/d", "/context_servers/e" and 1 more"#
            ),
            refusal(
                r#""/profiles/say \"hi\"/settings/tab_size", "/profiles/x~1y/settings/tab_size""#
            ),
            refusal(r#""/agent/profiles", "/agent/profiles/x~1y""#),
            refusal(
                r#""/agent/tool_permissions/tools/search_web", "/linux/agent/tool_permissions/tools/search_web/always_deny", "/macos/agent/tool_permissions/tools/search_web", "/windows/agent/tool_permissions/tools/search_web/always_deny""#
            ),
            Ok(()),
            Ok(()),
            refusal(r#""/edit_predictions/provider""#),
            refusal(r#""/markdown_preview", "/markdown_preview/font_size""#),
            refusal(r#""/agent_servers/private""#),
        ]
    );
}

#[gpui::test]
async fn test_newer_state_file_format_is_left_alone(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let fs = FakeFs::new(cx.background_executor.clone());
    let newer_state = r#"{ "format_version": 999, "group_id": "g", "base": null }"#;
    fs.insert_tree(
        "/dir",
        json!({
            "settings.json": r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
            "state.json": newer_state
        }),
    )
    .await;
    let device = make_device_at(
        server.clone(),
        fs.clone(),
        PathBuf::from("/dir/settings.json"),
        PathBuf::from("/dir/state.json"),
        cx,
    );
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);

    assert_eq!(
        (
            fs.load(Path::new("/dir/state.json")).await.unwrap(),
            update_required_count(&events),
            server.fetch_count(),
        ),
        (newer_state.to_string(), 1, 0)
    );

    device.engine.update(cx, |engine, cx| engine.retry(cx));
    settle(cx);
    assert_eq!(update_required_count(&events), 2);
}

#[gpui::test]
async fn test_an_unparsable_state_file_starts_fresh_and_an_unreadable_one_stops_the_sync(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    for state_bytes in [b"not json".to_vec(), vec![0xff, 0xfe]] {
        let fs = FakeFs::new(cx.background_executor.clone());
        fs.insert_tree(
            "/dir",
            json!({ "settings.json": r#"{ "settings_sync": { "enabled": true } }"# }),
        )
        .await;
        fs.insert_file("/dir/state.json", state_bytes).await;
        let device = make_device_at(
            FakeSettingsSyncServer::new(),
            fs.clone(),
            PathBuf::from("/dir/settings.json"),
            PathBuf::from("/dir/state.json"),
            cx,
        );
        settle(cx);
        device
            .engine
            .update(cx, |engine, cx| engine.accept_consent(cx))
            .await
            .unwrap();

        let state = load_state(fs.as_ref(), Path::new("/dir/state.json")).await;
        assert_eq!(
            (state.user_id, state.consented),
            (Some(FAKE_ACCOUNT_ID), true)
        );
    }

    let fs = FakeFs::new(cx.background_executor.clone());
    fs.insert_tree(
        "/dir",
        json!({
            "settings.json": r#"{ "settings_sync": { "enabled": true } }"#,
            "state.json": { "inner": "" }
        }),
    )
    .await;
    let device = make_device_at(
        FakeSettingsSyncServer::new(),
        fs,
        PathBuf::from("/dir/settings.json"),
        PathBuf::from("/dir/state.json"),
        cx,
    );
    settle(cx);
    assert_eq!(
        (device.pending_decision(cx), device.last_error(cx),),
        (
            None,
            Some(
                "reading the settings sync state file: not a file: \"/dir/state.json\"".to_string()
            )
        )
    );

    let events = subscribe_to_events(&device.engine, cx);
    for _ in 0..2 {
        device
            .write_settings(br#"{ "tab_size": 2, "settings_sync": { "enabled": true } }"#.to_vec())
            .await;
        settle(cx);
    }
    assert_eq!(sync_failed_count(&events), 1);
}

#[gpui::test]
async fn test_two_devices_converge_and_preserve_comments(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();

    let device_a = make_device(
        &server,
        "a",
        indoc::indoc! {r#"
            {
                // The font size everywhere.
                "buffer_font_size": 15,
                "settings_sync": {
                    "enabled": true
                }
            }
        "#},
        cx,
    )
    .await;
    settle(cx);

    let doc = server.doc().unwrap();
    assert_eq!(doc.version, 1);
    assert_eq!(doc.doc, json!({ "buffer_font_size": 15 }));

    let device_b = make_device(
        &server,
        "b",
        indoc::indoc! {r#"
            {
                // Solarized forever.
                "theme": "Solarized Dark",
                "settings_sync": {
                    "enabled": true
                }
            }
        "#},
        cx,
    )
    .await;
    settle(cx);

    let doc = server.doc().unwrap();
    assert_eq!(doc.version, 2);
    assert_eq!(
        doc.doc,
        json!({
            "buffer_font_size": 15,
            "theme": "Solarized Dark"
        })
    );

    pretty_assertions::assert_eq!(
        device_b.settings_text().await,
        indoc::indoc! {r#"
            {
                "buffer_font_size": 15,
                // Solarized forever.
                "theme": "Solarized Dark",
                "settings_sync": {
                    "enabled": true
                }
            }
        "#}
    );
    settle(cx);
    assert_eq!(server.fetch_count(), 4);

    sync(&device_a, cx);
    pretty_assertions::assert_eq!(
        device_a.settings_text().await,
        indoc::indoc! {r#"
            {
                "theme": "Solarized Dark",
                // The font size everywhere.
                "buffer_font_size": 15,
                "settings_sync": {
                    "enabled": true
                }
            }
        "#}
    );
    assert_eq!(server.doc().unwrap().version, 2);

    let push_count = server.push_count();
    sync(&device_a, cx);
    sync(&device_b, cx);
    assert_eq!(server.push_count(), push_count);
    assert_eq!(server.doc().unwrap().version, 2);
}

#[gpui::test]
async fn test_settings_that_another_process_synced_during_a_conflict_wait_report_no_conflict(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let fs = FakeFs::new(cx.background_executor.clone());
    fs.insert_tree(
        "/shared",
        json!({ "settings.json": r#"{ "ui_font_size": 1, "settings_sync": { "enabled": true } }"# }),
    )
    .await;
    let settings_path = PathBuf::from("/shared/settings.json");
    let state_path = PathBuf::from("/shared/sync_state.json");
    let waiting_process = make_device_with(
        server.clone(),
        fs.clone(),
        settings_path.clone(),
        state_path.clone(),
        cx,
    )
    .await;
    settle(cx);
    settle(cx);
    let events = subscribe_to_events(&waiting_process.engine, cx);

    server.other_devices_win_the_next_pushes(2);
    fs.insert_file(
        &settings_path,
        br#"{ "ui_font_size": 3, "settings_sync": { "enabled": true } }"#.to_vec(),
    )
    .await;
    settle(cx);
    let _other_process = make_device_with(
        server.clone(),
        fs.clone(),
        settings_path.clone(),
        state_path,
        cx,
    )
    .await;
    cx.executor().advance_clock(Duration::from_millis(800));
    cx.run_until_parked();
    fs.insert_file(
        &settings_path,
        br#"{ "ui_font_size": 4, "settings_sync": { "enabled": true } }"#.to_vec(),
    )
    .await;
    cx.executor().advance_clock(Duration::from_millis(1500));
    cx.run_until_parked();
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            conflicts_resolved_count(&events),
            conflict_values(&waiting_process.engine, cx),
            waiting_process.settings_json().await,
            server.doc().unwrap().doc,
        ),
        (
            0,
            Vec::new(),
            json!({ "ui_font_size": 4, "settings_sync": { "enabled": true } }),
            json!({ "ui_font_size": 4 })
        )
    );
}

#[gpui::test]
async fn test_groups_are_isolated(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let server_work = FakeSettingsSyncServer::in_group(backend.clone(), "work");
    let server_home = FakeSettingsSyncServer::in_group(backend.clone(), "home");

    let device_work = make_device(
        &server_work,
        "work",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let device_home = make_device(
        &server_home,
        "home",
        r#"{ "theme": "One Dark", "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    assert_eq!(
        server_work.doc().unwrap().doc,
        json!({ "buffer_font_size": 15 })
    );
    assert_eq!(
        server_home.doc().unwrap().doc,
        json!({ "theme": "One Dark" })
    );
    assert_eq!(
        device_work.settings_json().await,
        json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } })
    );
    assert_eq!(
        device_home.settings_json().await,
        json!({ "theme": "One Dark", "settings_sync": { "enabled": true } })
    );

    let fetch_count = server_work.fetch_count();
    let mut fetches_after_notice = Vec::new();
    for (group_id, version) in [("work", 1), ("home", 99), ("work", 99)] {
        device_work.engine.update(cx, |engine, _| {
            engine.handle_remote_changed(group_id, SYNCED_SETTINGS_KIND_SETTINGS, version)
        });
        settle(cx);
        fetches_after_notice.push(server_work.fetch_count() - fetch_count);
    }
    device_work
        .engine
        .update(cx, |engine, cx| engine.handle_remote_invalidated(cx));
    settle(cx);
    fetches_after_notice.push(server_work.fetch_count() - fetch_count);
    assert_eq!(fetches_after_notice, [0, 0, 1, 2]);
}

#[gpui::test]
async fn test_excluded_paths_never_upload_and_get_redacted(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    server.set_doc(seeded_doc(
        7,
        crate::settings_schema_epoch(),
        json!({
            "proxy": "socks5h://leaked:1080",
            "theme": "One Dark"
        }),
    ));

    let device = make_device(
        &server,
        "a",
        indoc::indoc! {r#"
            {
                "proxy": "socks5h://localhost:1080",
                "ssh_connections": [{ "host": "secret-box" }],
                "audio": { "experimental.input_audio_device": "mic" },
                "buffer_font_size": 15,
                "ui_font_size": 20,
                "settings_sync": {
                    "enabled": true,
                    "exclude": ["/buffer_line_height"]
                },
                "buffer_line_height": "comfortable"
            }
        "#},
        cx,
    )
    .await;
    settle(cx);

    let doc = server.doc().unwrap();
    assert_eq!(doc.version, 8);
    assert_eq!(
        doc.doc,
        json!({
            "buffer_font_size": 15,
            "ui_font_size": 20,
            "theme": "One Dark",
            "settings_sync": {
                "exclude": ["/buffer_line_height"]
            }
        })
    );

    assert_eq!(
        device.settings_json().await,
        json!({
            "proxy": "socks5h://localhost:1080",
            "ssh_connections": [{ "host": "secret-box" }],
            "audio": { "experimental.input_audio_device": "mic" },
            "buffer_font_size": 15,
            "ui_font_size": 20,
            "settings_sync": {
                "enabled": true,
                "exclude": ["/buffer_line_height"]
            },
            "buffer_line_height": "comfortable",
            "theme": "One Dark"
        })
    );
}

#[gpui::test]
async fn test_only_the_root_setting_enables_sync(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(server.push_count(), 1);
    let fetch_count = server.fetch_count();
    let synced = server.doc();

    for text_with_the_sync_off in [
        r#"{ "buffer_font_size": 16, "settings_sync": { "enabled": false } }"#,
        r#"{ "buffer_font_size": 17 }"#,
    ] {
        device.write_settings(text_with_the_sync_off).await;
        settle(cx);
        assert_eq!(
            (server.push_count(), server.fetch_count(), server.doc()),
            (1, fetch_count, synced.clone()),
            "{text_with_the_sync_off}"
        );
    }

    cx.update(|cx| {
        SettingsStore::update(cx, |store, cx| {
            store
                .set_user_settings(
                    &json!({
                        "settings_sync": { "enabled": false },
                        "macos": { "settings_sync": { "enabled": true } },
                        "linux": { "settings_sync": { "enabled": true } },
                        "windows": { "settings_sync": { "enabled": true } },
                        "profiles": { "Work": { "settings": { "settings_sync": { "enabled": true } } } },
                    })
                    .to_string(),
                    cx,
                )
                .result()
                .unwrap();
        });
    });
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);

    assert_eq!(device.activity(cx), SyncActivity::Off);
    assert_eq!(
        (server.push_count(), server.fetch_count()),
        (1, fetch_count)
    );
}

#[gpui::test]
async fn test_synced_writes_queue_behind_settings_file_writes(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "tab_size": 4, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let (release_tx, release_rx) = oneshot::channel::<()>();
    cx.update(|cx| {
        let fs = device.fs.clone();
        let settings_path = device.settings_path.clone();
        cx.global::<SettingsStore>()
            .enqueue_settings_file_job(move |_| {
                async move {
                    let text = fs.load(&settings_path).await?;
                    release_rx.await.ok();
                    fs.atomic_write(
                        settings_path,
                        text.replace("\"tab_size\": 4", "\"tab_size\": 8"),
                    )
                    .await
                }
                .boxed_local()
            });
    });
    change_remote(&server, json!({ "buffer_font_size": 16, "tab_size": 4 }));
    sync(&device, cx);
    release_tx.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 16, "tab_size": 8, "settings_sync": { "enabled": true } })
    );
    assert_eq!(
        server.doc().unwrap().doc,
        json!({ "buffer_font_size": 16, "tab_size": 8 })
    );
}

#[gpui::test]
async fn test_history_restores_only_into_its_own_group(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);

    let history = device
        .engine
        .update(cx, |engine, cx| engine.list_history(cx))
        .await
        .unwrap();
    assert_eq!(
        (history.account_id, history.group_id.as_deref()),
        (FAKE_ACCOUNT_ID, Some("fake-group"))
    );
    let first_revision = history.revisions.last().unwrap().clone();
    let restore = |group_id: &str, cx: &mut TestAppContext| {
        device.engine.update(cx, |engine, cx| {
            engine.restore_revision(
                first_revision.clone(),
                FAKE_ACCOUNT_ID,
                group_id.to_string(),
                cx,
            )
        })
    };
    let rejection = "this history belongs to another account or sync group, not restoring it";
    assert_eq!(
        restore("another-group", cx).await.unwrap_err().to_string(),
        rejection
    );
    let version = first_revision.version;
    for (refused_revision, error) in [
        (
            SyncedSettingsRevision {
                schema_epoch: crate::settings_schema_epoch() + 1,
                ..first_revision.clone()
            },
            format!(
                "version {version} was saved by a newer version of Zed, update Zed to restore it"
            ),
        ),
        (
            SyncedSettingsRevision {
                doc: json!(null),
                ..first_revision.clone()
            },
            format!("version {version} is not a settings document, not restoring it"),
        ),
        (
            SyncedSettingsRevision {
                doc: json!({ "settings_sync": { "exclude": "/theme" } }),
                ..first_revision.clone()
            },
            format!(
                "version {version} is not valid, not restoring it: /settings_sync/exclude must be a list of exclusions"
            ),
        ),
    ] {
        let refused_restore = device.engine.update(cx, |engine, cx| {
            engine.restore_revision(
                refused_revision,
                FAKE_ACCOUNT_ID,
                "fake-group".to_string(),
                cx,
            )
        });
        assert_eq!(refused_restore.await.unwrap_err().to_string(), error);
    }

    drop(restore("fake-group", cx));
    settle(cx);
    settle(cx);
    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } })
    );
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 15 }));

    device
        .write_settings(
            br#"{ "buffer_font_size": 18, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    set_switch_in_store(false, cx);
    server.set_account(Some(FAKE_ACCOUNT_ID + 1), Some("other-group"));
    sync(&device, cx);
    assert_eq!(
        restore("fake-group", cx).await.unwrap_err().to_string(),
        rejection
    );
    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 18, "settings_sync": { "enabled": true } })
    );
}

#[gpui::test]
async fn test_conflicts_report_original_local_values(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "theme": "A", "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(server.doc().unwrap().version, 1);

    let mut remote = server.doc().unwrap();
    remote.version += 1;
    remote.doc = json!({ "buffer_font_size": 18, "theme": "B" });
    server.set_doc(remote.clone());

    let mut racing = remote;
    racing.version += 1;
    racing.doc = json!({ "buffer_font_size": 19, "theme": "C" });
    server.queue_racing_doc(racing);

    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "theme": "A", "tab_size": 8, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    sync(&device, cx);
    cx.executor().advance_clock(Duration::from_secs(5));
    cx.run_until_parked();

    assert_eq!(
        device.settings_json().await,
        json!({
            "buffer_font_size": 19,
            "theme": "C",
            "tab_size": 8,
            "settings_sync": { "enabled": true }
        })
    );
    assert_eq!(
        server.doc().unwrap().doc,
        json!({ "buffer_font_size": 19, "theme": "C", "tab_size": 8 })
    );

    assert_eq!(
        recent_conflicts(&device.engine, cx),
        [Conflict {
            path: SyncPath::parse("/buffer_font_size").unwrap(),
            local: Some(json!(16)),
            local_unredacted: Some(json!(16)),
            remote: Some(json!(19)),
            changed_by: None,
        }]
    );

    change_remote(
        &server,
        json!({ "buffer_font_size": 20, "theme": "C", "tab_size": 8 }),
    );
    sync(&device, cx);
    assert_eq!(recent_conflicts(&device.engine, cx), Vec::new());

    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "b",
        r#"{ "languages": { "Rust": null }, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);
    change_remote(&server, json!({ "languages": { "Rust": {} } }));
    let kept_block = json!({
        "languages": { "Rust": { "tab_size": 4 } },
        "settings_sync": { "enabled": true }
    });
    device
        .write_settings(kept_block.to_string().into_bytes())
        .await;
    settle(cx);
    assert_eq!(
        (
            conflicts_resolved_count(&events),
            device.settings_json().await
        ),
        (0, kept_block)
    );
}

#[gpui::test]
async fn test_revert_conflicts_round_trip(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "tab_size": 2, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    change_remote(&server, json!({ "buffer_font_size": 16, "tab_size": 4 }));
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "tab_size": 8, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    sync(&device, cx);
    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 16, "tab_size": 4, "settings_sync": { "enabled": true } })
    );

    let conflicts = recent_conflicts(&device.engine, cx);
    assert_eq!(
        conflict_values(&device.engine, cx),
        vec![
            (
                "/buffer_font_size".to_string(),
                Some(json!(17)),
                Some(json!(16))
            ),
            ("/tab_size".to_string(), Some(json!(8)), Some(json!(4))),
        ]
    );
    let shown_paths = conflicts
        .into_iter()
        .map(|conflict| conflict.path)
        .collect::<Vec<_>>();
    device.engine.update(cx, |engine, cx| {
        engine.revert_conflicts(&shown_paths[..1], cx).detach();
    });
    settle(cx);
    settle(cx);
    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 17, "tab_size": 4, "settings_sync": { "enabled": true } })
    );

    device
        .engine
        .update(cx, |engine, cx| engine.revert_conflicts(&shown_paths, cx))
        .await
        .unwrap();
    settle(cx);
    settle(cx);
    let doc = server.doc().unwrap();
    assert_eq!(
        (
            device.settings_json().await,
            doc.version,
            doc.doc,
            device
                .engine
                .read_with(cx, |engine, _| engine.recent_conflicts().cloned()),
        ),
        (
            json!({ "buffer_font_size": 17, "tab_size": 8, "settings_sync": { "enabled": true } }),
            4,
            json!({ "buffer_font_size": 17, "tab_size": 8 }),
            None
        )
    );

    change_remote(&server, json!({ "buffer_font_size": 18, "tab_size": 8 }));
    device
        .write_settings(
            br#"{ "buffer_font_size": 19, "tab_size": 8, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    sync(&device, cx);
    device
        .write_settings(
            br#"{ "buffer_font_size": 20, "tab_size": 8, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    let stale_revert = device
        .engine
        .update(cx, |engine, cx| engine.revert_conflicts(&shown_paths, cx));
    assert_eq!(
        stale_revert.await.unwrap_err().to_string(),
        "/buffer_font_size changed since the conflict, not reverting it"
    );

    server.set_account(Some(FAKE_ACCOUNT_ID + 1), Some("other-group"));
    let foreign_revert = device
        .engine
        .update(cx, |engine, cx| engine.revert_conflicts(&shown_paths, cx));
    assert_eq!(
        foreign_revert.await.unwrap_err().to_string(),
        "these conflicts belong to another account or sync group, not reverting them"
    );
}

#[gpui::test]
async fn test_repeated_push_conflicts_fail_the_cycle_and_the_retry_timer_pushes_again(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);
    let pushes_of_the_first_sync = server.push_count();

    server.other_devices_win_the_next_pushes(MAX_PUSH_ATTEMPTS);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    cx.executor().advance_clock(Duration::from_secs(5));
    cx.run_until_parked();

    assert_eq!(
        (
            server.push_count() - pushes_of_the_first_sync,
            device.last_error(cx).as_deref(),
            device.paused(cx),
            sync_failed_count(&events),
        ),
        (
            MAX_PUSH_ATTEMPTS,
            Some(
                "other devices changed the synced settings during 3 attempts in a row, trying again later"
            ),
            false,
            1
        )
    );

    cx.executor().advance_clock(SYNC_RETRY_INITIAL_DELAY);
    cx.run_until_parked();

    let doc = server.doc().unwrap();
    assert_eq!(
        (device.last_error(cx), doc.version, doc.doc),
        (None, 5, json!({ "buffer_font_size": 16 }))
    );
}

#[gpui::test]
async fn test_a_conflicting_push_is_sent_again_from_the_head_of_that_moment(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let push_count = server.push_count();

    let mut racing = server.doc().unwrap();
    racing.version += 1;
    racing.doc = json!({ "buffer_font_size": 15, "theme": "B" });
    server.queue_racing_doc(racing);
    device
        .write_settings(
            br#"{ "buffer_font_size": 15, "tab_size": 8, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    sync(&device, cx);
    change_remote(&server, json!({ "buffer_font_size": 15, "theme": "C" }));
    cx.executor().advance_clock(Duration::from_secs(5));
    cx.run_until_parked();

    assert_eq!(
        (
            server.push_count() - push_count,
            server.doc().unwrap().doc,
            device.last_error(cx),
        ),
        (
            2,
            json!({ "buffer_font_size": 15, "theme": "C", "tab_size": 8 }),
            None
        )
    );
}

#[gpui::test]
async fn test_a_push_that_meets_another_change_of_the_account_is_sent_again(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);
    let push_count = server.push_count();

    server.answer_busy_to_pushes(MAX_PUSH_ATTEMPTS);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    cx.executor().advance_clock(Duration::from_secs(10));
    cx.run_until_parked();

    assert_eq!(
        (
            server.doc().unwrap().doc,
            server.push_count() - push_count,
            events.lock().len(),
        ),
        (json!({ "buffer_font_size": 16 }), MAX_PUSH_ATTEMPTS + 1, 0)
    );

    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    server.set_fetch_failure(None);
    server.answer_busy_to_pushes(1);
    sync(&device, cx);
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    settle(cx);
    settle(cx);
    assert_eq!(sync_failed_count(&events), 1);
}

#[gpui::test]
async fn test_below_epoch_client_neither_pulls_nor_pushes(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let newer_doc = seeded_doc(
        3,
        crate::settings_schema_epoch() + 1,
        json!({ "theme": "One Dark" }),
    );
    server.set_doc(newer_doc.clone());

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);

    assert_eq!(server.push_count(), 0);
    assert_eq!(server.doc().unwrap().version, 3);
    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } })
    );
    assert_eq!(
        (
            update_required_count(&events),
            sync_failed_count(&events),
            load_state(device.fs.as_ref(), Path::new("/a/sync_state.json"))
                .await
                .group_id,
        ),
        (1, 0, Some("fake-group".to_string()))
    );

    sync(&device, cx);
    assert_eq!(server.push_count(), 0);

    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    server.set_fetch_failure(None);
    sync(&device, cx);
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    server.set_fetch_failure(None);
    let count_after_another_failure = (update_required_count(&events), sync_failed_count(&events));
    server.set_account(Some(FAKE_ACCOUNT_ID), None);
    sync(&device, cx);
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    server.set_fetch_failure(None);
    let asked_outside_a_group = device.pending_decision(cx).is_some();
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));
    sync(&device, cx);
    let after_the_question = (update_required_count(&events), device.pending_decision(cx));
    server.set_doc(seeded_doc(
        4,
        crate::settings_schema_epoch(),
        json!({ "buffer_font_size": 15 }),
    ));
    sync(&device, cx);
    server.set_doc(SyncedSettings {
        version: 5,
        ..newer_doc
    });
    sync(&device, cx);
    assert_eq!(
        (
            count_after_another_failure,
            asked_outside_a_group,
            after_the_question,
            update_required_count(&events)
        ),
        ((2, 1), true, (3, None), 4)
    );
}

#[gpui::test]
async fn test_unimplemented_cloud_is_unavailable_until_it_serves(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    server.set_unimplemented(true);

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);
    sync(&device, cx);

    assert_eq!(server.doc(), None);
    assert_eq!(server.push_count(), 0);
    assert_eq!(sync_failed_count(&events), 0);
    assert_eq!(device.activity(cx), SyncActivity::FeatureUnavailable);

    server.set_account(None, None);
    device
        .engine
        .update(cx, |engine, cx| engine.handle_inputs_changed(cx));
    let activity_while_signed_out = device.activity(cx);
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));
    sync(&device, cx);
    server.set_unimplemented(false);
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    server.set_fetch_failure(None);
    assert_eq!(
        (activity_while_signed_out, device.activity(cx)),
        (SyncActivity::SignedOut, SyncActivity::Failing)
    );

    sync(&device, cx);

    let doc = server.doc().unwrap();
    assert_eq!(doc.version, 1);
    assert_eq!(doc.doc, json!({ "buffer_font_size": 15 }));
    assert_eq!(device.activity(cx), SyncActivity::On);
}

#[gpui::test]
async fn test_unparsable_settings_files_are_not_synced(cx: &mut TestAppContext) {
    init_test(cx);
    for (name, settings_bytes, error, sync_failed_events) in [
        (
            "malformed",
            br#"{ "buffer_font_size": 15 "#.to_vec(),
            "the settings file cannot be synced until it parses: settings file failed to parse: EOF while parsing an object at line 1 column 25",
            0,
        ),
        (
            "empty",
            Vec::new(),
            "the settings file cannot be synced until it parses: settings file failed to parse: EOF while parsing a value at line 1 column 0",
            0,
        ),
        (
            "whitespace",
            b"\n".to_vec(),
            "the settings file cannot be synced until it parses: settings file failed to parse: EOF while parsing a value at line 2 column 0",
            0,
        ),
        (
            "not-an-object",
            b"[]".to_vec(),
            "the settings file cannot be synced until it parses: settings file root is not an object",
            0,
        ),
        (
            "not-utf-8",
            vec![0xff, 0xfe],
            "reading the settings file: invalid utf-8 sequence of 1 bytes from index 0",
            1,
        ),
    ] {
        let server = FakeSettingsSyncServer::new();
        let device = make_device(
            &server,
            name,
            r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
            cx,
        )
        .await;
        let events = subscribe_to_events(&device.engine, cx);
        settle(cx);
        let synced = server.doc();

        device.write_settings(settings_bytes.clone()).await;
        sync(&device, cx);

        assert_eq!(
            (
                server.push_count(),
                server.doc(),
                sync_failed_count(&events),
                device.last_error(cx),
                device.fs.load_bytes(&device.settings_path).await.unwrap(),
            ),
            (
                1,
                synced,
                sync_failed_events,
                Some(error.to_string()),
                settings_bytes
            ),
            "{name}"
        );
    }
}

#[gpui::test]
async fn test_moving_to_another_group_drops_the_stale_base(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let work = FakeSettingsSyncServer::in_group(backend.clone(), "work");
    let home = FakeSettingsSyncServer::in_group(backend, "home");
    home.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "buffer_font_size": 20 }),
    ));

    let device = make_device(
        &work,
        "a",
        r#"{ "buffer_font_size": 15, "theme": "One Dark", "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(
        work.doc().unwrap().doc,
        json!({ "buffer_font_size": 15, "theme": "One Dark" })
    );

    let TestDevice {
        fs,
        engine,
        settings_path,
    } = device;
    drop(engine);
    cx.run_until_parked();
    let moved = make_device_with(
        home.clone(),
        fs,
        settings_path,
        PathBuf::from("/a/sync_state.json"),
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(moved.pending_decision(cx), Some(PendingDecision::Consent));
    assert_eq!(home.doc().unwrap().doc, json!({ "buffer_font_size": 20 }));

    moved
        .engine
        .update(cx, |engine, cx| engine.accept_consent(cx))
        .await
        .unwrap();
    settle(cx);
    assert_eq!(
        home.doc().unwrap().doc,
        json!({ "buffer_font_size": 20, "theme": "One Dark" })
    );
    assert_eq!(
        moved.settings_json().await,
        json!({
            "buffer_font_size": 20,
            "theme": "One Dark",
            "settings_sync": { "enabled": true }
        })
    );
}

#[gpui::test]
async fn test_feature_flag_starts_and_stops_syncing(cx: &mut TestAppContext) {
    init_test(cx);
    set_settings_sync_flag_override("off", cx);
    let server = FakeSettingsSyncServer::new();

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!((server.doc(), server.fetch_count()), (None, 0));

    set_settings_sync_flag_override("on", cx);
    settle(cx);
    assert_eq!(
        server.doc().map(|doc| doc.doc),
        Some(json!({ "buffer_font_size": 15 }))
    );

    server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
    sync(&device, cx);
    server.set_fetch_failure(None);
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let failure_before_the_flag_went_off = device.last_error(cx);
    device.engine.update(cx, |engine, cx| engine.pause(cx));
    set_settings_sync_flag_override("off", cx);
    server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
    release_fetch.send(()).unwrap();
    settle(cx);
    assert_eq!(
        (
            server.doc().map(|doc| doc.doc),
            failure_before_the_flag_went_off,
            device.last_error(cx),
            device.paused(cx),
        ),
        (
            Some(json!({ "buffer_font_size": 15 })),
            Some("fetching synced settings: fake returned 400 Bad Request".to_string()),
            None,
            false
        )
    );
}

#[gpui::test]
async fn test_legacy_settings_wait_for_the_user_to_migrate(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let legacy_text = r#"{
            "settings_sync": { "enabled": true, "exclude": ["/profiles/Work/tab_size", "/profiles/Work/settings/tab_size"] },
            "profiles": { "Work": { "terminal": { "env": { "TOKEN": "secret" } }, "tab_size": 8, "buffer_font_size": 20 } }
        }"#;

    let device = make_device(&server, "a", legacy_text, cx).await;
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);
    sync(&device, cx);

    let migration_required_count = || {
        count_events(&events, |event| {
            matches!(event, SettingsSyncEvent::MigrationRequired)
        })
    };
    assert_eq!(
        (
            server.push_count(),
            device.settings_text().await.as_str(),
            migration_required_count(),
            sync_failed_count(&events),
        ),
        (0, legacy_text, 1, 0)
    );

    device.engine.update(cx, |engine, cx| engine.retry(cx));
    settle(cx);
    let count_after_retry = migration_required_count();
    let migrated_text = migrator::migrate_settings(legacy_text).unwrap().unwrap();
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    device.write_settings(migrated_text.clone()).await;
    settle(cx);
    server.set_fetch_failure(None);
    device.write_settings(legacy_text).await;
    settle(cx);
    assert_eq!(
        (
            count_after_retry,
            migration_required_count(),
            server.push_count()
        ),
        (2, 3, 0)
    );

    device.write_settings(migrated_text.into_bytes()).await;
    settle(cx);

    let exclusions = json!([
        "/profiles/Work/tab_size",
        "/profiles/Work/settings/tab_size"
    ]);
    assert_eq!(
        server.doc().unwrap().doc,
        json!({
            "settings_sync": { "exclude": exclusions },
            "profiles": { "Work": { "settings": { "buffer_font_size": 20 } } }
        })
    );
    assert_eq!(
        device.settings_json().await,
        json!({
            "settings_sync": { "enabled": true, "exclude": exclusions },
            "profiles": {
                "Work": {
                    "settings": {
                        "terminal": { "env": { "TOKEN": "secret" } },
                        "tab_size": 8,
                        "buffer_font_size": 20
                    }
                }
            }
        })
    );

    device.write_settings(legacy_text).await;
    settle(cx);
    assert_eq!(migration_required_count(), 4);
}

#[gpui::test]
async fn test_account_switch_mid_cycle_never_crosses_accounts(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(server.push_count(), 1);

    let other_account_doc = seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "theme": "Other Account" }),
    );
    server.set_doc_in("other-group", other_account_doc.clone());
    change_remote(
        &server,
        json!({ "buffer_font_size": 15, "theme": "First Account" }),
    );

    let release_fetch = server.gate_next(FakeRequest::Fetch);
    sync(&device, cx);
    server.set_account(Some(FAKE_ACCOUNT_ID + 1), Some("other-group"));
    release_fetch.send(()).unwrap();
    settle(cx);

    assert_eq!(server.push_count(), 1);
    assert_eq!(server.doc(), Some(other_account_doc));
    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } })
    );

    sync(&device, cx);
    assert_eq!(server.push_count(), 1);
    assert_eq!(device.pending_decision(cx), Some(PendingDecision::Consent));

    let server = FakeSettingsSyncServer::unregistered(Arc::new(FakeSettingsSyncBackend::default()));
    server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
    let device = make_consented_device(
        &server,
        "b",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    server.set_fetch_failure(None);
    server.set_account(Some(FAKE_ACCOUNT_ID + 1), None);
    sync(&device, cx);
    assert_eq!(
        (device.pending_decision(cx), device.last_error(cx)),
        (Some(PendingDecision::Consent), None)
    );
}

#[gpui::test]
async fn test_another_account_starts_over_after_the_debounce(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let state_path = Path::new("/a/sync_state.json");
    let state_of_the_first_account = device.fs.load(state_path).await.unwrap();
    let last_synced = |cx: &mut TestAppContext| {
        device
            .engine
            .read_with(cx, |engine, _| engine.last_synced_at().is_some())
    };
    let synced_as_the_first_account = last_synced(cx);

    server.set_account(Some(FAKE_ACCOUNT_ID + 1), Some("other-group"));
    device.engine.update(cx, |engine, cx| {
        engine.pause(cx);
        engine.handle_inputs_changed(cx)
    });
    cx.run_until_parked();
    let before_the_debounce = (
        device.paused(cx),
        (synced_as_the_first_account, last_synced(cx)),
        device
            .engine
            .read_with(cx, |engine, _| engine.state().is_some()),
        device.fs.load(state_path).await.unwrap(),
    );
    settle(cx);

    assert_eq!(
        (before_the_debounce, device.pending_decision(cx)),
        (
            (false, (true, false), false, state_of_the_first_account),
            Some(PendingDecision::Consent)
        )
    );

    device
        .engine
        .update(cx, |engine, cx| engine.accept_consent(cx))
        .await
        .unwrap();
    settle(cx);
    let synced_as_the_other_account = last_synced(cx);
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));
    device
        .engine
        .update(cx, |engine, cx| engine.handle_inputs_changed(cx));
    assert_eq!((synced_as_the_other_account, last_synced(cx)), (true, true));
}

#[gpui::test]
async fn test_exclusion_added_mid_cycle_blocks_the_stale_upload(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();

    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    device
        .write_settings(
            br#"{ "buffer_font_size": 15, "theme": "Private", "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    settle(cx);
    let excluding_settings = json!({
        "buffer_font_size": 15,
        "theme": "Private",
        "settings_sync": { "enabled": true, "exclude": ["/theme"] },
    });
    device
        .write_settings(excluding_settings.to_string().into_bytes())
        .await;
    release_fetch.send(()).unwrap();
    settle(cx);
    settle(cx);

    let uploaded_docs = server
        .list_history(FAKE_ACCOUNT_ID, SYNCED_SETTINGS_KIND_SETTINGS, u32::MAX)
        .await
        .unwrap()
        .revisions
        .into_iter()
        .map(|revision| revision.doc)
        .collect::<Vec<_>>();
    assert_eq!(
        uploaded_docs,
        vec![
            json!({ "buffer_font_size": 15, "settings_sync": { "exclude": ["/theme"] } }),
            json!({ "buffer_font_size": 15 }),
        ]
    );
}

#[gpui::test]
async fn test_decisions_gate_every_upload(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let existing = FakeSettingsSyncServer::in_group(backend.clone(), "home");
    existing.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "theme": "Home", "buffer_font_size": 20 }),
    ));
    let server = FakeSettingsSyncServer::unregistered(backend);
    let device = make_bare_device(
        &server,
        "new",
        r#"{ "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(
        (device.pending_decision(cx), server.fetch_count()),
        (Some(PendingDecision::Consent), 0)
    );

    device
        .engine
        .update(cx, |engine, cx| engine.accept_consent(cx))
        .await
        .unwrap();
    settle(cx);
    let Some(PendingDecision::JoinGroup { account_id, hosts }) = device.pending_decision(cx) else {
        panic!("expected a group choice");
    };
    assert_eq!(
        (
            account_id,
            hosts
                .iter()
                .map(|host| host.group_id.as_str())
                .collect::<Vec<_>>()
        ),
        (FAKE_ACCOUNT_ID, vec!["home"])
    );

    device.join_group("home", cx).await;
    settle(cx);
    let preview = device.first_sync_preview(cx);
    assert_eq!(
        (
            preview.changes(FirstSyncChoice::ReplaceLocal).0,
            preview.changes(FirstSyncChoice::ReplaceRemote).1,
            server.push_count(),
        ),
        (
            vec![
                set_op("/buffer_font_size", json!(20)),
                set_op("/theme", json!("Home"))
            ],
            vec![delete_op("/buffer_font_size"), delete_op("/theme")],
            0
        )
    );

    device.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(preview.clone(), FirstSyncChoice::ReplaceRemote, cx)
    });
    settle(cx);
    assert_eq!(
        (
            device.pending_decision(cx),
            server.doc().unwrap().doc,
            device.settings_json().await
        ),
        (
            None,
            json!({}),
            json!({ "settings_sync": { "enabled": true } })
        )
    );

    let stale_erase = device.engine.update(cx, |engine, cx| {
        engine.erase_cloud_data(
            SyncedSettingsErasureScope::Group,
            FAKE_ACCOUNT_ID,
            Some("work".to_string()),
            cx,
        )
    });
    stale_erase.await.unwrap_err();
    assert_eq!(server.doc().unwrap().doc, json!({}));

    device
        .engine
        .update(cx, |engine, cx| {
            engine.erase_cloud_data(
                SyncedSettingsErasureScope::Group,
                FAKE_ACCOUNT_ID,
                Some("home".to_string()),
                cx,
            )
        })
        .await
        .unwrap();
    assert_eq!(
        (
            server.doc(),
            device
                .engine
                .read_with(cx, |engine, _| engine.state().map(|state| state.consented))
        ),
        (None, Some(false))
    );
}

#[gpui::test]
async fn test_group_move_discards_an_old_group_apply(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let server = FakeSettingsSyncServer::in_group(backend.clone(), "home");
    let work = FakeSettingsSyncServer::in_group(backend, "work");
    work.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "buffer_font_size": 20 }),
    ));
    let device = make_consented_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let upload_preview = device.first_sync_preview(cx);
    assert_eq!(
        (
            server.push_count(),
            upload_preview.remote_version,
            upload_preview.choices()
        ),
        (0, None, Vec::from([FirstSyncChoice::ReplaceRemote]))
    );
    device.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(upload_preview, FirstSyncChoice::ReplaceRemote, cx)
    });
    settle(cx);
    assert_eq!(
        (server.push_count(), server.doc().map(|doc| doc.doc)),
        (1, Some(json!({ "buffer_font_size": 15 })))
    );

    let (release_tx, release_rx) = oneshot::channel::<()>();
    cx.update(|cx| {
        cx.global::<SettingsStore>()
            .enqueue_settings_file_job(move |_| {
                async move {
                    release_rx.await.ok();
                    anyhow::Ok(())
                }
                .boxed_local()
            });
    });
    change_remote(&server, json!({ "buffer_font_size": 16 }));
    sync(&device, cx);
    device.join_group("work", cx).await;
    release_tx.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        device.settings_json().await,
        json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } })
    );
    let preview = device.first_sync_preview(cx);
    assert_eq!(
        (preview.group_id.as_str(), preview.local),
        ("work", path_map(&[("/buffer_font_size", json!(15))]))
    );
}

#[gpui::test]
async fn test_state_commit_never_overwrites_a_newer_state_from_another_process(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let state_path = PathBuf::from("/a/sync_state.json");

    let release_push = server.gate_next(FakeRequest::Push);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let other_process_text = serde_json::to_string_pretty(&SyncState {
        format_version: 1,
        user_id: Some(FAKE_ACCOUNT_ID),
        consented: true,
        group_id: Some("fake-group".to_string()),
        base: None,
    })
    .unwrap();
    device
        .fs
        .insert_file(&state_path, other_process_text.clone().into_bytes())
        .await;
    release_push.send(()).unwrap();
    cx.run_until_parked();

    assert_eq!(server.push_count(), 2);
    assert_eq!(
        device.fs.load(&state_path).await.unwrap(),
        other_process_text
    );
    let fetch_count_before_the_restart = server.fetch_count();
    settle(cx);
    assert_eq!(server.fetch_count(), fetch_count_before_the_restart + 1);

    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    change_remote(&server, json!({ "buffer_font_size": 15, "vim_mode": true }));
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    device
        .write_settings(
            br#"{ "buffer_font_size": 15, "vim_mode": true, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    let other_process_text = serde_json::to_string_pretty(&SyncState {
        format_version: 1,
        user_id: Some(FAKE_ACCOUNT_ID),
        consented: true,
        group_id: Some("fake-group".to_string()),
        base: Some(SyncBase {
            server_version: 2,
            schema_epoch: crate::settings_schema_epoch(),
            doc: json!({ "buffer_font_size": 15, "vim_mode": true }),
        }),
    })
    .unwrap();
    device
        .fs
        .insert_file(&state_path, other_process_text.into_bytes())
        .await;
    change_remote(&server, json!({ "buffer_font_size": 15 }));
    release_fetch.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            server.doc().map(|doc| doc.doc),
            device.settings_json().await
        ),
        (
            Some(json!({ "buffer_font_size": 15 })),
            json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } })
        )
    );

    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    sync(&device, cx);
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("other-group"));
    let other_process_text = serde_json::to_string_pretty(&SyncState {
        format_version: 1,
        user_id: Some(FAKE_ACCOUNT_ID),
        consented: true,
        group_id: Some("other-group".to_string()),
        base: None,
    })
    .unwrap();
    device
        .fs
        .insert_file(&state_path, other_process_text.clone().into_bytes())
        .await;
    release_fetch.send(()).unwrap();
    cx.run_until_parked();

    assert_eq!(device.pending_decision(cx), None);

    let server = FakeSettingsSyncServer::unregistered(Arc::new(FakeSettingsSyncBackend::default()));
    let release_list_hosts = server.gate_next(FakeRequest::ListHosts);
    let device = make_consented_device(
        &server,
        "a",
        r#"{ "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    device
        .fs
        .insert_file(&state_path, other_process_text.into_bytes())
        .await;
    release_list_hosts.send(()).unwrap();
    cx.run_until_parked();

    assert_eq!(device.pending_decision(cx), None);
}

#[gpui::test]
async fn test_host_actions_are_bound_to_the_displayed_account(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let system_id = server.system_id().unwrap();

    server.set_account(Some(FAKE_ACCOUNT_ID + 1), Some("fake-group"));
    let rename = device.engine.update(cx, |engine, cx| {
        engine.update_host(
            FAKE_ACCOUNT_ID,
            system_id.clone(),
            UpdateSyncedSettingsHostBody {
                label: Some("renamed".to_string()),
                group: None,
            },
            cx,
        )
    });
    let remove = device.engine.update(cx, |engine, cx| {
        engine.remove_host(FAKE_ACCOUNT_ID, system_id.clone(), cx)
    });
    let rejection =
        "no longer signed into the account these devices belong to, not changing settings sync";
    assert_eq!(rename.await.unwrap_err().to_string(), rejection);
    assert_eq!(remove.await.unwrap_err().to_string(), rejection);

    let hosts = device
        .engine
        .update(cx, |engine, cx| engine.list_hosts(cx))
        .await
        .unwrap();
    assert_eq!(
        (
            hosts.account_id,
            hosts
                .hosts
                .iter()
                .map(|host| (host.system_id.as_str(), host.label.as_str()))
                .collect::<Vec<_>>()
        ),
        (
            FAKE_ACCOUNT_ID + 1,
            Vec::from([(system_id.as_str(), system_id.as_str())])
        )
    );
}

#[gpui::test]
async fn test_unverifiable_apply_pauses_until_the_settings_file_changes(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();

    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 4, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);

    let duplicated = r#"{ "tab_size": 2, "tab_size": 5, "vim_mode": true, "settings_sync": { "enabled": true } }"#;
    device.write_settings(duplicated.as_bytes().to_vec()).await;
    change_remote(&server, json!({ "tab_size": 8 }));
    sync(&device, cx);

    let paused_count = count_events(&events, |event| matches!(event, SettingsSyncEvent::Paused));
    assert_eq!(
        (
            device.settings_text().await.as_str(),
            device.paused(cx),
            paused_count,
        ),
        (duplicated, true, 1)
    );

    let fetch_count = server.fetch_count();
    sync(&device, cx);
    device.engine.update(cx, |engine, cx| engine.retry(cx));
    for _ in 0..2 {
        device.write_settings(duplicated.as_bytes().to_vec()).await;
        settle(cx);
    }
    assert_eq!(
        (server.fetch_count(), device.paused(cx)),
        (fetch_count, true)
    );

    let conflict_paths = sync_paths(&["/tab_size"]);
    let early_revert = device.engine.update(cx, |engine, cx| {
        engine.revert_conflicts(&conflict_paths, cx)
    });
    assert_eq!(
        early_revert.await.unwrap_err().to_string(),
        "the cloud value of /tab_size is not applied on this device yet, not reverting it"
    );

    device
        .write_settings(
            br#"{ "tab_size": 5, "vim_mode": true, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    assert_eq!(
        (device.settings_json().await, device.paused(cx)),
        (
            json!({ "tab_size": 8, "vim_mode": true, "settings_sync": { "enabled": true } }),
            false
        )
    );
}

#[gpui::test]
async fn test_a_cycle_that_pauses_without_a_push_ends_the_standing_failure(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 4, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    device
        .write_settings(
            br#"{ "tab_size": 4, "tab_size": 4, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);

    change_remote(&server, json!({ "tab_size": 8 }));
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    server.set_fetch_failure(None);
    sync(&device, cx);

    assert_eq!((device.paused(cx), device.last_error(cx)), (true, None));
}

#[gpui::test]
async fn test_a_trigger_on_a_paused_device_keeps_the_standing_failure(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 4, "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    change_remote(&server, json!({ "tab_size": 8, "buffer_font_size": 15 }));
    device
        .fs
        .set_write_error("/a/sync_state.json", Some("read-only file system"));
    device
        .write_settings(
            br#"{ "tab_size": 4, "tab_size": 4, "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    sync(&device, cx);

    assert_eq!(
        (device.paused(cx), device.last_error(cx)),
        (
            true,
            Some("persisting sync state: read-only file system".to_string())
        )
    );
}

#[gpui::test]
async fn test_unverifiable_apply_does_not_pause_when_the_settings_file_changed_mid_cycle(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 4, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    change_remote(&server, json!({ "tab_size": 8 }));
    let release_list_hosts = server.gate_next(FakeRequest::ListHosts);
    device
        .write_settings(
            br#"{ "tab_size": 2, "tab_size": 5, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    device
        .write_settings(br#"{ "tab_size": 5, "settings_sync": { "enabled": true } }"#.to_vec())
        .await;
    release_list_hosts.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        (device.paused(cx), device.settings_json().await),
        (
            false,
            json!({ "tab_size": 8, "settings_sync": { "enabled": true } })
        )
    );
}

#[gpui::test]
async fn test_first_sync_approval_is_bound_to_the_previewed_snapshot(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let other_device = FakeSettingsSyncServer::in_group(backend.clone(), "home");
    other_device.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "buffer_font_size": 18 }),
    ));
    let server = FakeSettingsSyncServer::in_group(backend, "home");
    let device = make_consented_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 14, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let shown_preview = device.first_sync_preview(cx);

    let release_fetch = server.gate_next(FakeRequest::Fetch);
    device.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(shown_preview.clone(), FirstSyncChoice::ReplaceRemote, cx)
    });
    cx.run_until_parked();
    let mut remote = other_device.doc().unwrap();
    remote.version = 2;
    remote.doc = json!({ "buffer_font_size": 18, "tab_size": 8 });
    other_device.set_doc(remote);
    release_fetch.send(()).unwrap();
    settle(cx);

    assert_eq!(server.push_count(), 0);
    assert_eq!(
        server.doc().unwrap().doc,
        json!({ "buffer_font_size": 18, "tab_size": 8 })
    );
    let fresh_preview = device.first_sync_preview(cx);
    assert_eq!(
        (
            fresh_preview.remote_version,
            fresh_preview.changes(FirstSyncChoice::ReplaceRemote).1
        ),
        (
            Some(2),
            vec![
                delete_op("/tab_size"),
                set_op("/buffer_font_size", json!(14))
            ]
        )
    );

    device.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(fresh_preview, FirstSyncChoice::ReplaceRemote, cx)
    });
    settle(cx);
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 14 }));
}

#[gpui::test]
async fn test_erasure_is_detected_mid_cycle_and_across_recreation(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let server_a = FakeSettingsSyncServer::in_group(backend.clone(), "home");
    let server_b = FakeSettingsSyncServer::in_group(backend, "home");
    let device_a = make_device(
        &server_a,
        "a",
        r#"{ "buffer_font_size": 14, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let device_b = make_device(
        &server_b,
        "b",
        r#"{ "buffer_font_size": 14, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(server_a.push_count(), 1);

    let edited =
        r#"{ "buffer_font_size": 14, "theme": "One Dark", "settings_sync": { "enabled": true } }"#;
    device_a.write_settings(edited.as_bytes().to_vec()).await;
    let release_push = server_a.gate_next(FakeRequest::Push);
    settle(cx);
    server_b
        .erase(
            FAKE_ACCOUNT_ID,
            SyncedSettingsErasureScope::Group,
            Some("home".to_string()),
        )
        .await
        .unwrap();
    release_push.send(()).unwrap();
    settle(cx);
    cx.executor().advance_clock(Duration::from_secs(5));
    cx.run_until_parked();

    assert_eq!(
        (
            server_a.doc(),
            device_a.pending_decision(cx),
            device_a.settings_text().await.as_str()
        ),
        (None, Some(PendingDecision::Consent), edited)
    );

    server_a
        .push(
            FAKE_ACCOUNT_ID,
            UpdateSyncedSettingsBody {
                kind: SYNCED_SETTINGS_KIND_SETTINGS.to_string(),
                base_version: None,
                schema_epoch: crate::settings_schema_epoch(),
                doc: json!({ "theme": "Recreated" }),
                expected_group_id: server_a.group_id().unwrap(),
                exclusions: Vec::new(),
            },
        )
        .await
        .unwrap();
    let recreated = server_b.doc().unwrap();
    assert_eq!(recreated.version, 1);
    sync(&device_b, cx);

    assert_eq!(
        (
            server_b.doc(),
            device_b.pending_decision(cx),
            device_b.settings_json().await
        ),
        (
            Some(recreated),
            Some(PendingDecision::Consent),
            json!({ "buffer_font_size": 14, "settings_sync": { "enabled": true } })
        )
    );
}

#[gpui::test]
async fn test_upgraded_client_publishes_its_schema_epoch_only_with_a_real_change(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let older_epoch = crate::settings_schema_epoch() - 1;
    server.set_doc(seeded_doc(
        7,
        older_epoch,
        json!({ "copilot": { "enterprise_uri": "https://enterprise.example" } }),
    ));

    let device = make_device(
        &server,
        "a",
        r#"{ "copilot": { "enterprise_uri": "https://enterprise.example" }, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let doc = server.doc().unwrap();
    let base_epoch = load_state(device.fs.as_ref(), Path::new("/a/sync_state.json"))
        .await
        .base
        .map(|base| base.schema_epoch);
    assert_eq!(
        (doc.version, doc.schema_epoch, base_epoch),
        (7, older_epoch, Some(older_epoch))
    );

    let changed_settings = json!({
        "copilot": { "enterprise_uri": "https://enterprise.example" },
        "buffer_font_size": 15,
        "settings_sync": { "enabled": true },
    });
    device
        .write_settings(changed_settings.to_string().into_bytes())
        .await;
    settle(cx);

    let doc = server.doc().unwrap();
    assert_eq!(
        (doc.version, doc.schema_epoch, doc.doc),
        (
            8,
            crate::settings_schema_epoch(),
            json!({
                "copilot": { "enterprise_uri": "https://enterprise.example" },
                "buffer_font_size": 15
            })
        )
    );
}

#[gpui::test]
async fn test_edit_during_a_successful_push_is_kept(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    change_remote(
        &server,
        json!({ "buffer_font_size": 15, "theme": "One Dark" }),
    );

    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    let release_push = server.gate_next(FakeRequest::Push);
    settle(cx);
    device
        .write_settings(
            br#"{ "buffer_font_size": 18, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    cx.run_until_parked();
    release_push.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        server.doc().unwrap().doc,
        json!({ "buffer_font_size": 18, "theme": "One Dark" })
    );
    assert_eq!(
        device.settings_json().await,
        json!({
            "buffer_font_size": 18,
            "theme": "One Dark",
            "settings_sync": { "enabled": true }
        })
    );
}

#[gpui::test]
async fn test_removing_an_exclusion_reaches_devices_that_still_exclude_it(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let server_a = FakeSettingsSyncServer::in_group(backend.clone(), "group");
    let server_b = FakeSettingsSyncServer::in_group(backend, "group");
    let device_a = make_device(
        &server_a,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true, "exclude": ["/buffer_font_size"] } }"#,
        cx,
    )
    .await;
    settle(cx);
    let device_b = make_device(
        &server_b,
        "b",
        r#"{ "buffer_font_size": 12, "settings_sync": { "enabled": true, "exclude": ["/buffer_font_size"] } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(
        server_a.doc().unwrap().doc,
        json!({ "settings_sync": { "exclude": ["/buffer_font_size"] } })
    );

    device_a
        .write_settings(
            br#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true, "exclude": [] } }"#
                .to_vec(),
        )
        .await;
    sync(&device_a, cx);
    sync(&device_b, cx);
    sync(&device_a, cx);

    let expected_file = json!({
        "buffer_font_size": 15,
        "settings_sync": { "enabled": true, "exclude": [] }
    });
    assert_eq!(
        (
            device_a.settings_json().await,
            device_b.settings_json().await,
            server_a.doc().unwrap().doc,
        ),
        (
            expected_file.clone(),
            expected_file,
            json!({ "buffer_font_size": 15, "settings_sync": { "exclude": [] } })
        )
    );
    assert_eq!(
        conflict_values(&device_b.engine, cx),
        vec![(
            "/buffer_font_size".to_string(),
            Some(json!(12)),
            Some(json!(15))
        )]
    );
}

#[gpui::test]
async fn test_a_dismissed_first_sync_choice_is_announced_only_once(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    server.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "theme": "One Dark" }),
    ));
    let device = make_consented_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);
    assert_eq!(decision_required_count(&events), 1);

    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let preview = device.first_sync_preview(cx);
    assert_eq!(decision_required_count(&events), 1);

    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    device.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(preview, FirstSyncChoice::Merge, cx)
    });
    settle(cx);
    assert_eq!(
        (
            decision_required_count(&events),
            server.push_count(),
            device.pending_decision(cx).is_some()
        ),
        (2, 0, true)
    );

    device
        .write_settings(
            br#"{ "theme": "One Dark", "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    assert_eq!(device.pending_decision(cx), None);
}

#[test]
fn test_host_label_keeps_to_the_device_name_rule_of_the_cloud() {
    let labels = [
        Some("work\t\u{85}laptop\n".to_string()),
        Some("é".repeat(129)),
        Some(" \t ".to_string()),
        None,
    ]
    .map(crate::host_label);
    assert_eq!(
        labels,
        [
            "worklaptop".to_string(),
            "é".repeat(128),
            "Unnamed device".to_string(),
            "Unnamed device".to_string(),
        ]
    );
}

#[test]
fn test_cloud_errors_carry_the_server_message() {
    let server_error = |status, body: &str| ClientApiError::ServerError {
        host: "cloud.zed.dev".to_string(),
        status,
        body: body.to_string(),
    };

    let typed = map_server_error(server_error(
        StatusCode::NOT_FOUND,
        r#"{"code":"settings_sync_group_not_found","message":"The settings sync group was not found.","url":null}"#,
    ));
    assert_eq!(
        format!("{typed:#}"),
        "The settings sync group was not found: cloud.zed.dev returned 404 Not Found"
    );

    let unserved = map_server_error(server_error(StatusCode::NOT_FOUND, "Not Found"));
    assert_eq!(
        unserved
            .downcast_ref::<SyncNotImplementedError>()
            .map(ToString::to_string),
        Some(SyncNotImplementedError.to_string())
    );

    let untyped = map_server_error(server_error(StatusCode::BAD_GATEWAY, "upstream"));
    assert_eq!(
        format!("{untyped:#}"),
        "cloud.zed.dev returned 502 Bad Gateway"
    );

    let too_large = |map_error: fn(ClientApiError) -> anyhow::Error| {
        let error = map_error(server_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Payload Too Large",
        ));
        format!("{error:#}")
    };
    assert_eq!(
        (too_large(map_push_error), too_large(map_server_error)),
        (
            "the synced settings are too large for the cloud: cloud.zed.dev returned 413 Payload Too Large"
                .to_string(),
            "cloud.zed.dev returned 413 Payload Too Large".to_string()
        )
    );
}

#[gpui::test]
async fn test_restoring_an_older_version_keeps_newer_exclusions(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let first_settings = r#"{ "buffer_font_size": 15, "another_future_setting": { "token": "first" }, "settings_sync": { "enabled": true } }"#;
    let device = make_device(&server, "a", first_settings, cx).await;
    settle(cx);
    let exclusions = json!(["/another_future_setting/token", "/some_future_setting"]);
    device
        .write_settings(
            json!({
                "buffer_font_size": 16,
                "some_future_setting": { "token": "secret" },
                "another_future_setting": { "token": "second", "mode": "fast" },
                "settings_sync": { "enabled": true, "exclude": exclusions }
            })
            .to_string()
            .into_bytes(),
        )
        .await;
    settle(cx);
    let history = device
        .engine
        .update(cx, |engine, cx| engine.list_history(cx))
        .await
        .unwrap();
    let first_revision = history.revisions.last().unwrap().clone();

    device
        .engine
        .update(cx, |engine, cx| {
            engine.restore_revision(
                first_revision,
                FAKE_ACCOUNT_ID,
                "fake-group".to_string(),
                cx,
            )
        })
        .await
        .unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        device.settings_json().await,
        json!({
            "buffer_font_size": 15,
            "some_future_setting": { "token": "secret" },
            "another_future_setting": { "token": "second" },
            "settings_sync": { "enabled": true, "exclude": exclusions }
        })
    );
    assert_eq!(
        server.doc().unwrap().doc,
        json!({
            "buffer_font_size": 15,
            "another_future_setting": {},
            "settings_sync": { "exclude": exclusions }
        })
    );
}

#[gpui::test]
async fn test_a_device_removed_during_its_push_asks_for_consent_again(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let release_push = server.gate_next(FakeRequest::Push);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    server.set_account(Some(FAKE_ACCOUNT_ID), None);
    release_push.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        device.engine.read_with(cx, |engine, _| {
            (
                engine.pending_decision().cloned(),
                engine
                    .state()
                    .map(|state| (state.consented, state.group_id.clone())),
            )
        }),
        (Some(PendingDecision::Consent), Some((false, None)))
    );
}

#[gpui::test]
async fn test_restoring_a_version_that_does_not_fit_the_local_excluded_parts_is_refused(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    for (first_text, local_text, refusal) in [
        (
            r#"{ "some_future_setting": "plain", "settings_sync": { "enabled": true } }"#,
            r#"{
                "some_future_setting": { "mode": "fast", "token": "secret" },
                "settings_sync": { "enabled": true, "exclude": ["/some_future_setting/token"] }
            }"#,
            "version 1 replaces or removes /some_future_setting, which holds settings excluded on this device, not restoring it",
        ),
        (
            r#"{ "theme": "Ayu Dark", "settings_sync": { "enabled": true } }"#,
            r#"{
                "theme": { "mode": "dark", "light": "One Light", "dark": "One Dark" },
                "settings_sync": { "enabled": true, "exclude": ["/theme/mode"] }
            }"#,
            r#"/settings_sync/exclude holds "/theme/mode", which excludes only a part of a setting; exclude the whole setting with "/theme" instead, not changing the settings until it is fixed"#,
        ),
        (
            r#"{ "tab_size": 2, "settings_sync": { "enabled": true } }"#,
            r#"{
                "tab_size": 4,
                "settings_sync": { "enabled": true, "exclude": ["/dap/*/binary"] }
            }"#,
            r#"/settings_sync/exclude holds "/dap/*/binary", which is not a valid exclusion, not changing the settings until it is fixed"#,
        ),
    ] {
        let server = FakeSettingsSyncServer::new();
        let device = make_device(&server, "a", first_text, cx).await;
        settle(cx);
        device.write_settings(local_text).await;
        settle(cx);
        let history = device
            .engine
            .update(cx, |engine, cx| engine.list_history(cx))
            .await
            .unwrap();
        let first_revision = history.revisions.last().unwrap().clone();

        let restore = device.engine.update(cx, |engine, cx| {
            engine.restore_revision(
                first_revision,
                FAKE_ACCOUNT_ID,
                "fake-group".to_string(),
                cx,
            )
        });

        assert_eq!(
            (
                restore.await.unwrap_err().to_string(),
                device.settings_text().await
            ),
            (refusal.to_string(), local_text.to_string())
        );
    }
}

#[gpui::test]
async fn test_a_conflict_is_recorded_when_the_local_write_has_to_be_retried(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    change_remote(&server, json!({ "buffer_font_size": 16 }));

    let release_fetch = server.gate_next(FakeRequest::Fetch);
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    device
        .write_settings(br#"{ "buffer_font_size": 17, "theme": "One Dark", "settings_sync": { "enabled": true } }"#.to_vec())
        .await;
    release_fetch.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        conflict_values(&device.engine, cx),
        vec![(
            "/buffer_font_size".to_string(),
            Some(json!(17)),
            Some(json!(16))
        )]
    );
    assert_eq!(
        (
            device
                .fs
                .load(Path::new("/a/settings_pre_apply_backup.json"))
                .await
                .ok(),
            device
                .fs
                .is_file(Path::new("/a/settings_pre_apply_backup.1.json"))
                .await
        ),
        (
            Some(r#"{ "buffer_font_size": 17, "theme": "One Dark", "settings_sync": { "enabled": true } }"#.to_string()),
            false
        )
    );
}

#[gpui::test]
async fn test_using_mine_keeps_values_excluded_inside_the_reverted_setting(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let context_server = |args: &str, token: &str| {
        json!({
            "context_servers": {
                "x": { "command": "server", "args": [args], "env": { "TOKEN": token } }
            },
            "settings_sync": { "enabled": true }
        })
    };
    let changed_remote =
        json!({ "context_servers": { "x": { "command": "server", "args": ["c"] } } });
    let language_server = |options: serde_json::Value| {
        json!({
            "settings_sync": {
                "enabled": true,
                "exclude": ["/lsp/ra/initialization_options/auth/token"]
            },
            "lsp": { "ra": { "initialization_options": options } }
        })
    };
    for (name, synced_doc, remote_doc, local_doc, edit_after_conflict) in [
        (
            "changed",
            context_server("a", "secret"),
            changed_remote.clone(),
            context_server("b", "secret"),
            None,
        ),
        (
            "removed",
            context_server("a", "secret"),
            json!({}),
            context_server("b", "secret"),
            None,
        ),
        (
            "cloud keeps the setting without synced values",
            context_server("a", "secret"),
            json!({ "context_servers": { "x": {} } }),
            context_server("b", "secret"),
            None,
        ),
        (
            "only excluded values left",
            context_server("a", "secret"),
            changed_remote.clone(),
            json!({
                "context_servers": { "x": { "env": { "TOKEN": "secret" } } },
                "settings_sync": { "enabled": true }
            }),
            None,
        ),
        (
            "cloud holds an empty object in place of the excluded values",
            language_server(json!({ "auth": { "token": "secret" }, "check": "a" })),
            json!({
                "settings_sync": { "exclude": ["/lsp/ra/initialization_options/auth/token"] },
                "lsp": { "ra": { "initialization_options": { "auth": {}, "check": "c" } } }
            }),
            language_server(json!({ "auth": { "token": "secret" }, "check": "b" })),
            None,
        ),
        (
            "device holds an empty object in place of the excluded values",
            language_server(json!({ "auth": {}, "check": "a" })),
            json!({
                "settings_sync": { "exclude": ["/lsp/ra/initialization_options/auth/token"] },
                "lsp": { "ra": { "initialization_options": { "check": "c" } } }
            }),
            language_server(json!({ "auth": {}, "check": "b" })),
            None,
        ),
        (
            "excluded value changed after the conflict",
            context_server("a", "secret"),
            changed_remote,
            context_server("b", "secret"),
            Some((
                context_server("c", "rotated"),
                context_server("b", "rotated"),
            )),
        ),
    ] {
        let server = FakeSettingsSyncServer::new();
        let device = make_device(&server, name, &synced_doc.to_string(), cx).await;
        settle(cx);
        change_remote(&server, remote_doc);
        device
            .write_settings(local_doc.to_string().into_bytes())
            .await;
        settle(cx);
        let expected_doc = match edit_after_conflict {
            Some((edited_doc, expected_doc)) => {
                device
                    .write_settings(edited_doc.to_string().into_bytes())
                    .await;
                settle(cx);
                expected_doc
            }
            None => local_doc,
        };
        let conflict_paths = device
            .engine
            .read_with(cx, |engine, _| engine.recent_conflicts().cloned())
            .unwrap()
            .conflicts
            .into_iter()
            .map(|conflict| conflict.path)
            .collect::<Vec<_>>();

        device
            .engine
            .update(cx, |engine, cx| {
                engine.revert_conflicts(&conflict_paths, cx)
            })
            .await
            .unwrap();
        settle(cx);

        assert_eq!(device.settings_json().await, expected_doc, "{name}");
    }
}

#[gpui::test]
async fn test_base_of_a_migrated_remote_is_tagged_with_this_clients_epoch(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let legacy_doc = json!({
        "context_servers": { "x": { "command": { "path": "server", "args": ["a"] } } }
    });
    let legacy_file_doc = json!({
        "context_servers": { "x": { "command": { "path": "server", "args": ["a"] } } },
        "settings_sync": { "enabled": true }
    });
    let migrated_text =
        migrator::migrate_settings(&serde_json::to_string_pretty(&legacy_file_doc).unwrap())
            .unwrap()
            .unwrap();
    server.set_doc(seeded_doc(
        7,
        crate::settings_schema_epoch() - 1,
        legacy_doc,
    ));

    let device = make_device(&server, "a", &migrated_text, cx).await;
    settle(cx);

    let base = load_state(device.fs.as_ref(), Path::new("/a/sync_state.json"))
        .await
        .base
        .unwrap();
    assert_eq!(
        (server.push_count(), base.server_version, base.schema_epoch),
        (0, 7, crate::settings_schema_epoch())
    );
}

#[gpui::test]
async fn test_a_base_of_an_older_epoch_is_migrated_before_the_merge(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let legacy_doc = json!({
        "context_servers": { "x": { "command": { "path": "server", "args": ["a"] } } }
    });
    let legacy_file_doc = json!({
        "context_servers": { "x": { "command": { "path": "server", "args": ["a"] } } },
        "settings_sync": { "enabled": true }
    });
    let older_epoch = crate::settings_schema_epoch() - 1;
    server.set_doc(seeded_doc(7, older_epoch, legacy_doc.clone()));
    let migrated_and_edited = |legacy_doc: &serde_json::Value| {
        migrator::migrate_settings(&serde_json::to_string_pretty(legacy_doc).unwrap())
            .unwrap()
            .unwrap()
            .replace(r#""a""#, r#""b""#)
    };
    let edited_text = migrated_and_edited(&legacy_file_doc);
    let edited_cloud_text = migrated_and_edited(&legacy_doc);
    let fs = FakeFs::new(cx.background_executor.clone());
    fs.insert_tree(
        "/a",
        json!({
            "settings.json": edited_text.clone(),
            "sync_state.json": serde_json::to_string(&SyncState {
                format_version: 1,
                user_id: Some(FAKE_ACCOUNT_ID),
                consented: true,
                group_id: Some("fake-group".to_string()),
                base: Some(SyncBase {
                    server_version: 7,
                    schema_epoch: older_epoch,
                    doc: legacy_doc,
                }),
            })
            .unwrap()
        }),
    )
    .await;
    let device = make_device_at(
        server.clone(),
        fs,
        PathBuf::from("/a/settings.json"),
        PathBuf::from("/a/sync_state.json"),
        cx,
    );
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            device.settings_text().await,
            server.doc().unwrap().doc,
            conflict_values(&device.engine, cx),
        ),
        (
            edited_text,
            settings_json::parse_json_with_comments::<serde_json::Value>(&edited_cloud_text)
                .unwrap(),
            Vec::new()
        )
    );
}

#[gpui::test]
async fn test_base_saved_by_a_newer_client_stops_the_sync(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let fs = FakeFs::new(cx.background_executor.clone());
    let settings_text = r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#;
    fs.insert_tree(
        "/a",
        json!({
            "settings.json": settings_text,
            "sync_state.json": serde_json::to_string(&SyncState {
                format_version: 1,
                user_id: Some(FAKE_ACCOUNT_ID),
                consented: true,
                group_id: Some("fake-group".to_string()),
                base: Some(SyncBase {
                    server_version: 1,
                    schema_epoch: crate::settings_schema_epoch() + 1,
                    doc: json!({ "buffer_font_size": 14 }),
                }),
            })
            .unwrap()
        }),
    )
    .await;
    let device = make_device_at(
        server.clone(),
        fs,
        PathBuf::from("/a/settings.json"),
        PathBuf::from("/a/sync_state.json"),
        cx,
    );
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);

    assert_eq!(
        (
            update_required_count(&events),
            server.fetch_count(),
            device.settings_text().await,
        ),
        (1, 0, settings_text.to_string())
    );
}

#[gpui::test]
async fn test_edit_back_to_a_text_written_by_the_sync_is_pushed(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    change_remote(&server, json!({ "buffer_font_size": 16 }));
    device.fs.pause_events();
    sync(&device, cx);
    let synced_text = device.settings_text().await;
    device
        .write_settings(
            br#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    device.fs.unpause_events_and_flush();
    settle(cx);
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 15 }));

    device
        .write_settings(synced_text.clone().into_bytes())
        .await;
    settle(cx);
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 16 }));

    device.fs.pause_events();
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    sync(&device, cx);
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 17 }));
    device.write_settings(synced_text.into_bytes()).await;
    device.fs.unpause_events_and_flush();
    settle(cx);
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 16 }));
}

#[gpui::test]
async fn test_a_text_that_a_cycle_reads_first_is_a_change_and_a_failed_read_forgets_the_text(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    assert_eq!(sync_failed_count(&events), 1);

    device.fs.pause_events();
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    sync(&device, cx);
    let fetch_count = server.fetch_count();
    device.fs.unpause_events_and_flush();
    settle(cx);
    assert_eq!(
        (sync_failed_count(&events), server.fetch_count()),
        (2, fetch_count)
    );

    server.set_fetch_failure(None);
    device
        .fs
        .remove_file(&device.settings_path, RemoveOptions::default())
        .await
        .unwrap();
    sync(&device, cx);
    sync(&device, cx);
    assert_eq!(sync_failed_count(&events), 2);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    cx.executor().advance_clock(poll_interval());
    settle(cx);
    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 16 }));
}

#[gpui::test]
async fn test_a_transient_failure_is_retried_without_a_new_trigger(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    let _device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    assert_eq!(server.doc(), None);

    server.set_fetch_failure(None);
    cx.executor().advance_clock(SYNC_RETRY_INITIAL_DELAY);
    settle(cx);

    assert_eq!(server.doc().unwrap().doc, json!({ "buffer_font_size": 15 }));
}

#[gpui::test]
async fn test_retrying_reports_a_repeated_failure(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let events = subscribe_to_events(&device.engine, cx);
    settle(cx);
    set_switch_in_store(true, cx);
    sync(&device, cx);
    cx.executor().advance_clock(SYNC_RETRY_INITIAL_DELAY * 2);
    settle(cx);
    assert_eq!(sync_failed_count(&events), 1);

    device.engine.update(cx, |engine, cx| engine.retry(cx));
    cx.run_until_parked();
    assert_eq!(sync_failed_count(&events), 2);

    server.set_fetch_failure(None);
    sync(&device, cx);
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    assert_eq!(sync_failed_count(&events), 3);
}

#[gpui::test]
async fn test_the_echo_of_an_own_push_does_not_fetch_again(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    let release_push = server.gate_next(FakeRequest::Push);
    settle(cx);
    let fetch_count = server.fetch_count();
    device.engine.update(cx, |engine, _| {
        engine.handle_remote_changed("fake-group", SYNCED_SETTINGS_KIND_SETTINGS, 2)
    });
    release_push.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        (server.doc().unwrap().version, server.fetch_count()),
        (2, fetch_count)
    );
}

#[gpui::test]
async fn test_state_can_be_loaded_while_the_sync_is_disabled(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    set_switch_in_store(false, cx);
    let restarted_device = make_device_at(
        server.clone(),
        device.fs.clone(),
        device.settings_path,
        PathBuf::from("/a/sync_state.json"),
        cx,
    );
    settle(cx);
    restarted_device
        .engine
        .update(cx, |engine, cx| engine.ensure_state_loaded(cx));
    cx.run_until_parked();

    assert_eq!(
        restarted_device.engine.read_with(cx, |engine, _| {
            engine.state().and_then(|state| state.group_id.clone())
        }),
        Some("fake-group".to_string())
    );
}

#[gpui::test]
async fn test_malformed_exclusion_lists_stop_the_sync(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 4, "settings_sync": { "enabled": true, "exclude": ["/tab_size", "/macos/context_servers/gh/env/TOKEN", "/profiles/Work/settings/context_servers/gh/env"] } }"#,
        cx,
    )
    .await;
    settle(cx);
    let synced = server.doc().unwrap();
    let events = subscribe_to_events(&device.engine, cx);

    let user_exclusions = |count: usize| {
        (0..count)
            .map(|index| format!("/missing{index}"))
            .collect::<Vec<_>>()
    };
    let accepted_user_exclusions = MAX_EXCLUSIONS - ExclusionSet::built_in().pointers().len();
    for (settings_text, error) in [
        (
            r#"{ "tab_size": 4, "settings_sync": { "enabled": true, "exclude": "/tab_size" } }"#
                .to_string(),
            "/settings_sync/exclude must be a list of exclusions, not syncing until it is fixed",
        ),
        (
            r#"{ "tab_size": 4, "settings_sync": { "enabled": true, "exclude": ["/tab_size/"] } }"#
                .to_string(),
            r#"/settings_sync/exclude holds "/tab_size/", which is not a valid exclusion, not syncing until it is fixed"#,
        ),
        (
            r#"{ "tab_size": 4, "settings_sync": { "enabled": true, "exclude": ["/context_servers/gh/env", "context_servers/gh/command"] } }"#
                .to_string(),
            r#"/settings_sync/exclude holds "context_servers/gh/command", which excludes only a part of a setting; exclude the whole setting with "/context_servers/gh" instead, not syncing until it is fixed"#,
        ),
        (
            r#"{ "tab_size": 4, "settings_sync": { "enabled": true }, "macos": { "settings_sync": { "exclude": ["/theme"] } } }"#
                .to_string(),
            "/macos holds a list of sync exclusions, move its entries to /settings_sync/exclude, not syncing until it is fixed",
        ),
        (
            r#"{ "tab_size": 4, "settings_sync": { "enabled": true }, "profiles": { "Work": { "settings": { "settings_sync": { "exclude": [] } } } } }"#
                .to_string(),
            "/profiles/Work/settings holds a list of sync exclusions, move its entries to /settings_sync/exclude, not syncing until it is fixed",
        ),
        (
            json!({
                "tab_size": 8,
                "settings_sync": {
                    "enabled": true,
                    "exclude": user_exclusions(accepted_user_exclusions + 1)
                }
            })
            .to_string(),
            "the settings exclude 1025 paths from the sync, the built-in ones included, and the cloud accepts 1024; not uploading until some are removed",
        ),
    ] {
        device
            .write_settings(settings_text.as_bytes().to_vec())
            .await;
        settle(cx);
        sync(&device, cx);

        assert_eq!(
            (
                server.doc().unwrap(),
                device.last_error(cx)
            ),
            (synced.clone(), Some(error.to_string()))
        );
    }
    server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    sync(&device, cx);
    device.engine.update(cx, |engine, _| {
        engine.handle_remote_changed(
            "fake-group",
            SYNCED_SETTINGS_KIND_SETTINGS,
            synced.version + 1,
        )
    });
    settle(cx);
    server.set_fetch_failure(None);
    assert_eq!(
        (sync_failed_count(&events), device.last_error(cx)),
        (
            6,
            Some("fetching synced settings: fake returned 502 Bad Gateway".to_string())
        )
    );

    let accepted_list = user_exclusions(accepted_user_exclusions);
    device
        .write_settings(
            json!({
                "tab_size": 8,
                "settings_sync": { "enabled": true, "exclude": accepted_list }
            })
            .to_string(),
        )
        .await;
    settle(cx);
    assert_eq!(
        (server.doc().unwrap().doc, device.last_error(cx)),
        (
            json!({ "tab_size": 8, "settings_sync": { "exclude": accepted_list } }),
            None
        )
    );
}

#[gpui::test]
async fn test_a_partial_exclusion_of_another_device_reaches_the_file_and_then_stops_the_sync(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 4, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let remote_doc = json!({
        "tab_size": 4,
        "agent_servers": { "other": { "type": "custom", "args": ["--acp"] } },
        "settings_sync": { "exclude": ["/agent_servers/other/command"] }
    });
    change_remote(&server, remote_doc);

    sync(&device, cx);
    let received = (device.settings_json().await, device.last_error(cx));
    sync(&device, cx);

    assert_eq!(
        (received, device.last_error(cx)),
        (
            (
                json!({
                    "tab_size": 4,
                    "agent_servers": { "other": { "type": "custom", "args": ["--acp"] } },
                    "settings_sync": {
                        "enabled": true,
                        "exclude": ["/agent_servers/other/command"]
                    }
                }),
                None
            ),
            Some(
                r#"/settings_sync/exclude holds "/agent_servers/other/command", which excludes only a part of a setting; exclude the whole setting with "/agent_servers/other" instead, not syncing until it is fixed"#
                    .to_string()
            )
        )
    );
}

#[gpui::test]
async fn test_an_idle_device_keeps_what_its_exclusions_displace(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let local_doc = json!({
        "theme": "One Dark",
        "languages": { "Rust": { "tab_size": 2 } },
        "settings_sync": { "enabled": true, "exclude": ["/languages/Rust"] },
    });
    let device = make_device(&server, "a", &local_doc.to_string(), cx).await;
    settle(cx);
    let mut remote = server.doc().unwrap();
    remote.version += 1;
    remote.doc = json!({
        "theme": "One Dark",
        "languages": null,
        "settings_sync": { "exclude": ["/languages/Rust"] },
    });
    server.set_doc(remote.clone());

    sync(&device, cx);
    sync(&device, cx);

    assert_eq!(
        (
            server.push_count(),
            server.doc(),
            device.settings_json().await,
            conflict_values(&device.engine, cx),
        ),
        (1, Some(remote), local_doc, Vec::new())
    );
}

#[gpui::test]
async fn test_an_invalid_synced_document_is_not_applied(cx: &mut TestAppContext) {
    init_test(cx);
    for (name, remote_doc, error) in [
        (
            "not-an-object",
            json!(null),
            "the cloud copy of the settings is not a settings document, not syncing",
        ),
        (
            "invalid-list",
            json!({ "buffer_font_size": 16, "settings_sync": { "exclude": "/theme" } }),
            "the cloud copy of the settings is not valid, erase it to sync again: /settings_sync/exclude must be a list of exclusions",
        ),
        (
            "invalid-block",
            json!({ "buffer_font_size": 16, "settings_sync": null }),
            "the cloud copy of the settings is not valid, erase it to sync again: /settings_sync must be an object",
        ),
    ] {
        let server = FakeSettingsSyncServer::new();
        let device = make_device(
            &server,
            name,
            r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
            cx,
        )
        .await;
        settle(cx);
        let local_text = device.settings_text().await;
        let mut remote = server.doc().unwrap();
        remote.version += 1;
        remote.doc = remote_doc;
        server.set_doc(remote.clone());

        sync(&device, cx);

        assert_eq!(
            (
                device.settings_text().await,
                server.doc(),
                device.last_error(cx)
            ),
            (local_text, Some(remote), Some(error.to_string())),
            "{name}"
        );
    }
}

#[gpui::test]
async fn test_pre_apply_backup_is_not_rotated_for_the_same_text(cx: &mut TestAppContext) {
    let fs = FakeFs::new(cx.background_executor.clone());
    for settings_text in ["one", "two", "two"] {
        write_pre_apply_backup(fs.as_ref(), Path::new("/a/sync_state.json"), settings_text).await;
    }

    assert_eq!(
        (
            fs.load(Path::new("/a/settings_pre_apply_backup.json"))
                .await
                .ok(),
            fs.load(Path::new("/a/settings_pre_apply_backup.1.json"))
                .await
                .ok(),
            fs.is_file(Path::new("/a/settings_pre_apply_backup.2.json"))
                .await
        ),
        (Some("two".to_string()), Some("one".to_string()), false)
    );
}

#[gpui::test]
async fn test_a_pushed_merge_that_another_writer_applied_becomes_the_base(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 10, "tab_size": 1, "ui_font_size": 11, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let local_doc = json!({
        "buffer_font_size": 12,
        "tab_size": 2,
        "ui_font_size": 11,
        "settings_sync": { "enabled": true }
    });
    let local_text = serde_json::to_string(&local_doc).unwrap();
    let classifier = DocumentClassifier::for_user_settings();
    let merged_text = apply_target_to_text(
        &classifier,
        &local_text,
        &flatten_doc(&classifier, &local_doc),
        &flatten_doc(
            &classifier,
            &json!({
                "buffer_font_size": 12,
                "tab_size": 3,
                "ui_font_size": 15,
                "settings_sync": { "enabled": true }
            }),
        ),
    )
    .unwrap();
    change_remote(
        &server,
        json!({ "buffer_font_size": 10, "tab_size": 3, "ui_font_size": 15 }),
    );
    let release_list_hosts = server.gate_next(FakeRequest::ListHosts);
    device.write_settings(local_text.into_bytes()).await;
    settle(cx);
    device.write_settings(merged_text.into_bytes()).await;
    release_list_hosts.send(()).unwrap();
    cx.run_until_parked();

    let reverted_remotely = json!({ "buffer_font_size": 12, "tab_size": 3, "ui_font_size": 11 });
    change_remote(&server, reverted_remotely.clone());
    settle(cx);
    settle(cx);

    assert_eq!(
        (device.settings_json().await, server.doc().unwrap().doc),
        (
            json!({
                "buffer_font_size": 12,
                "tab_size": 3,
                "ui_font_size": 11,
                "settings_sync": { "enabled": true }
            }),
            reverted_remotely
        )
    );
}

#[gpui::test]
async fn test_a_symlinked_settings_file_stays_a_link_until_a_file_takes_its_place(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let fs = FakeFs::new(cx.background_executor.clone());
    fs.insert_tree(
        "/dotfiles",
        json!({ "settings.json": r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"# }),
    )
    .await;
    fs.create_dir(Path::new("/a")).await.unwrap();
    fs.create_symlink(
        Path::new("/a/settings.json"),
        PathBuf::from("/dotfiles/settings.json"),
    )
    .await
    .unwrap();
    let device = make_device_with(
        server.clone(),
        fs.clone(),
        PathBuf::from("/a/settings.json"),
        PathBuf::from("/a/sync_state.json"),
        cx,
    )
    .await;
    settle(cx);
    settle(cx);
    change_remote(&server, json!({ "buffer_font_size": 16 }));
    sync(&device, cx);

    assert_eq!(
        (
            fs.load(Path::new("/dotfiles/settings.json")).await.ok(),
            fs.read_link(Path::new("/a/settings.json")).await.ok(),
            device.last_error(cx),
        ),
        (
            Some(r#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_string()),
            Some(PathBuf::from("/dotfiles/settings.json")),
            None
        )
    );

    change_remote(&server, json!({ "buffer_font_size": 17 }));
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    sync(&device, cx);
    replace_file(
        &fs,
        Path::new("/a/settings.json"),
        r#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#,
    )
    .await;
    release_fetch.send(()).unwrap();
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            fs.load(Path::new("/a/settings.json")).await.ok(),
            fs.load(Path::new("/dotfiles/settings.json")).await.ok(),
            fs.read_link(Path::new("/a/settings.json")).await.ok(),
            server.doc().map(|doc| doc.doc),
        ),
        (
            Some(r#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#.to_string()),
            Some(r#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_string()),
            None,
            Some(json!({ "buffer_font_size": 17 }))
        )
    );
}

#[gpui::test]
async fn test_conflicts_name_the_device_that_changed_the_setting(cx: &mut TestAppContext) {
    init_test(cx);
    let backend = Arc::new(FakeSettingsSyncBackend::default());
    let server = FakeSettingsSyncServer::in_group(backend.clone(), "home");
    let other_server = FakeSettingsSyncServer::in_group(backend.clone(), "home");
    let last_writer = FakeSettingsSyncServer::in_group(backend, "home");
    let own_system_id = server.system_id().unwrap();
    let other_system_id = other_server.system_id().unwrap();
    other_server
        .update_host(
            FAKE_ACCOUNT_ID,
            &other_system_id,
            UpdateSyncedSettingsHostBody {
                label: Some("work-laptop".to_string()),
                group: None,
            },
        )
        .await
        .unwrap();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "theme": "A", "agent": { "default_model": { "provider": "p", "model": "m" } }, "ui_font_size": 10, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let mut remote = server.doc().unwrap();
    remote.version += 1;
    remote.doc = json!({
        "buffer_font_size": 16,
        "theme": "B",
        "agent": { "default_model": { "provider": "p", "model": "m2" } },
        "ui_font_size": 11,
        "telemetry": false
    });
    remote.updated_by_system_id = last_writer.system_id().unwrap();
    remote.provenance = [
        ("/buffer_font_size", 2, &other_system_id),
        ("/theme", 2, &own_system_id),
        ("/agent/default_model/model", 2, &other_system_id),
        ("/agent/default_model/provider", 1, &own_system_id),
        ("/telemetry", 2, &own_system_id),
    ]
    .into_iter()
    .map(|(pointer, version, system_id)| {
        (
            pointer.to_string(),
            SyncedSettingsPathProvenance {
                version,
                system_id: system_id.clone(),
            },
        )
    })
    .collect();
    server.set_doc(remote);
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "theme": "C", "agent": { "default_model": { "provider": "p", "model": "m3" } }, "ui_font_size": 12, "telemetry": { "metrics": false }, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);

    assert_eq!(
        recent_conflicts(&device.engine, cx)
            .into_iter()
            .map(|conflict| (conflict.path.to_string(), conflict.changed_by))
            .collect::<Vec<_>>(),
        vec![
            (
                "/agent/default_model".to_string(),
                Some("work-laptop".to_string())
            ),
            (
                "/buffer_font_size".to_string(),
                Some("work-laptop".to_string())
            ),
            ("/telemetry/metrics".to_string(), None),
            ("/theme".to_string(), None),
            ("/ui_font_size".to_string(), last_writer.system_id()),
        ]
    );
}

#[gpui::test]
async fn test_an_account_change_drops_the_failure_of_the_cycle_that_it_stops(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    for account_after_the_change in [None, Some(FAKE_ACCOUNT_ID + 1)] {
        let server = FakeSettingsSyncServer::new();
        server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
        let device = make_device(
            &server,
            "a",
            r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
            cx,
        )
        .await;
        let events = subscribe_to_events(&device.engine, cx);
        settle(cx);
        let standing_failure =
            |cx: &mut TestAppContext| (sync_failed_count(&events), device.last_error(cx));
        let failure = Some("fetching synced settings: fake returned 502 Bad Gateway".to_string());

        let release_fetch = server.gate_next(FakeRequest::Fetch);
        sync(&device, cx);
        server.set_account(account_after_the_change, None);
        server.set_fetch_failure(Some(StatusCode::SERVICE_UNAVAILABLE));
        release_fetch.send(()).unwrap();
        cx.run_until_parked();
        let after_the_stopped_cycle = standing_failure(cx);
        device
            .engine
            .update(cx, |engine, cx| engine.handle_inputs_changed(cx));
        let after_the_account_change = standing_failure(cx);
        server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
        server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));
        device
            .engine
            .update(cx, |engine, cx| engine.handle_inputs_changed(cx));
        settle(cx);

        assert_eq!(
            (
                after_the_stopped_cycle,
                after_the_account_change,
                standing_failure(cx)
            ),
            ((1, failure.clone()), (1, None), (2, failure))
        );
    }
}

#[gpui::test]
async fn test_a_refused_settings_write_keeps_the_standing_failure(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
    sync(&device, cx);
    server.set_fetch_failure(None);

    change_remote(&server, json!({ "buffer_font_size": 16 }));
    let (release_tx, release_rx) = oneshot::channel::<()>();
    cx.update(|cx| {
        let fs = device.fs.clone();
        let settings_path = device.settings_path.clone();
        cx.global::<SettingsStore>()
            .enqueue_settings_file_job(move |_| {
                async move {
                    release_rx.await.ok();
                    fs.atomic_write(
                        settings_path,
                        r#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#
                            .to_string(),
                    )
                    .await
                }
                .boxed_local()
            });
    });
    sync(&device, cx);
    release_tx.send(()).unwrap();
    cx.run_until_parked();

    assert_eq!(
        device.last_error(cx),
        Some("fetching synced settings: fake returned 400 Bad Request".to_string())
    );
}

#[gpui::test]
async fn test_turning_sync_off_clears_the_pause_the_failure_and_the_decisions(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let paused_device = make_device(
        &FakeSettingsSyncServer::new(),
        "paused",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    paused_device
        .engine
        .update(cx, |engine, cx| engine.pause(cx));

    let waiting_device = make_bare_device(
        &FakeSettingsSyncServer::new(),
        "waiting",
        r#"{ "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let failing_device = make_device(
        &FakeSettingsSyncServer::new(),
        "failing",
        r#"{ "relative_line_numbers": true, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let approving_server = FakeSettingsSyncServer::new();
    approving_server.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "theme": "One Dark" }),
    ));
    let approving_device = make_consented_device(
        &approving_server,
        "approving",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    let listing_server =
        FakeSettingsSyncServer::unregistered(Arc::new(FakeSettingsSyncBackend::default()));
    let release_list_hosts = listing_server.gate_next(FakeRequest::ListHosts);
    let listing_device = make_consented_device(
        &listing_server,
        "listing",
        r#"{ "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let preview = approving_device.first_sync_preview(cx);
    approving_server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
    approving_device.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(preview, FirstSyncChoice::ReplaceRemote, cx)
    });
    cx.run_until_parked();
    approving_server.set_fetch_failure(None);
    let pause_decision_and_failure = |cx: &mut TestAppContext| {
        (
            paused_device.paused(cx),
            waiting_device.pending_decision(cx),
            failing_device.engine.read_with(cx, |engine, _| {
                (
                    engine.status().last_error.is_some(),
                    engine.migration_required_notified(),
                )
            }),
        )
    };
    assert_eq!(
        pause_decision_and_failure(cx),
        (true, Some(PendingDecision::Consent), (true, true))
    );

    set_switch_in_store(false, cx);
    cx.run_until_parked();
    release_list_hosts.send(()).unwrap();
    cx.run_until_parked();
    assert_eq!(
        (
            pause_decision_and_failure(cx),
            listing_device.pending_decision(cx)
        ),
        ((false, None, (false, false)), None)
    );

    set_switch_in_store(true, cx);
    settle(cx);
    settle(cx);
    assert_eq!(
        (
            approving_server.push_count(),
            approving_device.pending_decision(cx).is_some()
        ),
        (0, true)
    );
}

#[gpui::test]
async fn test_turning_sync_off_succeeds_when_another_setting_of_the_file_is_invalid(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let fs = FakeFs::new(cx.background_executor.clone());
    fs.create_dir(paths::settings_file().parent().unwrap())
        .await
        .unwrap();
    fs.insert_file(
        paths::settings_file(),
        br#"{ "settings_sync": { "enabled": true }, "vim_mode": "yes" }"#.to_vec(),
    )
    .await;

    let result = cx
        .update(|cx| crate::set_sync_enabled(false, fs.clone(), cx))
        .await
        .map_err(|error| error.to_string());

    assert_eq!(
        (
            result,
            cx.update(|cx| crate::sync_enabled(cx)),
            fs.load(paths::settings_file()).await.unwrap(),
        ),
        (
            Ok(()),
            false,
            r#"{ "settings_sync": { "enabled": false }, "vim_mode": "yes" }"#.to_string()
        )
    );
}

#[gpui::test]
async fn test_turning_sync_off_fails_when_the_settings_file_cannot_be_edited(
    cx: &mut TestAppContext,
) {
    let write_failure = "writing settings_sync.enabled to the settings file";
    for (store_parsed_a_file, text, error, text_after) in [
        (true, "[]", write_failure, "[]"),
        (
            false,
            r#"{ "settings_sync": { "enabled": true }, "vim_mode": }"#,
            write_failure,
            r#"{ "settings_sync": { "enabled": true }, "vim_mode": }"#,
        ),
        (
            true,
            r#"{ "settings_sync": { "enabled": true }, "vim_mode": true, "settings_sync": { "enabled": true } }"#,
            "settings.json still holds another value of settings_sync.enabled",
            r#"{ "settings_sync": { "enabled": false }, "vim_mode": true, "settings_sync": { "enabled": true } }"#,
        ),
    ] {
        cx.update(|cx| {
            let store = SettingsStore::test(cx);
            cx.set_global(store);
        });
        if store_parsed_a_file {
            set_switch_in_store(true, cx);
        }
        let fs = FakeFs::new(cx.background_executor.clone());
        fs.create_dir(paths::settings_file().parent().unwrap())
            .await
            .unwrap();
        fs.insert_file(paths::settings_file(), text.as_bytes().to_vec())
            .await;

        let result = cx
            .update(|cx| crate::set_sync_enabled(false, fs.clone(), cx))
            .await
            .map_err(|error| error.to_string());

        assert_eq!(
            (result, fs.load(paths::settings_file()).await.unwrap()),
            (Err(error.to_string()), text_after.to_string()),
            "{text}"
        );
    }
}

#[gpui::test]
async fn test_removing_the_last_synced_key_keeps_the_excluded_parts_of_other_devices(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let servers = |servers: serde_json::Value| json!({ "context_servers": servers, "settings_sync": { "enabled": true } });
    let with_token = |synced: serde_json::Value, token: &str| {
        let mut server_settings = synced;
        server_settings["settings"] = json!({ "token": token });
        server_settings
    };
    let device_a = make_device(
        &server,
        "a",
        &servers(json!({ "gh": with_token(json!({ "enabled": false }), "A") })).to_string(),
        cx,
    )
    .await;
    settle(cx);
    let device_b = make_device(
        &server,
        "b",
        &servers(json!({
            "gh": with_token(json!({ "enabled": false }), "B"),
            "gl": with_token(json!({}), "B"),
        }))
        .to_string(),
        cx,
    )
    .await;
    settle(cx);
    let events_b = subscribe_to_events(&device_b.engine, cx);

    let settings_a = servers(json!({ "gh": with_token(json!({}), "A") }));
    device_a
        .write_settings(settings_a.to_string().into_bytes())
        .await;
    settle(cx);
    sync(&device_b, cx);
    assert_eq!(
        (
            server.doc().map(|doc| doc.doc),
            device_b.settings_json().await
        ),
        (
            Some(json!({ "context_servers": { "gh": {} } })),
            servers(json!({
                "gh": with_token(json!({}), "B"),
                "gl": with_token(json!({}), "B"),
            }))
        )
    );

    let settings_a = servers(json!({
        "gh": with_token(json!({ "enabled": true }), "A"),
        "gl": { "enabled": true },
    }));
    device_a
        .write_settings(settings_a.to_string().into_bytes())
        .await;
    settle(cx);
    sync(&device_b, cx);
    assert_eq!(
        (
            server.doc().map(|doc| doc.doc),
            device_b.settings_json().await,
            conflicts_resolved_count(&events_b)
        ),
        (
            Some(json!({
                "context_servers": {
                    "gh": { "enabled": true },
                    "gl": { "enabled": true },
                }
            })),
            servers(json!({
                "gh": with_token(json!({ "enabled": true }), "B"),
                "gl": with_token(json!({ "enabled": true }), "B"),
            })),
            0
        )
    );

    let device_c = make_consented_device(
        &server,
        "c",
        &servers(json!({
            "gh": with_token(json!({}), "C"),
            "gl": { "enabled": true },
        }))
        .to_string(),
        cx,
    )
    .await;
    settle(cx);
    let preview = device_c.first_sync_preview(cx);
    device_c.engine.update(cx, |engine, cx| {
        engine.choose_first_sync(preview, FirstSyncChoice::ReplaceRemote, cx)
    });
    settle(cx);
    sync(&device_b, cx);
    assert_eq!(
        (
            server.doc().map(|doc| doc.doc),
            device_b.settings_json().await
        ),
        (
            Some(json!({
                "context_servers": {
                    "gh": {},
                    "gl": { "enabled": true },
                }
            })),
            servers(json!({
                "gh": with_token(json!({}), "B"),
                "gl": with_token(json!({ "enabled": true }), "B"),
            }))
        )
    );
}

#[gpui::test]
async fn test_excluding_the_last_synced_keys_keeps_the_excluded_parts_of_other_devices(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let settings = |gh: serde_json::Value, gl: serde_json::Value, exclusions: &[&str]| {
        json!({
            "lsp": { "gh": { "settings": gh }, "gl": { "settings": gl } },
            "settings_sync": { "enabled": true, "exclude": exclusions },
        })
    };
    let with_args =
        |token: &str| json!({ "command": "npx", "args": ["-y"], "env": { "TOKEN": token } });
    let without_args = |token: &str| json!({ "command": "npx", "env": { "TOKEN": token } });
    let first_exclusions = ["/lsp/gh/settings/env", "/lsp/gl/settings/env"];
    let exclusions = [
        "/lsp/gh/settings/env",
        "/lsp/gl/settings/env",
        "/lsp/gh/settings/command",
        "/lsp/gl/settings/command",
    ];
    let first_settings = |token: &str| {
        settings(with_args(token), without_args(token), &first_exclusions).to_string()
    };
    let device_a = make_device(&server, "a", &first_settings("A"), cx).await;
    settle(cx);
    let device_b = make_device(&server, "b", &first_settings("B"), cx).await;
    settle(cx);
    let events_b = subscribe_to_events(&device_b.engine, cx);

    for exclusions in [&first_exclusions[..], &exclusions[..]] {
        let settings_a = settings(without_args("A"), without_args("A"), exclusions);
        device_a.write_settings(settings_a.to_string()).await;
        settle(cx);
    }
    let settings_b = settings(with_args("B"), with_args("B"), &first_exclusions);
    device_b.write_settings(settings_b.to_string()).await;
    settle(cx);

    assert_eq!(
        (
            server.doc().map(|doc| doc.doc),
            device_b.settings_json().await,
            conflicts_resolved_count(&events_b)
        ),
        (
            Some(json!({
                "lsp": { "gh": { "settings": {} }, "gl": { "settings": { "args": ["-y"] } } },
                "settings_sync": { "exclude": exclusions },
            })),
            settings(without_args("B"), with_args("B"), &exclusions),
            0
        )
    );
}

#[gpui::test]
async fn test_missed_versions_must_be_listed_for_the_fetched_cloud_copy(cx: &mut TestAppContext) {
    init_test(cx);
    let holder_doc = json!({
        "context_servers": { "gh": { "command": "npx", "args": ["-y"], "env": { "TOKEN": "A" } } },
        "settings_sync": { "enabled": true }
    });
    let without_exclusions = json!({ "settings_sync": { "exclude": [] } });
    let mut outcomes = Vec::new();
    for (racing_pushes, moved, failed, erased) in [
        (1, false, false, false),
        (MAX_PUSH_ATTEMPTS, false, false, false),
        (0, true, false, false),
        (0, false, true, false),
        (0, false, false, true),
    ] {
        let backend = Arc::new(FakeSettingsSyncBackend::default());
        let holder_server = FakeSettingsSyncServer::in_group(backend.clone(), "group");
        let holder = make_device(&holder_server, "holder", &holder_doc.to_string(), cx).await;
        settle(cx);
        let other_server = FakeSettingsSyncServer::in_group(backend, "group");
        let other = make_device(
            &other_server,
            "other",
            r#"{ "settings_sync": { "enabled": true, "exclude": ["/context_servers/gh"] } }"#,
            cx,
        )
        .await;
        settle(cx);
        other
            .write_settings(r#"{ "settings_sync": { "enabled": true, "exclude": [] } }"#)
            .await;
        settle(cx);

        let mut release_history = holder_server.gate_next(FakeRequest::History);
        sync(&holder, cx);
        if moved {
            holder_server.set_account(Some(FAKE_ACCOUNT_ID), Some("other-group"));
            holder_server.set_doc_in(
                "other-group",
                SyncedSettings {
                    doc: json!({ "tab_size": 8 }),
                    ..other_server.doc().unwrap()
                },
            );
        }
        if failed {
            holder_server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
        }
        if erased {
            other_server
                .erase(FAKE_ACCOUNT_ID, SyncedSettingsErasureScope::Account, None)
                .await
                .unwrap();
        }
        for tab_size in 0..racing_pushes {
            change_remote(
                &other_server,
                json!({ "tab_size": tab_size, "settings_sync": { "exclude": [] } }),
            );
            let release_next_history = holder_server.gate_next(FakeRequest::History);
            release_history.send(()).unwrap();
            cx.executor().advance_clock(Duration::from_secs(2));
            cx.run_until_parked();
            release_history = release_next_history;
        }
        release_history.send(()).unwrap();
        cx.executor().advance_clock(Duration::from_secs(2));
        cx.run_until_parked();

        outcomes.push((
            holder.settings_json().await,
            other_server.doc().map(|doc| doc.doc),
            holder.pending_decision(cx),
            holder.last_error(cx),
        ));
    }

    assert_eq!(
        outcomes,
        [
            (
                json!({
                    "context_servers": holder_doc["context_servers"],
                    "tab_size": 0,
                    "settings_sync": { "enabled": true, "exclude": [] }
                }),
                Some(json!({
                    "context_servers": { "gh": { "command": "npx", "args": ["-y"] } },
                    "tab_size": 0,
                    "settings_sync": { "exclude": [] }
                })),
                None,
                None
            ),
            (
                holder_doc.clone(),
                Some(json!({ "tab_size": 2, "settings_sync": { "exclude": [] } })),
                None,
                Some(
                    "other devices changed the synced settings during 3 attempts in a row, trying again later"
                        .to_string()
                )
            ),
            (
                holder_doc.clone(),
                Some(without_exclusions.clone()),
                Some(PendingDecision::Consent),
                None
            ),
            (
                holder_doc.clone(),
                Some(without_exclusions.clone()),
                None,
                Some(
                    "listing the synced versions that this device missed: fake returned 400 Bad Request"
                        .to_string()
                )
            ),
            (
                holder_doc.clone(),
                None,
                Some(PendingDecision::Consent),
                None
            ),
        ]
    );
}

#[gpui::test]
async fn test_a_device_that_missed_an_exclusion_and_its_removal_keeps_its_settings_until_they_are_deleted(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let context_server = json!({ "gh": { "command": "npx", "args": ["-y"] } });
    let context_server_with_token =
        json!({ "gh": { "command": "npx", "args": ["-y"], "env": { "TOKEN": "A" } } });
    let language_server = json!({ "gh": { "settings": { "command": "npx", "args": ["-y"] } } });
    for (pointers, setting, holder_value, uploaded_value) in [
        (
            &["/context_servers/gh"][..],
            "context_servers",
            context_server_with_token,
            context_server,
        ),
        (
            &["/lsp/gh/settings/args"][..],
            "lsp",
            language_server.clone(),
            language_server.clone(),
        ),
        (
            &["/lsp/gh/settings/command", "/lsp/gh/settings/args"][..],
            "lsp",
            language_server.clone(),
            language_server,
        ),
    ] {
        let backend = Arc::new(FakeSettingsSyncBackend::default());
        let holder_server = FakeSettingsSyncServer::in_group(backend.clone(), "group");
        let holder = make_device(
            &holder_server,
            "holder",
            &json!({ setting: holder_value, "settings_sync": { "enabled": true } }).to_string(),
            cx,
        )
        .await;
        settle(cx);
        let events = subscribe_to_events(&holder.engine, cx);
        let other_server = FakeSettingsSyncServer::in_group(backend, "group");
        let other = make_device(
            &other_server,
            "other",
            &json!({ "settings_sync": { "enabled": true, "exclude": pointers } }).to_string(),
            cx,
        )
        .await;
        settle(cx);
        let mut other_settings = other.settings_json().await;
        other_settings["settings_sync"]["exclude"] = json!([]);
        other.write_settings(other_settings.to_string()).await;
        settle(cx);
        for tab_size in 1..=21 {
            let mut doc = other_server.doc().unwrap().doc;
            doc["tab_size"] = json!(tab_size);
            change_remote(&other_server, doc);
        }

        sync(&holder, cx);
        let kept = (
            holder.settings_json().await,
            holder_server.doc().map(|doc| doc.doc),
            conflicts_resolved_count(&events),
        );

        sync(&other, cx);
        let mut other_settings = other.settings_json().await;
        other_settings.as_object_mut().unwrap().remove(setting);
        other.write_settings(other_settings.to_string()).await;
        settle(cx);
        other_settings["tab_size"] = json!(22);
        other.write_settings(other_settings.to_string()).await;
        settle(cx);
        sync(&holder, cx);

        assert_eq!(
            (
                kept,
                holder.settings_json().await,
                holder_server.doc().map(|doc| doc.doc)
            ),
            (
                (
                    json!({
                        setting: holder_value,
                        "tab_size": 21,
                        "settings_sync": { "enabled": true, "exclude": [] }
                    }),
                    Some(json!({
                        setting: uploaded_value,
                        "tab_size": 21,
                        "settings_sync": { "exclude": [] }
                    })),
                    0
                ),
                json!({ "tab_size": 22, "settings_sync": { "enabled": true, "exclude": [] } }),
                Some(json!({ "tab_size": 22, "settings_sync": { "exclude": [] } }))
            ),
            "{pointers:?}"
        );
    }
}

#[gpui::test]
async fn test_a_missed_exclusion_neither_drops_a_value_of_this_device_nor_hides_a_newer_cloud_value_nor_returns_a_deleted_setting(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let published_again = json!({
        "context_servers": { "gh": { "command": "uvx" } },
        "settings_sync": { "exclude": [] }
    });
    let with_own_exclusion = json!({
        "lsp": { "ra": { "settings": { "a": 1, "b": 2 } } },
        "settings_sync": { "enabled": true, "exclude": ["/lsp/ra/settings/b"] }
    });
    let kept_below_a_wildcard = json!({
        "lsp": { "ra": { "settings": { "a": 1 } } },
        "settings_sync": { "exclude": [] }
    });
    let kept_inside_a_setting = json!({
        "some_future_setting": {
            "a": { "auth": { "token": "A" }, "url": "u" },
            "b": { "auth": { "token": "B" } }
        },
        "settings_sync": { "exclude": [] }
    });
    let emptied_at_the_pointer = json!({
        "lsp": { "ra": { "settings": { "env": {}, "x": 1 } } },
        "settings_sync": { "exclude": [] }
    });
    let added_on_the_way = json!({
        "lsp": { "ra": { "settings": { "a": 1, "new": {} } } },
        "settings_sync": { "exclude": [] }
    });
    let kept_below_two_pointers = json!({
        "lsp": { "ra": { "settings": {
            "a": {},
            "auth": { "token": "t", "user": "u" },
            "x": 1
        } } },
        "settings_sync": { "exclude": [] }
    });
    let deleted_below_a_pointer = json!({
        "lsp": { "ra": { "settings": { "x": 1 } } },
        "settings_sync": { "exclude": [] }
    });
    for (holder_doc, missed_docs, holder_edit, expected_file, expected_cloud) in [
        (
            json!({
                "context_servers": { "gh": { "command": "npx", "args": ["-y"] } },
                "settings_sync": { "enabled": true }
            }),
            [
                json!({ "settings_sync": { "exclude": ["/context_servers/gh"] } }),
                published_again.clone(),
            ],
            None,
            json!({
                "context_servers": { "gh": { "command": "uvx" } },
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            published_again,
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "a": 1, "b": 2 } } },
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "lsp": { "ra": { "settings": { "b": 2 } } },
                    "settings_sync": { "exclude": ["/lsp/ra/settings/a"] }
                }),
                json!({
                    "lsp": { "ra": { "settings": { "b": 2 } } },
                    "settings_sync": { "exclude": [] }
                }),
            ],
            Some(with_own_exclusion.clone()),
            with_own_exclusion,
            json!({
                "lsp": { "ra": { "settings": { "a": 1 } } },
                "settings_sync": { "exclude": ["/lsp/ra/settings/b"] }
            }),
        ),
        (
            json!({
                "context_servers": { "gh": { "command": "npx", "args": ["-y"] } },
                "tab_size": 2,
                "settings_sync": { "enabled": true }
            }),
            [
                json!({ "tab_size": 2, "settings_sync": { "exclude": ["/context_servers/gh"] } }),
                json!({
                    "context_servers": { "gh": { "command": "npx", "args": ["-y"] } },
                    "settings_sync": { "exclude": [] }
                }),
            ],
            Some(json!({ "tab_size": 2, "settings_sync": { "enabled": true } })),
            json!({ "settings_sync": { "enabled": true, "exclude": [] } }),
            json!({ "settings_sync": { "exclude": [] } }),
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "a": 1 } } },
                "settings_sync": { "enabled": true }
            }),
            [
                json!({ "lsp": { "ra": {} }, "settings_sync": { "exclude": ["/lsp/*/settings"] } }),
                json!({ "lsp": { "ra": {} }, "settings_sync": { "exclude": [] } }),
            ],
            None,
            json!({
                "lsp": { "ra": { "settings": { "a": 1 } } },
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            kept_below_a_wildcard,
        ),
        (
            json!({
                "some_future_setting": kept_inside_a_setting["some_future_setting"],
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "some_future_setting": { "a": { "auth": {}, "url": "u" } },
                    "settings_sync": { "exclude": ["/some_future_setting/*/auth/*"] }
                }),
                json!({
                    "some_future_setting": { "a": { "auth": {}, "url": "u" } },
                    "settings_sync": { "exclude": [] }
                }),
            ],
            None,
            json!({
                "some_future_setting": kept_inside_a_setting["some_future_setting"],
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            kept_inside_a_setting,
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "env": { "A": 1 }, "x": 1 } } },
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "lsp": { "ra": { "settings": { "x": 1 } } },
                    "settings_sync": { "exclude": ["/lsp/ra/settings/env"] }
                }),
                emptied_at_the_pointer.clone(),
            ],
            None,
            json!({
                "lsp": { "ra": { "settings": { "env": {}, "x": 1 } } },
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            emptied_at_the_pointer,
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "a": 1 } } },
                "tab_size": 2,
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "lsp": { "ra": { "settings": { "a": 1 } } },
                    "settings_sync": { "exclude": ["/lsp/ra/settings/new/token"] }
                }),
                added_on_the_way.clone(),
            ],
            None,
            json!({
                "lsp": { "ra": { "settings": { "a": 1, "new": {} } } },
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            added_on_the_way,
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "token": "A" } } },
                "tab_size": 2,
                "settings_sync": { "enabled": true }
            }),
            [
                json!({ "tab_size": 2, "settings_sync": { "exclude": ["/lsp/ra/settings/token"] } }),
                json!({ "tab_size": 2, "settings_sync": { "exclude": [] } }),
            ],
            None,
            json!({ "tab_size": 2, "settings_sync": { "enabled": true, "exclude": [] } }),
            json!({ "tab_size": 2, "settings_sync": { "exclude": [] } }),
        ),
        (
            json!({
                "lsp": kept_below_two_pointers["lsp"],
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "lsp": { "ra": { "settings": { "x": 1 } } },
                    "settings_sync": { "exclude": [
                        "/lsp/ra/settings/a/key",
                        "/lsp/ra/settings/auth/token",
                        "/lsp/ra/settings/auth/user"
                    ] }
                }),
                json!({
                    "lsp": { "ra": { "settings": { "x": 1 } } },
                    "settings_sync": { "exclude": [] }
                }),
            ],
            None,
            json!({
                "lsp": kept_below_two_pointers["lsp"],
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            kept_below_two_pointers,
        ),
        (
            json!({
                "some_future_setting": ["a"],
                "tab_size": 2,
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "tab_size": 2,
                    "settings_sync": { "exclude": ["/some_future_setting/key"] }
                }),
                json!({ "tab_size": 2, "settings_sync": { "exclude": [] } }),
            ],
            None,
            json!({
                "some_future_setting": ["a"],
                "tab_size": 2,
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            json!({
                "some_future_setting": ["a"],
                "tab_size": 2,
                "settings_sync": { "exclude": [] }
            }),
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "auth": { "token": "t", "user": "u" }, "x": 1 } } },
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "lsp": { "ra": { "settings": { "x": 1 } } },
                    "settings_sync": { "exclude": ["/lsp/ra/settings/auth/token"] }
                }),
                deleted_below_a_pointer.clone(),
            ],
            None,
            json!({
                "lsp": { "ra": { "settings": { "x": 1 } } },
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            deleted_below_a_pointer.clone(),
        ),
        (
            json!({
                "lsp": { "ra": { "settings": { "auth": "plain", "x": 1 } } },
                "settings_sync": { "enabled": true }
            }),
            [
                json!({
                    "lsp": { "ra": { "settings": { "x": 1 } } },
                    "settings_sync": { "exclude": ["/lsp/ra/settings/auth/token"] }
                }),
                deleted_below_a_pointer.clone(),
            ],
            None,
            json!({
                "lsp": { "ra": { "settings": { "x": 1 } } },
                "settings_sync": { "enabled": true, "exclude": [] }
            }),
            deleted_below_a_pointer,
        ),
    ] {
        let server = FakeSettingsSyncServer::new();
        let holder = make_device(&server, "holder", &holder_doc.to_string(), cx).await;
        settle(cx);
        let events = subscribe_to_events(&holder.engine, cx);
        for missed_doc in missed_docs {
            change_remote(&server, missed_doc);
        }
        if let Some(holder_edit) = holder_edit {
            holder.write_settings(holder_edit.to_string()).await;
        }
        sync(&holder, cx);

        assert_eq!(
            (
                holder.settings_json().await,
                server.doc().map(|doc| doc.doc),
                conflicts_resolved_count(&events)
            ),
            (expected_file, Some(expected_cloud), 0)
        );
    }
}

#[gpui::test]
async fn test_missed_versions_are_listed_only_two_versions_behind_a_cloud_copy_that_lacks_a_setting(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "tab_size": 2, "vim_mode": true, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let mut history_counts = Vec::new();
    for missed_docs in [
        &[json!({ "tab_size": 2 })][..],
        &[
            json!({ "tab_size": 4 }),
            json!({ "tab_size": 4, "vim_mode": true }),
        ],
        &[json!({ "tab_size": 4 }), json!({})],
    ] {
        for doc in missed_docs {
            change_remote(&server, doc.clone());
        }
        sync(&device, cx);
        history_counts.push(server.history_count());
    }
    device
        .write_settings(br#"{ "tab_size": 8, "settings_sync": { "enabled": true } }"#.to_vec())
        .await;
    settle(cx);
    let mut older_remote = server.doc().unwrap();
    older_remote.version = 1;
    older_remote.doc = json!({});
    server.set_doc(older_remote);
    sync(&device, cx);
    history_counts.push(server.history_count());

    assert_eq!(history_counts, [0, 0, 1, 1]);
}

#[gpui::test]
async fn test_a_cycle_whose_cloud_copy_is_erased_after_its_push_reports_no_conflict(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "tab_size": 2, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);
    change_remote(&server, json!({ "buffer_font_size": 16, "tab_size": 2 }));
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "tab_size": 4, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    let release_list_hosts = server.gate_next(FakeRequest::ListHosts);
    settle(cx);
    let pushes_before_the_erase = server.push_count();
    let erase = device.engine.update(cx, |engine, cx| {
        engine.erase_cloud_data(
            SyncedSettingsErasureScope::Group,
            FAKE_ACCOUNT_ID,
            server.group_id(),
            cx,
        )
    });
    cx.run_until_parked();
    release_list_hosts.send(()).unwrap();
    settle(cx);
    erase.await.unwrap();
    settle(cx);

    assert_eq!(
        (
            pushes_before_the_erase,
            server.doc(),
            conflicts_resolved_count(&events),
            device
                .engine
                .read_with(cx, |engine, _| engine.recent_conflicts().cloned()),
        ),
        (2, None, 0, None)
    );
}

#[gpui::test]
async fn test_an_erase_keeps_a_standing_failure_and_names_the_state_that_it_could_not_save(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    server.set_fetch_failure(Some(StatusCode::BAD_REQUEST));
    sync(&device, cx);
    server.set_fetch_failure(None);

    let release_erase = server.gate_next(FakeRequest::EraseOrJoin);
    device
        .fs
        .set_write_error("/a/sync_state.json", Some("read-only file system"));
    let erase = device.engine.update(cx, |engine, cx| {
        engine.erase_cloud_data(
            SyncedSettingsErasureScope::Group,
            FAKE_ACCOUNT_ID,
            server.group_id(),
            cx,
        )
    });
    sync(&device, cx);
    let failure_during_the_erase = device.last_error(cx);
    release_erase.send(()).unwrap();

    assert_eq!(
        (
            erase.await.map_err(|error| format!("{error:#}")),
            failure_during_the_erase,
            server.doc(),
        ),
        (
            Err("the cloud copy is erased, but the sync state could not be saved on this device: read-only file system".to_string()),
            Some("fetching synced settings: fake returned 400 Bad Request".to_string()),
            None
        )
    );
}

#[gpui::test]
async fn test_a_cycle_that_ends_during_a_refused_erase_or_join_keeps_its_conflict_and_a_later_edit(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    for (name, joins, refusal) in [
        ("a", false, "this device moved to another sync group"),
        ("b", true, "not signed in"),
    ] {
        let server = FakeSettingsSyncServer::new();
        let device = make_device(
            &server,
            name,
            r#"{ "buffer_font_size": 15, "tab_size": 2, "settings_sync": { "enabled": true } }"#,
            cx,
        )
        .await;
        settle(cx);
        change_remote(&server, json!({ "buffer_font_size": 16, "tab_size": 2 }));
        device
            .write_settings(br#"{ "buffer_font_size": 17, "tab_size": 4, "settings_sync": { "enabled": true } }"#.to_vec())
            .await;
        let release_push = server.gate_next(FakeRequest::Push);
        settle(cx);
        let release_operation = server.gate_next(FakeRequest::EraseOrJoin);
        let operation = device.engine.update(cx, |engine, cx| {
            if joins {
                let join = engine.join_group(
                    FAKE_ACCOUNT_ID,
                    SyncedSettingsGroupTarget::New,
                    "laptop".to_string(),
                    cx,
                );
                cx.background_spawn(async move { join.await.map(|_| ()) })
            } else {
                engine.erase_cloud_data(
                    SyncedSettingsErasureScope::Group,
                    FAKE_ACCOUNT_ID,
                    Some("another-group".to_string()),
                    cx,
                )
            }
        });
        cx.run_until_parked();
        release_push.send(()).unwrap();
        settle(cx);

        let conflicts = Vec::from([(
            "/buffer_font_size".to_string(),
            Some(json!(17)),
            Some(json!(16)),
        )]);
        assert_eq!(
            (
                device.settings_json().await,
                load_state(
                    &device.fs,
                    &PathBuf::from(format!("/{name}/sync_state.json"))
                )
                .await
                .base
                .map(|base| base.doc),
                conflict_values(&device.engine, cx),
            ),
            (
                json!({
                    "buffer_font_size": 17,
                    "tab_size": 4,
                    "settings_sync": { "enabled": true }
                }),
                Some(json!({ "buffer_font_size": 17, "tab_size": 4 })),
                conflicts.clone()
            )
        );

        let fetch_count = server.fetch_count();
        device
            .write_settings(br#"{ "buffer_font_size": 17, "tab_size": 8, "settings_sync": { "enabled": true } }"#.to_vec())
            .await;
        settle(cx);
        let fetches_during_the_operation = server.fetch_count() - fetch_count;
        if joins {
            server.set_account(None, None);
        }
        release_operation.send(()).unwrap();
        let refused = operation.await.map_err(|error| error.to_string());
        if joins {
            server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));
            sync(&device, cx);
        } else {
            settle(cx);
        }

        assert_eq!(
            (
                fetches_during_the_operation,
                refused,
                device.settings_json().await,
                server.doc().unwrap().doc,
                conflict_values(&device.engine, cx),
            ),
            (
                0,
                Err(refusal.to_string()),
                json!({
                    "buffer_font_size": 16,
                    "tab_size": 8,
                    "settings_sync": { "enabled": true }
                }),
                json!({ "buffer_font_size": 16, "tab_size": 8 }),
                conflicts
            )
        );
    }
}

#[gpui::test]
async fn test_an_edit_after_a_lost_push_answer_is_not_taken_for_a_cloud_change(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "vim_mode": true, "tab_size": 2, "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    change_remote(
        &server,
        json!({ "vim_mode": true, "tab_size": 4, "buffer_font_size": 15 }),
    );
    server.lose_next_push_response();
    device
        .write_settings(
            br#"{ "vim_mode": false, "tab_size": 8, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    device
        .write_settings(
            br#"{ "vim_mode": true, "tab_size": 8, "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            device.settings_json().await,
            server.doc().unwrap().doc,
            conflict_values(&device.engine, cx),
        ),
        (
            json!({
                "vim_mode": true,
                "tab_size": 4,
                "buffer_font_size": 16,
                "settings_sync": { "enabled": true }
            }),
            json!({ "vim_mode": true, "tab_size": 4, "buffer_font_size": 16 }),
            vec![("/tab_size".to_string(), Some(json!(8)), Some(json!(4)))]
        )
    );
}

#[gpui::test]
async fn test_a_lost_push_answer_is_not_taken_for_another_document_at_its_version(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    server.lose_next_push_response();
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let mut other_device_push = server.doc().unwrap();
    other_device_push.doc = json!({ "buffer_font_size": 15, "theme": "Other" });
    server.set_doc(other_device_push);
    cx.executor().advance_clock(SYNC_RETRY_INITIAL_DELAY);
    settle(cx);
    settle(cx);

    assert_eq!(
        (device.settings_json().await, server.doc().unwrap().doc),
        (
            json!({
                "buffer_font_size": 16,
                "theme": "Other",
                "settings_sync": { "enabled": true }
            }),
            json!({ "buffer_font_size": 16, "theme": "Other" })
        )
    );
}

#[gpui::test]
async fn test_a_lost_push_answer_is_forgotten_when_another_process_stored_its_base(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let fs = FakeFs::new(cx.background_executor.clone());
    fs.insert_tree(
        "/shared",
        json!({
            "settings.json": r#"{ "theme": "light", "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#
        }),
    )
    .await;
    let settings_path = PathBuf::from("/shared/settings.json");
    let state_path = PathBuf::from("/shared/sync_state.json");
    let device = make_device_with(
        server.clone(),
        fs.clone(),
        settings_path.clone(),
        state_path.clone(),
        cx,
    )
    .await;
    settle(cx);
    settle(cx);

    change_remote(&server, json!({ "theme": "dark", "buffer_font_size": 15 }));
    server.lose_next_push_response();
    fs.insert_file(
        &settings_path,
        br#"{ "theme": "light", "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#
            .to_vec(),
    )
    .await;
    settle(cx);
    let mut state_of_another_process = load_state(&fs, &state_path).await;
    state_of_another_process.base = Some(SyncBase {
        server_version: server.doc().unwrap().version,
        schema_epoch: crate::settings_schema_epoch(),
        doc: json!({ "theme": "dark", "buffer_font_size": 16 }),
    });
    fs.insert_file(
        &state_path,
        serde_json::to_vec(&state_of_another_process).unwrap(),
    )
    .await;
    fs.insert_file(
        &settings_path,
        br#"{ "theme": "solarized", "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#
            .to_vec(),
    )
    .await;
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            device.settings_json().await,
            server.doc().unwrap().doc,
            conflict_values(&device.engine, cx),
        ),
        (
            json!({
                "theme": "solarized",
                "buffer_font_size": 16,
                "settings_sync": { "enabled": true }
            }),
            json!({ "theme": "solarized", "buffer_font_size": 16 }),
            Vec::new()
        )
    );
}

#[gpui::test]
async fn test_a_push_that_did_not_land_is_not_found_in_another_group(cx: &mut TestAppContext) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let head = server.doc().unwrap();

    server.lose_next_push_response();
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    server.set_doc_in("twin-group", server.doc().unwrap());
    server.set_doc(head);
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("twin-group"));
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    cx.executor().advance_clock(SYNC_RETRY_INITIAL_DELAY);
    cx.run_until_parked();
    set_switch_in_store(false, cx);
    cx.run_until_parked();
    release_fetch.send(()).unwrap();
    cx.run_until_parked();
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));
    set_switch_in_store(true, cx);
    settle(cx);
    settle(cx);

    assert_eq!(
        (device.settings_json().await, server.doc().unwrap().doc),
        (
            json!({ "buffer_font_size": 16, "settings_sync": { "enabled": true } }),
            json!({ "buffer_font_size": 16 })
        )
    );
}

#[gpui::test]
async fn test_the_base_of_a_lost_push_answer_survives_a_switch_off_during_its_fetch_and_refused_operations(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    server.lose_next_push_response();
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let release_fetch = server.gate_next(FakeRequest::Fetch);
    cx.executor().advance_clock(SYNC_RETRY_INITIAL_DELAY);
    cx.run_until_parked();
    set_switch_in_store(false, cx);
    cx.run_until_parked();
    release_fetch.send(()).unwrap();
    cx.run_until_parked();

    let refused_erase = device
        .engine
        .update(cx, |engine, cx| {
            engine.erase_cloud_data(
                SyncedSettingsErasureScope::Group,
                FAKE_ACCOUNT_ID,
                Some("another-group".to_string()),
                cx,
            )
        })
        .await
        .map_err(|error| error.to_string());
    let join = device.engine.update(cx, |engine, cx| {
        engine.join_group(
            FAKE_ACCOUNT_ID,
            SyncedSettingsGroupTarget::New,
            "laptop".to_string(),
            cx,
        )
    });
    server.set_account(None, None);
    let refused_join = join.await.map(|_| ()).map_err(|error| error.to_string());
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));

    change_remote(&server, json!({ "buffer_font_size": 16, "theme": "Other" }));
    device
        .write_settings(
            br#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    set_switch_in_store(true, cx);
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            refused_erase,
            refused_join,
            device.settings_json().await,
            server.doc().unwrap().doc,
            conflict_values(&device.engine, cx),
        ),
        (
            Err("this device moved to another sync group".to_string()),
            Err("not signed in".to_string()),
            json!({
                "buffer_font_size": 15,
                "theme": "Other",
                "settings_sync": { "enabled": true }
            }),
            json!({ "buffer_font_size": 15, "theme": "Other" }),
            Vec::new()
        )
    );
}

#[gpui::test]
async fn test_a_failed_settings_write_after_a_push_keeps_the_pushed_settings_as_the_base(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "tab_size": 2, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);

    change_remote(&server, json!({ "buffer_font_size": 15, "tab_size": 4 }));
    let release_push = server.gate_next(FakeRequest::Push);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "tab_size": 2, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    device
        .fs
        .set_write_error(&device.settings_path, Some("read-only file system"));
    release_push.send(()).unwrap();
    cx.run_until_parked();
    let failures_after_the_write = sync_failed_count(&events);

    device.fs.set_write_error(&device.settings_path, None);
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "tab_size": 2, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    settle(cx);

    assert_eq!(
        (
            failures_after_the_write,
            device.settings_json().await,
            server.doc().unwrap().doc,
            conflict_values(&device.engine, cx),
        ),
        (
            1,
            json!({ "buffer_font_size": 17, "tab_size": 4, "settings_sync": { "enabled": true } }),
            json!({ "buffer_font_size": 17, "tab_size": 4 }),
            Vec::new()
        )
    );

    let synced_text = device.settings_text().await;
    device
        .fs
        .set_write_error(&device.settings_path, Some("read-only file system"));
    change_remote(&server, json!({ "buffer_font_size": 17, "tab_size": 8 }));
    sync(&device, cx);
    let error_after_the_write = device.last_error(cx);
    device.fs.set_write_error(&device.settings_path, None);
    device.write_settings(synced_text.replace('4', "8")).await;
    settle(cx);
    assert_eq!(
        (error_after_the_write, device.last_error(cx)),
        (
            Some("writing the settings file: read-only file system".to_string()),
            None
        )
    );
}

#[gpui::test]
async fn test_a_failed_state_store_after_a_push_keeps_the_pushed_settings_as_the_base(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);
    let events = subscribe_to_events(&device.engine, cx);

    let release_push = server.gate_next(FakeRequest::Push);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let state_path = Path::new("/a/sync_state.json");
    let state_text = device.fs.load(state_path).await.unwrap();
    device
        .fs
        .set_write_error(state_path, Some("read-only file system"));
    release_push.send(()).unwrap();
    cx.run_until_parked();
    let failures_after_the_store = sync_failed_count(&events);

    let release_push = server.gate_next(FakeRequest::Push);
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    server.set_unimplemented(true);
    release_push.send(()).unwrap();
    cx.run_until_parked();
    server.set_unimplemented(false);

    device.fs.set_write_error(state_path, None);
    device
        .write_settings(
            br#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    settle(cx);
    assert_eq!(
        (
            failures_after_the_store,
            device.settings_json().await,
            server.doc().unwrap().doc,
        ),
        (
            1,
            json!({ "buffer_font_size": 15, "settings_sync": { "enabled": true } }),
            json!({ "buffer_font_size": 15 })
        )
    );

    replace_file(&device.fs, state_path, &state_text).await;
    change_remote(&server, json!({ "buffer_font_size": 16 }));
    sync(&device, cx);
    assert_eq!(
        (device.settings_json().await, server.doc().unwrap().doc),
        (
            json!({ "buffer_font_size": 16, "settings_sync": { "enabled": true } }),
            json!({ "buffer_font_size": 16 })
        )
    );
}

#[gpui::test]
async fn test_a_state_that_could_not_be_stored_is_stored_by_the_next_cycle(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let release_push = server.gate_next(FakeRequest::Push);
    device
        .write_settings(
            br#"{ "buffer_font_size": 16, "settings_sync": { "enabled": true } }"#.to_vec(),
        )
        .await;
    settle(cx);
    let state_path = Path::new("/a/sync_state.json");
    device
        .fs
        .set_write_error(state_path, Some("read-only file system"));
    release_push.send(()).unwrap();
    cx.run_until_parked();
    device.fs.set_write_error(state_path, None);
    sync(&device, cx);

    assert_eq!(
        load_state(&device.fs, state_path)
            .await
            .base
            .map(|base| base.doc),
        Some(json!({ "buffer_font_size": 16 }))
    );
}

#[gpui::test]
async fn test_a_state_that_could_not_be_stored_is_forgotten_when_the_device_joins_its_group_again(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    server.set_doc(seeded_doc(
        1,
        crate::settings_schema_epoch(),
        json!({ "tab_size": 2 }),
    ));
    let device = make_consented_device(
        &server,
        "a",
        r#"{ "tab_size": 2, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    let release_fetch = server.gate_next(FakeRequest::Fetch);
    device.join_group("fake-group", cx).await;
    cx.run_until_parked();
    let state_path = Path::new("/a/sync_state.json");
    device
        .fs
        .set_write_error(state_path, Some("read-only file system"));
    release_fetch.send(()).unwrap();
    cx.run_until_parked();
    let base_on_disk = load_state(&device.fs, state_path).await.base;

    device.fs.set_write_error(state_path, None);
    device
        .write_settings(br#"{ "tab_size": 4, "settings_sync": { "enabled": true } }"#.to_vec())
        .await;
    device.join_group("fake-group", cx).await;
    settle(cx);
    settle(cx);

    let preview = device.first_sync_preview(cx);
    assert_eq!(
        (
            base_on_disk,
            preview.changes(FirstSyncChoice::ReplaceLocal).0,
            server.doc().unwrap().doc
        ),
        (
            None,
            vec![set_op("/tab_size", json!(2))],
            json!({ "tab_size": 2 })
        )
    );
}

#[gpui::test]
async fn test_a_conflict_found_during_a_sign_out_is_listed_after_the_next_sign_in(
    cx: &mut TestAppContext,
) {
    init_test(cx);
    let server = FakeSettingsSyncServer::new();
    let device = make_device(
        &server,
        "a",
        r#"{ "buffer_font_size": 15, "tab_size": 2, "settings_sync": { "enabled": true } }"#,
        cx,
    )
    .await;
    settle(cx);

    change_remote(&server, json!({ "buffer_font_size": 16, "tab_size": 2 }));
    let release_list_hosts = server.gate_next(FakeRequest::ListHosts);
    device
        .write_settings(
            br#"{ "buffer_font_size": 17, "tab_size": 4, "settings_sync": { "enabled": true } }"#
                .to_vec(),
        )
        .await;
    settle(cx);
    server.set_account(None, None);
    release_list_hosts.send(()).unwrap();
    settle(cx);
    let conflicts_while_signed_out = conflict_values(&device.engine, cx);
    server.set_account(Some(FAKE_ACCOUNT_ID), Some("fake-group"));

    assert_eq!(
        (
            conflicts_while_signed_out,
            conflict_values(&device.engine, cx)
        ),
        (
            Vec::new(),
            vec![(
                "/buffer_font_size".to_string(),
                Some(json!(17)),
                Some(json!(16))
            )]
        )
    );
}

fn init_test(cx: &mut TestAppContext) {
    cx.update(|cx| {
        let store = SettingsStore::test(cx);
        cx.set_global(store);
        cx.set_staff(true);
    });
    set_switch_in_store(true, cx);
}

fn set_switch_in_store(enabled: bool, cx: &mut TestAppContext) {
    cx.update(|cx| {
        SettingsStore::update(cx, |store, cx| {
            store.update_user_settings(cx, |content| {
                content.settings_sync.get_or_insert_default().enabled = Some(enabled);
            });
        });
    });
}

fn set_settings_sync_flag_override(value: &str, cx: &mut TestAppContext) {
    cx.update(|cx| {
        SettingsStore::update(cx, |store, cx| {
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

struct TestDevice {
    fs: Arc<FakeFs>,
    engine: Entity<SettingsSyncEngine>,
    settings_path: PathBuf,
}

impl TestDevice {
    async fn settings_text(&self) -> String {
        self.fs.load(&self.settings_path).await.unwrap()
    }

    async fn write_settings(&self, text: impl Into<Vec<u8>>) {
        self.fs.insert_file(&self.settings_path, text.into()).await;
    }

    async fn settings_json(&self) -> serde_json::Value {
        settings_json::parse_json_with_comments(&self.settings_text().await).unwrap()
    }

    fn pending_decision(&self, cx: &mut TestAppContext) -> Option<PendingDecision> {
        self.engine
            .read_with(cx, |engine, _| engine.pending_decision().cloned())
    }

    fn last_error(&self, cx: &mut TestAppContext) -> Option<String> {
        self.engine
            .read_with(cx, |engine, _| engine.status().last_error.clone())
    }

    fn activity(&self, cx: &mut TestAppContext) -> SyncActivity {
        self.engine.read_with(cx, |engine, cx| engine.activity(cx))
    }

    fn paused(&self, cx: &mut TestAppContext) -> bool {
        self.engine.read_with(cx, |engine, _| engine.paused())
    }

    fn first_sync_preview(&self, cx: &mut TestAppContext) -> FirstSyncPreview {
        match self.pending_decision(cx) {
            Some(PendingDecision::FirstSync(preview)) => preview,
            other => panic!("expected a first sync choice, got {other:?}"),
        }
    }

    async fn join_group(&self, group_id: &str, cx: &mut TestAppContext) {
        self.engine
            .update(cx, |engine, cx| {
                engine.join_group(
                    FAKE_ACCOUNT_ID,
                    SyncedSettingsGroupTarget::Existing {
                        group_id: group_id.to_string(),
                    },
                    "laptop".to_string(),
                    cx,
                )
            })
            .await
            .unwrap();
    }
}

async fn make_device(
    server: &Arc<FakeSettingsSyncServer>,
    name: &str,
    settings_text: &str,
    cx: &mut TestAppContext,
) -> TestDevice {
    let (fs, settings_path, state_path) = insert_device_files(name, settings_text, cx).await;
    make_device_with(server.clone(), fs, settings_path, state_path, cx).await
}

async fn make_device_with(
    server: Arc<FakeSettingsSyncServer>,
    fs: Arc<FakeFs>,
    settings_path: PathBuf,
    state_path: PathBuf,
    cx: &mut TestAppContext,
) -> TestDevice {
    insert_consented_state(&fs, &state_path).await;
    let device = make_device_at(server, fs, settings_path, state_path, cx);
    cx.update(|cx| {
        cx.subscribe(&device.engine, |engine, event: &SettingsSyncEvent, cx| {
            if let SettingsSyncEvent::DecisionRequired = event
                && let Some(PendingDecision::FirstSync(preview)) =
                    engine.read(cx).pending_decision().cloned()
            {
                engine.update(cx, |engine, cx| {
                    engine.choose_first_sync(preview, FirstSyncChoice::Merge, cx)
                });
            }
        })
        .detach();
    });
    device
}

async fn make_consented_device(
    server: &Arc<FakeSettingsSyncServer>,
    name: &str,
    settings_text: &str,
    cx: &mut TestAppContext,
) -> TestDevice {
    let (fs, settings_path, state_path) = insert_device_files(name, settings_text, cx).await;
    insert_consented_state(&fs, &state_path).await;
    make_device_at(server.clone(), fs, settings_path, state_path, cx)
}

async fn make_bare_device(
    server: &Arc<FakeSettingsSyncServer>,
    name: &str,
    settings_text: &str,
    cx: &mut TestAppContext,
) -> TestDevice {
    let (fs, settings_path, state_path) = insert_device_files(name, settings_text, cx).await;
    make_device_at(server.clone(), fs, settings_path, state_path, cx)
}

async fn insert_device_files(
    name: &str,
    settings_text: &str,
    cx: &mut TestAppContext,
) -> (Arc<FakeFs>, PathBuf, PathBuf) {
    let fs = FakeFs::new(cx.background_executor.clone());
    let root = PathBuf::from(format!("/{name}"));
    fs.insert_tree(&root, json!({ "settings.json": settings_text }))
        .await;
    (fs, root.join("settings.json"), root.join("sync_state.json"))
}

async fn insert_consented_state(fs: &FakeFs, state_path: &Path) {
    if !fs.is_file(state_path).await {
        let state = SyncState {
            format_version: 1,
            user_id: Some(FAKE_ACCOUNT_ID),
            consented: true,
            group_id: None,
            base: None,
        };
        fs.insert_file(state_path, serde_json::to_vec(&state).unwrap())
            .await;
    }
}

fn make_device_at(
    server: Arc<FakeSettingsSyncServer>,
    fs: Arc<FakeFs>,
    settings_path: PathBuf,
    state_path: PathBuf,
    cx: &mut TestAppContext,
) -> TestDevice {
    let engine = cx.new(|cx| {
        SettingsSyncEngine::new(
            server,
            fs.clone(),
            SyncedDocument {
                file_path: settings_path.clone(),
                ..SyncedDocument::user_settings()
            },
            state_path,
            cx,
        )
    });
    TestDevice {
        fs,
        engine,
        settings_path,
    }
}

fn sync(device: &TestDevice, cx: &mut TestAppContext) {
    device.engine.update(cx, |engine, _| engine.schedule_sync());
    settle(cx);
}

fn settle(cx: &mut TestAppContext) {
    cx.run_until_parked();
    cx.executor().advance_clock(SYNC_DEBOUNCE);
    cx.run_until_parked();
}

fn subscribe_to_events(
    engine: &Entity<SettingsSyncEngine>,
    cx: &mut TestAppContext,
) -> Arc<Mutex<Vec<SettingsSyncEvent>>> {
    let events = Arc::new(Mutex::new(Vec::new()));
    cx.update(|cx| {
        cx.subscribe(engine, {
            let events = events.clone();
            move |_, event: &SettingsSyncEvent, _| events.lock().push(event.clone())
        })
        .detach();
    });
    events
}

fn recent_conflicts(engine: &Entity<SettingsSyncEngine>, cx: &mut TestAppContext) -> Vec<Conflict> {
    engine.read_with(cx, |engine, _| {
        engine
            .recent_conflicts()
            .map(|batch| batch.conflicts.clone())
            .unwrap_or_default()
    })
}

fn conflict_values(
    engine: &Entity<SettingsSyncEngine>,
    cx: &mut TestAppContext,
) -> Vec<(String, Option<serde_json::Value>, Option<serde_json::Value>)> {
    recent_conflicts(engine, cx)
        .into_iter()
        .map(|conflict| (conflict.path.to_string(), conflict.local, conflict.remote))
        .collect()
}

async fn load_state(fs: &FakeFs, state_file_path: &Path) -> SyncState {
    serde_json::from_str(&fs.load(state_file_path).await.unwrap()).unwrap()
}

async fn replace_file(fs: &FakeFs, path: &Path, text: &str) {
    let replacement = path.with_extension("replacement");
    fs.insert_file(&replacement, text.as_bytes().to_vec()).await;
    fs.rename(
        &replacement,
        path,
        RenameOptions {
            overwrite: true,
            ..RenameOptions::default()
        },
    )
    .await
    .unwrap();
}

fn count_events(
    events: &Mutex<Vec<SettingsSyncEvent>>,
    is_counted: fn(&SettingsSyncEvent) -> bool,
) -> usize {
    events
        .lock()
        .iter()
        .filter(|event| is_counted(event))
        .count()
}

fn sync_failed_count(events: &Mutex<Vec<SettingsSyncEvent>>) -> usize {
    count_events(events, |event| {
        matches!(event, SettingsSyncEvent::SyncFailed)
    })
}

fn update_required_count(events: &Mutex<Vec<SettingsSyncEvent>>) -> usize {
    count_events(events, |event| {
        matches!(event, SettingsSyncEvent::UpdateRequired)
    })
}

fn conflicts_resolved_count(events: &Mutex<Vec<SettingsSyncEvent>>) -> usize {
    count_events(events, |event| {
        matches!(event, SettingsSyncEvent::ConflictsResolved)
    })
}

fn decision_required_count(events: &Mutex<Vec<SettingsSyncEvent>>) -> usize {
    count_events(events, |event| {
        matches!(event, SettingsSyncEvent::DecisionRequired)
    })
}

fn seeded_doc(version: u64, schema_epoch: u64, doc: serde_json::Value) -> SyncedSettings {
    SyncedSettings {
        version,
        schema_epoch,
        doc,
        updated_by_system_id: "seeding-device".to_string(),
        provenance: BTreeMap::new(),
    }
}

fn set_op(pointer: &str, value: serde_json::Value) -> SyncOp {
    SyncOp::Set {
        path: SyncPath::parse(pointer).unwrap(),
        value,
    }
}

fn delete_op(pointer: &str) -> SyncOp {
    SyncOp::Delete {
        path: SyncPath::parse(pointer).unwrap(),
    }
}

fn change_remote(server: &FakeSettingsSyncServer, doc: serde_json::Value) {
    let mut remote = server.doc().unwrap();
    remote.version += 1;
    remote.doc = doc;
    server.set_doc(remote);
}

fn sync_paths(pointers: &[&str]) -> Vec<SyncPath> {
    pointers
        .iter()
        .map(|pointer| SyncPath::parse(pointer).unwrap())
        .collect()
}

fn path_map(entries: &[(&str, serde_json::Value)]) -> PathMap {
    entries
        .iter()
        .map(|(pointer, value)| (SyncPath::parse(pointer).unwrap(), value.clone()))
        .collect()
}
