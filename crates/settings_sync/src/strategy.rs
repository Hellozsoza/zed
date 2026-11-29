use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use serde_json::Value;
use settings_json::parse_json_with_comments;

use crate::classifier::DocumentClassifier;
use crate::merge::{
    ExclusionSet, PathMap, SETTINGS_SYNC_EXCLUDE_KEY, SETTINGS_SYNC_KEY, apply_target_to_text,
    flatten_doc, is_valid_exclusion_segment, partial_exclusion, unflatten,
};
use crate::settings_schema_epoch;
use crate::sync_path::SyncPath;

const MAX_UNCOVERED_PATHS_SHOWN: usize = 5;

pub trait SyncStrategy: Send + Sync {
    fn flatten(&self, doc: &Value) -> PathMap;
    fn unflatten(&self, paths: &PathMap) -> Value;
    fn apply(&self, text: &str, current: &PathMap, target: &PathMap) -> Result<String>;
    fn migrate(&self, text: &str) -> Result<Option<String>>;
    fn built_in_exclusions(&self) -> ExclusionSet;
    fn schema_epoch(&self) -> u64;
    fn partial_exclusion(&self, doc: &Value) -> Option<String>;

    fn migrate_doc(&self, doc: &Value) -> Result<Value> {
        let text = serde_json::to_string_pretty(doc).context("serializing a synced document")?;
        match self.migrate(&text)? {
            Some(migrated) => parse_json_with_comments::<Value>(&migrated)
                .context("parsing a migrated synced document"),
            None => Ok(doc.clone()),
        }
    }
}

pub struct SettingsJsonStrategy {
    classifier: DocumentClassifier,
}

impl SettingsJsonStrategy {
    pub fn user_settings() -> Arc<dyn SyncStrategy> {
        Arc::new(Self {
            classifier: DocumentClassifier::for_user_settings(),
        })
    }
}

impl SyncStrategy for SettingsJsonStrategy {
    fn flatten(&self, doc: &Value) -> PathMap {
        flatten_doc(&self.classifier, doc)
    }

    fn unflatten(&self, paths: &PathMap) -> Value {
        unflatten(paths)
    }

    fn apply(&self, text: &str, current: &PathMap, target: &PathMap) -> Result<String> {
        apply_target_to_text(&self.classifier, text, current, target)
    }

    fn migrate(&self, text: &str) -> Result<Option<String>> {
        migrator::migrate_settings(text)
    }

    fn built_in_exclusions(&self) -> ExclusionSet {
        ExclusionSet::built_in()
    }

    fn schema_epoch(&self) -> u64 {
        settings_schema_epoch()
    }

    fn partial_exclusion(&self, doc: &Value) -> Option<String> {
        partial_exclusion(&self.classifier, doc)
    }
}

pub fn ensure_migration_keeps_exclusions(original_text: &str, migrated_text: &str) -> Result<()> {
    let Ok(original) = parse_json_with_comments::<Value>(original_text) else {
        return Ok(());
    };
    let mut exclusions = ExclusionSet::default();
    exclusions.extend_from_doc(&original);
    if exclusions.is_empty() {
        return Ok(());
    }

    let classifier = DocumentClassifier::for_user_settings();
    let mut uploaded = flatten_doc(&classifier, &original);
    exclusions.strip(&mut uploaded);
    let mut without_excluded = original.clone();
    retain_shared(&mut without_excluded, &unflatten(&uploaded));
    let without_excluded_text = serde_json::to_string_pretty(&without_excluded)
        .context("serializing the settings without their excluded values")?;
    let migrated_without_excluded = match migrator::migrate_settings(&without_excluded_text)? {
        Some(text) => parse_json_with_comments::<Value>(&text)
            .context("parsing the migrated settings without their excluded values")?,
        None => without_excluded,
    };
    let migrated = parse_json_with_comments::<Value>(migrated_text)
        .context("parsing the migrated settings")?;

    let mut uploaded_exclusions = ExclusionSet::built_in();
    uploaded_exclusions.extend_from_doc(&original);
    let differences =
        uploaded_exclusions.upload_differences(&classifier, &migrated, &migrated_without_excluded);
    let uncovered = differences
        .iter()
        .filter_map(|path| {
            let pointer = SyncPath::from_segments(
                path.segments()
                    .iter()
                    .take_while(|segment| is_valid_exclusion_segment(segment)),
            );
            let pointer = classifier.setting_split_by(&pointer).unwrap_or(pointer);
            (!pointer.segments().is_empty()).then(|| Value::String(pointer.to_string()).to_string())
        })
        .collect::<BTreeSet<_>>();
    if uncovered.is_empty() {
        return Ok(());
    }
    let more = match uncovered.len().saturating_sub(MAX_UNCOVERED_PATHS_SHOWN) {
        0 => String::new(),
        hidden => format!(" and {hidden} more"),
    };
    let shown = uncovered
        .into_iter()
        .take(MAX_UNCOVERED_PATHS_SHOWN)
        .collect::<Vec<_>>()
        .join(", ");
    anyhow::bail!(
        "the result of this update at {shown}{more} depends on settings excluded from the sync, and {SETTINGS_SYNC_KEY}.{SETTINGS_SYNC_EXCLUDE_KEY} does not cover these paths; add them to the list (a parent path covers them too) or remove the deprecated settings that the list excludes, save the file and update again"
    );
}

fn retain_shared(value: &mut Value, kept: &Value) {
    let (Value::Object(object), Value::Object(kept)) = (value, kept) else {
        return;
    };
    object.retain(|key, child| match kept.get(key) {
        Some(kept_child) => {
            retain_shared(child, kept_child);
            true
        }
        None => false,
    });
}
