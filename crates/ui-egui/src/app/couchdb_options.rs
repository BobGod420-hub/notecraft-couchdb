//! The CouchDB profile form in File > Options.

use std::collections::BTreeMap;

use egui::{Context, RichText, Ui};
use notecraft_engine::{CouchDbProfile, CouchDbProgress, InvocationOrigin, Params, Session};
use serde_json::Value;
use zeroize::Zeroizing;

use crate::{settings_ui as style, theme::Tokens, tl_id};

use super::NoteCraftApp;

#[derive(Default)]
pub(super) struct Panel {
    profiles: Option<BTreeMap<String, CouchDbProfile>>,
    selected: Option<String>,
    name: String,
    draft: CouchDbProfile,
    password: Zeroizing<String>,
    profile_message: Option<(String, Option<String>)>,
    message: Option<(String, Option<String>)>,
}

pub(super) enum Action {
    Save,
    Password(Zeroizing<String>),
    Test,
    Sync,
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Password,
    Test,
    Sync,
}

/// The live-sync state of the selected profile, for the status line.
pub(super) struct LiveView {
    pub failed: Option<String>,
    pub conflicts: usize,
}

impl Panel {
    pub(super) fn close(&mut self) {
        self.profiles = None;
        self.password = Zeroizing::default();
    }

    pub(super) fn selected_name(&self) -> Option<&str> {
        self.selected.as_deref()
    }

    /// Records a live-sync start failure so the next Options visit shows it.
    pub(super) fn note_live_failure(&mut self, name: &str, error: &str) {
        self.message = Some((tl_id!("ui.couchdb_live_failed").into(), Some(format!("{name}: {error}"))));
    }

    fn select(&mut self, selected: Option<String>) {
        self.name = selected.clone().unwrap_or_default();
        self.draft = self.profiles.as_ref().and_then(|profiles| profiles.get(&self.name)).cloned().unwrap_or_default();
        self.selected = selected;
        self.password = Zeroizing::default();
        self.profile_message = None;
    }

    pub(super) fn show(
        &mut self,
        ui: &mut Ui,
        t: &Tokens,
        session: &Session,
        busy: bool,
        live: Option<LiveView>,
        progress: Option<CouchDbProgress>,
    ) -> Option<Action> {
        if self.profiles.is_none() {
            match session.couchdb_profiles() {
                Ok(profiles) => {
                    let name = self.selected.clone().filter(|name| profiles.contains_key(name)).or_else(|| profiles.keys().next().cloned());
                    self.profiles = Some(profiles);
                    self.select(name);
                }
                Err(error) => {
                    ui.label(RichText::new(tl_id!("ui.couchdb_load_failed")).color(t.warn));
                    ui.label(error.to_string());
                    return None;
                }
            }
        }
        let mut action = None;
        style::card(ui, tl_id!("ui.couchdb_profile"), t, |rows| {
            rows.named_row(tl_id!("ui.couchdb_profile"), None, |ui| {
                let mut selected = self.selected.clone();
                ui.add_enabled_ui(!busy, |ui| {
                    let combo = egui::ComboBox::from_id_salt("couchdb-profiles")
                        .selected_text(selected.as_deref().unwrap_or(tl_id!("ui.couchdb_new_profile")))
                        .show_ui(ui, |ui| {
                            ui.selectable_value(&mut selected, None, tl_id!("ui.couchdb_new_profile"));
                            for name in self.profiles.iter().flat_map(|p| p.keys()) {
                                ui.selectable_value(&mut selected, Some(name.clone()), name);
                            }
                        });
                    style::name(&combo.response, tl_id!("ui.couchdb_profile"));
                });
                if selected != self.selected {
                    self.select(selected);
                    self.message = None;
                }
            });
            if self.selected.is_none() {
                field(rows, tl_id!("ui.couchdb_profile_name"), &mut self.name, 63, busy);
            }
            field(rows, tl_id!("ui.couchdb_server_url"), &mut self.draft.url, 4096, busy);
            field(rows, tl_id!("ui.couchdb_database"), &mut self.draft.database, 238, busy);
            field(rows, tl_id!("ui.couchdb_username"), &mut self.draft.username, 255, busy);
            rows.named_row(tl_id!("ui.couchdb_chunk_bytes"), None, |ui| {
                let edit = ui.add_enabled(!busy, egui::DragValue::new(&mut self.draft.chunk_bytes).range(65536..=16777216).speed(65536));
                style::name_number(&edit, tl_id!("ui.couchdb_chunk_bytes"), self.draft.chunk_bytes as f64);
            });
            rows.switch(&mut self.draft.sync_pens, tl_id!("ui.couchdb_sync_pens"), None, false);
            rows.switch(&mut self.draft.sync_templates, tl_id!("ui.couchdb_sync_templates"), None, false);
            rows.switch(&mut self.draft.live_sync, tl_id!("ui.couchdb_live_sync"), Some(tl_id!("ui.couchdb_live_sync_hint")), false);
            rows.full(|ui| {
                ui.add_enabled_ui(!busy, |ui| {
                    if style::primary_button(ui, tl_id!("ui.couchdb_save_profile"), t).clicked() {
                        action = Some(Action::Save);
                    }
                });
                feedback(ui, t, self.profile_message.as_ref());
            });
        });
        let saved = self.selected.as_ref().and_then(|name| self.profiles.as_ref()?.get(name)) == Some(&self.draft);
        style::card(ui, tl_id!("ui.couchdb_access"), t, |rows| {
            #[cfg(target_os = "android")]
            let hint = tl_id!("ui.couchdb_android_password_hint");
            #[cfg(not(target_os = "android"))]
            let hint = tl_id!("ui.couchdb_password_hint");
            rows.named_row(tl_id!("ui.couchdb_password"), Some(hint), |ui| {
                let edit = ui
                    .add_enabled(!busy && saved, egui::TextEdit::singleline(&mut *self.password).password(true).desired_width(ui.available_width()));
                ui.ctx().accesskit_node_builder(edit.id, |node| node.set_label(tl_id!("ui.couchdb_password")));
                if let Some(mut state) = egui::TextEdit::load_state(ui.ctx(), edit.id) {
                    state.clear_undoer();
                    egui::TextEdit::store_state(ui.ctx(), edit.id, state);
                }
            });
            rows.full(|ui| {
                ui.horizontal_wrapped(|ui| {
                    ui.add_enabled_ui(!busy && saved && !self.password.is_empty(), |ui| {
                        if style::secondary_button(ui, tl_id!("ui.couchdb_save_password"), t).clicked() {
                            action = Some(Action::Password(std::mem::take(&mut self.password)));
                        }
                    });
                    ui.add_enabled_ui(!busy && saved, |ui| {
                        if style::secondary_button(ui, tl_id!("ui.couchdb_test_connection"), t).clicked() {
                            action = Some(Action::Test);
                        }
                        if style::primary_button(ui, tl_id!("ui.couchdb_sync_now"), t).clicked() {
                            action = Some(Action::Sync);
                        }
                    });
                });
                if let Some(progress) = progress {
                    sync_progress(ui, t, progress);
                } else if busy {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label(tl_id!("ui.couchdb_working"));
                    });
                }
            });
            if self.selected.is_some() {
                rows.full(|ui| match &live {
                    Some(view) => match &view.failed {
                        Some(error) => {
                            ui.label(RichText::new(tl_id!("ui.couchdb_live_failed")).color(t.warn));
                            ui.label(error);
                        }
                        None => {
                            ui.label(tl_id!("ui.couchdb_live_on"));
                            if view.conflicts > 0 {
                                let text = crate::i18n::format_message_id("ui.couchdb_live_conflicts", &[("conflicts", &view.conflicts.to_string())]);
                                ui.label(RichText::new(text).color(t.warn));
                            }
                        }
                    },
                    None => {
                        ui.label(RichText::new(tl_id!("ui.couchdb_live_off")).color(t.muted));
                    }
                });
            }
        });
        feedback(ui, t, self.message.as_ref());
        action
    }

    pub(super) fn complete(&mut self, operation: Operation, result: Result<Value, String>) {
        self.message = Some(match result {
            Err(error) => (tl_id!("ui.couchdb_operation_failed").into(), Some(error)),
            Ok(value) => {
                let message = match operation {
                    Operation::Password => tl_id!("ui.couchdb_password_saved").to_owned(),
                    Operation::Test => tl_id!("ui.couchdb_connected").to_owned(),
                    Operation::Sync => {
                        let count = |key| value["transfers"][key].as_u64().unwrap_or_default().to_string();
                        let conflicts = value["conflicts"].as_array().map_or(0, Vec::len).to_string();
                        let retry = value["transfers"]["retry"].as_array().map_or(0, Vec::len).to_string();
                        crate::i18n::format_message_id(
                            "ui.couchdb_sync_result",
                            &[("pushed", &count("pushed")), ("pulled", &count("pulled")), ("conflicts", &conflicts), ("retry", &retry)],
                        )
                    }
                };
                (message, None)
            }
        });
    }
}

fn sync_progress(ui: &mut Ui, t: &Tokens, stage: CouchDbProgress) {
    ui.add_space(6.0);
    let (fraction, animate, label) = match stage {
        CouchDbProgress::Waiting => (0.0, true, tl_id!("ui.couchdb_progress_waiting").to_owned()),
        CouchDbProgress::Discovering => (0.0, true, tl_id!("ui.couchdb_progress_discovering").to_owned()),
        CouchDbProgress::Files { checked, total } => (
            checked as f32 / total.max(1) as f32,
            false,
            crate::i18n::format_message_id("ui.couchdb_progress_files", &[("checked", &checked.to_string()), ("total", &total.to_string())]),
        ),
        CouchDbProgress::SavingCheckpoint => (1.0, true, tl_id!("ui.couchdb_progress_checkpoint").to_owned()),
    };
    ui.label(label.as_str());
    let bar = ui.add(egui::ProgressBar::new(fraction).fill(t.accent).animate(animate));
    ui.ctx().accesskit_node_builder(bar.id, |node| {
        node.set_label(label.as_str());
        if matches!(stage, CouchDbProgress::Waiting | CouchDbProgress::Discovering) {
            node.clear_numeric_value();
        } else {
            node.set_min_numeric_value(0.0);
            node.set_max_numeric_value(1.0);
            node.set_numeric_value(f64::from(fraction));
        }
    });
}

fn feedback(ui: &mut Ui, t: &Tokens, feedback: Option<&(String, Option<String>)>) {
    if let Some((message, detail)) = feedback {
        ui.label(RichText::new(message).color(if detail.is_some() { t.warn } else { t.text }));
        if let Some(detail) = detail {
            ui.label(detail);
        }
    }
}

fn field(rows: &mut style::Rows<'_>, label: &str, value: &mut String, limit: usize, busy: bool) {
    rows.named_row(label, None, |ui| {
        let edit = ui.add_enabled(!busy, egui::TextEdit::singleline(value).char_limit(limit).desired_width(ui.available_width()));
        ui.ctx().accesskit_node_builder(edit.id, |node| node.set_label(label));
    });
}

impl NoteCraftApp {
    pub(super) fn apply_couchdb_option(&mut self, ctx: &Context, action: Action) {
        let panel = &mut self.couchdb_options;
        let name = panel.name.trim().to_owned();
        match action {
            Action::Save => {
                let draft = &panel.draft;
                let live_sync = draft.live_sync;
                let params = Params::from([
                    ("profile".into(), name.clone()),
                    ("url".into(), draft.url.clone()),
                    ("database".into(), draft.database.clone()),
                    ("username".into(), draft.username.clone()),
                    ("chunk_bytes".into(), draft.chunk_bytes.to_string()),
                    ("sync_pens".into(), draft.sync_pens.to_string()),
                    ("sync_templates".into(), draft.sync_templates.to_string()),
                    ("live_sync".into(), live_sync.to_string()),
                ]);
                let duplicate = panel.selected.is_none() && panel.profiles.as_ref().is_some_and(|p| p.contains_key(&name));
                if duplicate {
                    panel.profile_message = Some((tl_id!("ui.couchdb_duplicate_profile").into(), None));
                    return;
                }
                match self.session.run_with_origin("sync.profile.save", &params, InvocationOrigin::LocalUi) {
                    Ok(_) => {
                        if let Some(profiles) = &mut panel.profiles {
                            profiles.insert(name.clone(), panel.draft.clone());
                        }
                        panel.select(Some(name.clone()));
                        panel.profile_message = Some((tl_id!("ui.couchdb_profile_saved").into(), None));
                        self.set_couchdb_live(&name, live_sync);
                    }
                    Err(error) => panel.profile_message = Some((tl_id!("ui.couchdb_save_failed").into(), Some(error.to_string()))),
                }
            }
            Action::Password(password) => {
                self.start_couchdb_option(ctx, Operation::Password, move |session, _| {
                    session.store_couchdb_password(&name, &password)?;
                    Ok(Value::Null)
                });
            }
            Action::Test => self.start_couchdb_option(ctx, Operation::Test, move |session, _| invoke(session, "sync.connection.test", name)),
            Action::Sync => {
                panel.message = None;
                self.start_couchdb_option(ctx, Operation::Sync, move |session, progress| session.sync_couchdb_with_progress(name, progress));
            }
        }
    }
}

fn invoke(session: &mut Session, id: &str, name: String) -> Result<Value, notecraft_engine::EngineError> {
    Ok(notecraft_engine::output_json(&session.run(id, &Params::from([("profile".into(), name)]))?))
}

#[cfg(test)]
mod tests {
    use egui::accesskit::Role;
    use egui_kittest::kittest::{NodeT as _, Queryable as _};

    use super::*;

    #[test]
    fn manual_sync_progress_has_a_phase_label_and_a_file_fraction() {
        let tokens = crate::theme::Theme::DEFAULT.tokens();
        let harness = egui_kittest::Harness::builder().build_ui(|ui| {
            sync_progress(ui, &tokens, CouchDbProgress::Waiting);
            sync_progress(ui, &tokens, CouchDbProgress::Files { checked: 1, total: 4 });
        });
        let waiting = harness.get_by_role_and_label(Role::ProgressIndicator, tl_id!("ui.couchdb_progress_waiting"));
        assert_eq!(waiting.accesskit_node().numeric_value(), None);
        let files = crate::i18n::format_message_id("ui.couchdb_progress_files", &[("checked", "1"), ("total", "4")]);
        let bar = harness.get_by_role_and_label(Role::ProgressIndicator, files.as_str());
        assert_eq!(bar.accesskit_node().numeric_value(), Some(0.25));
    }
}
