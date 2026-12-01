//! Internationalization (i18n) support and built-in language packs.

mod console;
mod de;
mod diagnostic;
mod en;
mod es;
mod fr;
mod ru;
mod zh;

use std::path::Path;

pub(crate) use console::message;
pub(crate) use console::ConsoleText;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone)]
#[serde(default)]
/// Localized UI strings for the LocalBro TUI and console.
pub struct LangPack {
    pub tab_settings: String,
    pub tab_users: String,
    pub tab_sysinfo: String,
    pub tab_console: String,
    pub tab_about: String,
    pub tab_help: String,
    pub about_title: String,
    pub help_title: String,
    pub hint_about: String,
    pub hint_help: String,
    pub help_lines: Vec<String>,
    pub btn_exit: String,
    pub btn_start_daemon: String,
    pub btn_kill_daemon: String,
    pub quit_confirm_title: String,
    pub quit_confirm_prompt: String,
    pub quit_confirm_yes: String,
    pub quit_confirm_kill_daemon: String,
    pub quit_confirm_no: String,
    pub kill_daemon_confirm_title: String,
    pub kill_daemon_confirm_prompt: String,
    pub kill_daemon_confirm_prompt_stopped: String,
    pub status_running: String,
    pub status_stopped: String,
    pub status_up: String,
    pub status_ready: String,
    pub status_started: String,
    pub status_stop: String,
    pub status_daemon_started: String,
    pub status_daemon_stopped: String,
    pub status_daemon_connected: String,
    pub donate_title: String,
    pub donate_badge: String,
    pub donate_prompt: String,
    pub donate_copy_btn: String,
    pub donate_close_btn: String,
    pub donate_copied_prefix: String,
    pub status_users_imported: String,
    pub status_lang_loaded: String,
    pub status_key_copied: String,
    pub users_hint_import: String,
    pub users_hint_merge: String,
    pub users_hint_clipboard: String,
    pub sys_uptime_broker: String,
    pub sys_uptime_process: String,
    pub sys_uptime_os: String,
    pub chart_traffic_prefix: String,
    pub about_lines: Vec<String>,
    pub status_saved: String,
    pub status_defaults: String,
    pub status_edit_cancelled: String,
    pub status_config_error: String,
    pub telemetry_title: String,
    pub clients_label: String,
    pub speed_label: String,
    pub traffic_label: String,
    pub settings_title: String,
    pub settings_item: String,
    pub users_title: String,
    pub user_details_title: String,
    pub sysinfo_left_title: String,
    pub sysinfo_right_title: String,
    pub console_prompt_title: String,
    pub console_output_title: String,
    pub console_ready: String,
    pub console_unknown_cmd: String,
    pub console_help_lines: Vec<String>,
    pub console_no_users: String,
    pub console_users_prefix: String,
    pub(crate) console_text: ConsoleText,
    pub hint_server: String,
    pub hint_users: String,
    pub hint_sysinfo: String,
    pub hint_console: String,
    pub on_label: String,
    pub off_label: String,
    pub err_bad_port: String,
    #[serde(default = "default_bad_subscription_limit")]
    pub err_bad_subscription_limit: String,

    pub row_start: String,
    pub row_start_running: String,
    pub row_start_hint: String,
    pub row_stop: String,
    pub row_stop_hint: String,
    pub row_restart: String,
    pub row_restart_hint: String,
    pub row_save: String,
    pub row_reset: String,
    pub row_reset_hint: String,
    pub row_language: String,
    pub row_language_file: String,
    pub row_bind: String,
    pub bind_local_only: String,
    pub bind_local_network: String,
    pub row_mqtt_port: String,
    pub row_ws_enabled: String,
    pub row_ws_port: String,
    pub row_wss_enabled: String,
    pub row_wss_port: String,
    pub row_require_auth: String,
    #[serde(default = "default_subscription_limit_label")]
    pub row_max_subscriptions_per_client: String,
    pub auth_required_val: String,
    pub auth_anonymous_val: String,
    pub row_persist_retained: String,
    pub row_storage_dir: String,
    pub row_tls_enabled: String,
    pub row_tls_port: String,
    pub row_tls_cert: String,
    pub row_tls_key: String,
    pub row_tls_ca: String,
    pub row_tls_verify_peer: String,
    pub row_tls_fail_no_peer: String,
    pub row_bridge_enabled: String,
    pub row_bridge_tls: String,
    pub row_bridge_ca: String,
    pub row_bridge_host: String,
    pub row_bridge_port: String,
    pub row_bridge_proto: String,
    pub row_bridge_client_id: String,
    pub row_bridge_username: String,
    pub row_bridge_password: String,
    pub row_bridge_fwd_topic: String,
    pub row_bridge_sub_topic: String,

    pub users_empty: String,
    pub users_no_password: String,
    pub users_has_password: String,
    pub users_prompt_new: String,
    pub users_prompt_rename: String,
    pub users_prompt_password: String,
    pub users_deleted: String,
    pub users_password_updated: String,
    pub users_auth_mode: String,
    pub users_auth_req: String,
    pub users_auth_anon: String,
    pub users_field_login: String,
    pub users_field_status: String,
    pub users_active: String,
    pub users_disabled: String,
    pub users_field_read: String,
    pub users_field_write: String,
    pub users_allowed: String,
    pub users_denied: String,
    pub users_field_password: String,
    pub users_pwd_missing: String,
    pub users_pwd_argon2: String,
    pub users_acl_rules: String,
    pub users_acl_disabled: String,
    pub users_select_hint: String,
    pub users_keys_1: String,
    pub users_keys_2: String,

    pub sys_status: String,
    pub sys_uptime: String,
    pub sys_tcp: String,
    pub sys_ws: String,
    pub sys_tls: String,
    pub sys_wss: String,
    pub sys_bridge: String,
    pub sys_auth: String,
    pub sys_users: String,
    pub sys_users_fmt_active: String,
    pub sys_users_fmt_total: String,
    pub sys_retained: String,
    pub sys_retained_on: String,
    pub sys_config_file: String,
    pub sys_runtime_dir: String,
    pub sys_clients_now: String,
    pub sys_clients_max: String,
    pub sys_clients_total: String,
    pub sys_msgs_rx: String,
    pub sys_msgs_tx: String,
    pub sys_pub_rx: String,
    pub sys_pub_tx: String,
    pub sys_msg_rate: String,
    pub sys_traffic_rate: String,
    pub sys_traffic_total: String,
    pub sys_pid: String,
    pub sys_platform: String,
    pub sys_threads: String,
    pub sys_version: String,

    pub sec_control: String,
    pub sec_network: String,
    pub sec_access: String,
    pub sec_tls: String,
    pub sec_bridge: String,
    pub browse_badge: String,
    pub picker_file_title: String,
    pub picker_dir_title: String,
    pub picker_folder: String,
    pub picker_select_dir: String,
    pub picker_cancel: String,
    pub picker_hint: String,
}

fn default_bad_subscription_limit() -> String {
    "Enter a whole number of 0 or more".into()
}

fn default_subscription_limit_label() -> String {
    "Subscriptions/client (0 = ∞)".into()
}

impl Default for LangPack {
    fn default() -> Self {
        Self::en()
    }
}

impl LangPack {
    /// Returns the list of built-in language codes.
    pub fn supported_codes() -> &'static [&'static str] {
        &["ru", "en", "zh", "es", "de", "fr"]
    }

    /// Loads a built-in language pack by code or from a JSON file path.
    pub fn load(spec: &str) -> Result<Self, String> {
        Self::load_for(spec, ConsoleText::english())
    }

    pub(crate) fn load_for(spec: &str, text: &ConsoleText) -> Result<Self, String> {
        match spec.trim().to_lowercase().as_str() {
            "ru" => Ok(Self::ru()),
            "" | "en" => Ok(Self::en()),
            "zh" | "cn" => Ok(Self::zh()),
            "es" => Ok(Self::es()),
            "de" => Ok(Self::de()),
            "fr" => Ok(Self::fr()),
            _ => {
                let path = Path::new(spec.trim());
                let raw = std::fs::read_to_string(path)
                    .map_err(|error| text.file_error(&text.file_read_failed, path, &error))?;
                serde_json::from_str(&raw).map_err(|error| {
                    text.diagnostic(&message(&text.invalid_json, &path.to_string_lossy()), error)
                })
            }
        }
    }

    /// Exports this language pack as pretty-printed JSON.
    pub fn export(&self, path: &Path) -> Result<(), String> {
        let json = serde_json::to_string_pretty(self)
            .map_err(|e| format!("Failed to serialize language pack: {e}"))?;
        std::fs::write(path, json).map_err(|e| format!("Failed to write {}: {e}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::LangPack;

    #[test]
    fn all_builtin_languages_load_and_have_required_fields() {
        for &code in LangPack::supported_codes() {
            let pack =
                LangPack::load(code).unwrap_or_else(|e| panic!("failed to load {code}: {e}"));
            assert!(
                !pack.tab_sysinfo.trim().is_empty(),
                "{code}: tab_sysinfo empty"
            );
            assert!(
                !pack.tab_console.trim().is_empty(),
                "{code}: tab_console empty"
            );
            assert!(!pack.tab_users.trim().is_empty(), "{code}: tab_users empty");
            assert!(
                !pack.tab_settings.trim().is_empty(),
                "{code}: tab_settings empty"
            );
            assert!(!pack.tab_about.trim().is_empty(), "{code}: tab_about empty");
            assert!(!pack.tab_help.trim().is_empty(), "{code}: tab_help empty");
            assert!(!pack.btn_exit.trim().is_empty(), "{code}: btn_exit empty");
            assert!(
                !pack.btn_start_daemon.trim().is_empty(),
                "{code}: btn_start_daemon empty"
            );
            assert!(
                !pack.btn_kill_daemon.trim().is_empty(),
                "{code}: btn_kill_daemon empty"
            );
            assert!(!pack.help_lines.is_empty(), "{code}: help_lines empty");
            assert!(
                !pack.console_help_lines.is_empty(),
                "{code}: console_help_lines empty"
            );
            assert!(
                !pack.status_running.trim().is_empty(),
                "{code}: status_running empty"
            );
            assert!(
                !pack.status_stopped.trim().is_empty(),
                "{code}: status_stopped empty"
            );
        }
    }

    #[test]
    fn load_aliases_and_unknown_file_error() {
        assert_eq!(
            LangPack::load("").unwrap().tab_sysinfo,
            LangPack::en().tab_sysinfo
        );
        assert_eq!(
            LangPack::load("CN").unwrap().tab_sysinfo,
            LangPack::zh().tab_sysinfo
        );
        assert!(LangPack::load("/nonexistent/lang_pack_12345.json").is_err());
    }

    #[test]
    fn export_and_reimport_roundtrip() {
        let dir = std::env::temp_dir().join("localbro_i18n_test");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("en.json");
        let orig = LangPack::en();
        orig.export(&path).expect("export");
        let loaded = LangPack::load(path.to_str().unwrap()).expect("reload");
        assert_eq!(loaded.tab_sysinfo, orig.tab_sysinfo);
        assert_eq!(loaded.help_lines.len(), orig.help_lines.len());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
