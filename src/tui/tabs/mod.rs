//! Per-tab rendering, key handling, and field editing for the TUI.

mod about_help;
mod console;
mod edit;
mod helpers;
mod server;
mod server_draw;
mod sysinfo;
mod users;

pub(crate) use edit::apply_path_choice;
pub(super) use about_help::{draw_about_tab, draw_help_tab, handle_help_key};
pub(super) use console::{draw_console_tab, handle_console_key};
pub(super) use edit::apply_edit;
pub(super) use server::{activate_server_row, handle_server_key};
pub(super) use server_draw::draw_server_tab;
pub(super) use sysinfo::{draw_sysinfo_tab, handle_sysinfo_key};
pub(super) use users::{draw_users_tab, handle_users_key};
