//! Console command parsing, execution, and tab-autocompletion.

mod autocomplete;
mod exec;
mod settings;
mod user;

#[cfg(test)]
mod tests;

pub(crate) use autocomplete::autocomplete_console;
pub(crate) use exec::{execute_console_command, execute_daemon_command};
