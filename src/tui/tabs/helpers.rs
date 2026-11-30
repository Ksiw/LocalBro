//! Shared formatting helpers for TUI tab views.

use ratatui::style::Style;
use ratatui::text::{Line, Span};

use super::super::THEME;
use crate::i18n::LangPack;

pub(super) fn info_line<'a>(label: &str, value: &str) -> Line<'a> {
    Line::from(vec![
        Span::styled(
            format!(" {label:<22}: "),
            Style::default().fg(THEME.text_main),
        ),
        Span::styled(value.to_string(), Style::default().fg(THEME.text_light)),
    ])
}

pub(super) fn toggle_str(lang: &LangPack, v: bool) -> String {
    if v {
        format!("[x] {}", lang.on_label)
    } else {
        format!("[ ] {}", lang.off_label)
    }
}

pub(super) fn display_or_dash(s: &str) -> String {
    if s.trim().is_empty() {
        "—".to_string()
    } else {
        s.to_string()
    }
}
