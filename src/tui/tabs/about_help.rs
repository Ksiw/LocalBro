//! About and Help tabs.

use crossterm::event::KeyCode;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::Frame;

use super::super::{TuiState, THEME};

pub(in crate::tui) fn draw_about_tab(f: &mut Frame, state: &TuiState, area: Rect) {
    let mut lines = vec![
        Line::from(""),
        Line::from(Span::styled(
            format!(
                "  LocalBro (localbro) v{} — {}",
                env!("CARGO_PKG_VERSION"),
                state.lang.console_text.version_credit
            ),
            Style::default().fg(THEME.highlight),
        )),
        Line::from(""),
    ];
    for text in &state.lang.about_lines {
        let style = if text.trim_start().starts_with("http") || text.contains("https://") {
            Style::default().fg(THEME.text_main)
        } else if text.trim().ends_with(':') {
            Style::default().fg(THEME.highlight)
        } else if text.contains("THIRD_PARTY_NOTICES") {
            Style::default().fg(THEME.text_dim)
        } else {
            Style::default().fg(THEME.text_light)
        };
        lines.push(Line::from(Span::styled(text.as_str(), style)));
    }

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg))
        .title(state.lang.about_title.as_str());
    f.render_widget(Paragraph::new(lines).block(block), area);
}

pub(in crate::tui) fn handle_help_key(key: KeyCode, state: &mut TuiState) {
    match key {
        KeyCode::Up | KeyCode::Char('k') => state.help_scroll = state.help_scroll.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => {
            let max_scroll = state.lang.help_lines.len().saturating_sub(5);
            if state.help_scroll < max_scroll {
                state.help_scroll += 1;
            }
        }
        KeyCode::PageUp => state.help_scroll = state.help_scroll.saturating_sub(8),
        KeyCode::PageDown => {
            let max_scroll = state.lang.help_lines.len().saturating_sub(5);
            state.help_scroll = state.help_scroll.saturating_add(8).min(max_scroll);
        }
        _ => {}
    }
}

pub(in crate::tui) fn draw_help_tab(f: &mut Frame, state: &TuiState, area: Rect) {
    let lines: Vec<Line> = state
        .lang
        .help_lines
        .iter()
        .map(|l| {
            let is_heading = l.chars().next().is_some_and(|c| c.is_ascii_digit());
            let style = if is_heading {
                Style::default().fg(THEME.highlight)
            } else {
                Style::default().fg(THEME.text_light)
            };
            Line::from(Span::styled(format!("  {l}"), style))
        })
        .collect();

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(state.lang.help_title.as_str());

    f.render_widget(
        Paragraph::new(lines)
            .block(block)
            .scroll((state.help_scroll as u16, 0))
            .wrap(Wrap { trim: false }),
        area,
    );
}
