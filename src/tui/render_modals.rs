//! Modal / confirmation dialog drawing functions.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::Span;
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};
use ratatui::Frame;

use super::backend::BrokerBackend;
use super::render::draw_tui_button;
use super::state::TuiState;
use super::{MouseAction, THEME};

pub(super) struct ConfirmModalSpec<'a> {
    pub width: u16,
    pub title: &'a str,
    pub prompt: &'a str,
    pub yes_label: &'a str,
    pub no_label: &'a str,
    pub yes_action: MouseAction,
    pub no_action: MouseAction,
    pub border_color: ratatui::style::Color,
}

pub(super) fn draw_two_button_confirm_modal(
    f: &mut Frame,
    state: &mut TuiState,
    area: Rect,
    spec: ConfirmModalSpec<'_>,
) {
    let prompt_lines = spec.prompt.lines().count().max(2) as u16;
    let w = spec.width.min(area.width.saturating_sub(4));
    let h = (prompt_lines + 6).min(area.height.saturating_sub(4));
    if w < 28 || h < 7 {
        return;
    }
    let x = area.x + (area.width.saturating_sub(w)) / 2;
    let y = area.y + (area.height.saturating_sub(h)) / 2;
    let popup = Rect::new(x, y, w, h);

    f.render_widget(Clear, popup);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(Span::styled(
            spec.title,
            Style::default().fg(THEME.highlight),
        ))
        .style(Style::default().bg(THEME.bg).fg(spec.border_color));
    f.render_widget(block, popup);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([Constraint::Length(prompt_lines), Constraint::Length(3)])
        .split(popup);

    f.render_widget(
        Paragraph::new(spec.prompt).style(Style::default().fg(THEME.text_light)),
        inner[0],
    );

    let btn_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(48),
            Constraint::Length(2),
            Constraint::Percentage(48),
        ])
        .split(inner[1]);

    draw_tui_button(f, btn_cols[0], spec.yes_label, true);
    draw_tui_button(f, btn_cols[2], spec.no_label, false);

    state.add_click_target(btn_cols[0], spec.yes_action);
    state.add_click_target(btn_cols[2], spec.no_action);
}

pub(super) fn draw_kill_daemon_confirm_modal(
    f: &mut Frame,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
    area: Rect,
) {
    let title = state.lang.kill_daemon_confirm_title.clone();
    let prompt = if backend.is_running() {
        state.lang.kill_daemon_confirm_prompt.clone()
    } else {
        state.lang.kill_daemon_confirm_prompt_stopped.clone()
    };
    let yes = state.lang.quit_confirm_yes.clone();
    let no = state.lang.quit_confirm_no.clone();
    draw_two_button_confirm_modal(
        f,
        state,
        area,
        ConfirmModalSpec {
            width: 66,
            title: &title,
            prompt: &prompt,
            yes_label: &yes,
            no_label: &no,
            yes_action: MouseAction::KillDaemonConfirmYes,
            no_action: MouseAction::KillDaemonConfirmNo,
            border_color: THEME.red,
        },
    );
}

pub(super) fn draw_quit_confirm_modal(
    f: &mut Frame,
    state: &mut TuiState,
    backend: &BrokerBackend,
    area: Rect,
) {
    if !backend.is_connected() {
        let title = state.lang.quit_confirm_title.clone();
        let prompt = state.lang.quit_confirm_prompt.clone();
        let yes = state.lang.quit_confirm_yes.clone();
        let no = state.lang.quit_confirm_no.clone();
        draw_two_button_confirm_modal(
            f,
            state,
            area,
            ConfirmModalSpec {
                width: 46,
                title: &title,
                prompt: &prompt,
                yes_label: &yes,
                no_label: &no,
                yes_action: MouseAction::QuitConfirmYes,
                no_action: MouseAction::QuitConfirmNo,
                border_color: THEME.border_active,
            },
        );
        return;
    }

    let w = 68.min(area.width.saturating_sub(4));
    let h = 8.min(area.height.saturating_sub(4));
    if w < 28 || h < 7 {
        return;
    }
    let x = area.x + (area.width.saturating_sub(w)) / 2;
    let y = area.y + (area.height.saturating_sub(h)) / 2;
    let popup = Rect::new(x, y, w, h);

    f.render_widget(Clear, popup);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(Span::styled(
            state.lang.quit_confirm_title.as_str(),
            Style::default().fg(THEME.highlight),
        ))
        .style(Style::default().bg(THEME.bg).fg(THEME.border_active));
    f.render_widget(block, popup);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([Constraint::Length(2), Constraint::Length(3)])
        .split(popup);

    f.render_widget(
        Paragraph::new(state.lang.quit_confirm_prompt.as_str())
            .style(Style::default().fg(THEME.text_light)),
        inner[0],
    );

    let btn_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(31),
            Constraint::Length(1),
            Constraint::Percentage(37),
            Constraint::Length(1),
            Constraint::Percentage(31),
        ])
        .split(inner[1]);

    draw_tui_button(f, btn_cols[0], state.lang.quit_confirm_yes.as_str(), true);
    draw_tui_button(
        f,
        btn_cols[2],
        state.lang.quit_confirm_kill_daemon.as_str(),
        false,
    );
    draw_tui_button(f, btn_cols[4], state.lang.quit_confirm_no.as_str(), false);

    state.add_click_target(btn_cols[0], MouseAction::QuitConfirmYes);
    state.add_click_target(btn_cols[2], MouseAction::QuitConfirmKillDaemon);
    state.add_click_target(btn_cols[4], MouseAction::QuitConfirmNo);
}
