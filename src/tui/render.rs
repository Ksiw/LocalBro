//! Top-level TUI rendering: header, metrics bar, modals, and footer.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};
use ratatui::Frame;

use crate::cat_pet::{draw_cat_and_bubble, draw_donate_modal};
use crate::config::BrokerBindMode;
use crate::file_picker::draw_file_picker_modal;

use super::tabs::{
    draw_about_tab, draw_console_tab, draw_help_tab, draw_server_tab, draw_sysinfo_tab,
    draw_users_tab,
};
use super::{format_bytes, format_uptime, BrokerBackend, MouseAction, Tab, TuiState, THEME};

pub(super) fn draw_ui(f: &mut Frame, state: &mut TuiState, backend: &mut BrokerBackend) {
    state.click_targets.clear();
    let area = f.area();
    f.render_widget(Block::default().style(Style::default().bg(THEME.bg)), area);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(2),
        ])
        .split(area);

    draw_header(f, state, backend, chunks[0]);
    draw_metrics_bar(f, state, chunks[1]);

    match state.tab {
        Tab::SysInfo => draw_sysinfo_tab(f, state, backend, chunks[2]),
        Tab::Console => draw_console_tab(f, state, chunks[2]),
        Tab::Users => draw_users_tab(f, state, chunks[2]),
        Tab::Server => draw_server_tab(f, state, backend, chunks[2]),
        Tab::About => draw_about_tab(f, state, chunks[2]),
        Tab::Help => draw_help_tab(f, state, chunks[2]),
    }

    draw_footer(f, state, chunks[3]);

    if !state.show_donate_modal
        && !state.show_quit_confirm
        && !state.show_kill_daemon_confirm
        && state.file_picker.is_none()
    {
        draw_cat_and_bubble(f, state, area);
    }

    if state.file_picker.is_some() {
        draw_file_picker_modal(f, state, area);
    } else if state.show_kill_daemon_confirm {
        draw_kill_daemon_confirm_modal(f, state, backend, area);
    } else if state.show_quit_confirm {
        draw_quit_confirm_modal(f, state, backend, area);
    } else if state.show_donate_modal {
        draw_donate_modal(f, state, area);
    }
}

fn draw_header(f: &mut Frame, state: &mut TuiState, backend: &mut BrokerBackend, area: Rect) {
    let running = backend.is_running();
    let remote_tag = if backend.is_connected() { "[DAEMON] " } else { "" };
    let dirty_mark = if state.dirty { "*" } else { "" };
    let tabs_data = [
        (Tab::SysInfo, state.lang.tab_sysinfo.as_str()),
        (Tab::Console, state.lang.tab_console.as_str()),
        (Tab::Users, state.lang.tab_users.as_str()),
        (Tab::Server, state.lang.tab_settings.as_str()),
        (Tab::About, state.lang.tab_about.as_str()),
        (Tab::Help, state.lang.tab_help.as_str()),
    ];
    let tabs_total_w: u16 = tabs_data
        .iter()
        .map(|(_, title)| Span::raw(*title).width() as u16 + 2)
        .sum();
    let mut status_text = if running {
        format!(
            " {remote_tag}● {} | {} {}{} ",
            state.lang.status_running,
            state.lang.status_up,
            format_uptime(state.metrics.broker_uptime_secs),
            dirty_mark
        )
    } else {
        format!(" {remote_tag}● {}{} ", state.lang.status_stopped, dirty_mark)
    };
    let exit_clean = state
        .lang
        .btn_exit
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim();
    let exit_label = format!(" {exit_clean} ");
    let exit_inner_w = Span::raw(&exit_label).width() as u16;
    let exit_w = exit_inner_w + 2;
    let exit_x = area.right().saturating_sub(exit_w + 1);
    let daemon_label = if backend.is_connected() {
        state.lang.btn_kill_daemon.as_str()
    } else {
        state.lang.btn_start_daemon.as_str()
    };
    let daemon_inner_w = Span::raw(daemon_label).width() as u16;
    let daemon_w = daemon_inner_w + 2;
    let daemon_x = exit_x.saturating_sub(daemon_w + 1);
    if area.left() + 1 + tabs_total_w + (Span::raw(&status_text).width() as u16) + 1 >= daemon_x {
        status_text = if running {
            format!(" {remote_tag}● {}{} ", state.lang.status_running, dirty_mark)
        } else {
            format!(" {remote_tag}● {}{} ", state.lang.status_stopped, dirty_mark)
        };
    }
    if area.left() + 1 + tabs_total_w + (Span::raw(&status_text).width() as u16) + 1 >= daemon_x {
        status_text = if running {
            format!(" ● {}{} ", state.lang.status_running, dirty_mark)
        } else {
            format!(" ● {}{} ", state.lang.status_stopped, dirty_mark)
        };
    }
    let status_w = Span::raw(&status_text).width() as u16;
    let status_x = daemon_x.saturating_sub(status_w + 1);

    let border_style = Style::default().fg(THEME.border).bg(THEME.bg);
    let mut tab_rects = Vec::with_capacity(tabs_data.len());

    {
        let buf = f.buffer_mut();
        for x in area.left()..area.right() {
            buf.set_string(x, area.y + 2, "─", border_style);
        }

        let mut cur_x = area.left() + 1;
        for (tab, title) in tabs_data {
            let is_active = state.tab == tab;
            let disp_w = Span::raw(title).width() as u16;
            let tab_w = disp_w + 2;
            if cur_x + tab_w >= status_x {
                break;
            }

            let text_style = if is_active {
                Style::default().fg(THEME.highlight).bg(THEME.bg)
            } else {
                Style::default().fg(THEME.text_main).bg(THEME.bg)
            };

            buf.set_string(cur_x, area.y, "╭", border_style);
            for i in 1..=disp_w {
                buf.set_string(cur_x + i, area.y, "─", border_style);
            }
            buf.set_string(cur_x + disp_w + 1, area.y, "╮", border_style);

            buf.set_string(cur_x, area.y + 1, "│", border_style);
            buf.set_string(cur_x + 1, area.y + 1, title, text_style);
            buf.set_string(cur_x + disp_w + 1, area.y + 1, "│", border_style);

            if is_active {
                buf.set_string(cur_x, area.y + 2, "╯", border_style);
                for i in 1..=disp_w {
                    buf.set_string(cur_x + i, area.y + 2, " ", Style::default().bg(THEME.bg));
                }
                buf.set_string(cur_x + disp_w + 1, area.y + 2, "╰", border_style);
            } else {
                buf.set_string(cur_x, area.y + 2, "┴", border_style);
                for i in 1..=disp_w {
                    buf.set_string(cur_x + i, area.y + 2, "─", border_style);
                }
                buf.set_string(cur_x + disp_w + 1, area.y + 2, "┴", border_style);
            }

            tab_rects.push((Rect::new(cur_x, area.y, tab_w, 3), tab));
            cur_x = cur_x.saturating_add(tab_w);
        }

        let status_style = if running {
            Style::default().fg(THEME.highlight).bg(THEME.bg)
        } else {
            Style::default().fg(THEME.red).bg(THEME.bg)
        };
        buf.set_string(status_x, area.y + 1, &status_text, status_style);
        {
            let (d_label, d_fg) = if backend.is_connected() {
                (state.lang.btn_kill_daemon.as_str(), THEME.red)
            } else {
                (state.lang.btn_start_daemon.as_str(), THEME.highlight)
            };
            buf.set_string(daemon_x, area.y, "╭", border_style);
            for i in 1..=daemon_inner_w {
                buf.set_string(daemon_x + i, area.y, "─", border_style);
            }
            buf.set_string(daemon_x + daemon_inner_w + 1, area.y, "╮", border_style);
            buf.set_string(daemon_x, area.y + 1, "│", border_style);
            buf.set_string(
                daemon_x + 1,
                area.y + 1,
                d_label,
                Style::default().fg(d_fg).bg(THEME.bg),
            );
            buf.set_string(daemon_x + daemon_inner_w + 1, area.y + 1, "│", border_style);
            buf.set_string(daemon_x, area.y + 2, "┴", border_style);
            buf.set_string(daemon_x + daemon_inner_w + 1, area.y + 2, "┴", border_style);
        }
        buf.set_string(exit_x, area.y, "╭", border_style);
        for i in 1..=exit_inner_w {
            buf.set_string(exit_x + i, area.y, "─", border_style);
        }
        buf.set_string(exit_x + exit_inner_w + 1, area.y, "╮", border_style);
        buf.set_string(exit_x, area.y + 1, "│", border_style);
        buf.set_string(
            exit_x + 1,
            area.y + 1,
            &exit_label,
            Style::default().fg(THEME.text_light).bg(THEME.bg_selected),
        );
        buf.set_string(exit_x + exit_inner_w + 1, area.y + 1, "│", border_style);
        buf.set_string(exit_x, area.y + 2, "┴", border_style);
        buf.set_string(exit_x + exit_inner_w + 1, area.y + 2, "┴", border_style);
    }

    for (rect, tab) in tab_rects {
        state.add_click_target(rect, MouseAction::SelectTab(tab));
    }
    state.add_click_target(
        Rect::new(daemon_x, area.y, daemon_w, 3),
        if backend.is_connected() {
            MouseAction::OpenKillDaemonConfirm
        } else {
            MouseAction::StartDaemon
        },
    );
    state.add_click_target(
        Rect::new(exit_x, area.y, exit_w, 3),
        MouseAction::QuitApp,
    );
}

fn draw_metrics_bar(f: &mut Frame, state: &TuiState, area: Rect) {
    let m = &state.metrics;
    let bind_ip = match state.settings.bind_mode {
        BrokerBindMode::LocalOnly => "127.0.0.1",
        BrokerBindMode::LocalNetwork => "0.0.0.0",
    };
    let line = Line::from(vec![
        Span::styled(
            format!(" Bind: {bind_ip}:{} ", state.settings.mqtt_port),
            Style::default().fg(THEME.text_light),
        ),
        Span::styled(
            format!("| {}: ", state.lang.clients_label),
            Style::default().fg(THEME.text_dim),
        ),
        Span::styled(
            format!("{} (max {}, total {}) ", m.clients_now, m.clients_max, m.clients_total),
            Style::default().fg(THEME.highlight),
        ),
        Span::styled(
            format!("| {}: ", state.lang.speed_label),
            Style::default().fg(THEME.text_dim),
        ),
        Span::styled(
            format!("↓{:.0}/s ({}) ↑{:.0}/s ({}) ", m.in_per_sec, m.msgs_in, m.out_per_sec, m.msgs_out),
            Style::default().fg(THEME.text_main),
        ),
        Span::styled(
            format!("| {}: ", state.lang.traffic_label),
            Style::default().fg(THEME.text_dim),
        ),
        Span::styled(
            format!("↓{} ↑{}", format_bytes(m.bytes_in), format_bytes(m.bytes_out)),
            Style::default().fg(THEME.text_light),
        ),
    ]);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(state.lang.telemetry_title.as_str());
    f.render_widget(Paragraph::new(line).block(block), area);
}

pub(crate) fn draw_tui_button(f: &mut Frame, rect: Rect, raw_label: &str, primary: bool) {
    let clean = raw_label
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim();
    let (fg, bg, border_fg) = if primary {
        (THEME.highlight, THEME.bg_selected, THEME.border_active)
    } else {
        (THEME.text_light, THEME.bg, THEME.border)
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .style(Style::default().fg(border_fg).bg(bg));
    f.render_widget(
        Paragraph::new(Line::from(Span::styled(
            clean.to_string(),
            Style::default().fg(fg).bg(bg),
        )))
        .alignment(ratatui::layout::Alignment::Center)
        .block(block),
        rect,
    );
}

fn draw_two_button_confirm_modal(
    f: &mut Frame,
    state: &mut TuiState,
    area: Rect,
    width: u16,
    title: &str,
    prompt: &str,
    yes_label: &str,
    no_label: &str,
    yes_action: MouseAction,
    no_action: MouseAction,
    border_color: Color,
) {
    let prompt_lines = prompt.lines().count().max(2) as u16;
    let w = width.min(area.width.saturating_sub(4));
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
        .title(Span::styled(title, Style::default().fg(THEME.highlight)))
        .style(Style::default().bg(THEME.bg).fg(border_color));
    f.render_widget(block, popup);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([Constraint::Length(prompt_lines), Constraint::Length(3)])
        .split(popup);

    f.render_widget(
        Paragraph::new(prompt).style(Style::default().fg(THEME.text_light)),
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

    draw_tui_button(f, btn_cols[0], yes_label, true);
    draw_tui_button(f, btn_cols[2], no_label, false);

    state.add_click_target(btn_cols[0], yes_action);
    state.add_click_target(btn_cols[2], no_action);
}

fn draw_kill_daemon_confirm_modal(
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
        66,
        &title,
        &prompt,
        &yes,
        &no,
        MouseAction::KillDaemonConfirmYes,
        MouseAction::KillDaemonConfirmNo,
        THEME.red,
    );
}

fn draw_quit_confirm_modal(f: &mut Frame, state: &mut TuiState, backend: &BrokerBackend, area: Rect) {
    if !backend.is_connected() {
        let title = state.lang.quit_confirm_title.clone();
        let prompt = state.lang.quit_confirm_prompt.clone();
        let yes = state.lang.quit_confirm_yes.clone();
        let no = state.lang.quit_confirm_no.clone();
        draw_two_button_confirm_modal(
            f,
            state,
            area,
            46,
            &title,
            &prompt,
            &yes,
            &no,
            MouseAction::QuitConfirmYes,
            MouseAction::QuitConfirmNo,
            THEME.border_active,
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

fn draw_footer(f: &mut Frame, state: &TuiState, area: Rect) {
    let hints = match state.tab {
        Tab::Console => state.lang.hint_console.as_str(),
        Tab::Users => state.lang.hint_users.as_str(),
        Tab::SysInfo => state.lang.hint_sysinfo.as_str(),
        Tab::Server => state.lang.hint_server.as_str(),
        Tab::About => state.lang.hint_about.as_str(),
        Tab::Help => state.lang.hint_help.as_str(),
    };
    let text = vec![
        Line::from(Span::styled(
            format!(" {} ", state.status_line),
            Style::default().fg(THEME.highlight),
        )),
        Line::from(Span::styled(hints, Style::default().fg(THEME.text_dim))),
    ];
    f.render_widget(
        Paragraph::new(text).style(Style::default().bg(THEME.bg)),
        area,
    );
}
