//! System information and live metrics sparkline tab.

use crossterm::event::KeyCode;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::widgets::{Block, Borders, Paragraph, RenderDirection, Sparkline};
use ratatui::Frame;

use crate::config::BrokerBindMode;

use super::super::{format_bytes, format_uptime, BrokerBackend, TuiState, THEME};
use super::helpers::info_line;

pub(in crate::tui) fn handle_sysinfo_key(code: KeyCode, state: &mut TuiState) {
    match code {
        KeyCode::Up | KeyCode::Char('k') => {
            state.sysinfo_scroll = state.sysinfo_scroll.saturating_sub(1)
        }
        KeyCode::Down | KeyCode::Char('j') => {
            state.sysinfo_scroll = state.sysinfo_scroll.saturating_add(1)
        }
        _ => {}
    }
}

pub(in crate::tui) fn draw_sysinfo_tab(
    f: &mut Frame,
    state: &TuiState,
    backend: &mut BrokerBackend,
    area: Rect,
) {
    let v_split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(12), Constraint::Length(6)])
        .split(area);

    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(v_split[0]);

    let is_running = backend.is_running();
    let s = &state.settings;
    let l = &state.lang;
    let m = &state.metrics;
    let bind_ip = match s.bind_mode {
        BrokerBindMode::LocalOnly => "127.0.0.1",
        BrokerBindMode::LocalNetwork => "0.0.0.0",
    };
    let active_users = s.users.iter().filter(|u| u.enabled).count();
    let threads = std::thread::available_parallelism()
        .map(|n| n.get().to_string())
        .unwrap_or_else(|_| "?".to_string());

    let left_lines = vec![
        info_line(
            &l.sys_status,
            if is_running {
                &l.status_running
            } else {
                &l.status_stopped
            },
        ),
        info_line(
            &l.sys_uptime,
            &format!(
                "{} {} | {} {} | {} {}",
                l.sys_uptime_broker,
                format_uptime(m.broker_uptime_secs),
                l.sys_uptime_process,
                format_uptime(m.process_uptime_secs),
                l.sys_uptime_os,
                format_uptime(m.os_uptime_secs),
            ),
        ),
        info_line(&l.sys_tcp, &format!("{bind_ip}:{}", s.mqtt_port)),
        info_line(
            &l.sys_ws,
            &if s.websocket_enabled {
                format!("{bind_ip}:{}", s.websocket_port)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_tls,
            &if s.tls.enabled {
                format!(
                    "{bind_ip}:{} (verify_peer={})",
                    s.tls.port, s.tls.verify_peer
                )
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_wss,
            &if s.tls.enabled && s.websocket_tls_enabled {
                format!("{bind_ip}:{}", s.websocket_tls_port)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_bridge,
            &if s.bridge.enabled && !s.bridge.host.trim().is_empty() {
                format!("{}:{} ({:?})", s.bridge.host, s.bridge.port, s.bridge.proto)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_auth,
            if s.require_auth {
                &l.auth_required_val
            } else {
                &l.auth_anonymous_val
            },
        ),
        info_line(
            &l.sys_users,
            &format!(
                "{active_users} {} / {} {}",
                l.sys_users_fmt_active,
                s.users.len(),
                l.sys_users_fmt_total
            ),
        ),
        info_line(
            &l.sys_retained,
            if s.persist_retained {
                &l.sys_retained_on
            } else {
                &l.off_label
            },
        ),
        info_line(&l.sys_config_file, &state.config_path.display().to_string()),
        info_line(&l.sys_runtime_dir, &state.runtime_dir.display().to_string()),
    ];

    let right_lines = vec![
        info_line(&l.sys_clients_now, &m.clients_now.to_string()),
        info_line(&l.sys_clients_max, &m.clients_max.to_string()),
        info_line(&l.sys_clients_total, &m.clients_total.to_string()),
        info_line(&l.sys_msgs_rx, &m.msgs_in.to_string()),
        info_line(&l.sys_msgs_tx, &m.msgs_out.to_string()),
        info_line(&l.sys_pub_rx, &m.publish_in.to_string()),
        info_line(&l.sys_pub_tx, &m.publish_out.to_string()),
        info_line(
            &l.sys_msg_rate,
            &format!(
                "↓ {:.1} msg/s  |  ↑ {:.1} msg/s",
                m.in_per_sec, m.out_per_sec
            ),
        ),
        info_line(
            &l.sys_traffic_rate,
            &format!(
                "↓ {}/s  |  ↑ {}/s",
                format_bytes(m.bytes_in_per_sec as u64),
                format_bytes(m.bytes_out_per_sec as u64)
            ),
        ),
        info_line(
            &l.sys_traffic_total,
            &format!(
                "↓ {}  |  ↑ {}",
                format_bytes(m.bytes_in),
                format_bytes(m.bytes_out)
            ),
        ),
        info_line(&l.sys_pid, &std::process::id().to_string()),
        info_line(
            &l.sys_platform,
            &format!(
                "{}/{} ({threads} {})",
                std::env::consts::OS,
                std::env::consts::ARCH,
                l.sys_threads
            ),
        ),
        info_line(
            &l.sys_version,
            &format!(
                "LocalBro v{} ({})",
                env!("CARGO_PKG_VERSION"),
                l.console_text.version_credit
            ),
        ),
    ];

    let scroll = state.sysinfo_scroll as u16;
    let left_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg))
        .title(l.sysinfo_left_title.as_str());
    f.render_widget(
        Paragraph::new(left_lines)
            .block(left_block)
            .scroll((scroll, 0)),
        cols[0],
    );

    let right_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(l.sysinfo_right_title.as_str());
    f.render_widget(
        Paragraph::new(right_lines)
            .block(right_block)
            .scroll((scroll, 0)),
        cols[1],
    );

    let chart_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(33),
            Constraint::Percentage(33),
            Constraint::Percentage(34),
        ])
        .split(v_split[1]);

    let cpu_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            " CPU: {:.1}% ({} {:.1}%) ",
            m.sys_cpu_pct, l.sys_uptime_process, m.proc_cpu_pct
        ));
    f.render_widget(
        live_chart(cpu_block, chart_cols[0], &m.cpu_history)
            .max(100)
            .style(Style::default().fg(THEME.highlight)),
        chart_cols[0],
    );

    let ram_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            " RAM: {}/{} MB ({} {} MB) ",
            m.ram_used_mb, m.ram_total_mb, l.sys_uptime_process, m.proc_ram_mb
        ));
    f.render_widget(
        live_chart(ram_block, chart_cols[1], &m.ram_history)
            .max(100)
            .style(Style::default().fg(THEME.text_main)),
        chart_cols[1],
    );

    let net_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            " {}: {:.0} msg/s | {:.1} KB/s ",
            state.lang.chart_traffic_prefix,
            m.in_per_sec + m.out_per_sec,
            (m.bytes_in_per_sec + m.bytes_out_per_sec) / 1024.0
        ));
    f.render_widget(
        live_chart(net_block, chart_cols[2], &m.msg_rate_history)
            .style(Style::default().fg(THEME.highlight)),
        chart_cols[2],
    );
}

fn live_chart<'a>(block: Block<'a>, area: Rect, history: &[u64]) -> Sparkline<'a> {
    let width = usize::from(block.inner(area).width);
    Sparkline::default()
        .block(block)
        .direction(RenderDirection::RightToLeft)
        .data(history.iter().rev().take(width).copied())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{buffer::Buffer, widgets::Widget};

    #[test]
    fn newest_sample_stays_at_right_edge_before_and_after_scrolling() {
        let area = Rect::new(0, 0, 5, 3);
        for (samples, expected) in [
            (&[8][..], "  █"),
            (&[8, 4][..], " █▄"),
            (&[16, 4, 8, 2][..], "▄█▂"),
        ] {
            let mut buf = Buffer::empty(area);
            live_chart(Block::bordered(), area, samples).render(area, &mut buf);
            let row: String = (1..4).map(|x| buf[(x, 1)].symbol()).collect();
            assert_eq!(row, expected);
        }
    }
}
