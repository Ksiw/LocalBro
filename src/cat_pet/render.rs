//! Ratatui rendering for the cat pet, speech bubble, and donate modal.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::Span;
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};
use ratatui::Frame;

use crate::tui::{copy_to_terminal_clipboard, MouseAction, TuiState, THEME};

use super::state::{CatMood, DONATE_WALLET_TRC20};

fn scan_horizontal_shelves(f: &mut Frame, bounds: Rect) -> Vec<u16> {
    let buf = f.buffer_mut();
    let mut shelves = Vec::new();
    let y_start = bounds.y + 5;
    let y_end = bounds.bottom().saturating_sub(2);
    for y in y_start..y_end {
        let mut h_count = 0u16;
        for x in bounds.x..bounds.right() {
            let sym = buf[(x, y)].symbol();
            if sym == "─" || sym == "═" {
                h_count += 1;
                if h_count >= 10 {
                    shelves.push(y);
                    break;
                }
            }
        }
    }
    shelves
}

pub(crate) fn draw_cat_and_bubble(f: &mut Frame, state: &mut TuiState, bounds: Rect) {
    let shelves_key = (state.tab as u8, bounds.width, bounds.height);
    if state.cat.last_shelves_key != shelves_key {
        state.cat.shelves = scan_horizontal_shelves(f, bounds);
        state.cat.last_shelves_key = shelves_key;
    }
    state.cat.ensure_random_spawn(bounds);
    let rect = state.cat.sprite_rect(bounds);
    let lines = state.cat.sprite_lines();
    let cat_color = match state.cat.mood {
        CatMood::Jump | CatMood::Hunt => Color::Rgb(224, 150, 84),
        CatMood::Sleep => Color::Rgb(156, 102, 58),
        _ => Color::Rgb(204, 132, 72),
    };

    let buf = f.buffer_mut();
    let clear_style = Style::default().bg(THEME.bg);
    let cat_style = Style::default().fg(cat_color).bg(THEME.bg);

    for (dy, text) in lines.iter().enumerate() {
        let y = rect.y + dy as u16;
        if y >= bounds.bottom() {
            break;
        }
        let mut first: Option<usize> = None;
        let mut last: usize = 0;
        let mut total_chars: usize = 0;
        for (dx, ch) in text.chars().enumerate() {
            total_chars = dx + 1;
            if ch != ' ' {
                if first.is_none() {
                    first = Some(dx);
                }
                last = dx;
            }
        }
        if let Some(f_idx) = first {
            let pad_start = f_idx.saturating_sub(1);
            let pad_end = (last + 1).min(total_chars.saturating_sub(1));
            for dx in pad_start..=pad_end {
                let x = rect.x + dx as u16;
                if x < bounds.right() {
                    buf.set_string(x, y, " ", clear_style);
                }
            }
            for (dx, ch) in text.chars().enumerate() {
                if ch == ' ' {
                    continue;
                }
                let x = rect.x + dx as u16;
                if x < bounds.right() {
                    buf.set_string(x, y, ch.encode_utf8(&mut [0; 4]), cat_style);
                }
            }
        }
    }

    if state.cat.support_bubble_until.is_some() {
        let label = state.lang.donate_badge.as_str();
        let bw = 18u16;
        let bx = if rect.x + bw < bounds.right() {
            rect.x
        } else {
            bounds.right().saturating_sub(bw + 1)
        };
        let by = if rect.y > bounds.y + 3 {
            rect.y - 1
        } else {
            rect.bottom().min(bounds.bottom().saturating_sub(1))
        };
        buf.set_string(
            bx,
            by,
            label,
            Style::default().fg(THEME.highlight).bg(THEME.bg_selected),
        );
        state.add_click_target(Rect::new(bx, by, bw, 1), MouseAction::OpenDonateModal);
    }
}

pub(crate) fn draw_donate_modal(f: &mut Frame, state: &mut TuiState, area: Rect) {
    let w = 60.min(area.width.saturating_sub(4));
    let h = 11.min(area.height.saturating_sub(4));
    if w < 30 || h < 9 {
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
            state.lang.donate_title.as_str(),
            Style::default().fg(THEME.highlight),
        ))
        .style(Style::default().bg(THEME.bg).fg(THEME.border_active));
    f.render_widget(block, popup);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(2),
            Constraint::Length(2),
            Constraint::Length(3),
            Constraint::Min(0),
        ])
        .split(popup);

    f.render_widget(
        Paragraph::new(state.lang.donate_prompt.as_str())
            .style(Style::default().fg(THEME.text_light)),
        inner[0],
    );
    f.render_widget(
        Paragraph::new(format!(" {DONATE_WALLET_TRC20}"))
            .style(Style::default().fg(THEME.highlight)),
        inner[1],
    );

    let btn_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(55),
            Constraint::Length(2),
            Constraint::Percentage(43),
        ])
        .split(inner[2]);

    crate::tui::draw_tui_button(f, btn_cols[0], state.lang.donate_copy_btn.as_str(), true);
    crate::tui::draw_tui_button(f, btn_cols[2], state.lang.donate_close_btn.as_str(), false);

    state.add_click_target(btn_cols[0], MouseAction::DonateCopy);
    state.add_click_target(btn_cols[2], MouseAction::DonateClose);
}

pub(crate) fn copy_donate_wallet(state: &mut TuiState) {
    copy_to_terminal_clipboard(DONATE_WALLET_TRC20);
    state.status_line = format!("{}: {DONATE_WALLET_TRC20}", state.lang.donate_copied_prefix);
}
