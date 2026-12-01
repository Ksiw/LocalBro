use std::path::PathBuf;

use crossterm::event::KeyCode;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, List, ListItem, Paragraph};
use ratatui::Frame;

use crate::tui::{EditTarget, MouseAction, TuiState, THEME};

#[derive(Clone)]
pub(super) struct PickerEntry {
    pub name: String,
    pub path: PathBuf,
    pub is_dir: bool,
}

pub(super) struct FilePickerState {
    pub target: EditTarget,
    pub dir_only: bool,
    pub current_dir: PathBuf,
    pub entries: Vec<PickerEntry>,
    pub selected_idx: usize,
}

impl FilePickerState {
    pub fn open(target: EditTarget, initial_path: &str, dir_only: bool) -> Self {
        let start_dir = if !initial_path.trim().is_empty() {
            let p = PathBuf::from(initial_path.trim());
            if p.is_dir() {
                p
            } else if let Some(parent) = p.parent().filter(|d| d.is_dir()) {
                parent.to_path_buf()
            } else {
                std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
            }
        } else {
            std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
        };
        let mut picker = Self {
            target,
            dir_only,
            current_dir: start_dir,
            entries: Vec::new(),
            selected_idx: 0,
        };
        picker.reload();
        picker
    }

    pub fn reload(&mut self) {
        self.entries.clear();
        if let Some(parent) = self.current_dir.parent() {
            self.entries.push(PickerEntry {
                name: "..".to_string(),
                path: parent.to_path_buf(),
                is_dir: true,
            });
        }
        let mut dirs = Vec::new();
        let mut files = Vec::new();
        if let Ok(read_dir) = std::fs::read_dir(&self.current_dir) {
            for entry in read_dir.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().to_string();
                let is_dir = path.is_dir();
                if is_dir {
                    dirs.push(PickerEntry {
                        name,
                        path,
                        is_dir: true,
                    });
                } else if !self.dir_only {
                    files.push(PickerEntry {
                        name,
                        path,
                        is_dir: false,
                    });
                }
            }
        }
        dirs.sort_by_cached_key(|entry| entry.name.to_lowercase());
        files.sort_by_cached_key(|entry| entry.name.to_lowercase());
        self.entries.extend(dirs);
        self.entries.extend(files);
        self.selected_idx = 0;
    }

    pub fn move_up(&mut self) {
        self.selected_idx = self.selected_idx.saturating_sub(1);
    }

    pub fn move_down(&mut self) {
        if self.selected_idx + 1 < self.entries.len() {
            self.selected_idx += 1;
        }
    }
}

pub(super) fn handle_picker_key(
    code: KeyCode,
    state: &mut TuiState,
    backend: &crate::tui::BrokerBackend,
) {
    let Some(mut picker) = state.file_picker.take() else {
        return;
    };
    match code {
        KeyCode::Esc => {
            state.status_line = state.lang.status_edit_cancelled.clone();
            return;
        }
        KeyCode::Up | KeyCode::Char('k') => picker.move_up(),
        KeyCode::Down | KeyCode::Char('j') => picker.move_down(),
        KeyCode::Backspace => {
            if let Some(parent) = picker.current_dir.parent() {
                picker.current_dir = parent.to_path_buf();
                picker.reload();
            }
        }
        KeyCode::Char(' ') if picker.dir_only => {
            let chosen = picker.current_dir.display().to_string();
            crate::tui::apply_path_choice(state, backend, picker.target, chosen);
            return;
        }
        KeyCode::Enter => {
            if let Some(entry) = picker.entries.get(picker.selected_idx).cloned() {
                if entry.is_dir {
                    picker.current_dir = entry.path;
                    picker.reload();
                } else {
                    let chosen = entry.path.display().to_string();
                    crate::tui::apply_path_choice(state, backend, picker.target, chosen);
                    return;
                }
            } else if picker.dir_only {
                let chosen = picker.current_dir.display().to_string();
                crate::tui::apply_path_choice(state, backend, picker.target, chosen);
                return;
            }
        }
        _ => {}
    }
    state.file_picker = Some(picker);
}

pub(super) fn activate_picker_entry(
    state: &mut TuiState,
    backend: &crate::tui::BrokerBackend,
    idx: usize,
) {
    let Some(mut picker) = state.file_picker.take() else {
        return;
    };
    if let Some(entry) = picker.entries.get(idx).cloned() {
        if entry.is_dir {
            picker.current_dir = entry.path;
            picker.reload();
            state.file_picker = Some(picker);
        } else {
            let chosen = entry.path.display().to_string();
            crate::tui::apply_path_choice(state, backend, picker.target, chosen);
        }
    } else {
        state.file_picker = Some(picker);
    }
}

pub(super) fn draw_file_picker_modal(f: &mut Frame, state: &mut TuiState, area: Rect) {
    let Some(picker) = &state.file_picker else {
        return;
    };
    let popup_w = 76.min(area.width.saturating_sub(4));
    let popup_h = 22.min(area.height.saturating_sub(4));
    if popup_w < 20 || popup_h < 10 {
        return;
    }
    let popup_x = area.x + (area.width.saturating_sub(popup_w)) / 2;
    let popup_y = area.y + (area.height.saturating_sub(popup_h)) / 2;
    let popup_area = Rect::new(popup_x, popup_y, popup_w, popup_h);

    f.render_widget(Clear, popup_area);

    let title = if picker.dir_only {
        state.lang.picker_dir_title.as_str()
    } else {
        state.lang.picker_file_title.as_str()
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(Span::styled(title, Style::default().fg(THEME.highlight)))
        .style(Style::default().bg(THEME.bg).fg(THEME.border_active));
    f.render_widget(block, popup_area);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(2),
            Constraint::Min(5),
            Constraint::Length(2),
        ])
        .split(popup_area);

    let dir_line = format!(
        " {}: {}",
        state.lang.picker_folder,
        picker.current_dir.display()
    );
    f.render_widget(
        Paragraph::new(dir_line).style(Style::default().fg(THEME.highlight)),
        inner[0],
    );

    let max_vis = inner[1].height as usize;
    let total = picker.entries.len();
    let offset = if picker.selected_idx >= max_vis && max_vis > 0 {
        picker.selected_idx - max_vis + 1
    } else {
        0
    };

    let items: Vec<ListItem> = picker
        .entries
        .iter()
        .enumerate()
        .skip(offset)
        .take(max_vis)
        .map(|(idx, entry)| {
            let sel = idx == picker.selected_idx;
            let icon = if entry.is_dir { "📁 " } else { "📄 " };
            let prefix = if sel { " ► " } else { "   " };
            let style = if sel {
                Style::default().fg(THEME.highlight).bg(THEME.bg_selected)
            } else if entry.is_dir {
                Style::default().fg(THEME.highlight)
            } else {
                Style::default().fg(THEME.text_main)
            };
            ListItem::new(Line::from(Span::styled(
                format!("{prefix}{icon}{}", entry.name),
                style,
            )))
        })
        .collect();

    f.render_widget(
        List::new(items).style(Style::default().bg(THEME.bg)),
        inner[1],
    );

    let dir_only = picker.dir_only;
    let vis_count = max_vis.min(total.saturating_sub(offset));
    for i in 0..vis_count {
        state.add_click_target(
            Rect::new(inner[1].x, inner[1].y + i as u16, inner[1].width, 1),
            MouseAction::PickerEntry(offset + i),
        );
    }

    let select_btn = format!(" [ {} ] ", state.lang.picker_select_dir);
    let cancel_btn = format!(" [ {} ] ", state.lang.picker_cancel);
    let select_w = select_btn.chars().count() as u16;
    let cancel_w = cancel_btn.chars().count() as u16;

    let mut spans = Vec::new();
    if dir_only {
        spans.push(Span::styled(
            select_btn,
            Style::default().fg(THEME.highlight).bg(THEME.bg_selected),
        ));
        spans.push(Span::raw("  "));
        state.add_click_target(
            Rect::new(inner[2].x, inner[2].y, select_w, 1),
            MouseAction::PickerConfirmDir,
        );
    }
    let cancel_x = if dir_only {
        inner[2].x + select_w + 2
    } else {
        inner[2].x
    };
    spans.push(Span::styled(
        cancel_btn,
        Style::default().fg(THEME.text_light).bg(THEME.bg),
    ));
    state.add_click_target(
        Rect::new(cancel_x, inner[2].y, cancel_w, 1),
        MouseAction::PickerCancel,
    );

    spans.push(Span::styled(
        format!("   {}", state.lang.picker_hint),
        Style::default().fg(THEME.text_dim),
    ));
    f.render_widget(Paragraph::new(Line::from(spans)), inner[2]);
}
