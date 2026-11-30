//! Main TUI event loop.

use std::io;
use std::time::{Duration, Instant};

use crossterm::event::{self, Event, KeyEventKind};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::Rect;
use ratatui::Terminal;

use super::backend::BrokerBackend;
use super::state::TuiState;
use super::input::{handle_key, handle_mouse, handle_paste};
use super::render::draw_ui;

pub(super) fn run_event_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) -> io::Result<()> {
    let mut last_tick = Instant::now() - Duration::from_secs(2);
    let mut last_cat_tick = Instant::now();
    let mut needs_redraw = true;

    loop {
        if last_tick.elapsed() >= Duration::from_secs(1) {
            state.poll_backend(backend);
            last_tick = Instant::now();
            needs_redraw = true;
        }

        let cat_interval = if state.cat.is_active_anim() {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(1)
        };
        if last_cat_tick.elapsed() >= cat_interval {
            let size = terminal.size().unwrap_or_default();
            state
                .cat
                .tick(Rect::new(0, 0, size.width, size.height));
            last_cat_tick = Instant::now();
            needs_redraw = true;
        }

        if needs_redraw {
            terminal.draw(|f| draw_ui(f, state, backend))?;
            needs_redraw = false;
        }

        if event::poll(Duration::from_millis(100))? {
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Press => {
                    if handle_key(key, state, backend) {
                        return Ok(());
                    }
                    needs_redraw = true;
                }
                Event::Paste(text) => {
                    handle_paste(&text, state);
                    needs_redraw = true;
                }
                Event::Mouse(mouse) => {
                    let size = terminal.size().unwrap_or_default();
                    let bounds = Rect::new(0, 0, size.width, size.height);
                    if !state.show_donate_modal
                        && !state.show_quit_confirm
                        && !state.show_kill_daemon_confirm
                        && state.file_picker.is_none()
                    {
                        let (cat_consumed, cat_redraw) = state.cat.handle_mouse(mouse, bounds);
                        if cat_redraw {
                            needs_redraw = true;
                        }
                        if cat_consumed {
                            continue;
                        }
                    }
                    if handle_mouse(mouse, state, backend) {
                        if state.should_quit {
                            return Ok(());
                        }
                        needs_redraw = true;
                    }
                }
                Event::Resize(_, _) => {
                    needs_redraw = true;
                }
                _ => {}
            }
        }
    }
}
