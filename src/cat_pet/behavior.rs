//! Cat pet tick state machine and mouse interaction handling.

use std::time::{Duration, Instant};

use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::Rect;

use super::state::{CatMood, CatPet, EyeExpr};

impl CatPet {
    pub fn tick(&mut self, bounds: Rect) {
        if bounds.width < 16 || bounds.height < 8 {
            return;
        }
        if let Some(until) = self.support_bubble_until {
            if Instant::now() >= until {
                self.support_bubble_until = None;
            }
        }
        if self.last_shake_decay.elapsed() >= Duration::from_millis(500) {
            self.shake_energy = self.shake_energy.saturating_sub(2);
            self.last_shake_decay = Instant::now();
        }

        self.frame = self.frame.wrapping_add(1);
        self.update_eye_and_tail();

        if self.mood == CatMood::Carried {
            return;
        }

        self.state_ticks = self.state_ticks.saturating_add(1);

        let (w, h) = self.sprite_dims();
        let old_h = h;
        let min_x = bounds.x + 1;
        let max_x = bounds.right().saturating_sub(w + 1).max(min_x);
        let min_y = bounds.y + 3;
        let max_y = bounds.bottom().saturating_sub(h + 2).max(min_y);
        self.x = self.x.clamp(min_x, max_x);
        self.y = self.y.clamp(min_y, max_y);

        match self.mood {
            CatMood::Jump => {
                let target_y = self.jump_target_y.unwrap_or(self.y);
                match self.state_ticks {
                    1 => {
                        self.jump_height = 1;
                    }
                    2 => {
                        self.jump_height = 2;
                        self.y = ((self.jump_start_y as u32 + target_y as u32) / 2) as u16;
                    }
                    3 => {
                        self.jump_height = 1;
                        self.y = target_y;
                    }
                    _ => {
                        self.jump_height = 0;
                        self.y = target_y;
                        self.jump_target_y = None;
                        self.vy = 0;
                        self.mood = CatMood::Walk;
                        self.state_ticks = 0;
                    }
                }
                self.step_horiz(min_x, max_x);
            }
            CatMood::Walk => {
                self.vy = 0;
                if self.frame.is_multiple_of(3) {
                    self.step_horiz(min_x, max_x);
                }
                if self.state_ticks > 12 {
                    let r = self.next_rand() % 12;
                    self.state_ticks = 0;
                    if r < 5 {
                        self.mood = CatMood::Sleep;
                    } else if r < 9 {
                        self.mood = CatMood::Sit;
                    } else if r < 11 {
                        self.mood = CatMood::Lick;
                    } else {
                        self.start_jump_to_shelf(min_y, max_y);
                    }
                }
            }
            CatMood::Hunt => {
                if let Some((cx, cy)) = self.last_cursor {
                    let dx = cx as i16 - (self.x as i16 + 6);
                    self.vx = dx.signum();
                    if self.vx != 0 {
                        self.facing_right = self.vx > 0;
                    }
                    if self.frame.is_multiple_of(2) && dx.abs() > 4 {
                        self.step_horiz(min_x, max_x);
                    }
                    if dx.abs() <= 6 && self.state_ticks >= 3 {
                        if !self.next_rand().is_multiple_of(3) {
                            self.jump_start_y = self.y;
                            let target_y = self
                                .shelves
                                .iter()
                                .min_by_key(|&&sy| sy.abs_diff(cy))
                                .copied()
                                .unwrap_or(cy);
                            self.jump_target_y =
                                Some(target_y.saturating_sub(4).clamp(min_y, max_y));
                            self.mood = CatMood::Jump;
                            self.state_ticks = 0;
                            self.jump_height = 0;
                        } else {
                            self.mood = CatMood::Sit;
                            self.state_ticks = 0;
                        }
                        return;
                    }
                }
                if self.state_ticks > 14 {
                    self.mood = CatMood::Sit;
                    self.state_ticks = 0;
                }
            }
            CatMood::Sit => {
                if self.state_ticks > 22 {
                    let r = self.next_rand() % 12;
                    self.state_ticks = 0;
                    if r < 5 {
                        self.mood = CatMood::Sleep;
                    } else if r < 7 {
                        self.mood = CatMood::Lick;
                    } else if r == 7 {
                        self.mood = CatMood::Stretch;
                    } else if r < 11 {
                        self.vx = if self.next_rand() & 1 == 0 { 1 } else { -1 };
                        self.facing_right = self.vx >= 0;
                        self.mood = CatMood::Walk;
                    } else {
                        self.start_jump_to_shelf(min_y, max_y);
                    }
                }
            }
            CatMood::Lick => {
                if self.state_ticks > 18 {
                    self.state_ticks = 0;
                    self.mood = CatMood::Sit;
                }
            }
            CatMood::Stretch => {
                if self.state_ticks > 8 {
                    self.state_ticks = 0;
                    if self.next_rand().is_multiple_of(2) {
                        self.mood = CatMood::Sit;
                    } else {
                        self.vx = if self.next_rand() & 1 == 0 { 1 } else { -1 };
                        self.facing_right = self.vx >= 0;
                        self.mood = CatMood::Walk;
                    }
                }
            }
            CatMood::Sleep => {
                if self.state_ticks > 24 {
                    self.state_ticks = 0;
                    self.mood = CatMood::Stretch;
                }
            }
            CatMood::Carried => {}
        }

        if !matches!(self.mood, CatMood::Jump | CatMood::Carried) {
            self.snap_bottom_to_shelf(old_h, bounds);
        }
    }

    fn step_horiz(&mut self, min_x: u16, max_x: u16) {
        let nx = (self.x as i16 + self.vx).clamp(min_x as i16, max_x as i16) as u16;
        if nx == min_x || nx == max_x {
            self.vx = -self.vx;
            self.facing_right = self.vx >= 0;
        }
        self.x = nx;
    }

    /// Returns `(event_handled, needs_redraw)`.
    pub fn handle_mouse(&mut self, mouse: MouseEvent, bounds: Rect) -> (bool, bool) {
        let col = mouse.column;
        let row = mouse.row;
        let sprite = self.sprite_rect(bounds);
        let on_cat = col >= sprite.x
            && col < sprite.right()
            && row >= sprite.y
            && row < sprite.bottom();

        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) if on_cat => {
                self.drag_origin = Some((col, row));
                self.mood = CatMood::Carried;
                self.jump_height = 0;
                self.jump_target_y = None;
                return (true, true);
            }
            MouseEventKind::Drag(MouseButton::Left) if self.mood == CatMood::Carried => {
                let (w, h) = self.sprite_dims();
                let min_x = bounds.x + 1;
                let max_x = bounds.right().saturating_sub(w + 1).max(min_x);
                let min_y = bounds.y + 3;
                let max_y = bounds.bottom().saturating_sub(h + 2).max(min_y);
                self.x = col.saturating_sub(4).clamp(min_x, max_x);
                self.y = row.clamp(min_y, max_y);
                return (true, true);
            }
            MouseEventKind::Up(MouseButton::Left) if self.mood == CatMood::Carried => {
                let clicked = self.drag_origin.is_some_and(|(ox, oy)| {
                    ox.abs_diff(col) <= 1 && oy.abs_diff(row) <= 1
                });
                self.drag_origin = None;
                self.mood = CatMood::Sit;
                self.state_ticks = 0;
                let min_y = bounds.y + 3;
                let max_y = bounds.bottom().saturating_sub(5).max(min_y);
                self.snap_to_nearest_shelf(min_y, max_y);
                if clicked {
                    self.support_bubble_until = Some(Instant::now() + Duration::from_secs(7));
                }
                return (true, true);
            }
            MouseEventKind::Moved => {
                let dist_to_cat = col.abs_diff(sprite.x + 5) + row.abs_diff(sprite.y + 1);
                if let Some((px, py)) = self.last_cursor {
                    let speed = px.abs_diff(col) + py.abs_diff(row);
                    if speed >= 4 && dist_to_cat <= 14 {
                        self.shake_energy = self.shake_energy.saturating_add(3);
                    }
                }
                self.last_cursor = Some((col, row));

                if self.shake_energy >= 8 && self.mood != CatMood::Carried {
                    self.shake_energy = 0;
                    self.vx = if col >= sprite.x + 5 { -2 } else { 2 };
                    self.facing_right = self.vx > 0;
                    let min_y = bounds.y + 3;
                    let max_y = bounds.bottom().saturating_sub(5).max(min_y);
                    self.start_jump_to_shelf(min_y, max_y);
                    return (false, true);
                }

                if dist_to_cat > 5
                    && dist_to_cat <= 18
                    && matches!(self.mood, CatMood::Sit | CatMood::Walk)
                    && self.next_rand().is_multiple_of(12)
                {
                    let old_h = self.sprite_dims().1;
                    self.mood = CatMood::Hunt;
                    self.state_ticks = 0;
                    self.snap_bottom_to_shelf(old_h, bounds);
                    return (false, true);
                }

                if self.mood == CatMood::Sit
                    && dist_to_cat <= 32
                    && !self.next_rand().is_multiple_of(3)
                {
                    let center_x = sprite.x + 5;
                    let target_eye = if col + 3 < center_x {
                        EyeExpr::LookLeft
                    } else if col > center_x + 3 {
                        EyeExpr::LookRight
                    } else {
                        EyeExpr::Normal
                    };
                    if self.eye != target_eye {
                        self.eye = target_eye;
                        self.eye_ticks = 0;
                        return (false, true);
                    }
                }
            }
            _ => {}
        }
        (false, false)
    }
}
