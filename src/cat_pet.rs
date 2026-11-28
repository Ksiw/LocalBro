use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::Span;
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};
use ratatui::Frame;

use crate::tui::{copy_to_terminal_clipboard, MouseAction, TuiState, THEME};

pub const DONATE_WALLET_TRC20: &str = "TBGV3TC2SooosFpEnPLhQFXYt8BK79kKnu";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CatMood {
    Sit,
    Walk,
    Sleep,
    Jump,
    Hunt,
    Carried,
    Lick,
    Stretch,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum EyeExpr {
    Normal,
    LookLeft,
    LookRight,
    Wide,
    BigSmall,
    SmallBig,
    WinkLeft,
    WinkRight,
    Blink,
    Cozy,
    Happy,
    HappyOpen,
    HuntLeft,
    HuntRight,
    Squint,
}

impl EyeExpr {
    fn as_str(self) -> &'static str {
        match self {
            Self::Normal => " o.o ",
            Self::LookLeft => "o.o  ",
            Self::LookRight => "  o.o",
            Self::Wide => " O.O ",
            Self::HuntLeft => "O.O  ",
            Self::HuntRight => "  O.O",
            Self::BigSmall => " O.o ",
            Self::SmallBig => " o.O ",
            Self::WinkLeft => " -.o ",
            Self::WinkRight => " o.- ",
            Self::Blink => " -.- ",
            Self::Cozy => " =.= ",
            Self::Happy => " ^.^ ",
            Self::HappyOpen => " ^-^ ",
            Self::Squint => " >.< ",
        }
    }
}

pub struct CatPet {
    pub x: u16,
    pub y: u16,
    pub vx: i16,
    pub vy: i16,
    pub facing_right: bool,
    pub mood: CatMood,
    pub frame: u8,
    pub state_ticks: u16,
    pub jump_height: u16,
    pub jump_start_y: u16,
    pub jump_target_y: Option<u16>,
    pub shelves: Vec<u16>,
    pub last_shelves_key: (u8, u16, u16),
    pub eye: EyeExpr,
    pub eye_ticks: u16,
    pub tail_phase: u8,
    pub ear_twitch: bool,
    pub support_bubble_until: Option<Instant>,
    pub drag_origin: Option<(u16, u16)>,
    pub last_cursor: Option<(u16, u16)>,
    pub shake_energy: u8,
    pub last_shake_decay: Instant,
    pub rng_state: u32,
    pub initialized_pos: bool,
}

impl CatPet {
    pub fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x5A17_C0DE);
        let pid = std::process::id() as u64;
        let mut seed = ((nanos ^ (nanos >> 32) ^ pid.wrapping_mul(0x9E37_79B9)) as u32) | 1;
        if seed == 0 {
            seed = 0x5A17_C0DE;
        }
        Self {
            x: 14,
            y: 12,
            vx: 1,
            vy: 0,
            facing_right: true,
            mood: CatMood::Sleep,
            frame: 0,
            state_ticks: 0,
            jump_height: 0,
            jump_start_y: 12,
            jump_target_y: None,
            shelves: Vec::new(),
            last_shelves_key: (u8::MAX, 0, 0),
            eye: EyeExpr::Blink,
            eye_ticks: 0,
            tail_phase: 0,
            ear_twitch: false,
            support_bubble_until: None,
            drag_origin: None,
            last_cursor: None,
            shake_energy: 0,
            last_shake_decay: Instant::now(),
            rng_state: seed,
            initialized_pos: false,
        }
    }

    pub fn ensure_random_spawn(&mut self, bounds: Rect) {
        if self.initialized_pos || bounds.width < 16 || bounds.height < 8 {
            return;
        }
        self.initialized_pos = true;
        let (w, h) = self.sprite_dims();
        let min_x = bounds.x + 2;
        let max_x = bounds.right().saturating_sub(w + 2).max(min_x);
        let span_x = (max_x - min_x + 1) as u32;
        self.x = min_x + (self.next_rand() % span_x) as u16;

        let min_y = bounds.y + 3;
        let max_y = bounds.bottom().saturating_sub(h + 2).max(min_y);
        if !self.shelves.is_empty() {
            let idx = (self.next_rand() as usize) % self.shelves.len();
            self.y = self.shelves[idx].saturating_sub(3).clamp(min_y, max_y);
        } else {
            let span_y = (max_y - min_y + 1) as u32;
            self.y = min_y + (self.next_rand() % span_y) as u16;
        }

        self.facing_right = self.next_rand() & 1 == 0;
        self.vx = if self.facing_right { 1 } else { -1 };
        self.mood = match self.next_rand() % 5 {
            0 | 1 | 2 => CatMood::Sleep,
            3 => CatMood::Sit,
            _ => CatMood::Walk,
        };
    }

    pub fn is_active_anim(&self) -> bool {
        matches!(
            self.mood,
            CatMood::Walk
                | CatMood::Jump
                | CatMood::Hunt
                | CatMood::Carried
                | CatMood::Lick
                | CatMood::Stretch
        ) || self.support_bubble_until.is_some()
    }

    fn next_rand(&mut self) -> u32 {
        let mut x = self.rng_state;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.rng_state = x;
        x
    }

    fn sprite_dims(&self) -> (u16, u16) {
        match self.mood {
            CatMood::Carried => (11, 5),
            CatMood::Jump => (16, 6),
            CatMood::Walk | CatMood::Stretch => (15, 4),
            CatMood::Sit => (12, 3),
            _ => (15, 3),
        }
    }

    pub fn sprite_rect(&self, bounds: Rect) -> Rect {
        let (w, h) = self.sprite_dims();
        let max_x = bounds.right().saturating_sub(w).max(bounds.x);
        let max_y = bounds.bottom().saturating_sub(h).max(bounds.y);
        let cx = self.x.clamp(bounds.x, max_x);
        let cy = self.y.saturating_sub(self.jump_height).clamp(bounds.y, max_y);
        Rect::new(cx, cy, w, h)
    }

    fn update_eye_and_tail(&mut self) {
        self.eye_ticks = self.eye_ticks.saturating_add(1);
        if self.frame % 4 == 0 {
            self.tail_phase = self.tail_phase.wrapping_add(1);
        }
        self.ear_twitch = self.next_rand() % 25 == 0;

        match self.mood {
            CatMood::Lick => {
                self.eye = EyeExpr::Blink;
            }
            CatMood::Stretch => {
                self.eye = if self.state_ticks < 4 {
                    EyeExpr::Blink
                } else {
                    EyeExpr::Happy
                };
            }
            CatMood::Sleep => {
                if self.eye_ticks > 1 {
                    self.eye_ticks = 0;
                    let r = self.next_rand() % 12;
                    self.eye = match r {
                        0 => EyeExpr::WinkLeft,
                        1 => EyeExpr::WinkRight,
                        2 => EyeExpr::Normal,
                        3 => EyeExpr::BigSmall,
                        4 => EyeExpr::SmallBig,
                        5 => EyeExpr::Cozy,
                        6 => EyeExpr::LookLeft,
                        7 => EyeExpr::LookRight,
                        _ => EyeExpr::Blink,
                    };
                }
            }
            CatMood::Carried => {
                if self.eye_ticks % 3 == 0 {
                    self.eye = match self.next_rand() % 4 {
                        0 => EyeExpr::Squint,
                        1 => EyeExpr::Wide,
                        2 => EyeExpr::Blink,
                        _ => EyeExpr::Normal,
                    };
                }
            }
            CatMood::Hunt => {
                self.eye = if self.facing_right {
                    if self.state_ticks % 4 == 3 {
                        EyeExpr::LookRight
                    } else {
                        EyeExpr::HuntRight
                    }
                } else if self.state_ticks % 4 == 3 {
                    EyeExpr::LookLeft
                } else {
                    EyeExpr::HuntLeft
                };
            }
            CatMood::Jump => {
                self.eye = if self.state_ticks <= 1 {
                    EyeExpr::Happy
                } else {
                    EyeExpr::Wide
                };
            }
            CatMood::Sit | CatMood::Walk => {
                let is_closed = matches!(
                    self.eye,
                    EyeExpr::Blink
                        | EyeExpr::WinkLeft
                        | EyeExpr::WinkRight
                        | EyeExpr::Squint
                );
                let limit = if is_closed { 0 } else { 4 };
                if self.eye_ticks > limit {
                    self.eye_ticks = 0;
                    let r = self.next_rand() % 24;
                    self.eye = match r {
                        0..=3 => EyeExpr::Blink,
                        4 => EyeExpr::WinkLeft,
                        5 => EyeExpr::WinkRight,
                        6 => EyeExpr::Squint,
                        7 => EyeExpr::Cozy,
                        8 => EyeExpr::Happy,
                        9 => EyeExpr::HappyOpen,
                        10 => EyeExpr::Normal,
                        11 => EyeExpr::Wide,
                        12 => EyeExpr::BigSmall,
                        13 => EyeExpr::SmallBig,
                        14..=17 => EyeExpr::LookLeft,
                        18..=21 => EyeExpr::LookRight,
                        _ => {
                            if let Some((cx, _)) = self.last_cursor {
                                let center_x = self.x + 6;
                                if cx + 4 < center_x {
                                    EyeExpr::LookLeft
                                } else if cx > center_x + 4 {
                                    EyeExpr::LookRight
                                } else {
                                    EyeExpr::Normal
                                }
                            } else {
                                EyeExpr::Normal
                            }
                        }
                    };
                }
            }
        }
    }

    fn snap_bottom_to_shelf(&mut self, old_h: u16, bounds: Rect) {
        let (new_w, new_h) = self.sprite_dims();
        let min_x = bounds.x + 1;
        let max_x = bounds.right().saturating_sub(new_w + 1).max(min_x);
        let min_y = bounds.y + 3;
        let max_y = bounds.bottom().saturating_sub(new_h + 1).max(min_y);
        self.x = self.x.clamp(min_x, max_x);

        let bottom_offset = if matches!(self.mood, CatMood::Stretch | CatMood::Hunt) {
            1
        } else {
            0
        };
        let old_bottom = self.y.saturating_add(old_h);
        if self.shelves.is_empty() {
            self.y = old_bottom
                .saturating_add(bottom_offset)
                .saturating_sub(new_h)
                .clamp(min_y, max_y);
            return;
        }
        let mut best_y = old_bottom.saturating_sub(new_h).clamp(min_y, max_y);
        let mut best_dist = u16::MAX;
        for &sy in &self.shelves {
            let d = sy.abs_diff(old_bottom);
            if d < best_dist {
                best_dist = d;
                best_y = sy
                    .saturating_add(bottom_offset)
                    .saturating_sub(new_h)
                    .clamp(min_y, max_y);
            }
        }
        self.y = best_y;
    }

    fn snap_to_nearest_shelf(&mut self, min_y: u16, max_y: u16) {
        if self.shelves.is_empty() {
            return;
        }
        let h = self.sprite_dims().1;
        let mut best_y = self.y;
        let mut best_dist = u16::MAX;
        for &sy in &self.shelves {
            let cy = sy.saturating_sub(h).clamp(min_y, max_y);
            let d = cy.abs_diff(self.y);
            if d < best_dist {
                best_dist = d;
                best_y = cy;
            }
        }
        self.y = best_y;
    }

    fn start_jump_to_shelf(&mut self, min_y: u16, max_y: u16) {
        self.jump_start_y = self.y;
        let h = self.sprite_dims().1;
        let mut candidates: Vec<u16> = self
            .shelves
            .iter()
            .map(|&sy| sy.saturating_sub(h).clamp(min_y, max_y))
            .filter(|&cy| cy.abs_diff(self.y) >= 2)
            .collect();
        candidates.dedup();
        if !candidates.is_empty() {
            let idx = (self.next_rand() as usize) % candidates.len();
            self.jump_target_y = Some(candidates[idx]);
        } else {
            let delta: i16 = if self.y > (min_y + max_y) / 2 { -4 } else { 4 };
            self.jump_target_y = Some((self.y as i16 + delta).clamp(min_y as i16, max_y as i16) as u16);
        }
        self.mood = CatMood::Jump;
        self.state_ticks = 0;
        self.jump_height = 0;
    }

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
                if self.frame % 3 == 0 {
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
                    // Подползает неспеша, с паузами
                    if self.frame % 2 == 0 && dx.abs() > 4 {
                        self.step_horiz(min_x, max_x);
                    }
                    // Подобрался близко — иногда прыгает на курсор, иногда просто садится
                    if dx.abs() <= 6 && self.state_ticks >= 3 {
                        if self.next_rand() % 3 != 0 {
                            self.jump_start_y = self.y;
                            let target_y = if !self.shelves.is_empty() {
                                *self
                                    .shelves
                                    .iter()
                                    .min_by_key(|&&sy| sy.abs_diff(cy))
                                    .unwrap()
                            } else {
                                cy
                            };
                            self.jump_target_y = Some(
                                target_y.saturating_sub(4).clamp(min_y, max_y),
                            );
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
                    if self.next_rand() % 2 == 0 {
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

    /// Возвращает (обработано_ли_событие, нужна_ли_перерисовка)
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

                // Помотыляли курсором рядом — котик пугается и отпрыгивает на другую рамку!
                if self.shake_energy >= 8 && self.mood != CatMood::Carried {
                    self.shake_energy = 0;
                    self.vx = if col >= sprite.x + 5 { -2 } else { 2 };
                    self.facing_right = self.vx > 0;
                    let min_y = bounds.y + 3;
                    let max_y = bounds.bottom().saturating_sub(5).max(min_y);
                    self.start_jump_to_shelf(min_y, max_y);
                    return (false, true);
                }

                // Медленный курсор неподалёку — иногда начинает охотиться
                if dist_to_cat > 5
                    && dist_to_cat <= 18
                    && matches!(self.mood, CatMood::Sit | CatMood::Walk)
                    && (self.next_rand() % 12 == 0)
                {
                    let old_h = self.sprite_dims().1;
                    self.mood = CatMood::Hunt;
                    self.state_ticks = 0;
                    self.snap_bottom_to_shelf(old_h, bounds);
                    return (false, true);
                }

                // Когда сидит — иногда следит глазами за курсором
                if self.mood == CatMood::Sit && dist_to_cat <= 32 && self.next_rand() % 3 != 0 {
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

    fn ears_str(&self) -> &'static str {
        if self.ear_twitch && self.mood != CatMood::Carried {
            if self.frame % 2 == 0 {
                "/\\_/~"
            } else {
                "~\\_/\\"
            }
        } else {
            "/\\_/\\"
        }
    }

    fn sprite_lines(&self) -> Vec<String> {
        let ears = self.ears_str();
        let eyes = self.eye.as_str();

        match self.mood {
            CatMood::Sit => {
                let t_left = match self.tail_phase % 4 {
                    0 => "~~",
                    1 => "~'",
                    2 => "~,",
                    _ => " ~",
                };
                let body = if self.tail_phase % 5 == 0 {
                    format!("{t_left}(_\\_)    ")
                } else {
                    format!("{t_left}(___)    ")
                };
                vec![
                    format!("    {ears}   "),
                    format!("   ({eyes})  "),
                    body,
                ]
            }
            CatMood::Lick => {
                if self.frame % 2 == 0 {
                    vec![
                        format!("   {ears}   "),
                        "  ( -p- )   ".to_string(),
                        "~~(___|\\_)  ".to_string(),
                    ]
                } else {
                    vec![
                        format!("   {ears}   "),
                        "  ( -.- )   ".to_string(),
                        "~'(___/_)   ".to_string(),
                    ]
                }
            }
            CatMood::Sleep => {
                let z = if self.eye != EyeExpr::Blink {
                    " "
                } else if self.frame % 2 == 0 {
                    "z"
                } else {
                    "Z"
                };
                let tip = match self.tail_phase % 3 {
                    0 => "~~~",
                    1 => "~~'",
                    _ => "~~,",
                };
                vec![
                    format!("     {z}       "),
                    format!(" {ears}       "),
                    format!("({eyes})___{tip}"),
                ]
            }
            CatMood::Carried => {
                let swing = self.frame % 2 == 0;
                let (tl, tr) = if swing { ("~~", "  ") } else { ("  ", "~~") };
                vec![
                    format!("   {ears}   "),
                    format!("  ({eyes})  "),
                    "   )   (   ".to_string(),
                    format!(" {tl}| |{tr}  "),
                    "    \" \"    ".to_string(),
                ]
            }
            CatMood::Stretch => {
                let phase = self.state_ticks % 3;
                let (t_top_r, t_mid_r, t_top_l, t_mid_l) = match phase {
                    0 => ("~", " \\", "~", "/ "),
                    1 => ("\\", " \\", "/", "/ "),
                    _ => ("'", " \\", "'", "/ "),
                };
                if self.facing_right {
                    vec![
                        format!("{t_top_r}   ___  {ears} "),
                        format!("{t_mid_r} /   \\({eyes})"),
                        "  | /   \\ _\\   ".to_string(),
                        "  \"\"     \"  \"  ".to_string(),
                    ]
                } else {
                    vec![
                        format!(" {ears}  ___   {t_top_l}"),
                        format!("({eyes})/   \\ {t_mid_l}"),
                        "   /_ /   \\ |  ".to_string(),
                        "  \"  \"     \"\"  ".to_string(),
                    ]
                }
            }
            CatMood::Walk => {
                let step = self.frame % 4;
                let (top_tail_r, top_tail_l, mid_tail) = match self.tail_phase % 4 {
                    0 => ("~_", "_~", "  "),
                    1 => ("~~", "~~", "  "),
                    2 => ("  ", "  ", "~~"),
                    _ => ("~,", ",~", "  "),
                };
                let body_r = match step {
                    0 => "( _/   __)  ",
                    1 => "(___   __)  ",
                    2 => "( _\\   __)  ",
                    _ => "(__/   __)  ",
                };
                let body_l = match step {
                    0 => "  (__   \\_ )",
                    1 => "  (__   ___)",
                    2 => "  (__   /_ )",
                    _ => "  (__   \\__)",
                };
                let legs_r = match step {
                    0 => "  / \\   / \\    ",
                    1 => "  | \\   / |    ",
                    2 => "  \\ /   \\ /    ",
                    _ => "  | /   \\ |    ",
                };
                let legs_l = match step {
                    0 => "    / \\   / \\  ",
                    1 => "    | \\   / |  ",
                    2 => "    \\ /   \\ /  ",
                    _ => "    | /   \\ |  ",
                };
                if self.facing_right {
                    vec![
                        format!("        {ears} "),
                        format!("{top_tail_r}     ({eyes})"),
                        format!("{mid_tail}{body_r}"),
                        legs_r.to_string(),
                    ]
                } else {
                    vec![
                        format!(" {ears}        "),
                        format!("({eyes})     {top_tail_l}"),
                        format!("{body_l}{mid_tail}"),
                        legs_l.to_string(),
                    ]
                }
            }
            CatMood::Hunt => {
                let (top_tail, mid_tail) = if self.tail_phase % 2 == 0 {
                    ("~'", "  ")
                } else {
                    ("  ", "~~")
                };
                let paws = if self.frame % 2 == 0 {
                    "   \"\"    \"\"    "
                } else {
                    "  \" \"   \" \"    "
                };
                if self.facing_right {
                    vec![
                        format!("{top_tail}     {ears} "),
                        format!("{mid_tail}(___({eyes})"),
                        paws.to_string(),
                    ]
                } else {
                    vec![
                        format!(" {ears}     {top_tail}"),
                        format!("({eyes})___){mid_tail}"),
                        paws.to_string(),
                    ]
                }
            }
            CatMood::Jump => {
                let phase = self.state_ticks.min(3);
                let jumping_up = self.jump_target_y.is_some_and(|ty| ty < self.jump_start_y);
                if jumping_up {
                    if self.facing_right {
                        match phase {
                            0 | 1 => vec![
                                format!("       {ears}   "),
                                format!("     m({eyes}m "),
                                "     /    /    ".to_string(),
                                "  `~~/  /      ".to_string(),
                                "     \"  \"      ".to_string(),
                            ],
                            2 => vec![
                                format!("       {ears}   "),
                                format!("     _({eyes}) "),
                                "   _/ _ m m    ".to_string(),
                                " ,~/ /         ".to_string(),
                                "   \" \"         ".to_string(),
                            ],
                            _ => vec![
                                "               ".to_string(),
                                format!("  |    {ears}   "),
                                format!("  \\___({eyes}) "),
                                "  /     \\\\     ".to_string(),
                                "  \" \"   m m    ".to_string(),
                            ],
                        }
                    } else {
                        match phase {
                            0 | 1 => vec![
                                format!("   {ears}       "),
                                format!(" m{eyes})m     "),
                                "    \\    \\     ".to_string(),
                                "      \\  \\~~'  ".to_string(),
                                "      \"  \"     ".to_string(),
                            ],
                            2 => vec![
                                format!("   {ears}       "),
                                format!(" ({eyes})_     "),
                                "    m m _ \\_   ".to_string(),
                                "         \\ \\~, ".to_string(),
                                "         \" \"   ".to_string(),
                            ],
                            _ => vec![
                                "               ".to_string(),
                                format!("   {ears}    |  "),
                                format!(" ({eyes})___/  "),
                                "     //     \\  ".to_string(),
                                "    m m   \" \"  ".to_string(),
                            ],
                        }
                    }
                } else if self.facing_right {
                    match phase {
                        0 | 1 => vec![
                            "  ~~~___        ".to_string(),
                            format!("    /   \\{ears} "),
                            format!("   m    ({eyes})"),
                            "         \"  \"   ".to_string(),
                            "                ".to_string(),
                            "                ".to_string(),
                        ],
                        2 => vec![
                            "    '~          ".to_string(),
                            "     \\__        ".to_string(),
                            format!("     \\  \\{ears} "),
                            format!("     \" \"({eyes})"),
                            "          \\ \\   ".to_string(),
                            "          \"  \"  ".to_string(),
                        ],
                        _ => vec![
                            "                ".to_string(),
                            "    \\           ".to_string(),
                            format!("     \\___ {ears} "),
                            format!("         ({eyes})"),
                            "      |/ /  | | ".to_string(),
                            "      \"  \"  \" \" ".to_string(),
                        ],
                    }
                } else {
                    match phase {
                        0 | 1 => vec![
                            "        ___~~~  ".to_string(),
                            format!(" {ears}/   \\    "),
                            format!("({eyes})    m   "),
                            "   \"  \"         ".to_string(),
                            "                ".to_string(),
                            "                ".to_string(),
                        ],
                        2 => vec![
                            "          ~'    ".to_string(),
                            "        __/     ".to_string(),
                            format!(" {ears}/  /     "),
                            format!("({eyes})\" \"     "),
                            "   / /          ".to_string(),
                            "  \"  \"          ".to_string(),
                        ],
                        _ => vec![
                            "                ".to_string(),
                            "           /    ".to_string(),
                            format!(" {ears} ___/    "),
                            format!("({eyes})        "),
                            " | |  \\ \\|      ".to_string(),
                            " \" \"  \"  \"      ".to_string(),
                        ],
                    }
                }
            }
        }
    }
}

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

pub(super) fn draw_cat_and_bubble(f: &mut Frame, state: &mut TuiState, bounds: Rect) {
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

pub(super) fn draw_donate_modal(f: &mut Frame, state: &mut TuiState, area: Rect) {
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

pub(super) fn copy_donate_wallet(state: &mut TuiState) {
    copy_to_terminal_clipboard(DONATE_WALLET_TRC20);
    state.status_line = format!("{}: {DONATE_WALLET_TRC20}", state.lang.donate_copied_prefix);
}
