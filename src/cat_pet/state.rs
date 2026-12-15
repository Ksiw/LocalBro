//! Cat pet state definitions, initialization, eye expressions, and shelf snapping.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use ratatui::layout::Rect;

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
    pub(super) fn as_str(self) -> &'static str {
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
            0..=2 => CatMood::Sleep,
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

    pub(super) fn next_rand(&mut self) -> u32 {
        let mut x = self.rng_state;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.rng_state = x;
        x
    }

    pub(super) fn sprite_dims(&self) -> (u16, u16) {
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
        let cy = self
            .y
            .saturating_sub(self.jump_height)
            .clamp(bounds.y, max_y);
        Rect::new(cx, cy, w, h)
    }

    pub(super) fn update_eye_and_tail(&mut self) {
        self.eye_ticks = self.eye_ticks.saturating_add(1);
        if self.frame.is_multiple_of(4) {
            self.tail_phase = self.tail_phase.wrapping_add(1);
        }
        self.ear_twitch = self.next_rand().is_multiple_of(25);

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
                if self.eye_ticks.is_multiple_of(3) {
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
                    EyeExpr::Blink | EyeExpr::WinkLeft | EyeExpr::WinkRight | EyeExpr::Squint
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

    pub(super) fn snap_bottom_to_shelf(&mut self, old_h: u16, bounds: Rect) {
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

    pub(super) fn snap_to_nearest_shelf(&mut self, min_y: u16, max_y: u16) {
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

    pub(super) fn start_jump_to_shelf(&mut self, min_y: u16, max_y: u16) {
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
            self.jump_target_y =
                Some((self.y as i16 + delta).clamp(min_y as i16, max_y as i16) as u16);
        }
        self.mood = CatMood::Jump;
        self.state_ticks = 0;
        self.jump_height = 0;
    }
}
