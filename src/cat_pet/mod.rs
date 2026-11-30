//! Desktop-pet cat widget: state machine, ASCII sprites, mouse interaction, and rendering.

mod art;
mod behavior;
mod render;
mod state;

pub(crate) use render::{copy_donate_wallet, draw_cat_and_bubble, draw_donate_modal};
pub use state::CatPet;
