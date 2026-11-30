//! ASCII sprite frames for all cat pet moods and animations.

use super::state::{CatMood, CatPet, EyeExpr};

impl CatPet {
    fn ears_str(&self) -> &'static str {
        if self.ear_twitch && self.mood != CatMood::Carried {
            if self.frame.is_multiple_of(2) {
                "/\\_/~"
            } else {
                "~\\_/\\"
            }
        } else {
            "/\\_/\\"
        }
    }

    pub(super) fn sprite_lines(&self) -> Vec<String> {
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
                let body = if self.tail_phase.is_multiple_of(5) {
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
                if self.frame.is_multiple_of(2) {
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
                } else if self.frame.is_multiple_of(2) {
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
                let swing = self.frame.is_multiple_of(2);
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
                let (top_tail, mid_tail) = if self.tail_phase.is_multiple_of(2) {
                    ("~'", "  ")
                } else {
                    ("  ", "~~")
                };
                let paws = if self.frame.is_multiple_of(2) {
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
            CatMood::Jump => self.jump_sprite_lines(ears, eyes),
        }
    }

    fn jump_sprite_lines(&self, ears: &str, eyes: &str) -> Vec<String> {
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
