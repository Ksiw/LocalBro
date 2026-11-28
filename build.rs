use std::path::Path;

fn main() {
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "windows" && Path::new("icon.rc").is_file() && Path::new("icon.ico").is_file() {
        let _ = embed_resource::compile("icon.rc", embed_resource::NONE);
    }
}
