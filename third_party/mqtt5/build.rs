use std::env;
use std::fs;
use std::path::Path;

const MAX_LINES: usize = 500;

fn main() {
    let manifest_dir = match env::var("CARGO_MANIFEST_DIR") {
        Ok(value) => value,
        Err(_) => return,
    };
    let reactor_dir = Path::new(&manifest_dir).join("src/broker/reactor");
    println!("cargo:rerun-if-changed=src/broker/reactor");
    println!("cargo:rerun-if-changed=build.rs");

    let Ok(entries) = fs::read_dir(&reactor_dir) else {
        return;
    };
    let mut violations = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("rs") {
            continue;
        }
        if let Ok(content) = fs::read_to_string(&path) {
            let count = content.lines().count();
            if count > MAX_LINES {
                violations.push(format!("{} ({count} lines > {MAX_LINES})", path.display()));
            }
        }
    }
    if !violations.is_empty() {
        violations.sort();
        panic!(
            "Reactor source files exceed {MAX_LINES}-line limit:\n{}",
            violations.join("\n")
        );
    }
}
