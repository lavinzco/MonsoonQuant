use std::process::Command;

fn main() {
    // Cargo rebuilds when source files or the checkout revision change.
    for path in ["src", "Cargo.toml", "Cargo.lock", "build.rs", "../.git/HEAD", "../.git/refs/heads"] {
        println!("cargo:rerun-if-changed={path}");
    }
    let revision = Command::new("git")
        .args(["rev-parse", "--verify", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=BULK_BUILD_REVISION={revision}");
}
