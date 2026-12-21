//! Records the git commit for the bench reports (`SPOCK_GIT_COMMIT`); "unknown" outside git.

fn git(args: &[&str]) -> Option<String> {
    std::process::Command::new("git")
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=SPOCK_GIT_COMMIT");
    if std::env::var_os("CARGO_FEATURE_BENCH").is_none() {
        return;
    }
    // `-dirty` marks tracked changes (untracked files such as results/ do not count).
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"]).is_some();
    let commit = std::env::var("SPOCK_GIT_COMMIT")
        .ok()
        .or_else(|| {
            git(&["rev-parse", "HEAD"]).map(|c| if dirty { format!("{c}-dirty") } else { c })
        })
        .unwrap_or_else(|| "unknown".into());
    println!("cargo:rustc-env=SPOCK_GIT_COMMIT={commit}");
    // Tracked edits change the dirty flag without touching HEAD; watch the index and sources.
    for p in ["src", "Cargo.toml", "Cargo.lock"] {
        println!("cargo:rerun-if-changed={p}");
    }
    // Watch HEAD, the branch ref it names, and packed-refs; only existing paths (a missing path reruns every build).
    let mut refs = vec!["HEAD".to_string(), "packed-refs".to_string()];
    if let Some(r) = git(&["symbolic-ref", "-q", "HEAD"]) {
        refs.push(r);
    }
    for r in refs {
        if let Some(p) = git(&["rev-parse", "--git-path", &r])
            && std::path::Path::new(&p).exists()
        {
            println!("cargo:rerun-if-changed={p}");
        }
    }
}
