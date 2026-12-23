//! One-shot quarantine replay (`SPRING_PROFILES_ACTIVE=quarantine-replay` in the Spring backend).
//! Exit 0 after a completed run (or dry run), 1 when the settings are rejected or the run fails.

use oht_replay::config::Config;
use oht_replay::kafka::replay;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cfg = match Config::from_env(|name| std::env::var(name).ok()) {
        Ok(c) => c,
        Err(why) => {
            eprintln!("quarantine replay not started: {why}");
            std::process::exit(1);
        }
    };
    match replay(&cfg.settings, cfg.dry_run).await {
        Ok(result) => println!("quarantine replay {}: {result}", if cfg.dry_run { "dry-run" } else { "done" }),
        Err(failure) => {
            eprintln!("quarantine replay failed: {}", failure.describe());
            std::process::exit(1);
        }
    }
}
