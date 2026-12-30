use std::process::ExitCode;

use borrow_mon::config::AppConfig;
use borrow_mon::types::ALL_POOLS;

fn main() -> ExitCode {
    match AppConfig::load_from_cli_and_env() {
        Ok(cfg) => {
            println!(
                "borrow_mon config ready: listen={} db={} pools={}",
                cfg.listen_addr,
                cfg.db_path,
                ALL_POOLS.len()
            );
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("borrow_mon config error: {err}");
            ExitCode::FAILURE
        }
    }
}
