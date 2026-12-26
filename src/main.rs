use clap::Parser;
use wk3s::cli::{run_cli, Cli};

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = run_cli(cli).await {
        eprintln!("error: {:#}", err);
        std::process::exit(1);
    }
}
