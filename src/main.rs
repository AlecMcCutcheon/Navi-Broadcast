use anyhow::Result;
use navi_broadcast::{config, store, web};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let command = args.get(1).map(String::as_str).unwrap_or("serve");
    let cfg = config::Config::from_env();
    match command {
        "serve" => web::serve(cfg).await?,
        "token" => {
            let store = store::Store::open(&cfg.data_dir)?;
            match store.admin() {
                Some(admin) => println!(
                    "Admin account '{}' is already set up. The first-run token is no longer needed.",
                    admin.username
                ),
                None => {
                    let token = web::ensure_setup_token(&store)?;
                    println!("Navi-Broadcast first-run setup token: {token}");
                }
            }
        }
        "version" | "--version" | "-V" => println!("navi-broadcast {}", env!("CARGO_PKG_VERSION")),
        other => {
            eprintln!("Unknown command '{other}'. Usage: navi-broadcast [serve|token|version]");
            std::process::exit(2);
        }
    }
    Ok(())
}
