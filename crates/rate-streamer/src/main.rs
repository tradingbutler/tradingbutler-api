use common::cli::Command;
use log::info;
use rate_streamer::RateStreamer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let env = common::env::Env::init()?;

    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install rustls crypto provider");

    match common::cli::parse().command {
        Command::Version => {
            println!("{}", common::VERSION);
            Ok(())
        }
        Command::Healthcheck => common::health::check(&env.http_host, env.http_port).await,
        Command::Start => {
            env_logger::init();
            info!("starting rate-streamer {}", common::VERSION);
            let svc = RateStreamer::init(&env).await?;
            svc.start().await
        }
    }
}
