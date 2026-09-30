use tracing::Level;

#[tokio::main]
async fn main() {
    let opts = Options::new();

    tracing_subscriber::FmtSubscriber::builder()
        .with_max_level(opts.level)
        .with_line_number(true)
        .init();
    let config = std::fs::read_to_string(&opts.cfg_file).unwrap();

    holo_core::MessageSubsystem::new::<holo_tcp_fabric::TcpManager>(&config)
        .await
        .unwrap()
        .run()
        .await;
}

struct Options {
    cfg_file: String,
    level: Level,
}

impl Options {
    fn new() -> Self {
        let matches = clap::builder::Command::new("Holo")
            .version(env!("CARGO_PKG_VERSION"))
            .arg(
                clap::arg!(config: <FILE> "TOML file containing runtime configuration")
                    .required(true),
            )
            .arg(
                clap::Arg::new("verbose")
                    .short('v')
                    .long("verbose")
                    .action(clap::ArgAction::SetTrue),
            )
            .arg(
                clap::Arg::new("trace")
                    .short('T')
                    .long("trace")
                    .action(clap::ArgAction::SetTrue),
            )
            .get_matches();

        let verbose;
        if matches.get_flag("trace") {
            verbose = Level::TRACE;
        } else if matches.get_flag("verbose") {
            verbose = Level::DEBUG;
        } else {
            verbose = Level::INFO;
        }

        Self {
            cfg_file: matches
                .get_one::<String>("config")
                .expect("Requires config")
                .clone(),
            level: verbose,
        }
    }
}
