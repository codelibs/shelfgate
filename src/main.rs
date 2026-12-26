use std::error::Error;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use shelfgate::config::Users;
use shelfgate::gcs::auth::create_key;
use shelfgate::metrics::Metrics;
use shelfgate::server::{App, Listeners, run};
use shelfgate::storage::{Storage, fsck};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

/// Serve plain directories over the S3 and Google Cloud Storage APIs.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// Directory whose subdirectories are the buckets.
    #[arg(long, env = "SHELFGATE_DATA_DIR", default_value = "/data", global = true)]
    data_dir: PathBuf,
    #[command(flatten)]
    credentials: Credentials,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Args)]
struct Credentials {
    /// Access key of the administrator.
    #[arg(long, env = "SHELFGATE_ACCESS_KEY", requires = "secret_key", global = true)]
    access_key: Option<String>,
    /// Secret key of the administrator. Prefer the environment variable: arguments are visible to other users.
    #[arg(
        long,
        env = "SHELFGATE_SECRET_KEY",
        hide_env_values = true,
        requires = "access_key",
        global = true
    )]
    secret_key: Option<String>,
    /// TOML file with more users and public buckets.
    #[arg(long, env = "SHELFGATE_CONFIG", global = true)]
    config: Option<String>,
}

impl Credentials {
    fn load(self) -> Result<Users, String> {
        // Compose files pass unset variables as empty strings.
        let set = |s: Option<String>| s.filter(|s| !s.is_empty());
        let config = set(self.config).map(PathBuf::from);
        Users::load(set(self.access_key).zip(set(self.secret_key)), config.as_deref())
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run the server (default).
    Serve(Serve),
    /// Compare files with their metadata.
    Fsck {
        /// Read every file and compare it with its recorded checksum.
        #[arg(long)]
        verify: bool,
        /// Remove orphaned and refresh outdated metadata. Never changes files. The server must be stopped.
        #[arg(long)]
        repair: bool,
    },
    /// Print a service-account key file for Google Cloud Storage clients.
    GcsKey {
        /// Access key of the user the key acts as.
        #[arg(long = "user")]
        user: String,
        /// URL under which clients reach the GCS port, such as http://localhost:9001.
        #[arg(long)]
        endpoint: String,
    },
    /// Ask a running server on this host whether it is healthy.
    Healthcheck {
        #[arg(long, env = "SHELFGATE_S3_ADDR", default_value = "0.0.0.0:9000")]
        s3_addr: String,
    },
}

#[derive(Args)]
struct Serve {
    #[arg(long, env = "SHELFGATE_S3_ADDR", default_value = "0.0.0.0:9000")]
    s3_addr: String,
    /// Set to an empty string to turn GCS off.
    #[arg(long, env = "SHELFGATE_GCS_ADDR", default_value = "0.0.0.0:9001")]
    gcs_addr: String,
    /// Prometheus metrics, without authentication. Set to an empty string to turn them off.
    #[arg(long, env = "SHELFGATE_METRICS_ADDR", default_value = "0.0.0.0:9002")]
    metrics_addr: String,
    /// Accept virtual-hosted-style S3 requests for <bucket>.<domain>.
    #[arg(long, env = "SHELFGATE_DOMAIN")]
    domain: Option<String>,
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_env("SHELFGATE_LOG")
                .unwrap_or_else(|_| EnvFilter::new("info"))
                // Its debug messages contain valid signatures.
                .add_directive("s3s::ops::signature=info".parse().expect("a valid directive")),
        )
        .init();
    // Without a subcommand, parse again as `serve` so that its options and variables apply.
    let cli = Cli::parse();
    let command = cli.command.unwrap_or_else(|| match Cli::parse_from(["shelfgate", "serve"]).command {
        Some(command) => command,
        None => unreachable!("`serve` was given"),
    });
    let result = match command {
        Command::Serve(options) => serve(cli.data_dir, cli.credentials, options),
        Command::Fsck { verify, repair } => return check(&cli.data_dir, fsck::Options { verify, repair }),
        Command::GcsKey { user, endpoint } => issue_key(&cli.data_dir, cli.credentials, &user, &endpoint),
        Command::Healthcheck { s3_addr } => healthcheck(&s3_addr),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("shelfgate: {e}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn serve(data_dir: PathBuf, credentials: Credentials, options: Serve) -> Result<(), Box<dyn Error>> {
    let users = credentials.load()?;
    let mut storage = open(&data_dir)?;
    storage.lock_exclusive()?;
    storage.recover()?;
    let listeners = Listeners {
        s3: bind(&options.s3_addr).await?.ok_or("the S3 address is empty")?,
        gcs: bind(&options.gcs_addr).await?,
        metrics: bind(&options.metrics_addr).await?,
    };
    let domain = options.domain.filter(|d| !d.is_empty());
    let app = Arc::new(App { storage: Arc::new(storage), users, metrics: Metrics::default(), domain });
    let (mut terminate, mut interrupt) = (signal(SignalKind::terminate())?, signal(SignalKind::interrupt())?);
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        data_dir = %data_dir.display(),
        s3 = options.s3_addr,
        gcs = options.gcs_addr,
        metrics = options.metrics_addr,
        "ready"
    );
    run(app, listeners, async move {
        tokio::select! { _ = terminate.recv() => {}, _ = interrupt.recv() => {} }
    })
    .await?;
    Ok(())
}

async fn bind(address: &str) -> Result<Option<TcpListener>, String> {
    if address.is_empty() {
        return Ok(None);
    }
    TcpListener::bind(address).await.map(Some).map_err(|e| format!("cannot listen on {address}: {e}"))
}

fn open(data_dir: &std::path::Path) -> Result<Storage, String> {
    Storage::open(data_dir).map_err(|e| format!("cannot use data directory {}: {e}", data_dir.display()))
}

/// Exits with 1 when something is left to fix, 2 when the check itself failed.
fn check(data_dir: &std::path::Path, options: fsck::Options) -> ExitCode {
    let check = || -> Result<_, Box<dyn Error>> {
        let mut storage = open(data_dir)?;
        if options.repair {
            storage.lock_exclusive()?;
        }
        Ok(storage.fsck(options)?)
    };
    let report = match check() {
        Ok(report) => report,
        Err(e) => {
            eprintln!("shelfgate: {e}");
            return ExitCode::from(2);
        }
    };
    for p in &report.problems {
        let kind = format!("{:?}", p.kind).to_lowercase();
        println!("{kind}\t{}{}", p.path.display(), if p.repaired { "\trepaired" } else { "" });
    }
    println!(
        "{} objects ({} without checksums), {} problems, {} repaired",
        report.objects,
        report.without_checksums,
        report.problems.len(),
        report.problems.iter().filter(|p| p.repaired).count()
    );
    if report.is_clean() { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}

fn issue_key(
    data_dir: &std::path::Path,
    credentials: Credentials,
    user: &str,
    endpoint: &str,
) -> Result<(), Box<dyn Error>> {
    if credentials.load()?.secret_key(user).is_none() {
        return Err(format!("there is no user with access key {user:?}").into());
    }
    println!("{}", create_key(&open(data_dir)?, user, endpoint)?);
    Ok(())
}

/// For container health checks, since the image has no shell or curl.
fn healthcheck(address: &str) -> Result<(), Box<dyn Error>> {
    use std::io::{Read, Write};
    use std::net::{IpAddr, Ipv4Addr, TcpStream, ToSocketAddrs};
    let mut address = address.to_socket_addrs()?.next().ok_or("the S3 address is empty")?;
    if address.ip().is_unspecified() {
        address.set_ip(IpAddr::V4(Ipv4Addr::LOCALHOST));
    }
    let timeout = std::time::Duration::from_secs(5);
    let mut stream = TcpStream::connect_timeout(&address, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    if response.starts_with("HTTP/1.1 200") { Ok(()) } else { Err("not healthy".into()) }
}
