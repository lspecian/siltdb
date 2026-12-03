use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use clap::{Args, Parser, Subcommand};
use datafusion::arrow::util::pretty::pretty_format_batches;
use siltdb::bench;
use siltdb::config::Config;
use siltdb::engine::Engine;
use siltdb::server::Server;

// DataFusion allocates many short-lived buffers from every worker thread;
// mimalloc handles that pattern markedly better than the system allocator.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(name = "siltdb", version, about)]
struct Cli {
    /// TOML config file. Built-in defaults are used when omitted.
    #[arg(short, long, global = true, value_name = "FILE")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run SQL statements and print their results.
    Query(QueryArgs),
    /// Serve SQL over the PostgreSQL wire protocol.
    Serve(ServeArgs),
    /// Generate a synthetic star-schema dataset and benchmark queries on it.
    #[command(subcommand)]
    Bench(BenchCommand),
    /// Read a password on standard input and print it as a SCRAM-SHA-256
    /// verifier for `password_hash` in the config file.
    HashPassword,
}

/// Reads one line, the password, and prints its verifier.
fn hash_password() -> Result<()> {
    use std::io::{BufRead, IsTerminal, Write};
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        eprint!("password: ");
        std::io::stderr().flush()?;
    }
    let mut password = String::new();
    stdin
        .lock()
        .read_line(&mut password)
        .context("reading the password")?;
    let password = password.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        return Err(anyhow!("no password given on standard input"));
    }
    println!("{}", siltdb::server::hash_password(password));
    Ok(())
}

#[derive(Subcommand)]
enum BenchCommand {
    /// Write the dataset as Parquet files.
    Generate {
        /// Directory to write the dataset into.
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,

        /// Dataset size: scale 1 is one million sales rows.
        #[arg(long, default_value_t = 1.0, value_name = "N")]
        scale: f64,
    },
    /// Run the query suite and report latency and memory usage.
    Run {
        /// Directory holding a generated dataset.
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,

        /// Runs per query: the first is reported as cold, the rest as warm.
        #[arg(long, default_value_t = 5, value_name = "N")]
        iterations: usize,

        /// Run only this query. Repeatable; see `bench list`.
        #[arg(long = "query", value_name = "NAME")]
        queries: Vec<String>,
    },
    /// List the queries in the suite.
    List,
}

#[derive(Args)]
struct ServeArgs {
    /// Address to bind. Overrides `server.host` from the config file.
    #[arg(long)]
    host: Option<String>,

    /// Port to listen on. Overrides `server.port` from the config file.
    #[arg(short, long)]
    port: Option<u16>,

    /// Serve Prometheus metrics over HTTP on this port. Overrides
    /// `server.metrics_port` from the config file.
    #[arg(long, value_name = "PORT")]
    metrics_port: Option<u16>,
}

#[derive(Args)]
struct QueryArgs {
    /// SQL to run. Separate multiple statements with `;`.
    #[arg(required_unless_present = "file", conflicts_with = "file")]
    sql: Option<String>,

    /// Read the SQL from a file instead.
    #[arg(short, long, value_name = "FILE")]
    file: Option<PathBuf>,

    /// Register a Parquet file or directory as a table. Repeatable.
    #[arg(short, long = "table", value_name = "NAME=LOCATION", value_parser = parse_table)]
    tables: Vec<(String, String)>,
}

fn parse_table(arg: &str) -> Result<(String, String)> {
    match arg.split_once('=') {
        Some((name, location)) if !name.is_empty() && !location.is_empty() => {
            Ok((name.to_string(), location.to_string()))
        }
        _ => Err(anyhow!("expected NAME=LOCATION, got `{arg}`")),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if let Command::HashPassword = cli.command {
        return hash_password();
    }
    let config = match &cli.config {
        Some(path) => Config::load(path)?,
        None => Config::default(),
    };
    let engine = Engine::new(&config).await?;

    match cli.command {
        Command::Query(args) => run_query(&engine, args).await,
        Command::Serve(args) => {
            let mut server_config = config.server;
            if let Some(host) = args.host {
                server_config.host = host;
            }
            if let Some(port) = args.port {
                server_config.port = port;
            }
            if let Some(port) = args.metrics_port {
                server_config.metrics_port = Some(port);
            }
            serve(engine, &server_config).await
        }
        Command::Bench(command) => run_bench(&engine, command).await,
        Command::HashPassword => hash_password(),
    }
}

async fn run_bench(engine: &Engine, command: BenchCommand) -> Result<()> {
    match command {
        BenchCommand::Generate { dir, scale } => {
            let dataset = bench::Dataset::for_scale(scale)?;
            let started = Instant::now();
            // Generation is CPU-bound and blocking; keep it off the runtime.
            let generated = tokio::task::spawn_blocking({
                let dir = dir.clone();
                move || bench::generate(&dir, &dataset)
            })
            .await
            .context("dataset generator task failed")??;

            let sizes = &generated.dataset;
            println!(
                "wrote {} files ({:.1} MiB) to {} in {:.2}s",
                generated.files,
                generated.bytes as f64 / (1024.0 * 1024.0),
                dir.display(),
                started.elapsed().as_secs_f64(),
            );
            println!(
                "sales: {} rows in {} files; customers: {}; products: {}; stores: {}; dates: {}",
                sizes.sales,
                sizes.sales_files,
                sizes.customers,
                sizes.products,
                sizes.stores,
                sizes.dates,
            );
            Ok(())
        }
        BenchCommand::Run {
            dir,
            iterations,
            queries,
        } => {
            let queries = bench::select_queries(&queries)?;
            bench::register_tables(engine, &dir).await?;

            println!("{}", bench::report_header());
            let mut measurements = Vec::with_capacity(queries.len());
            for query in queries {
                let measurement = bench::run_query(engine, query, iterations).await?;
                println!("{}", bench::report_row(&measurement));
                measurements.push(measurement);
            }
            println!("{}", bench::report_totals(&measurements));
            Ok(())
        }
        BenchCommand::List => {
            for query in bench::QUERIES {
                println!("{:<24}{}", query.name, query.description);
            }
            Ok(())
        }
    }
}

async fn serve(engine: Engine, config: &siltdb::config::ServerConfig) -> Result<()> {
    let server = Server::bind(Arc::new(engine), config).await?;
    eprintln!(
        "siltdb listening on {} (PostgreSQL wire protocol, {})",
        server.local_addr()?,
        server.security()
    );
    if let Some(address) = server.metrics_addr()? {
        eprintln!("metrics at http://{address}/metrics");
    }
    tokio::select! {
        result = server.run() => result,
        signal = shutdown_signal() => {
            signal.context("waiting for shutdown signal")?;
            eprintln!("shutting down");
            Ok(())
        }
    }
}

/// Resolves on Ctrl-C, or on SIGTERM so `docker stop` and systemd shut the
/// server down promptly.
async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

async fn run_query(engine: &Engine, args: QueryArgs) -> Result<()> {
    let sql = match (args.sql, args.file) {
        (Some(sql), _) => sql,
        (None, Some(path)) => std::fs::read_to_string(&path)
            .with_context(|| format!("reading SQL file {}", path.display()))?,
        (None, None) => return Err(anyhow!("no SQL given")),
    };
    for (name, location) in &args.tables {
        engine.register_parquet(name, location).await?;
    }

    for statement in engine.parse(&sql)? {
        let started = Instant::now();
        let batches = engine.execute(statement).await?.collect().await?;
        let elapsed = started.elapsed();

        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        if rows > 0 {
            println!("{}", pretty_format_batches(&batches)?);
        }
        eprintln!("{rows} row(s) in {:.3}s", elapsed.as_secs_f64());
    }
    Ok(())
}
