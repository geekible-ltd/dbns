use clap::Parser;
use std::path::PathBuf;
use std::process::ExitCode;

/// NDB database server.
#[derive(Parser)]
#[command(name = "ndb-server", version, about)]
struct Args {
    /// Path to the YAML configuration file.
    #[arg(short, long, default_value = "ndb.yaml")]
    config: PathBuf,

    /// Restore a backup directory into `storage.path` before booting —
    /// repeat to apply a full backup followed by incrementals in
    /// order. Refuses to overwrite an existing `data.dbns`.
    /// Sealed archives need `NDB_BACKUP_KEY`.
    #[arg(long)]
    restore: Vec<PathBuf>,

    /// Point-in-time bound for `--restore`: WAL replay stops above
    /// this LSN.
    #[arg(long, requires = "restore")]
    restore_lsn: Option<u64>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let opts = ndb_server::RunOpts {
        restore: args.restore,
        restore_lsn: args.restore_lsn,
    };
    match ndb_server::run_opts(&args.config, opts).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("fatal: {e}");
            ExitCode::FAILURE
        }
    }
}
