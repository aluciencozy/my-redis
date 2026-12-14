use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use tokio::net::{TcpListener, TcpStream};

use crate::commands::{ClientState, clear_watch_state};
use crate::db::Database;
use crate::resp::{HandlerError, RespHandler};

mod commands;
mod db;
mod resp;

struct MasterAddress {
    host: String,
    port: u16,
}

struct Config {
    port: u16,
    replicaof: Option<MasterAddress>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: 6379,
            replicaof: None,
        }
    }
}

type Store = Arc<Mutex<Database>>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut config = Config::default();

    while let Some(arg) = args.next() {
        match arg.to_str().context("expected a UTF-8 argument")? {
            "--port" => {
                let value = args.next().context("--port requires a port number")?;
                let value = value.to_str().context("--port requires a UTF-8 value")?;

                config.port = value
                    .trim()
                    .parse::<u16>()
                    .with_context(|| format!("invalid port number {value:?}"))?;
            }
            "--replicaof" => {
                let value = args
                    .next()
                    .context("--replicaof requires a host and port")?;
                let value = value
                    .to_str()
                    .context("--replicaof requires a UTF-8 value")?;

                let mut iter = value.split_whitespace();

                let (Some(host), Some(port), None) = (iter.next(), iter.next(), iter.next()) else {
                    bail!("--replicaof rqeuires a host and a port");
                };

                let port = port
                    .parse::<u16>()
                    .with_context(|| format!("invalid port number {port:?}"))?;

                config.replicaof = Some(MasterAddress {
                    host: host.to_string(),
                    port,
                })
            }
            unknown_arg => bail!("unknown argument: {unknown_arg}"),
        }
    }

    let address = SocketAddr::from(([127, 0, 0, 1], config.port));
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;

    let store: Store = Arc::new(Mutex::new(Database::new()));
    let config = Arc::new(config);

    loop {
        let (socket, _) = listener
            .accept()
            .await
            .context("failed to accept a connection")?;

        let store = Arc::clone(&store);
        let config = Arc::clone(&config);

        tokio::spawn(async move {
            if let Err(err) = handle_connection(socket, store, config).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle_connection(
    stream: TcpStream,
    store: Store,
    config: Arc<Config>,
) -> Result<(), HandlerError> {
    let mut handler = RespHandler::new(stream);
    let mut client = ClientState::new();

    let result = connection_loop(&mut client, &store, &mut handler, &config).await;

    clear_watch_state(&mut store.lock().unwrap(), &mut client);

    result
}

async fn connection_loop(
    client: &mut ClientState,
    store: &Store,
    handler: &mut RespHandler,
    config: &Arc<Config>,
) -> Result<(), HandlerError> {
    while let Some(request) = handler.read_value().await? {
        let reply = match commands::command_reply(request, store, client, config).await {
            Ok(reply) => reply,
            Err(error) => error.into_reply(),
        };

        handler.write_reply(&reply.encode()).await?
    }

    Ok(())
}
