use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

use crate::commands::{ClientState, CommandResponse, clear_watch_state};
use crate::db::Database;
use crate::replication::handshake;
use crate::resp::{HandlerError, RespHandler};

mod commands;
mod db;
mod replication;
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

struct Replica {
    sender: mpsc::UnboundedSender<Bytes>,
    acknowledged_offset: Arc<AtomicU64>,
}

struct ReplicationState {
    replication_id: String,
    offset: u64,
    replicas: Vec<Replica>,
}

impl ReplicationState {
    fn acknowledged_count(&self, target_offset: u64) -> usize {
        self.replicas
            .iter()
            .filter(|r| {
                !r.sender.is_closed()
                    && r.acknowledged_offset.load(Ordering::Relaxed) >= target_offset
            })
            .count()
    }
}

struct ServerState {
    db: Mutex<Database>,
    config: Config,
    replication: Mutex<ReplicationState>,
    replication_notify: Notify,
}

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
                    bail!("--replicaof requires a host and a port");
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

    let state = Arc::new(ServerState {
        db: Mutex::new(Database::new()),
        config,
        replication_notify: Notify::new(),
        replication: Mutex::new(ReplicationState {
            replication_id: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string(),
            offset: 0,
            replicas: Vec::new(),
        }),
    });

    let address = SocketAddr::from(([127, 0, 0, 1], state.config.port));
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;

    // if replica, perform handshake and establish master loop to receive writes from master
    if let Some(master) = &state.config.replicaof {
        let mut handler = handshake(master, state.config.port).await?;
        let state = Arc::clone(&state);

        tokio::spawn(async move {
            if let Err(err) = replication::master_loop(&mut handler, &state).await {
                eprintln!("master connection error: {err}");
            }
        });
    };

    loop {
        let (socket, _) = listener
            .accept()
            .await
            .context("failed to accept a connection")?;

        let state = Arc::clone(&state);

        tokio::spawn(async move {
            if let Err(err) = handle_connection(socket, &state).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle_connection(stream: TcpStream, state: &ServerState) -> Result<(), HandlerError> {
    let mut handler = RespHandler::new(stream);
    let mut client = ClientState::new();

    let result = connection_loop(&mut client, state, &mut handler).await;

    clear_watch_state(&mut state.db.lock().unwrap(), &mut client);

    result
}

async fn connection_loop(
    client: &mut ClientState,
    state: &ServerState,
    handler: &mut RespHandler,
) -> Result<(), HandlerError> {
    while let Some(frame) = handler.read_frame().await? {
        match commands::command_reply(frame, state, client).await {
            Ok(CommandResponse::Reply(reply)) => handler.write_frame(&reply.encode()).await?,
            Ok(CommandResponse::FullResync(reply)) => {
                let (tx, rx) = mpsc::unbounded_channel();

                let replica = Replica {
                    sender: tx,
                    acknowledged_offset: Arc::new(AtomicU64::new(0)),
                };

                let acknowledged_offset = Arc::clone(&replica.acknowledged_offset);
                state.replication.lock().unwrap().replicas.push(replica);

                handler.write_frame(&reply.encode()).await?;
                replication::send_rdb(handler).await?;

                return replication::replica_loop(
                    handler,
                    rx,
                    &acknowledged_offset,
                    &state.replication_notify,
                )
                .await;
            }
            Ok(CommandResponse::ReplicationAck(reply)) => {
                handler.write_frame(&reply.encode()).await?
            }
            Err(error) => handler.write_frame(&error.into_reply().encode()).await?,
        }
    }

    Ok(())
}
