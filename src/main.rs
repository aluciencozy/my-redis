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

type Store = Arc<Mutex<Database>>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut port = 6379;

    while let Some(arg) = args.next() {
        match arg.to_str().context("expected a UTF-8 argument")? {
            "--port" => {
                let value = args.next().context("--port requires a port number")?;
                let value = value.to_str().context("--port requires a UTF-8 value")?;
                port = value
                    .trim()
                    .parse::<u16>()
                    .with_context(|| format!("invalid port number {value:?}"))?;
            }
            unknown_arg => bail!("unknown argument: {unknown_arg}"),
        }
    }

    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    let store: Store = Arc::new(Mutex::new(Database::new()));

    loop {
        let (socket, _) = listener
            .accept()
            .await
            .context("failed to accept a connection")?;
        let store = Arc::clone(&store);

        tokio::spawn(async move {
            if let Err(err) = handle_connection(socket, store).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle_connection(stream: TcpStream, store: Store) -> Result<(), HandlerError> {
    let mut handler = RespHandler::new(stream);
    let mut client = ClientState::new();

    let result = connection_loop(&mut client, &store, &mut handler).await;

    clear_watch_state(&mut store.lock().unwrap(), &mut client);

    result
}

async fn connection_loop(
    client: &mut ClientState,
    store: &Store,
    handler: &mut RespHandler,
) -> Result<(), HandlerError> {
    while let Some(request) = handler.read_value().await? {
        let reply = match commands::command_reply(request, store, client).await {
            Ok(reply) => reply,
            Err(error) => error.into_reply(),
        };

        handler.write_reply(&reply.encode()).await?
    }

    Ok(())
}
