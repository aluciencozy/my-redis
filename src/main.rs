use std::num::ParseIntError;
use std::sync::{Arc, Mutex};

use tokio::net::{TcpListener, TcpStream};

use crate::commands::{ClientState, clear_watch_state};
use crate::db::Database;
use crate::resp::{HandlerError, RespHandler};

mod commands;
mod db;
mod resp;

type Store = Arc<Mutex<Database>>;

#[tokio::main]
async fn main() -> Result<(), ParseIntError> {
    let mut args = std::env::args().skip(1);
    let mut port: u16 = 6379;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => {
                // Consume the next argument and parse it
                port = match args.next() {
                    Some(port) => port.trim().parse::<u16>()?,
                    None => panic!("Please specify a port number"),
                };
            }
            unknown_arg => {
                // Handle unknown arguments
                panic!("Unknown argument: {unknown_arg}");
            }
        }
    }

    let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let store: Store = Arc::new(Mutex::new(Database::new()));

    loop {
        let (socket, _) = listener.accept().await.unwrap();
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
