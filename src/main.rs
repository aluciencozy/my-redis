use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use tokio::net::{TcpListener, TcpStream};

use crate::db::Database;
use crate::resp::{HandlerError, RespHandler};

mod commands;
mod db;
mod resp;

type Store = Arc<Mutex<Database>>;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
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
    let mut transaction = None;
    let mut watched_keys = HashSet::new();

    while let Some(request) = handler.read_value().await? {
        let reply =
            match commands::command_reply(request, &store, &mut transaction, &mut watched_keys)
                .await
            {
                Ok(reply) => reply,
                Err(error) => error.into_reply(),
            };

        handler.write_reply(&reply.encode()).await?
    }

    Ok(())
}
