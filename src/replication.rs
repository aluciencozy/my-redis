use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::resp::RespHandler;
use crate::{ClientState, CommandResponse, ServerState, commands};
use crate::{MasterAddress, resp::RespValue};

pub(super) async fn handshake(master: &MasterAddress, port: u16) -> anyhow::Result<RespHandler> {
    let stream = TcpStream::connect((master.host.as_str(), master.port)).await?;
    let mut handler = RespHandler::new(stream);

    let ping = RespValue::Array(vec![RespValue::BulkString(b"PING".to_vec())]);

    handler.write_frame(&ping.encode()).await?;

    let response = handler.read_frame().await?.map(|frame| frame.value);

    if response != Some(RespValue::SimpleString(b"PONG".to_vec())) {
        anyhow::bail!("Expected PONG, received {response:?}");
    }

    let listening_port = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"listening-port".to_vec()),
        RespValue::BulkString(port.to_string().into_bytes()),
    ]);

    handler.write_frame(&listening_port.encode()).await?;

    let response = handler.read_frame().await?.map(|frame| frame.value);

    if response != Some(RespValue::SimpleString(b"OK".to_vec())) {
        anyhow::bail!("Expected OK after REPLCONF listening-port, received {response:?}");
    }

    let replica_capabilities = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"capa".to_vec()),
        RespValue::BulkString(b"psync2".to_vec()),
    ]);

    handler.write_frame(&replica_capabilities.encode()).await?;

    let response = handler.read_frame().await?.map(|frame| frame.value);

    if response != Some(RespValue::SimpleString(b"OK".to_vec())) {
        anyhow::bail!("Expected OK after REPLCONF capa, received {response:?}");
    }

    let psync = RespValue::Array(vec![
        RespValue::BulkString(b"PSYNC".to_vec()),
        RespValue::BulkString(b"?".to_vec()),
        RespValue::BulkString(b"-1".to_vec()),
    ]);

    handler.write_frame(&psync.encode()).await?;

    let _response = handler.read_frame().await?;

    handler.read_rdb().await?;

    Ok(handler)
}

pub(super) async fn send_rdb(handler: &mut RespHandler) -> std::io::Result<()> {
    let contents = include_bytes!("../empty.rdb");

    let header = format!("${}\r\n", contents.len());

    handler.write_frame(header.as_bytes()).await?;
    handler.write_frame(contents).await?;

    Ok(())
}

pub(super) async fn replica_loop(
    handler: &mut RespHandler,
    mut rx: mpsc::UnboundedReceiver<Bytes>,
) -> std::io::Result<()> {
    while let Some(message) = rx.recv().await {
        handler.write_frame(&message).await?;
    }

    Ok(())
}

pub(super) async fn master_loop(
    handler: &mut RespHandler,
    state: &ServerState,
) -> anyhow::Result<()> {
    let mut client = ClientState::new();

    while let Some(frame) = handler.read_frame().await? {
        let frame_len = frame.raw.len() as u64;
        let response = commands::command_reply(frame, state, &mut client).await?;

        if let CommandResponse::ReplicationAck(reply) = response {
            handler.write_frame(&reply.encode()).await?;
        }

        state.replication.lock().unwrap().offset += frame_len;
    }

    Ok(())
}

pub(super) fn propagate(state: &ServerState, raw: Bytes) {
    let mut replication = state.replication.lock().unwrap();

    // iterates over the replicas, if any failed to send then
    // map the error to false and .retain removes the replica
    replication
        .replicas
        .retain(|sender| sender.send(raw.clone()).is_ok());

    replication.offset += raw.len() as u64;
}
