use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};

use crate::resp::{HandlerError, RespHandler};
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
    acknowledged_offset: &AtomicU64,
    replication_notify: &Notify,
) -> Result<(), HandlerError> {
    loop {
        tokio::select! {
            message = rx.recv() => {
                let Some(message) = message else {
                    return Ok(());
                };

                handler.write_frame(&message).await?;
            },

            frame = handler.read_frame() => {
                let Some(frame) = frame? else {
                    return Ok(());
                };

                if let Some(offset) = parse_ack(frame.value) {
                    acknowledged_offset.fetch_max(offset, Ordering::Relaxed);
                    replication_notify.notify_waiters();
                }
            },
        }
    }
}

fn parse_ack(value: RespValue) -> Option<u64> {
    let RespValue::Array(items) = value else {
        return None;
    };

    let [
        RespValue::BulkString(command),
        RespValue::BulkString(subcommand),
        RespValue::BulkString(offset),
    ] = items.as_slice()
    else {
        return None;
    };

    if !command.eq_ignore_ascii_case(b"REPLCONF") || !subcommand.eq_ignore_ascii_case(b"ACK") {
        return None;
    }

    std::str::from_utf8(offset).ok()?.parse().ok()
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

pub(super) fn propagate(state: &ServerState, raw: Bytes) -> u64 {
    let mut replication = state.replication.lock().unwrap();

    // iterates over the replicas, if any failed to send then
    // map the error to false and .retain removes the replica
    replication
        .replicas
        .retain(|replica| replica.sender.send(raw.clone()).is_ok());

    replication.offset += raw.len() as u64;

    replication.offset
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn replica_loop_keeps_the_highest_acknowledged_offset() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut replica = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let mut handler = RespHandler::new(stream);
        let (_tx, rx) = mpsc::unbounded_channel();
        let offset = AtomicU64::new(0);

        for value in ["31", "invalid", "12"] {
            let ack = format!(
                "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{value}\r\n",
                value.len()
            );
            replica.write_all(ack.as_bytes()).await.unwrap();
        }
        replica.shutdown().await.unwrap();

        let notify = Notify::new();
        let notified = notify.notified();
        timeout(
            Duration::from_secs(1),
            replica_loop(&mut handler, rx, &offset, &notify),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(offset.load(Ordering::Relaxed), 31);
        timeout(Duration::from_secs(1), notified).await.unwrap();
    }
}
