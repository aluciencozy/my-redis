use tokio::net::TcpStream;

use crate::Config;
use crate::resp::RespHandler;
use crate::{MasterAddress, resp::RespValue};

pub(super) async fn handshake(
    master: &MasterAddress,
    config: &Config,
) -> anyhow::Result<RespHandler> {
    let stream = TcpStream::connect((master.host.as_str(), master.port)).await?;
    let mut handler = RespHandler::new(stream);

    let ping = RespValue::Array(vec![RespValue::BulkString(b"PING".to_vec())]);

    handler.write_frame(&ping.encode()).await?;

    let _ping_response = handler.read_value().await?;

    let listening_port = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"listening-port".to_vec()),
        RespValue::BulkString(config.port.to_string().into_bytes()),
    ]);

    handler.write_frame(&listening_port.encode()).await?;

    let _listening_port_response = handler.read_value().await?;

    let replica_capabilities = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"capa".to_vec()),
        RespValue::BulkString(b"psync2".to_vec()),
    ]);

    handler.write_frame(&replica_capabilities.encode()).await?;

    let _replica_capabilities_response = handler.read_value().await?;

    Ok(handler)
}
