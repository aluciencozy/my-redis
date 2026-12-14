use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::Config;
use crate::{MasterAddress, resp::RespValue};

pub(super) async fn handshake(
    master: &MasterAddress,
    config: &Config,
) -> anyhow::Result<TcpStream> {
    let mut stream = TcpStream::connect((master.host.as_str(), master.port)).await?;

    let ping = RespValue::Array(vec![RespValue::BulkString(b"PING".to_vec())]);

    stream.write_all(&ping.encode()).await?;

    let mut chunk = [0u8; 512];

    let _ping_response = stream.read(&mut chunk).await?;

    let listening_port = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"listening-port".to_vec()),
        RespValue::BulkString(config.port.to_string().into_bytes()),
    ]);

    stream.write_all(&listening_port.encode()).await?;

    let mut chunk = [0u8; 512];

    let _listening_port_response = stream.read(&mut chunk).await?;

    let replica_capabilities = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"capa".to_vec()),
        RespValue::BulkString(b"psync2".to_vec()),
    ]);

    stream.write_all(&replica_capabilities.encode()).await?;

    let mut chunk = [0u8; 512];

    let _replica_capabilities_response = stream.read(&mut chunk).await?;

    Ok(stream)
}
