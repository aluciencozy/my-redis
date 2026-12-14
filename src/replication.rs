use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::{MasterAddress, resp::RespValue};

pub(super) async fn handshake(master: &MasterAddress) -> anyhow::Result<TcpStream> {
    let mut stream = TcpStream::connect((master.host.as_str(), master.port)).await?;

    let ping = RespValue::Array(vec![RespValue::BulkString(b"PING".to_vec())]);

    stream.write_all(&ping.encode()).await?;

    Ok(stream)
}
