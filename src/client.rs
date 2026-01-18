use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

// MQTT client simulator
pub async fn mqtt_client(addr: &str, client_id: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(addr).await?;

    // Send simplified MQTT CONNECT
    let connect_msg = format!("CONNECT|{}", client_id);
    stream.write_all(connect_msg.as_bytes()).await?;

    // Read response
    let mut buffer = [0u8; 1024];
    let n = stream.read(&mut buffer).await?;

    Ok(String::from_utf8_lossy(&buffer[..n]).to_string())
}
