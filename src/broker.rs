use crate::mqtt_session::MqttSession;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::RwLock;

// Simple MQTT broker node in the cluster
pub struct BrokerNode {
    pub id: usize,
    pub sessions: Arc<RwLock<HashMap<String, MqttSession>>>,
}

impl BrokerNode {
    pub fn new(id: usize) -> Self {
        Self {
            id,
            sessions: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn handle_connection(&self, mut stream: TcpStream, client_ip: String) {
        let mut buffer = [0u8; 1024];

        println!(
            "[Broker {}] Handling connection from {}",
            self.id, client_ip
        );

        match stream.read(&mut buffer).await {
            Ok(n) if n > 0 => {
                let msg = String::from_utf8_lossy(&buffer[..n]);

                // Simple MQTT CONNECT packet parsing (simplified)
                if msg.starts_with("CONNECT") {
                    let parts: Vec<&str> = msg.split('|').collect();
                    let client_id = parts.get(1).unwrap_or(&"unknown").to_string();

                    // Check if session exists on this broker
                    let mut sessions = self.sessions.write().await;

                    if let Some(session) = sessions.get_mut(&client_id) {
                        session.message_count += 1;
                        println!(
                            "[Broker {}] Resuming session for {} (msg count: {})",
                            self.id, client_id, session.message_count
                        );
                        let response = format!(
                            "CONNACK|SESSION_PRESENT|Broker{}|Count:{}\n",
                            self.id, session.message_count
                        );
                        let _ = stream.write_all(response.as_bytes()).await;
                    } else {
                        // New session
                        let session = MqttSession {
                            client_id: client_id.clone(),
                            broker_id: self.id,
                            message_count: 1,
                        };
                        sessions.insert(client_id.clone(), session);

                        println!("[Broker {}] New session for {}", self.id, client_id);

                        let response = format!("CONNACK|NEW_SESSION|Broker{}|Count:1\n", self.id);
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                }
            }
            _ => println!("[Broker {}] Connection Closed", self.id),
        }
    }
}
