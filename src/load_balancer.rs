use crate::broker::{self, BrokerNode};
use std::collections::HashMap;
use std::hash::Hash;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

// Load balancer that routes based on X-Forwarded-For
pub struct LoadBalancer {
    pub brokers: Vec<Arc<BrokerNode>>,
    // Maps client IP to broker ID for session stickyness
    pub ip_to_broker: Arc<RwLock<HashMap<String, usize>>>,
}

impl LoadBalancer {
    pub fn new(broker_count: usize) -> Self {
        let brokers = (0..broker_count)
            .map(|id| Arc::new(BrokerNode::new(id)))
            .collect();

        Self {
            brokers,
            ip_to_broker: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn select_broker(&self, client_ip: &str) -> Arc<BrokerNode> {
        let mut ip_map = self.ip_to_broker.write().await;

        if let Some(&broker_id) = ip_map.get(client_ip) {
            println!(
                "[LoadBalancer] Sticky Routing {} -> Broker {}",
                client_ip, broker_id
            );
            self.brokers[broker_id].clone()
        } else {
            // Hash-based selection for the new clients
            let broker_id = self.hash_ip_to_broker(client_ip);
            ip_map.insert(client_ip.to_string(), broker_id);
            println!(
                "[LoadBalancer] New routing {} -> Broker {}",
                client_ip, broker_id
            );
            self.brokers[broker_id].clone()
        }
    }

    fn hash_ip_to_broker(&self, ip: &str) -> usize {
        // Simple hash function for demonstration
        let sum: usize = ip.bytes().map(|b| b as usize).sum();
        sum % self.brokers.len()
    }

    pub async fn start(&self, addr: &str) {
        let listener = TcpListener::bind(addr).await.unwrap();
        println!("[LoadBalancer] Listening on {}", addr);
        println!(
            "[LoadBalancer] Cluster has {} brokers\n",
            self.brokers.len()
        );

        loop {
            let (stream, socket_addr) = listener.accept().await.unwrap();

            // In a real proxy, this would come from X-Forwarded-For header
            // For this demo, we simulate it from the socket address
            let client_ip = self.extract_client_ip(socket_addr);

            let broker = self.select_broker(&client_ip).await;

            tokio::spawn(async move {
                broker.handle_connection(stream, client_ip).await;
            });
        }
    }

    fn extract_client_ip(&self, addr: SocketAddr) -> String {
        // In a real scenario with WebSocket/HTTP proxy, we'd extract from X-Forwarded-For
        // For this TCP demo, we use the socket IP
        addr.ip().to_string()
    }
}
