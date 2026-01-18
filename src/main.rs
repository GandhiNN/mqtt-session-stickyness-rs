use mqtt_x_forwarded_for::{client::mqtt_client, load_balancer::LoadBalancer};
use std::sync::Arc;

#[tokio::main]
async fn main() {
    println!("=== MQTT Cluster Session Stickiness Demo ===\n");

    // Create load balancer with 3 broker nodes
    let lb = Arc::new(LoadBalancer::new(3));

    // Start load balancer in the background
    let lb_clone = lb.clone();
    tokio::spawn(async move {
        lb_clone.start("127.0.0.1:1883").await;
    });

    // Give server time to start
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("--- Test 1: Multiple Connections from same client ---");
    for i in 1..=3 {
        println!("\nConnection attempt {}", i);
        match mqtt_client("127.0.0.1:1883", "client_alice").await {
            Ok(response) => println!("Response: {}", response.trim()),
            Err(e) => println!("Error: {}", e),
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    }

    println!("\n--- Test 2: Different Clients ---");
    for client in ["client_bob", "client_charlie"] {
        println!("\nConnecting as {}", client);
        match mqtt_client("127.0.0.1:1883", client).await {
            Ok(response) => println!("Response: {}", response.trim()),
            Err(e) => println!("Error: {}", e),
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    }

    println!("\n--- Test 3: Alice reconnecting (should show session resume) ---");
    match mqtt_client("127.0.0.1:1883", "client_alice").await {
        Ok(response) => println!("Response: {}", response.trim()),
        Err(e) => println!("Error: {}", e),
    }

    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;

    println!("\n=== Demo Complete ===");
    println!("\nKey Takeaways:");
    println!("1. X-Forwarded-For (simulated as client IP) determines broker selection");
    println!("2. Same client IP always routes to same broker (session stickiness)");
    println!("3. Sessions are maintained per-broker, so sticky routing is essential");
    println!("4. Without stickiness, clients would lose session state on reconnection");
}
