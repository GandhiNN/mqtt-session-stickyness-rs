// Represents an MQTT session stored in a broker
#[derive(Clone, Debug)]
pub struct MqttSession {
    pub client_id: String,
    pub broker_id: usize,
    pub message_count: usize,
}
