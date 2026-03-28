use rumqttc::{AsyncClient, EventLoop, MqttOptions, QoS};

pub struct MqttClient {
    client: AsyncClient,
}

impl MqttClient {
    pub async fn new(host: &str, port: u16, username: Option<&str>, password: Option<&str>) -> (Self, EventLoop) {
        let mut mqttoptions = MqttOptions::new("mqtt_exporter", host, port);
        if let (Some(user), Some(pass)) = (username, password) {
            mqttoptions.set_credentials(user, pass);
        }
        let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);
    
        (MqttClient { client }, eventloop)
    }

    pub async fn subscribe(&self, topic: &str) {
        self.client.subscribe(topic, QoS::AtMostOnce).await.unwrap();
    }

    pub async fn subscribe_all<'a, T>(&self, topics: T) where T: IntoIterator<Item = &'a String> {
        for topic in topics {
            self.subscribe(topic).await;
        }
    }
}
