use rumqttc::{AsyncClient, EventLoop, MqttOptions, QoS};

pub struct MqttClient {
    pub client: AsyncClient,
}

impl MqttClient {
    pub async fn new(
        host: &str,
        port: u16,
        username: Option<&str>,
        password: Option<&str>,
    ) -> (Self, EventLoop) {
        let mut mqtt_options = MqttOptions::new("mqtt_exporter", host, port);
        if let (Some(user), Some(pass)) = (username, password) {
            mqtt_options.set_credentials(user, pass);
        }
        let (client, event_loop) = AsyncClient::new(mqtt_options, 10);

        (MqttClient { client }, event_loop)
    }

    pub async fn subscribe(&self, topic: &str) {
        self.client.subscribe(topic, QoS::AtMostOnce).await.unwrap();
    }

    pub async fn subscribe_all<'a, T>(&self, topics: T)
    where
        T: IntoIterator<Item = &'a str> + Iterator<Item = &'a str>,
    {
        for topic in topics {
            self.subscribe(topic).await;
        }
    }
}
