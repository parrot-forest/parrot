use bincode::error::DecodeError;
use rumqttc::{Client, Event, Incoming, MqttOptions, QoS};
use serde::{Deserialize, Serialize};
use std::convert::TryFrom;
use std::thread;
use std::time::{Duration, SystemTime};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Message {
    i: usize,
    time: SystemTime,
}

impl From<&Message> for Vec<u8> {
    fn from(value: &Message) -> Self {
        bincode::serde::encode_to_vec(value, bincode::config::legacy()).unwrap()
    }
}

impl From<Message> for Vec<u8> {
    fn from(value: Message) -> Self {
        Vec::from(&value)
    }
}

impl TryFrom<&[u8]> for Message {
    type Error = DecodeError;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        let (message, consumed) =
            bincode::serde::decode_from_slice(value, bincode::config::legacy())?;
        if consumed != value.len() {
            return Err(DecodeError::Other("trailing MQTT message bytes"));
        }
        Ok(message)
    }
}

#[test]
fn legacy_message_and_invalid_frames() {
    let message = Message {
        i: 42,
        time: SystemTime::UNIX_EPOCH + Duration::new(7, 9),
    };
    // bincode 1.3.3 uses fixed little-endian integers for serialize().
    let bytes = [42, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0];
    assert_eq!(Vec::from(&message), bytes);
    assert_eq!(Message::try_from(bytes.as_slice()).unwrap(), message);
    assert_eq!(Vec::from(message), bytes);
    for len in 0..bytes.len() {
        assert!(Message::try_from(&bytes[..len]).is_err());
    }
    let mut extra = bytes.to_vec();
    extra.push(0);
    assert!(Message::try_from(extra.as_slice()).is_err());
}

fn main() {
    let mqqt_opts = MqttOptions::new("test-1", "localhost", 1883);

    let (client, mut connection) = Client::new(mqqt_opts, 10);
    client.subscribe("hello/rumqtt", QoS::AtMostOnce).unwrap();
    thread::spawn(move || {
        for i in 0..10 {
            let message = Message {
                i,
                time: SystemTime::now(),
            };

            client
                .publish("hello/rumqtt", QoS::AtLeastOnce, false, message)
                .unwrap();
            thread::sleep(Duration::from_millis(100));
        }
    });

    // Iterate to poll the eventloop for connection progress
    for notification in connection.iter().flatten() {
        if let Event::Incoming(Incoming::Publish(packet)) = notification {
            match Message::try_from(packet.payload.as_ref()) {
                Ok(message) => println!("Payload = {message:?}"),
                Err(error) => println!("Error = {error}"),
            }
        }
    }
}
