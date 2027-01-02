use ankurah_core::connector::SendError;
use ankurah_proto as proto;
use ankurah_websocket_stream::{ServerHello, StreamPolicy};
use axum::extract::ws::{Message, WebSocket};
use futures_util::stream::SplitSink;
use futures_util::SinkExt;

type Sender = SplitSink<WebSocket, Message>;

pub enum Connection {
    Initial(Option<(Sender, ServerHello)>),
    Established(super::sender::WebSocketClientSender),
}

impl Connection {
    pub async fn start(mut sender: Sender, presence: proto::Presence, policy: StreamPolicy) -> anyhow::Result<Self> {
        let hello = ServerHello::new(policy);
        let bytes = bincode::serialize(&proto::Message::Presence(presence))?;
        sender.feed(Message::Binary(bytes.into())).await?;
        sender.send(Message::Binary(hello.frame().into())).await?;
        Ok(Self::Initial(Some((sender, hello))))
    }

    pub async fn send(&mut self, message: proto::Message) -> Result<(), SendError> {
        match self {
            Connection::Initial(sender) => {
                if let Ok(data) = bincode::serialize(&message) {
                    if let Some((sender, _)) = sender.as_mut() {
                        sender.send(axum::extract::ws::Message::Binary(data.into())).await.map_err(|_| SendError::Unknown)?;
                        Ok(())
                    } else {
                        Err(SendError::Unknown)
                    }
                } else {
                    Err(SendError::from(anyhow::anyhow!("Serialization error")))
                }
            }
            Connection::Established(peer_sender) => peer_sender.send_message(message),
        }
    }
}
