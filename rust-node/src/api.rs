use crate::state::NodeState;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};

#[allow(clippy::all)]
pub mod api_proto {
    tonic::include_proto!("api");
}

use api_proto::node_api_server::{NodeApi, NodeApiServer};
use api_proto::{SubscriptionAction, TransactionEvent};

/// gRPC Service implementation for the Node API.
pub struct ApiService {
    /// Shared node state and subscriber registry.
    state: Arc<NodeState>,
}

impl ApiService {
    pub fn new(state: Arc<NodeState>) -> Self {
        Self { state }
    }
}

/// Normalize a subscribed Tron address:
/// - `0x` + 40 hex chars -> `41` + lowercase hex
/// - 40 hex chars -> `41` + lowercase hex
/// - 42 hex chars -> lowercase hex
/// - Base58 (`T...`) -> preserved as-is
fn normalize_addr(addr: &str) -> String {
    let trimmed = addr.trim();
    if let Some(stripped) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        if stripped.len() == 40 && stripped.bytes().all(|b| b.is_ascii_hexdigit()) {
            return format!("41{}", stripped.to_lowercase());
        }
    }
    if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return format!("41{}", trimmed.to_lowercase());
    }
    if trimmed.len() == 42 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return trimmed.to_lowercase();
    }
    trimmed.to_string()
}

#[tonic::async_trait]
impl NodeApi for ApiService {
    type SubscribeStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<TransactionEvent, Status>> + Send>,
    >;

    /// Main entry point for the gRPC bidirectional stream.
    ///
    /// The client sends a stream of SubscriptionActions (ADD/REMOVE addresses).
    /// The server returns a stream of TransactionEvents in JSON format.
    async fn subscribe(
        &self,
        request: Request<Streaming<SubscriptionAction>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let mut stream = request.into_inner();
        // Use unbounded channel so subscriber events are never dropped under burst load
        let (tx, rx) = mpsc::unbounded_channel();

        let session_id = self.state.next_session_id();
        let state = self.state.clone();

        // Spawn a handler to process incoming actions for this session
        tokio::spawn(async move {
            while let Some(result) = stream.next().await {
                match result {
                    Ok(action_req) => {
                        for addr in &action_req.addresses {
                            let addr_key = normalize_addr(addr);

                            match action_req.action() {
                                api_proto::subscription_action::Action::Add => {
                                    state.add_subscriber(session_id, addr_key.clone(), tx.clone());
                                    tracing::info!(
                                        "[Session {}] Subscribed: '{}'",
                                        session_id,
                                        addr_key
                                    );
                                }
                                api_proto::subscription_action::Action::Remove => {
                                    state.remove_subscriber(session_id, &addr_key);
                                    tracing::info!(
                                        "[Session {}] Unsubscribed: '{}'",
                                        session_id,
                                        addr_key
                                    );
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!("[Session {}] Incoming stream error: {}", session_id, e);
                        break;
                    }
                }
            }
            // Cleanup session when stream closes
            state.cleanup_session(session_id);
            tracing::info!(
                "[Session {}] Connection closed, cleaned up subscriptions",
                session_id
            );
        });

        #[allow(clippy::result_large_err)]
        let output_stream = UnboundedReceiverStream::new(rx).map(|event| {
            tracing::debug!(
                "Yielding event to gRPC stream: len={}",
                event.transaction_json.len()
            );
            Ok(event)
        });
        Ok(Response::new(
            Box::pin(output_stream) as Self::SubscribeStream
        ))
    }
}

/// Starts the gRPC API server on the specified address.
pub async fn start_api_server(
    state: Arc<NodeState>,
    addr_str: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let addr = addr_str.parse()?;
    let service = ApiService::new(state);

    tracing::info!("gRPC API server listening on {}", addr);

    tonic::transport::Server::builder()
        .add_service(NodeApiServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
