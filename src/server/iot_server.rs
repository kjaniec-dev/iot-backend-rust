use anyhow::Result;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::StatusCode,
    response::{IntoResponse, Json},
    routing::get,
    Router,
};
use std::sync::Arc;
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;
use tracing::{debug, error, info, warn};

use crate::models::IotDataEvent;
use crate::services::{EventsService, LastValueService};

pub struct IotServer {
    events_service: Arc<EventsService>,
    last_value_service: Arc<LastValueService>,
    last_value_receiver: broadcast::Receiver<serde_json::Value>,
}

#[derive(Clone)]
struct AppState {
    events_service: Arc<EventsService>,
    last_value_service: Arc<LastValueService>,
}

impl IotServer {
    pub fn new(
        events_service: Arc<EventsService>,
        last_value_service: Arc<LastValueService>,
        last_value_receiver: broadcast::Receiver<serde_json::Value>,
    ) -> Self {
        Self {
            events_service,
            last_value_service,
            last_value_receiver,
        }
    }

    pub async fn start(self) -> Result<()> {
        let port = std::env::var("SERVER_PORT")
            .unwrap_or_else(|_| "8000".to_string())
            .parse::<u16>()
            .unwrap_or(8000);

        let state = AppState {
            events_service: self.events_service.clone(),
            last_value_service: self.last_value_service.clone(),
        };

        let app = Router::new()
            .route("/events", get(get_events))
            .route("/events/current", get(get_current_events))
            .route("/ws", get(websocket_handler))
            .layer(CorsLayer::permissive())
            .with_state(state);

        let addr = format!("0.0.0.0:{}", port);
        info!("Starting HTTP server on {}", addr);

        let listener = tokio::net::TcpListener::bind(&addr).await?;

        axum::serve(listener, app).await?;

        Ok(())
    }
}

async fn get_events(State(state): State<AppState>) -> impl IntoResponse {
    debug!("GET /events - Fetching all events");

    let events = state.events_service.get_all_events().await;
    (StatusCode::OK, Json(events))
}

async fn get_current_events(State(state): State<AppState>) -> impl IntoResponse {
    debug!("GET /events/current - Fetching current events");

    let events = state.events_service.get_current_events().await;
    (StatusCode::OK, Json(events))
}

async fn websocket_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    info!("WebSocket connection upgrade requested");
    ws.on_upgrade(|socket| handle_websocket(socket, state))
}

async fn handle_websocket(mut socket: WebSocket, state: AppState) {
    info!("WebSocket connection established");

    // Send all current last values to the new client
    let all_values = state.last_value_service.get_all().await;
    for value in all_values {
        if let Ok(json_str) = serde_json::to_string(&value) {
            if socket.send(Message::Text(json_str)).await.is_err() {
                warn!("Failed to send initial data to WebSocket client");
                return;
            }
        }
    }

    // Subscribe to last value updates
    let mut receiver = state.last_value_service.value_sender.subscribe();

    // Handle incoming and outgoing messages
    loop {
        tokio::select! {
            // Handle new last values
            Ok(value) = receiver.recv() => {
                if let Ok(json_str) = serde_json::to_string(&value) {
                    if socket.send(Message::Text(json_str)).await.is_err() {
                        warn!("WebSocket send failed - client disconnected");
                        break;
                    }
                }
            }
            // Handle incoming messages (for heartbeat/pong)
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Ping(data))) => {
                        if socket.send(Message::Pong(data)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        info!("WebSocket connection closed");
                        break;
                    }
                    Some(Err(e)) => {
                        error!("WebSocket error: {}", e);
                        break;
                    }
                    _ => {}
                }
            }
        }
    }

    info!("WebSocket connection terminated");
}
