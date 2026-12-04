use axum::{
    Extension, Router,
    response::{
        Html,
        sse::{Event, KeepAlive, Sse},
    },
    routing::get,
};
use futures::stream::{self, Stream};
use rumqttc::{AsyncClient, Event as MqttEvent, Incoming, MqttOptions, QoS, Transport};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    convert::Infallible,
    env,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use zerocopy::{
    FromBytes, Immutable, KnownLayout,
    big_endian::{F32, F64},
};

#[derive(Clone, Serialize)]
struct FixPayload {
    id: String,
    lat: f64,
    lon: f64,
    speed_knots: f32,
    true_course: f32,
    satellites: u8,
}

#[derive(Clone, Serialize)]
struct VertexPayload {
    id: String,
    lat: f64,
    lon: f64,
}

#[derive(Clone, Serialize)]
struct StatusPayload {
    id: String,
    online: bool,
}

enum IncomingEvent {
    Fix(FixPayload),
    Vertex(VertexPayload),
    Status(StatusPayload),
}

#[derive(Clone)]
enum SseMessage {
    Fix(String),
    Vertex(String),
    Status(String),
}

type StatusStore = Arc<RwLock<HashMap<String, bool>>>;

#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, KnownLayout)]
struct IncomingGpsFix {
    pub lat: F64,
    pub lon: F64,
    pub speed_knots: F32,
    pub hdop: F32,
    pub satellites: u8,
    pub true_course: F32,
    pub magnetic_course: F32,
}

#[derive(Deserialize)]
struct StatusJson {
    online: Option<bool>,
    status: Option<String>,
}

/// Interprets text or JSON payloads to determine if the boat is online.
fn parse_status_payload(payload: &[u8]) -> Option<bool> {
    let text = std::str::from_utf8(payload).ok()?.trim();
    match text.to_ascii_lowercase().as_str() {
        "online" | "1" | "true" | "on" | "connected" => return Some(true),
        "offline" | "0" | "false" | "off" | "disconnected" => return Some(false),
        _ => {}
    }

    if let Ok(parsed) = serde_json::from_str::<StatusJson>(text) {
        if let Some(online) = parsed.online {
            return Some(online);
        }
        if let Some(status) = parsed.status {
            return match status.trim().to_ascii_lowercase().as_str() {
                "online" | "1" | "true" | "on" | "connected" => Some(true),
                "offline" | "0" | "false" | "off" | "disconnected" => Some(false),
                _ => None,
            };
        }
    }

    None
}

/// Calculates the distance in metres between two coordinates (Haversine formula)
fn haversine_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let r = 6_371_000.0; // Raio médio da Terra em metros
    let d_lat = (lat2 - lat1).to_radians();
    let d_lon = (lon2 - lon1).to_radians();
    let lat1_rad = lat1.to_radians();
    let lat2_rad = lat2.to_radians();

    let a =
        (d_lat / 2.0).sin().powi(2) + lat1_rad.cos() * lat2_rad.cos() * (d_lon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());

    r * c
}

async fn subscribe_topics(client: &AsyncClient) {
    let topics = ["frota/+/gps", "frota/+/status"];
    for topic in topics {
        if let Err(e) = client.subscribe(topic, QoS::AtMostOnce).await {
            eprintln!("Failed to subscribe to topic {}: {:?}", topic, e);
        }
    }
}

#[tokio::main]
async fn main() {
    let (tx, _rx) = broadcast::channel::<SseMessage>(256);
    let (event_tx, mut event_rx) = mpsc::channel::<IncomingEvent>(1024);
    let status_store: StatusStore = Arc::new(RwLock::new(HashMap::new()));

    let tx_batcher = tx.clone();
    let status_store_mqtt = status_store.clone();

    // Task 1: Continuous reading from the MQTT broker
    tokio::spawn(async move {
        let host = env::var("MQTT_HOST").expect("MQTT_HOST environment variable not defined");
        let port: u16 = env::var("MQTT_PORT")
            .unwrap_or_else(|_| "8883".into())
            .parse()
            .expect("MQTT_PORT must be a valid number");
        let user = env::var("MQTT_USER").expect("MQTT_USER environment variable not defined");
        let pass = env::var("MQTT_PASS").expect("MQTT_PASS environment variable not defined");

        let mut mqttoptions = MqttOptions::new("vela-dashboard", &host, port);
        mqttoptions.set_keep_alive(Duration::from_secs(60));
        mqttoptions.set_credentials(&user, pass);
        mqttoptions.set_transport(Transport::tls_with_default_config());

        let (client, mut eventloop) = AsyncClient::new(mqttoptions, 200);
        subscribe_topics(&client).await;

        let mut last_vertices: HashMap<String, (f64, f64)> = HashMap::new();

        loop {
            match eventloop.poll().await {
                Ok(MqttEvent::Incoming(Incoming::Publish(p))) => {
                    let mut parts = p.topic.rsplit('/');
                    let msg_type = parts.next().unwrap_or("");
                    let boat_id = parts.next().unwrap_or("unknown").to_string();

                    match msg_type {
                        "gps" => {
                            if let Ok(gps) = IncomingGpsFix::ref_from_bytes(&p.payload) {
                                let lat = gps.lat.get();
                                let lon = gps.lon.get();

                                if !lat.is_finite() || !lon.is_finite() {
                                    continue;
                                }

                                // 1. Send Fix to the batcher
                                let _ = event_tx.try_send(IncomingEvent::Fix(FixPayload {
                                    id: boat_id.clone(),
                                    lat,
                                    lon,
                                    speed_knots: gps.speed_knots.get(),
                                    satellites: gps.satellites,
                                    true_course: gps.true_course.get(),
                                }));

                                // 2. Checks distance (> 3m) and sends Vertex to the batcher
                                let should_emit_vertex = match last_vertices.get(&boat_id) {
                                    Some(&(prev_lat, prev_lon)) => {
                                        haversine_meters(prev_lat, prev_lon, lat, lon) > 3.0
                                    }
                                    None => true,
                                };

                                if should_emit_vertex {
                                    last_vertices.insert(boat_id.clone(), (lat, lon));
                                    let _ =
                                        event_tx.try_send(IncomingEvent::Vertex(VertexPayload {
                                            id: boat_id,
                                            lat,
                                            lon,
                                        }));
                                }
                            } else {
                                eprintln!("failed on parsing GPS data from tópico '{}'", p.topic);
                            }
                        }
                        "status" => {
                            if let Some(online) = parse_status_payload(&p.payload) {
                                if let Ok(mut store) = status_store_mqtt.write() {
                                    store.insert(boat_id.clone(), online);
                                }
                                let _ = event_tx.try_send(IncomingEvent::Status(StatusPayload {
                                    id: boat_id,
                                    online,
                                }));
                            } else {
                                eprintln!(
                                    "Invalid status payload in topic '{}': {:?}",
                                    p.topic,
                                    String::from_utf8_lossy(&p.payload)
                                );
                            }
                        }
                        _ => {}
                    }
                }
                Ok(MqttEvent::Incoming(Incoming::ConnAck(_))) => {
                    subscribe_topics(&client).await;
                }
                Err(e) => {
                    eprintln!(
                        "MQTT connection error: {:?} Attempting to reconnect in 2s...",
                        e
                    );
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                _ => {}
            }
        }
    });

    // Task 2: Accumulates "fix", "vertex", and "status" data, and sends it in a batch every 200ms.
    tokio::spawn(async move {
        let mut fix_batch: Vec<FixPayload> = Vec::with_capacity(100);
        let mut vertex_batch: Vec<VertexPayload> = Vec::with_capacity(100);
        let mut status_batch: Vec<StatusPayload> = Vec::with_capacity(100);
        let mut ticker = tokio::time::interval(Duration::from_millis(200));

        loop {
            tokio::select! {
                Some(ev) = event_rx.recv() => {
                    match ev {
                        IncomingEvent::Fix(fix) => fix_batch.push(fix),
                        IncomingEvent::Vertex(vertex) => vertex_batch.push(vertex),
                        IncomingEvent::Status(status) => status_batch.push(status),
                    }
                }
                _ = ticker.tick() => {
                    if !fix_batch.is_empty() {
                        if let Ok(json_array) = serde_json::to_string(&fix_batch) {
                            let _ = tx_batcher.send(SseMessage::Fix(json_array));
                        }
                        fix_batch.clear();
                    }

                    if !vertex_batch.is_empty() {
                        if let Ok(json_array) = serde_json::to_string(&vertex_batch) {
                            let _ = tx_batcher.send(SseMessage::Vertex(json_array));
                        }
                        vertex_batch.clear();
                    }

                    if !status_batch.is_empty() {
                        if let Ok(json_array) = serde_json::to_string(&status_batch) {
                            let _ = tx_batcher.send(SseMessage::Status(json_array));
                        }
                        status_batch.clear();
                    }
                }
            }
        }
    });

    let app = Router::new()
        .route("/", get(serve_html))
        .route("/events", get(sse_handler))
        .layer(Extension(tx))
        .layer(Extension(status_store));
    let port = env::var("PORT").unwrap_or_else(|_| "8080".into());
    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("Falha ao vincular porta TCP");
    axum::serve(listener, app).await.unwrap();
}

async fn serve_html() -> Html<&'static str> {
    Html(include_str!("../index.html"))
}

async fn sse_handler(
    Extension(tx): Extension<broadcast::Sender<SseMessage>>,
    Extension(status_store): Extension<StatusStore>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = tx.subscribe();

    // Sends the initial state of all known boats upon connecting
    let initial_statuses: Vec<StatusPayload> = status_store
        .read()
        .map(|store| {
            store
                .iter()
                .map(|(id, &online)| StatusPayload {
                    id: id.clone(),
                    online,
                })
                .collect()
        })
        .unwrap_or_default();
    let initial_event = if !initial_statuses.is_empty() {
        serde_json::to_string(&initial_statuses)
            .ok()
            .map(|json| Ok(Event::default().event("status").data(json)))
    } else {
        None
    };
    let initial_stream = stream::iter(initial_event);
    let live_stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(SseMessage::Fix(data)) => Some(Ok(Event::default().event("fix").data(data))),
        Ok(SseMessage::Vertex(data)) => Some(Ok(Event::default().event("vertex").data(data))),
        Ok(SseMessage::Status(data)) => Some(Ok(Event::default().event("status").data(data))),
        Err(_) => None,
    });
    Sse::new(initial_stream.chain(live_stream)).keep_alive(KeepAlive::default())
}
