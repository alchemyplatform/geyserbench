// Single-endpoint delivery latency: local receive time minus the server-side
// `created_at` stamp Yellowstone puts on every SubscribeUpdate. Needs a
// reasonably NTP-synced clock on the runner. Reads the entry named by
// ENDPOINT (default "Alchemy") from config.toml; N=transactions to collect.
use std::{collections::HashMap, error::Error, time::{SystemTime, UNIX_EPOCH}};

use futures::{channel::mpsc, sink::SinkExt, stream::StreamExt};
use yellowstone_grpc_client::GeyserGrpcClient;
use yellowstone_grpc_proto::{
    geyser::{subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest},
    prelude::{SubscribeRequestFilterSlots, SubscribeRequestFilterTransactions},
    tonic::transport::ClientTlsConfig,
};

#[derive(serde::Deserialize)]
struct Endpoint { name: String, url: String, x_token: String }
#[derive(serde::Deserialize)]
struct Cfg { config: Inner, endpoint: Vec<Endpoint> }
#[derive(serde::Deserialize)]
struct Inner { account: String }

// SNTP offset (server - local, ms) from the lowest-delay of 12 samples.
fn sntp_offset_ms(host: &str) -> Option<(f64, f64)> {
    use std::net::UdpSocket;
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.set_read_timeout(Some(std::time::Duration::from_secs(2))).ok()?;
    sock.connect((host, 123)).ok()?;
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64();
    let ts = |b: &[u8]| {
        let s = u32::from_be_bytes(b[0..4].try_into().unwrap()) as f64;
        let f = u32::from_be_bytes(b[4..8].try_into().unwrap()) as f64 / 4294967296.0;
        s - 2208988800.0 + f
    };
    let mut best: Option<(f64, f64)> = None; // (delay_ms, offset_ms)
    for _ in 0..12 {
        let mut pkt = [0u8; 48];
        pkt[0] = 0x1b;
        let t1 = now();
        if sock.send(&pkt).is_err() { continue; }
        let mut buf = [0u8; 48];
        if sock.recv(&mut buf).ok()? < 48 { continue; }
        let t4 = now();
        let (t2, t3) = (ts(&buf[32..40]), ts(&buf[40..48]));
        let delay = ((t4 - t1) - (t3 - t2)) * 1000.0;
        let off = (((t2 - t1) + (t3 - t4)) / 2.0) * 1000.0;
        if best.map_or(true, |b| delay < b.0) { best = Some((delay, off)); }
    }
    best
}

fn pct(v: &[f64], p: f64) -> f64 {
    v[(((v.len() - 1) as f64) * p).round() as usize]
}

fn report(label: &str, mut v: Vec<f64>, off: f64) {
    for x in v.iter_mut() { *x += off; }
    if v.is_empty() { println!("{label}: no samples"); return; }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "LATENCY_JSON {{\"clock_offset_ms\":{off:.2},\"region\":\"{}\",\"kind\":\"{label}\",\"n\":{},\"p50\":{:.2},\"p90\":{:.2},\"p99\":{:.2},\"min\":{:.2},\"max\":{:.2}}}",
        std::env::var("FLY_REGION").unwrap_or_else(|_| "local".into()),
        v.len(), pct(&v, 0.5), pct(&v, 0.9), pct(&v, 0.99), v[0], v[v.len() - 1]
    );
    println!(
        "{label} (ms above fastest delivery): n={} p50=+{:.1} p90=+{:.1} p99=+{:.1}",
        v.len(), pct(&v, 0.5) - v[0], pct(&v, 0.9) - v[0], pct(&v, 0.99) - v[0]
    );
    println!(
        "{label}: n={} p50={:.1}ms p90={:.1}ms p99={:.1}ms min={:.1}ms max={:.1}ms",
        v.len(), pct(&v, 0.5), pct(&v, 0.9), pct(&v, 0.99), v[0], v[v.len() - 1]
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let want = std::env::var("ENDPOINT").unwrap_or_else(|_| "Alchemy".into());
    let cfg: Cfg = match std::env::var("ALCHEMY_API_KEY") {
        Ok(key) => Cfg {
            config: Inner { account: std::env::var("ACCOUNT")
                .unwrap_or_else(|_| "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA".into()) },
            endpoint: vec![Endpoint { name: want.clone(), x_token: key,
                url: std::env::var("URL").unwrap_or_else(|_| "https://solana-mainnet.g.alchemy.com".into()) }],
        },
        Err(_) => toml::from_str(&std::fs::read_to_string("config.toml")?)?,
    };
    let n: usize = std::env::var("N").ok().and_then(|s| s.parse().ok()).unwrap_or(20000);
    let ep = cfg.endpoint.into_iter().find(|e| e.name == want).expect("endpoint not in config.toml");

    {
        // TCP connect time = one network round trip to the endpoint (no TLS).
        let host = ep.url.trim_start_matches("https://").trim_start_matches("http://");
        let host = host.split('/').next().unwrap();
        let addr = if host.contains(':') { host.to_string() } else { format!("{host}:443") };
        let mut v = vec![];
        use std::net::ToSocketAddrs;
        let sa = addr.to_socket_addrs().ok().and_then(|mut i| i.next()).expect("resolve");
        for _ in 0..30 {
            let t = std::time::Instant::now();
            if std::net::TcpStream::connect(sa).is_ok() { v.push(t.elapsed().as_secs_f64() * 1000.0); }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        if !v.is_empty() {
            println!("RTT_JSON {{\"region\":\"{}\",\"n\":{},\"min\":{:.2},\"p50\":{:.2},\"max\":{:.2}}}",
                std::env::var("FLY_REGION").unwrap_or_else(|_| "local".into()),
                v.len(), v[0], pct(&v, 0.5), v[v.len() - 1]);
        }
    }
    if std::env::var("RTT_ONLY").map_or(false, |v| !v.is_empty()) { return Ok(()); }
    let off0 = sntp_offset_ms("time.cloudflare.com");
    println!("clock offset before: {:?} (delay_ms, offset_ms; server minus local)", off0);
    let mut client = GeyserGrpcClient::build_from_shared(ep.url)?
        .x_token(Some(ep.x_token))?
        .tls_config(ClientTlsConfig::new().with_native_roots())?
        .connect().await?;
    let (mut tx, rx) = mpsc::unbounded::<SubscribeRequest>();
    let mut slots = HashMap::new();
    slots.insert("s".into(), SubscribeRequestFilterSlots {
        filter_by_commitment: Some(true), interslot_updates: Some(false) });
    let mut txs = HashMap::new();
    txs.insert("t".into(), SubscribeRequestFilterTransactions {
        account_include: vec![cfg.config.account], ..Default::default() });
    tx.send(SubscribeRequest {
        slots, transactions: txs,
        commitment: Some(CommitmentLevel::Processed as i32), ..Default::default()
    }).await?;
    let mut stream = client.geyser.subscribe(rx).await?.into_inner();

    let (mut txl, mut sl, mut missing) = (vec![], vec![], 0usize);
    while txl.len() < n {
        let Some(Ok(msg)) = stream.next().await else { break };
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64() * 1000.0;
        let Some(ts) = msg.created_at else { missing += 1; continue };
        let lat = now - (ts.seconds as f64 * 1000.0 + ts.nanos as f64 / 1e6);
        match msg.update_oneof {
            Some(UpdateOneof::Transaction(_)) => txl.push(lat),
            Some(UpdateOneof::Slot(_)) => sl.push(lat),
            _ => {}
        }
    }
    let off1 = sntp_offset_ms("time.cloudflare.com");
    println!("clock offset after: {:?}", off1);
    // local clock is behind true time by `off`, so true recv = local + off
    let off = match (off0, off1) {
        (Some(a), Some(b)) => (a.1 + b.1) / 2.0,
        (Some(a), None) | (None, Some(a)) => a.1,
        _ => 0.0,
    };
    println!("endpoint={want} messages_without_created_at={missing}");
    report("transactions", txl, off);
    report("slots", sl, off);
    Ok(())
}
