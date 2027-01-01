use std::net::SocketAddr;

use threefs_core::{NodeId, Result};
use threefs_proto::MessagePacket;
use threefs_proto::services::method_name;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use super::*;
use crate::{CertificateAuthority, Identity, Protection, Role, Security, TcpServer, Transport};

#[test]
fn buckets_include_their_upper_end() {
    let of = |nanos| bucket(Duration::from_nanos(nanos));
    for (n, end) in (0..BUCKETS).map(|n| (n, 1000_u64 << n)) {
        assert_eq!((of(end), of(end + 1)), (n, n + 1));
    }
    assert_eq!((of(0), of(u64::MAX)), (0, BUCKETS));
}

#[test]
fn text_is_escaped_and_histograms_add_up() {
    let mut out = Exposition::default();
    out.metric("a_total", Kind::Counter, "One\nline \\", 7);
    out.family("b", Kind::Gauge, "B.");
    out.sample(&[("x", "a\"b\\c\nd"), ("y", "é")], 0.5);
    out.family("c_seconds", Kind::Histogram, "C.");
    out.histogram(&[("m", "r")], &[1, 2, 4], 1_500_000_000);
    let expected = r#"# HELP a_total One\nline \\
# TYPE a_total counter
a_total 7
# HELP b B.
# TYPE b gauge
b{x="a\"b\\c\nd",y="é"} 0.5
# HELP c_seconds C.
# TYPE c_seconds histogram
c_seconds_bucket{m="r",le="0.000001"} 1
c_seconds_bucket{m="r",le="0.000002"} 3
c_seconds_bucket{m="r",le="+Inf"} 7
c_seconds_sum{m="r"} 1.5
c_seconds_count{m="r"} 7
"#;
    assert_eq!(out.finish(), expected);
}

/// What one request for `path` returns.
async fn fetch(mut stream: impl AsyncRead + AsyncWrite + Unpin, line: &str) -> Result<String> {
    // In two parts, as the network may split it anywhere.
    let request = format!("{line} HTTP/1.1\r\nHost: x\r\n\r\n");
    let (first, rest) = request.split_at(request.len() - 3);
    for part in [first, rest] {
        stream.write_all(part.as_bytes()).await?;
        stream.flush().await?;
    }
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    Ok(reply)
}

const LOCAL: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);

#[tokio::test]
async fn calls_show_up_on_both_sides() -> Result<()> {
    // No other test uses this service.
    let service = ServiceId::GcWorker;
    let (client, _server) =
        TcpServer::pair(NodeId(1), NodeId(2), |packet: MessagePacket| async move {
            match packet.header.method_id {
                3 => Ok(packet.response("12345")),
                4 => std::future::pending().await,
                _ => Err(ThreeFsError::new(StatusCode::NotFound, "nothing")),
            }
        })
        .await?;
    let call = |method, deadline| {
        let mut packet = MessagePacket::request(service, method, 1, "123");
        if deadline {
            packet.header.deadline_micros = crate::Clock::now_micros(&client) + 20_000;
        }
        client.call(NodeId(2), packet)
    };
    for _ in 0..3 {
        call(3, false).await?;
    }
    for method in [9, 9, 500, 60_000] {
        assert!(call(method, false).await.is_err());
    }
    assert!(call(4, true).await.is_err());
    // The caller loses interest, while the server still works on it.
    let pause = Duration::from_millis(50);
    assert!(tokio::time::timeout(pause, call(4, false)).await.is_err());

    let metrics = MetricsServer::bind(LOCAL, &Security::default(), method_name, |out| {
        out.metric("own", Kind::Gauge, "Own.", 42);
    })
    .await?;
    let get = async |line| fetch(TcpStream::connect(metrics.local_addr()).await?, line).await;
    let reply = get("GET /metrics?x=1").await?;
    let (head, text) = reply.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(head.contains(&format!("Content-Length: {}\r\n", text.len())));
    let labels = |method| format!("service=\"gc_worker\",method=\"{method}\"");
    for side in ["server", "client"] {
        for (what, method, more, value) in [
            ("duration_seconds_count", "get_disk_status", "", 3),
            (
                "duration_seconds_bucket",
                "get_disk_status",
                ",le=\"+Inf\"",
                3,
            ),
            ("request_bytes_total", "get_disk_status", "", 9),
            ("response_bytes_total", "get_disk_status", "", 15),
            ("errors_total", "9", ",code=\"NOT_FOUND\"", 2),
            ("errors_total", "unknown", ",code=\"NOT_FOUND\"", 2),
            ("errors_total", "4", ",code=\"TIMED_OUT\"", 1),
            ("in_progress", "4", "", u8::from(side == "server")),
            ("cancelled_total", "4", "", u8::from(side == "client")),
        ] {
            let line = format!(
                "threefs_rpc_{side}_{what}{{{}{more}}} {value}\n",
                labels(method)
            );
            assert!(text.contains(&line), "{line}{text}");
        }
    }
    assert!(text.ends_with("\nown 42\n"));
    assert!(text.contains("\nthreefs_rpc_server_connections "));
    assert!(get("GET /").await?.starts_with("HTTP/1.1 404 "));
    assert!(get("POST /metrics").await?.starts_with("HTTP/1.1 405 "));
    Ok(())
}

#[tokio::test]
async fn a_long_or_broken_request_gets_no_answer() -> Result<()> {
    let metrics = MetricsServer::bind(LOCAL, &Security::default(), method_name, |_| {}).await?;
    let mut stream = TcpStream::connect(metrics.local_addr()).await?;
    let _ = stream.write_all(&vec![b'x'; 3 * 8192]).await;
    let mut reply = Vec::new();
    let _ = stream.read_to_end(&mut reply).await;
    assert!(reply.is_empty());
    let any = SocketAddr::from(([0, 0, 0, 0], 0));
    let error = MetricsServer::bind(any, &Security::default(), method_name, |_| {}).await;
    assert_eq!(error.err().unwrap().code(), StatusCode::InvalidArgument);
    Ok(())
}

#[tokio::test]
async fn with_certificates_only_monitors_and_admins_get_in() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("threefs-metrics-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let authority = CertificateAuthority::create(&dir.join("ca"))?;
    let load = |role, node, protection| {
        let identity = Identity {
            role,
            node: NodeId(node),
        };
        let path = dir.join(identity.to_string());
        authority.issue(identity, 1, &path)?;
        Security::open(&path, protection)
    };
    // Encrypted even if RPCs are not.
    for protection in [Protection::Encrypted, Protection::Handshake] {
        let server = load(Role::Storage, 7, protection)?;
        // Beyond this host is fine now.
        let any = SocketAddr::from(([0, 0, 0, 0], 0));
        let metrics = MetricsServer::bind(any, &server, method_name, |_| {}).await?;
        let addr = SocketAddr::from(([127, 0, 0, 1], metrics.local_addr().port()));
        for (role, status) in [
            (Role::Monitor, "200"),
            (Role::Admin, "200"),
            (Role::Client, "403"),
            (Role::Storage, "403"),
        ] {
            let caller = load(role, 9, protection)?;
            let stream = TcpStream::connect(addr).await?;
            let stream = caller.scrape(stream, Role::Storage).await?;
            let reply = fetch(stream, "GET /metrics").await?;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
        }
        // Without TLS there is no answer at all.
        let plain = fetch(TcpStream::connect(addr).await?, "GET /metrics").await;
        assert!(!plain.unwrap_or_default().contains("HTTP/1.1"));
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
/// More threads than shards at once, and then new ones in their place.
#[test]
fn no_thread_loses_a_count() {
    const THREADS: usize = SHARDS + 20;
    const EACH: usize = 2000;
    static CALLS: Calls = Calls::new();
    let packet = MessagePacket::request(ServiceId::Meta, 1, 1, "");
    for _ in 0..3 {
        let together = std::sync::Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    Seat::mine();
                    together.wait();
                    for _ in 0..EACH {
                        let call = CALLS.start(&packet.header, 2);
                        call.finish(Duration::from_micros(1), Ok(3));
                    }
                });
            }
        });
    }
    let all = CALLS.totals(method_name);
    let count = (3 * THREADS * EACH) as u64;
    assert_eq!(all.len(), 1);
    assert_eq!((all[0].buckets[0], all[0].running), (count, 0));
    assert_eq!((all[0].received, all[0].sent), (2 * count, 3 * count));
}

/// Run with `--release -- --ignored --nocapture`. See docs/MONITORING.md.
#[test]
#[ignore = "a measurement"]
fn cost_of_one_call() {
    use std::hint::black_box;
    const CALLS: u32 = 5_000_000;
    let packet = MessagePacket::request(ServiceId::GcWorker, 77, 1, "");
    for _ in 0..3 {
        let start = tokio::time::Instant::now();
        for _ in 0..CALLS {
            black_box(tokio::time::Instant::now());
        }
        let clock = start.elapsed() / CALLS;
        let start = tokio::time::Instant::now();
        for _ in 0..CALLS {
            let call = black_box(&MADE).start(&packet.header, 3);
            call.finish(black_box(Duration::from_micros(30)), black_box(Ok(4)));
        }
        println!(
            "counting {:?}, reading the clock {clock:?}",
            start.elapsed() / CALLS
        );
    }
}
