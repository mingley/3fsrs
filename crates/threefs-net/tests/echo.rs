//! The same typed call must work with both clocks and transport implementations.

use bytes::Bytes;
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{OwnedBuf, RegisteredBuf, SimNetwork, TcpServer, TcpTransport, Transport};
use threefs_proto::services::{EcEcho, EcEchoResponse, EcWorkerService, RpcRequest};
use threefs_proto::{MessagePacket, RawPayload};

const CLIENT: NodeId = NodeId(1);
const SERVER: NodeId = NodeId(2);

struct Echo;

fn echo(request: EcEcho) -> Result<EcEchoResponse> {
    if request.message.is_empty() {
        return Err(ThreeFsError::new(StatusCode::InvalidArgument, "empty echo"));
    }
    Ok(EcEchoResponse {
        message: request.message,
    })
}

impl EcWorkerService for Echo {
    async fn echo(&self, request: EcEcho) -> Result<EcEchoResponse> {
        echo(request)
    }
}

fn sim_echo(packet: MessagePacket) -> Result<MessagePacket> {
    EcEcho::encode_response(&packet, echo(EcEcho::decode_request(&packet)?))
}

async fn exercise(client: &impl Transport) -> Result<()> {
    assert_eq!(client.local_node(), CLIENT);
    let region = OwnedBuf::try_init(65536, |buf| {
        for (i, byte) in buf.iter_mut().enumerate() {
            *byte = i as u8;
        }
        Ok(())
    })?;
    let message = Bytes::from(region.slice(7..65535)?);
    drop(region);
    let req = EcEcho { message };
    let mut request = req.encode_request(17)?;
    request.header.trace_id = 51;
    request.header.trace_micros = client.now_micros();
    request.header.deadline_micros = request.header.trace_micros + 5_000_000;
    request.payload = RawPayload::compressed(request.payload.bytes().clone())?;
    assert!(request.payload.is_compressed());
    let header = request.header;
    let reply = client.call(SERVER, request).await?;
    assert!(reply.header.is_response_to(&header));
    assert_eq!(EcEcho::decode_response(17, &reply)?.message, req.message);

    // A service failure must survive transport and a later call can reuse
    // the caller-visible ID without seeing that error.
    let empty = EcEcho {
        message: Bytes::new(),
    }
    .encode_request(17)?;
    let err = client
        .call(SERVER, empty)
        .await
        .and_then(|reply| EcEcho::decode_response(17, &reply))
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::InvalidArgument);
    assert_eq!(err.message(), "empty echo");
    let reply = client.call(SERVER, req.encode_request(17)?).await?;
    assert_eq!(EcEcho::decode_response(17, &reply)?.message, req.message);
    Ok(())
}

#[tokio::test]
async fn typed_round_trips_in_simulation_and_on_loopback() -> Result<()> {
    let sim = SimNetwork::new(42, Default::default())?;
    let client = sim.bind(CLIENT, sim_echo)?;
    let _server = sim.bind(SERVER, sim_echo)?;
    exercise(&client).await?;

    let server = TcpServer::bind(([127, 0, 0, 1], 0).into(), |packet| async move {
        Echo.dispatch(&packet).await
    })
    .await?;
    let tcp = TcpTransport::connect(CLIENT, SERVER, server.local_addr()).await?;
    exercise(&tcp).await
}
