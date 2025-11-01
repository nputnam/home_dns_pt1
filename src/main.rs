use std::io::Error;
use std::net::{Ipv4Addr, SocketAddrV4};
use futures::SinkExt;
use hickory_proto::op::MessageType;
use hickory_proto::op::OpCode::Query;
use hickory_proto::runtime::TokioRuntimeProvider;
use hickory_resolver::config::ResolverConfig;
use hickory_resolver::name_server::{ GenericConnector, TokioConnectionProvider};
use hickory_resolver::Resolver;
use tokio::net::UdpSocket;
use tokio::signal;
use tokio_util::udp::UdpFramed;
use tokio_stream::StreamExt;
use crate::dns_codec::DNSCodec;

mod dns_codec;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let handle = tokio::spawn(async move {
        let interface = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 53);
        let udp_socket = UdpSocket::bind(interface).await.expect("Failed to bind");
        let codec = DNSCodec{};
        let mut frame = UdpFramed::new(udp_socket, codec);
        let resolver = resolver();
        loop {
            let next = frame.next().await;
            match next {
                None => {}
                Some(value) => match value {
                    Ok(request) => {
                        let mut message = request.0;
                        let socket = request.1;
                        if message.header().op_code() == Query {
                            let query = message.query().unwrap();
                            let resolved = resolver.lookup(query.name.clone(), query.query_type).await;
                            // Handle the error conditions. Not found for example will be an error leave
                            // the client hangning.
                            if let Ok(result) = resolved {
                                let mut new_header = *message.header();
                                new_header.set_message_type(MessageType::Response);
                                message.set_header(new_header);
                                message.insert_answers(result.records().to_vec());
                                frame.send((message ,socket)).await.expect("Error writing response");
                            }
                        }
                    }
                    Err(err) => {
                        eprintln!("{}", err);
                    }
                },
            }
        }
    });

    let _ = handle.await;

    tokio::select! {
        _ = signal::ctrl_c() => {
            println!("Server stopped");
        }
    }

    Ok(())
}


pub fn resolver() ->  Resolver<GenericConnector<TokioRuntimeProvider>> {
    // Use different providers, tweak settings for timeout, cache size etc...
    let cloudflare = ResolverConfig::cloudflare();
    let cp = TokioConnectionProvider::default();
    Resolver::builder_with_config(cloudflare, cp).build()
}


