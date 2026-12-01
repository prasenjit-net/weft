# weftmux-cluster

The optional cluster layer for WEFT/1. Several server instances (nodes) form a cluster, each client instance keeps connections to several of them, and a request for a client reaches it from any node.

- **Admission.** A client's connection starts with HELLO and PLACEMENT inside the Weft handshake. The node checks the client through your `Admit` hook and tells it which nodes to connect to.
- **Placement.** Every node computes the same placement for a client by weighted rendezvous hashing, spread across zones, so whichever node a client lands on gives the same answer.
- **Join tokens.** Further connections present an HMAC join token, so a reconnect storm after a node fails costs a cheap check, not full authentication.
- **Client pool.** `ClientPool` dials the bootstrap address, then its placement, and keeps it current through membership changes: make-before-break, backoff with full jitter, and no move on one node's word.
- **Directory and forwarding.** Nodes publish their clients through gossip (`chitchat`, behind the `Membership` trait) and forward requests to each other over Weft peer links, with replay of refused requests, deadlines, and power-of-two-choices load balancing.
- **Revocation and duplicate IDs.** Revocations reach every node within seconds; a second live process with the same client ID displaces the older one.

See DESIGN.md section 11 for the design, and `spec/WEFT-1.md` for the rules.

```rust,no_run
use weftmux_cluster::gossip::{ChitchatMembership, GossipConfig};
use weftmux_cluster::{
    Admission, Admit, ClientPool, ClusterKey, Hello, Node, Reject, RouteKey, TokenStatus,
    TransportIdentity,
};

/// Admits clients whose certificate names them, or with a valid join token.
struct CheckIdentity;

impl Admit for CheckIdentity {
    async fn admit(&self, hello: &Hello, tls: &TransportIdentity) -> Result<Admission, Reject> {
        let named = tls.name.as_deref() == Some(hello.client_id.as_str());
        if !named && hello.token != TokenStatus::Valid {
            return Err(Reject::new("unknown client"));
        }
        let service = hello.client_id.split('/').next().unwrap_or_default();
        Ok(Admission { routes: vec![RouteKey::from(service)], request_timeout: None })
    }
}

async fn run_node() -> Result<(), Box<dyn std::error::Error>> {
    let mut gossip = GossipConfig::new("edge-3", "10.0.1.13:7946".parse()?);
    gossip.seeds = vec!["10.0.1.11:7946".into()];
    let node = Node::builder("edge-3")
        .zone("eu-west-1b")
        .client_address("edge-3.example.net:7443", "edge-3.example.net")
        .peer_address("10.0.1.13:7444")
        .membership(ChitchatMembership::start(gossip).await?)
        .cluster_key(ClusterKey::new(std::env::var("WEFT_CLUSTER_KEY")?)?)
        .admit(CheckIdentity)
        .peer_dialer(|_node_id, address| tokio::net::TcpStream::connect(address)) // use mTLS
        .start()?;

    // For every accepted client transport (TLS in production):
    let listener = tokio::net::TcpListener::bind("0.0.0.0:7443").await?;
    loop {
        let (tcp, _) = listener.accept().await?;
        let node = node.clone();
        tokio::spawn(async move { node.serve_client(tcp, TransportIdentity::none()).await });
    }
}

async fn run_client() -> Result<(), Box<dyn std::error::Error>> {
    let pool = ClientPool::builder()
        .client_id("orders-svc/7")
        .bootstrap("edge.example.net:7443", "edge.example.net")
        .dial(|address, _tls_name| tokio::net::TcpStream::connect(address)) // use TLS
        .connect()
        .await?;
    let mut incoming = pool.incoming();
    while let Some(inbound) = incoming.next().await {
        // Answer inbound.request with inbound.responder, as with weftmux-core.
        drop(inbound);
    }
    Ok(())
}
```

The `cluster_node` and `cluster_client` examples run a three-node cluster on localhost.

**Status.** Released at `0.1.0` with the other crates: implemented and tested in one process with a simulated network (DESIGN.md section 12, "Cluster"), but not yet run in a real deployment.

AI coding agents: see [llms.txt](https://github.com/prasenjit-net/weftmux/blob/main/llms.txt) for guides, recipes, and an API reference.

## License

Licensed under either of Apache License, Version 2.0 or MIT license, at your option.
