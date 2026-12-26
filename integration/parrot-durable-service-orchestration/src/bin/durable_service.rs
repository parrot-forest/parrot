use parrot_orchestration_durable::service::{serve_tcp, StoreBackedDurableService};
use parrot_orchestration_durable::FileDurableServiceStore;
use parrot_orchestration_runtime::DurableNamespace;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let root = PathBuf::from(args.next().ok_or("missing root")?);
    let endpoint = args.next().ok_or("missing endpoint")?;
    let namespace = DurableNamespace::new(
        args.next().ok_or("missing application")?,
        args.next().ok_or("missing runtime")?,
        args.next().ok_or("missing tenant")?,
        args.next().ok_or("missing run")?,
    );
    let listener = TcpListener::bind(endpoint).await?;
    println!("READY {}", listener.local_addr()?);
    let store = Arc::new(FileDurableServiceStore::new_scoped(root, &namespace));
    let service = Arc::new(StoreBackedDurableService::new(store, namespace));
    serve_tcp(listener, service).await?;
    Ok(())
}
