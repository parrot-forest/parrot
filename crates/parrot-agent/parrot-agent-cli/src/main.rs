use parrot_agent::prelude::*;

const HELP: &str = "parrot-agent version | status DIR RUN_ID | replay DIR RUN_ID";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => println!("{HELP}"),
        [cmd] if matches!(cmd.as_str(), "help" | "--help" | "-h") => println!("{HELP}"),
        [cmd] if cmd == "version" => println!("parrot-agent {}", env!("CARGO_PKG_VERSION")),
        [cmd, dir, run] if matches!(cmd.as_str(), "status" | "replay") => {
            let store = FileStore::open_existing(dir)?;
            let recovered = parrot_agent::durable::recover(&store, run).await?;
            let events = store.read(run).await?;
            if events.last().map(|event| event.identity().1) != recovered.last_event_id.as_deref() {
                return Err("run changed during inspection, retry".into());
            }
            if cmd == "replay" {
                for (index, event) in events.iter().enumerate() {
                    println!("{} {:?}", index + 1, event.kind());
                }
            }
            println!(
                "checkpoint={} state={} replayed={} latest={:?}",
                recovered.checkpoint.version,
                recovered.checkpoint.state.version,
                recovered.events_replayed,
                events.last().map(AgentEvent::kind)
            );
        }
        _ => {
            eprintln!("{HELP}");
            std::process::exit(2);
        }
    }
    Ok(())
}
