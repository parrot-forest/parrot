use parrot_agent::prelude::*;

fn main() {
    let command = std::env::args().nth(1).unwrap_or_else(|| "help".into());
    match command.as_str() {
        "version" => println!("parrot-agent {}", env!("CARGO_PKG_VERSION")),
        "help" | "--help" | "-h" => println!("parrot-agent commands: version"),
        "" => println!("parrot-agent commands: version"),
        unknown => {
            eprintln!("unknown command: {unknown}");
            std::process::exit(2);
        }
    }
    let _ = std::mem::size_of::<AgentValue>();
}
