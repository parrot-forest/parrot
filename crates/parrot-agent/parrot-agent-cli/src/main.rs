#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    match args.first().map(String::as_str).unwrap_or("help"){
        "version"=>println!("parrot-agent {}",env!("CARGO_PKG_VERSION")),
        "help"|"--help"|"-h"=>println!("parrot-agent commands: version, start DIR ID GRAPH INPUT, inspect DIR ID, cancel DIR ID, resume DIR ID APPROVER, replay DIR ID"),
        _=>match parrot_agent_cli::execute(&args).await{
            Ok(value)=>println!("{value}"),
            Err(e)=>{eprintln!("{e}");std::process::exit(2)}
        }
    }
}
