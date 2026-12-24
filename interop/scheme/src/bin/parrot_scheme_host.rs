use parrot_scheme::{LauncherConfig, SchemeActorLauncher, VmExecutionMode};
use std::process::ExitCode;

fn print_usage() {
    eprintln!(
        "Usage: parrot-scheme-host (--entry <file.ss> | --manifest <file.sexp|file.ss|file.json>) \
         [--mode shared|isolated] [--security trusted|capability|l1-compute|l1-expr] \
         [--deliver <sexpr-datum>]"
    );
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut entry: Option<String> = None;
    let mut manifest: Option<String> = None;
    let mut mode = VmExecutionMode::Shared;
    let mut security: Option<String> = None;
    let mut deliver: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--entry" => {
                i += 1;
                entry = args.get(i).cloned();
            }
            "--manifest" => {
                i += 1;
                manifest = args.get(i).cloned();
            }
            "--mode" => {
                i += 1;
                match args.get(i).map(String::as_str) {
                    Some("shared") => mode = VmExecutionMode::Shared,
                    Some("isolated") => mode = VmExecutionMode::Isolated,
                    _ => {
                        eprintln!("Invalid --mode (expected shared or isolated)");
                        return ExitCode::from(2);
                    }
                }
            }
            "--security" => {
                i += 1;
                security = args.get(i).cloned();
            }
            "--deliver" => {
                i += 1;
                deliver = args.get(i).cloned();
            }
            "-h" | "--help" => {
                print_usage();
                return ExitCode::SUCCESS;
            }
            other => {
                eprintln!("Unknown argument: {other}");
                print_usage();
                return ExitCode::from(2);
            }
        }
        i += 1;
    }

    let cfg_res = if let Some(path) = entry {
        LauncherConfig::from_entry_file(path)
    } else if let Some(path) = manifest {
        LauncherConfig::from_manifest_file(path)
    } else {
        print_usage();
        return ExitCode::from(2);
    };

    let mut cfg = match cfg_res {
        Ok(c) => c.with_mode(mode),
        Err(err) => {
            eprintln!("Failed to load configuration: {err}");
            return ExitCode::from(1);
        }
    };
    if let Some(sec) = security {
        cfg = cfg.with_security_profile(sec);
    }

    let launcher = SchemeActorLauncher::new(cfg);

    if let Some(msg) = deliver {
        match launcher.run_once_sexpr(&msg).await {
            Ok(rendered) => {
                println!("{rendered}");
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("Execution failed: {err}");
                ExitCode::from(1)
            }
        }
    } else {
        let mut root = match launcher.start_root().await {
            Ok(actor) => actor,
            Err(err) => {
                eprintln!("Failed to start root Scheme actor: {err}");
                return ExitCode::from(1);
            }
        };
        eprintln!(
            "parrot-scheme-host running at {} (Ctrl-C to drain)",
            root.path()
        );
        let _ = tokio::signal::ctrl_c().await;
        let _ = root.stop().await;
        eprintln!("parrot-scheme-host drained cleanly.");
        ExitCode::SUCCESS
    }
}
