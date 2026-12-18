mod local;
mod visit;

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use tokio::{net::UnixListener, sync::oneshot};
use waypost::direct;

const USAGE: &str = "post key|invite|admit|remove|assign|reader|join|serve|visit DIR ...";

/// The process that started us and holds our stdin. When it closes that pipe
/// we exit, removing our socket if we had bound it by then.
struct Parent(oneshot::Sender<PathBuf>);

impl Parent {
    fn watch() -> Self {
        let (bound, mut socket) = oneshot::channel::<PathBuf>();
        std::thread::spawn(move || {
            let mut line = String::new();
            let _ = std::io::stdin().read_line(&mut line);
            if let Ok(path) = socket.try_recv() {
                let _ = std::fs::remove_file(path);
            }
            std::process::exit(0);
        });
        Self(bound)
    }

    /// Print the one line the parent waits for: where to connect, plus `hello`.
    fn ready(self, socket: &Path, mut hello: serde_json::Value) {
        let _ = self.0.send(socket.into());
        hello["socket"] = serde_json::json!(socket);
        println!("{hello}");
    }
}

fn listen(socket: &Path) -> Result<UnixListener> {
    if socket.exists() {
        std::fs::remove_file(socket)?;
    }
    Ok(UnixListener::bind(socket)?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let dir = Path::new(args.get(1).context(USAGE)?);
    match args[0].as_str() {
        "reader" if args.len() == 3 => {
            if let Some(key) = direct::reader(dir, &args[2])? {
                println!("{key}")
            }
        }
        "key" => println!("{}", direct::key(dir)?),
        "admit" if (6..=7).contains(&args.len()) => {
            let assignment = args.get(6).map_or("", String::as_str);
            let invite = direct::admit(dir, &args[2], &args[3], &args[4], &args[5], assignment)?;
            println!("{invite}")
        }
        "assign" if args.len() == 2 => {
            direct::assign(dir, serde_json::from_reader(std::io::stdin().lock())?)?
        }
        "remove" if args.len() == 3 => println!("{}", direct::remove(dir, &args[2])?),
        "invite" => println!("{}", direct::invite(dir, &args[2..])?),
        "join" if args.len() == 5 => {
            direct::join(dir, args[2].parse()?, args[3].parse()?, args[4].parse()?).await?
        }
        "serve" => {
            let attached = args.get(2).is_some_and(|s| s == "--attached");
            local::serve(dir, attached.then(Parent::watch)).await?
        }
        "visit" => visit::serve(dir, args.get(2).context("entry")?, Parent::watch()).await?,
        _ => anyhow::bail!("unknown command"),
    }
    Ok(())
}
