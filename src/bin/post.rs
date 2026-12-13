#[path = "../local.rs"]
mod local;
use anyhow::{Context, Result};
use std::{path::Path, sync::Arc};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};
use waypost::direct::{self, Session};
async fn open(s: Arc<Session>, stream: UnixStream) -> Result<()> {
    let mut local = BufReader::new(stream);
    let mut line = String::new();
    local.read_line(&mut line).await?;
    match s.dial(line.trim_end()).await {
        Ok(mut remote) => {
            local.write_all(b"OK\n").await?;
            io::copy_bidirectional(&mut local, &mut remote).await?;
        }
        Err(e) => local.write_all(format!("ERR {e}\n").as_bytes()).await?,
    }
    Ok(())
}
// The parent can disappear while Iroh binds or storage opens.
fn follow_parent(socket: std::path::PathBuf) {
    std::thread::spawn(move || {
        let mut line = String::new();
        let _ = std::io::stdin().read_line(&mut line);
        let _ = std::fs::remove_file(socket);
        std::process::exit(0);
    });
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let dir = Path::new(
        args.get(1)
            .context("post key|assignments|invite|join|serve|visit DIR ...")?,
    );
    match args[0].as_str() {
        "reader" if args.len() == 3 => {
            if let Some(key) = direct::reader(dir, &args[2])? {
                println!("{key}")
            }
        }
        "assignments" => println!(
            "{}",
            serde_json::to_string(&direct::local_assignments(dir)?)?
        ),
        "key" => println!("{}", direct::key(dir)?),
        "admit" if (6..=7).contains(&args.len()) => {
            println!("{}", direct::amend(dir, &args[2], Some(&args[3..]))?)
        }
        "remove" if args.len() == 3 => println!("{}", direct::amend(dir, &args[2], None)?),
        "invite" => println!("{}", direct::invite(dir, &args[2..])?),
        "join" if args.len() == 5 => {
            direct::join(dir, args[2].parse()?, args[3].parse()?, args[4].parse()?).await?
        }
        "serve" => local::serve(dir, args.get(2).is_some_and(|s| s == "--attached")).await?,
        "visit" => {
            let sock = dir.join(format!("{}.sock", std::process::id()));
            if sock.exists() {
                std::fs::remove_file(&sock)?
            }
            follow_parent(sock.clone());
            let session = Arc::new(Session::visit(dir, args.get(2).context("entry")?).await?);
            let listener = UnixListener::bind(&sock)?;
            println!(
                "{}",
                serde_json::json!({"socket": sock, "members": session.assignments()})
            );
            loop {
                let (stream, _) = listener.accept().await?;
                tokio::spawn(open(session.clone(), stream));
            }
        }
        _ => anyhow::bail!("unknown command"),
    }
    Ok(())
}
