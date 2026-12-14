use anyhow::{Context, Result};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::oneshot,
};
use waypost::{
    Node,
    direct::{self, Session},
    local::{self, Access},
};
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
fn remove_bound_socket_on_parent_exit() -> oneshot::Sender<PathBuf> {
    let (bound, mut socket) = oneshot::channel::<PathBuf>();
    std::thread::spawn(move || {
        let mut line = String::new();
        let _ = std::io::stdin().read_line(&mut line);
        if let Ok(path) = socket.try_recv() {
            let _ = std::fs::remove_file(path);
        }
        std::process::exit(0);
    });
    bound
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let dir = Path::new(
        args.get(1)
            .context("post key|invite|join|serve|visit DIR ...")?,
    );
    match args[0].as_str() {
        "reader" if args.len() == 3 => {
            if let Some(key) = direct::reader(dir, &args[2])? {
                println!("{key}")
            }
        }
        "key" => println!("{}", direct::key(dir)?),
        "admit" if (6..=7).contains(&args.len()) => {
            println!("{}", direct::amend(dir, &args[2], Some(&args[3..]))?)
        }
        "assign" if args.len() == 2 => {
            direct::assign(dir, serde_json::from_reader(std::io::stdin().lock())?)?
        }
        "remove" if args.len() == 3 => println!("{}", direct::amend(dir, &args[2], None)?),
        "invite" => println!("{}", direct::invite(dir, &args[2..])?),
        "join" if args.len() == 5 => {
            direct::join(dir, args[2].parse()?, args[3].parse()?, args[4].parse()?).await?
        }
        "serve" => serve(dir, args.get(2).is_some_and(|s| s == "--attached")).await?,
        "visit" => {
            let sock = dir.join(format!("{}.sock", std::process::id()));
            if sock.exists() {
                std::fs::remove_file(&sock)?
            }
            let bound = remove_bound_socket_on_parent_exit();
            let session = Arc::new(Session::visit(dir, args.get(2).context("entry")?).await?);
            let listener = UnixListener::bind(&sock)?;
            let _ = bound.send(sock.clone());
            println!(
                "{}",
                json!({"socket": sock, "members": session.assignments()})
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
async fn serve(dir: &Path, attached: bool) -> Result<()> {
    let socket = dir.join("node.sock");
    let bound = attached.then(remove_bound_socket_on_parent_exit);
    let node = Node::open(dir).await?;
    if socket.exists() {
        fs::remove_file(&socket)?;
    }
    let listener = UnixListener::bind(&socket)?;
    if let Some(bound) = bound {
        let _ = bound.send(socket.clone());
        println!("{}", json!({"socket": socket}));
    }
    local::serve(node, listener, Access::Operator).await
}
