use anyhow::{Result, bail};
use iroh::SecretKey;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};
use waypost::{Change, Node};

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Request {
    Identity,
    Peers {
        previous: Option<Vec<String>>,
    },
    Publish {
        name: String,
        value: String,
    },
    Snapshot {
        owner: String,
        name: String,
    },
    Next {
        owner: String,
        name: String,
        after: u64,
    },
    Begin {
        name: String,
        previous: u64,
        value: String,
        required: Vec<String>,
    },
    Wait {
        change: Change,
    },
    Applied {
        change: Change,
    },
}
async fn answer(n: Node, line: &[u8]) -> Result<Value> {
    use Request::*;
    Ok(match serde_json::from_slice(line)? {
        Identity => json!(n.name()),
        Peers { previous } => json!(n.peers(previous).await),
        Publish { name, value } => json!(n.publish(&name, &value)?),
        Snapshot { owner, name } => json!(n.snapshot(&owner, &name)?),
        Next { owner, name, after } => json!(n.next(&owner, &name, after).await?),
        Begin {
            name,
            previous,
            value,
            required,
        } => json!(n.begin(
            &name,
            previous,
            &value,
            &required.iter().map(String::as_str).collect::<Vec<_>>()
        )?),
        Wait { change } => json!(n.wait(&change).await?),
        Applied { change } => json!(n.applied(&change)?),
    })
}
async fn handle(n: Node, mut stream: UnixStream) -> Result<()> {
    let mut line = vec![];
    BufReader::new((&mut stream).take(8 << 20))
        .read_until(b'\n', &mut line)
        .await?;
    let mut cancel = [0];
    let result = tokio::select! {
    r=answer(n,&line)=>r,
    _=stream.read(&mut cancel)=>return Ok(()),
    };
    let reply = match result {
        Ok(value) => json!({"result":value}),
        Err(e) => json!({"error":e.to_string()}),
    };
    stream.write_all(format!("{reply}\n").as_bytes()).await?;
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let [_, cmd, dir] = args.as_slice() else {
        bail!("usage: waypost init|serve DIR")
    };
    let dir = Path::new(dir);
    match cmd.as_str() {
        "init" => {
            fs::create_dir_all(dir)?;
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
            let key = SecretKey::generate();
            let mut file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(dir.join("key"))?;
            file.write_all(&key.to_bytes())?;
            file.sync_all()?;
            println!("{}", key.public());
        }
        "serve" => {
            let node = Node::open(dir).await?;
            let socket = dir.join("node.sock");
            if socket.exists() {
                fs::remove_file(&socket)?;
            }
            let listener = UnixListener::bind(&socket)?;
            loop {
                let (stream, _) = listener.accept().await?;
                let n = node.clone();
                tokio::spawn(async move {
                    let _ = handle(n, stream).await;
                });
            }
        }
        _ => bail!("expected init or serve"),
    }
    Ok(())
}
