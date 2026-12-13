use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{fs, path::Path};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};
use waypost::Node;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Request {
    Identity,
    Rtts,
    Assignments {
        after: u64,
    },
    Changes {
        name: String,
        known: Option<std::collections::BTreeMap<String, u64>>,
    },
    Directory {
        previous: Option<Vec<String>>,
    },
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
}
async fn answer(n: Node, line: &[u8]) -> Result<Value> {
    use Request::*;
    Ok(match serde_json::from_slice(line)? {
        Changes { name, known } => {
            let (members, changes) = n.changes(&name, known.as_ref()).await?;
            json!({"members":members,"changes":changes})
        }
        Rtts => json!(
            n.rtts()
                .into_iter()
                .map(|(name, d)| (name, d.as_nanos()))
                .collect::<std::collections::BTreeMap<_, _>>()
        ),
        Assignments { after } => {
            let (revision, members) = n.assignments(after).await?;
            json!({"revision":revision, "members":members})
        }
        Identity => json!(n.name()),
        Directory { previous } => json!(n.directory(previous).await),
        Peers { previous } => json!(n.peers(previous).await),
        Snapshot { owner, name } => json!(n.snapshot(&owner, &name)?),
        Next { owner, name, after } => json!(n.next(&owner, &name, after).await?),
        Publish { name, value } => json!(n.publish(&name, &value)?),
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
pub async fn serve(dir: &Path, attached: bool) -> Result<()> {
    let socket = dir.join("node.sock");
    if attached {
        super::follow_parent(socket.clone());
    }
    let node = Node::open(dir).await?;
    if socket.exists() {
        fs::remove_file(&socket)?;
    }
    let listener = UnixListener::bind(&socket)?;
    if attached {
        println!("{}", json!({"socket": socket}));
    }
    loop {
        let (stream, _) = listener.accept().await?;
        let n = node.clone();
        tokio::spawn(async move {
            let _ = handle(n, stream).await;
        });
    }
}
