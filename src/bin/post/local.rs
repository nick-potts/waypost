//! The machine's `node.sock`. A connection sends one JSON request line and
//! reads one `{"result"}` or `{"error"}` line; closing early cancels a wait.
//! A first line of `peer NAME` instead turns the connection into a stream to
//! that machine, or gets one `{"error"}` line if there is none.
//! go/node.go and go/peer.go are the other end.
use crate::{Parent, listen};
use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};
use waypost::Node;

// The longest request line. A `replace` can carry several values, each
// limited separately by the library.
const REQUEST: u64 = 8 << 20;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Request {
    Identity,
    Rtts,
    Assignments {
        after: u64,
    },
    Changes {
        topic: String,
        #[serde(default)]
        cursor: u64,
        members: Option<Vec<String>>,
    },
    Directory {
        previous: Option<Vec<String>>,
    },
    Peers {
        previous: Option<Vec<String>>,
    },
    Set {
        topic: String,
        key: String,
        value: String,
    },
    Delete {
        topic: String,
        key: String,
    },
    Replace {
        topic: String,
        entries: std::collections::BTreeMap<String, String>,
    },
    Get {
        owner: String,
        topic: String,
        key: String,
    },
    Next {
        owner: String,
        topic: String,
        after: u64,
    },
}
async fn answer(n: Node, line: &[u8]) -> Result<Value> {
    use Request::*;
    Ok(match serde_json::from_slice(line)? {
        Changes {
            topic,
            cursor,
            members,
        } => json!(n.changes(&topic, cursor, members.as_deref()).await?),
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
        Get { owner, topic, key } => json!(n.get(&owner, &topic, &key)?),
        Next {
            owner,
            topic,
            after,
        } => json!(n.next(&owner, &topic, after).await?),
        Set { topic, key, value } => json!(n.set(&topic, &key, &value)?),
        Delete { topic, key } => json!(n.delete(&topic, &key)?),
        Replace { topic, entries } => json!(n.replace(&topic, &entries)?),
    })
}
async fn handle(n: Node, mut stream: UnixStream) -> Result<()> {
    let mut line = vec![];
    BufReader::new((&mut stream).take(REQUEST))
        .read_until(b'\n', &mut line)
        .await?;
    if let Some(name) = line.strip_prefix(b"peer ") {
        return n
            .dial_peer(std::str::from_utf8(name)?.trim_end_matches('\n'), stream)
            .await;
    }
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
pub async fn serve(dir: &Path, parent: Option<Parent>) -> Result<()> {
    // The open node holds this directory's lock, so a socket left here
    // belongs to no running node.
    let node = Node::open(dir).await?;
    let socket = dir.join("node.sock");
    let listener = listen(&socket)?;
    if let Some(parent) = parent {
        parent.ready(&socket, json!({}));
    }
    loop {
        let (stream, _) = listener.accept().await?;
        let n = node.clone();
        tokio::spawn(async move {
            let _ = handle(n, stream).await;
        });
    }
}
