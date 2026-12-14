use crate::Node;
use anyhow::{Result, ensure};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    task::JoinSet,
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_REQUEST: u64 = 8 << 20;
const MAX_REPLY: u64 = 64 << 20;
const MAX_CONNECTIONS: usize = 64;

/// The host controls access to the listener through socket permissions.
pub enum Access {
    /// All local operations, including writes and peer streams.
    Operator,
    /// Round-trip times only.
    Links,
}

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
        entries: BTreeMap<String, String>,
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
async fn answer(n: Node, access: &Access, line: Vec<u8>) -> Result<Value> {
    use Request::*;
    let request = serde_json::from_slice(&line)?;
    drop(line);
    match (access, &request) {
        (Access::Operator, _) | (Access::Links, Rtts) => {}
        _ => anyhow::bail!("operation denied"),
    }
    Ok(match request {
        Changes {
            topic,
            cursor,
            members,
        } => json!(n.changes(&topic, cursor, members.as_deref()).await?),
        Rtts => json!(
            n.rtts()
                .into_iter()
                .map(|(name, d)| (name, d.as_nanos()))
                .collect::<BTreeMap<_, _>>()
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
async fn frame(mut stream: impl AsyncBufRead + Unpin) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    stream.read_until(b'\n', &mut line).await?;
    ensure!(line.pop() == Some(b'\n'), "incomplete or oversized frame");
    Ok(line)
}

async fn handle(n: Node, access: &Access, mut stream: UnixStream) -> Result<()> {
    let line = timeout(
        IO_TIMEOUT,
        frame(BufReader::new((&mut stream).take(MAX_REQUEST))),
    )
    .await??;
    if matches!(access, Access::Operator)
        && let Some(name) = line.strip_prefix(b"peer ")
    {
        return n.dial_peer(std::str::from_utf8(name)?, stream).await;
    }
    let mut cancel = [0];
    let result = tokio::select! {
        r = answer(n, access, line) => r,
        _ = stream.read(&mut cancel) => return Ok(()),
    };
    let mut reply = match result {
        Ok(value) => json!({"result":value}),
        Err(e) => json!({"error":e.to_string()}),
    }
    .to_string();
    reply.push('\n');
    timeout(IO_TIMEOUT, stream.write_all(reply.as_bytes())).await??;
    Ok(())
}

/// Drop the serving future to close this listener and its pending watches.
pub async fn serve(node: Node, listener: UnixListener, access: Access) -> Result<()> {
    let access = std::sync::Arc::new(access);
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            _ = clients.join_next(), if !clients.is_empty() => {}
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                if matches!(*access, Access::Operator) || clients.len() < MAX_CONNECTIONS {
                    let access = access.clone();
                    let n = node.clone();
                    clients.spawn(async move { handle(n, &access, stream).await });
                }
            }
        }
    }
}

async fn call<T: DeserializeOwned>(path: &Path, request: Value) -> Result<T> {
    let mut stream = timeout(IO_TIMEOUT, UnixStream::connect(path)).await??;
    timeout(
        IO_TIMEOUT,
        stream.write_all(format!("{request}\n").as_bytes()),
    )
    .await??;
    let mut reply = BufReader::new(stream.take(MAX_REPLY));
    reply.fill_buf().await?;
    let line = timeout(IO_TIMEOUT, frame(reply)).await??;
    #[derive(Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum Reply<T> {
        Result(T),
        Error(String),
    }
    match serde_json::from_slice(&line)? {
        Reply::Result(value) => Ok(value),
        Reply::Error(error) => anyhow::bail!(error),
    }
}

/// Round-trip time on each peer's selected path. Peers without a sample are absent.
pub async fn rtts(socket: impl AsRef<Path>) -> Result<BTreeMap<String, Duration>> {
    let nanos: BTreeMap<String, u64> =
        timeout(IO_TIMEOUT, call(socket.as_ref(), json!({"op":"rtts"}))).await??;
    Ok(nanos
        .into_iter()
        .map(|(name, ns)| (name, Duration::from_nanos(ns)))
        .collect())
}
