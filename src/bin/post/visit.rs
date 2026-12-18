//! A visitor's private socket. Each connection names a machine on its first
//! line, reads `OK` or `ERR reason`, and then carries the stream's bytes.
//! go/dial.go is the other end.
use crate::{Parent, listen};
use anyhow::Result;
use serde_json::json;
use std::{path::Path, sync::Arc};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};
use waypost::direct::Session;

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

pub async fn serve(dir: &Path, entry: &str, parent: Parent) -> Result<()> {
    let session = Arc::new(Session::visit(dir, entry).await?);
    let socket = dir.join(format!("{}.sock", std::process::id()));
    let listener = listen(&socket)?;
    parent.ready(&socket, json!({"members": session.assignments()}));
    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(open(session.clone(), stream));
    }
}
