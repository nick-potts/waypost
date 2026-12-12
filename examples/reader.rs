use anyhow::Result;
use std::{env, fs, path::PathBuf};
use waypost::Node;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let dir = PathBuf::from(env::args_os().nth(1).expect("reader DIR"));
    let node = Node::open(&dir).await?;
    let change = node.next("cli", "banner", 0).await?;
    let path = dir.join("banner.txt");
    fs::write(&path, &change.value)?;
    anyhow::ensure!(fs::read_to_string(path)? == change.value);
    node.applied(&change)?;
    println!("{} installed version {}", node.name(), change.version);
    std::future::pending::<()>().await;
    Ok(())
}
