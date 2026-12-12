use anyhow::Result;
use std::path::Path;
use tokio::io::{self, AsyncWriteExt};
use waypost::direct::Session;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = std::env::args().collect::<Vec<_>>();
    let network = Session::visit(Path::new(&args[1]), &args[2]).await?;
    let mut stream = network.dial(&args[3]).await?;
    stream
        .write_all(format!("{}\n", args[4]).as_bytes())
        .await?;
    let (mut output, mut input) = io::split(stream);
    let send = async {
        if args[4] == "session" {
            io::copy(&mut io::stdin(), &mut input).await?;
            input.shutdown().await?;
        }
        Ok::<_, std::io::Error>(())
    };
    let mut stdout = io::stdout();
    tokio::try_join!(send, io::copy(&mut output, &mut stdout))?;
    stdout.flush().await?;
    Ok(())
}
