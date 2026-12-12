# Waypost

Each machine publishes what it sees. Other machines read their local copy,
even offline. When an action depends on someone else finishing work, ask
those machines to report success.

Waypost is an experiment for applications with **one operator changing a
service at a time**. Independent machines can publish concurrently. No
machine has to win an election before it can work.

## Run a three-machine example

Use Linux, Rust 1.97, Go 1.22 or newer and Python 3.11 or newer.

```sh
cargo build --locked --bins --examples
python3 lab/tutorial.py
```

A Go client publishes a banner. Two Rust processes each save and read back
their copy. The client prints “Version 1 installed on both machines”.
The [driver](lab/tutorial.py) creates temporary keys, starts the machines
on loopback and checks both files. See the [Go writer](go/example/main.go)
and [Rust reader](examples/reader.rs).

## Build a cutover

Keep the operator key on the CLI machine. Pin it as the writer of
`web`. Connect through any member allowed to see that topic.
Once the new backend is ready, publish the target and the names of all
required readers together. The same operation without readers publishes
an ordinary observation.

```rust
let node = waypost::Node::open(dir).await?;
let change = node.publish("web", "green", &["east", "west"])?;
node.wait(&change).await?;
retire("blue")?;
```

```go
node := waypost.Open(socket)
change, err := node.Publish(ctx, "web", "green", "east", "west")
if err != nil { return err }
if err := node.Wait(ctx, change); err != nil { return err }
return retire("blue")
```

Each reader runs one loop. Start at zero to install the latest value on
restart. Here `install` must check the live result and save what the process
will load on restart. If either step fails, return the error without a receipt.

```rust
let mut seen = 0;
loop {
    let next = node.next("cli", "web", seen).await?;
    install(&next.value)?;
    node.applied(&next)?;
    seen = next.version;
}
```

```go
var seen uint64
for {
    next, err := node.Next(ctx, "cli", "web", seen)
    if err != nil { return err }
    if err := install(next.Value); err != nil { return err }
    if err := node.Applied(ctx, next); err != nil { return err }
    seen = next.Version
}
```

## Predict failures

- **Publish** saves locally. An offline reader can catch up from any
  connected neighbour that has a signed copy. A new publication supersedes
  an unfinished one. It never waits for permission from the previous readers.
- **Snapshot** returns the last local value or no value. A disconnected
  machine remains visible. Publish an empty inventory to withdraw it.
- **Next** checks the current version and waits for a newer value without a
  gap. Readers can skip intermediate versions. Use direct calls for jobs
  that must run on every request.
- **Applied** saves a receipt for the exact change. A reader can do this
  offline. Repeating it is safe.
- **Wait** needs every named receipt. A superseded change returns an error.
  A timeout leaves the old backend in place if the caller follows the example.
  Reinspect the workload, read the current change with Snapshot and resume
  Wait if it still describes the intended replacement. A receipt proves a
  past installation. It cannot promise continued health.

In Rust, use Tokio timeouts around waits. Go uses contexts. Keep the key and
database together. Give each environment its own keys and topic names.
The local socket grants the machine's authority to whoever can open it.

Read [architecture and limits](ARCHITECTURE.md) and [the measurements](lab/README.md)
before trying a larger network. Use disposable state only.
