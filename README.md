# Waypost

Ask any machine for directions. Then talk to the destination yourself.

Waypost is a Rust experiment for small networks. A command can start on
your laptop, learn about a host from a neighbour and finish after that
neighbour shuts down. The laptop needs a key. It keeps no database and
runs no permanent daemon.

**A successful dial gives you a stream. Only the application can say
whether the work succeeded.** If the stream breaks after a request, ask
the owner what happened before trying again.

## Try it in five minutes

Use disposable private directories on Linux, Rust 1.97, Go 1.22 or later,
and Python 3.12. Run from this checkout.

```sh
cargo build --locked --no-default-features --bin post --example streams
(cd go && go build -o ../target/debug/streams ./streams)
export PATH="$PWD/target/debug:$PATH"
python3 lab/streams.py
python3 lab/direct.py 1
python3 lab/outcomes.py
```

The [first example](lab/streams.py) connects a shared reader to production
and staging. Both owners publish changes. Go and Rust read the current
value, follow updates and run two-way sessions. The second test starts
two, three and ten real nodes. It kills the entry, issues commands to a
survivor, revokes a reader and restarts the missing machine. The last
test looks for mistakes in when a caller may retire a resource.

## Start a network

Generate each key where it will live. Only exchange the public output.
Here all the machines happen to be on one computer. Use free UDP ports.

```sh
d=$(mktemp -d)
admin=$(post key "$d/cli")
a=$(post key "$d/a")
b=$(post key "$d/b")
post invite "$d/cli" a "$a" 127.0.0.1:44001 machine b "$b" 127.0.0.1:44002 machine > "$d/a/invite"
post serve "$d/a" & a_pid=$!
post join "$d/b" "$admin" "$a" 127.0.0.1:44001
post serve "$d/b" & b_pid=$!
streams "$d/b" host blue & app_pid=$!
```

The first machine gets the signed invitation. Later machines need the
administrator's public key and one contact. They must already appear in
the signed list. Give another device the role `reader` for inspection only.

```sh
target/debug/examples/streams "$d/cli" a b inspect
kill "$a_pid"
printf 'green\n' | target/debug/examples/streams "$d/cli" b b session
streams "$d/cli" b inspect
kill "$app_pid" "$b_pid"
```

Direct addresses work by default. If some members cannot exchange UDP,
set `WAYPOST_RELAY` to your Iroh relay URL when you create the first
invitation. A machine using `post join` needs the hint too, until it
gets the signed directory. Members starting with an invitation and
visitors learn the URL from it. Iroh chooses a path. Losing the relay
can still break a call if there is no working direct path.

## Write a command

Here is a complete request once you have the directory. Rust embeds the
endpoint. Go starts the same Rust code for the life of the command.
Put `post` on PATH. Each visit owns its streams. Closing a short
inspection leaves a longer watch running. Directory edits still belong
to one administrator working in sequence.

```rust
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use waypost::direct::Session;

async fn inspect(dir: &std::path::Path) -> anyhow::Result<String> {
    let net = Session::visit(dir, "a").await?;
    println!("{:?}", net.names());
    let mut b = net.dial("b").await?;
    b.write_all(b"inspect\n").await?;
    Ok(BufReader::new(b).lines().next_line().await?
        .ok_or_else(|| anyhow::anyhow!("no reply"))?)
}
```

```go
// Import bufio, context, fmt, io and github.com/nick-potts/waypost/go (package waypost).
func inspect(ctx context.Context, dir string) (string, error) {
    visit, err := waypost.Visit(ctx, dir, "a")
    if err != nil { return "", err }
    defer visit.Close()
    fmt.Println(visit.Names())
    b, err := visit.Dial(ctx, "b")
    if err != nil { return "", err }
    defer b.Close()
    if _, err := io.WriteString(b, "inspect\n"); err != nil { return "", err }
    return bufio.NewReader(b).ReadString('\n')
}
```

[Go host and client](go/streams/main.go) and [Rust client](examples/streams.rs)
show the other two operations. Send `watch` to get the current value and
a stream of changes, or `session` to send lines and read their replies.
Those words belong to this example. You can use HTTP, gRPC or your own
bytes. Stream files with `io.Copy` or `tokio::io::copy`. Verify the expected
digest at the destination. A stream alone has no content cache.

## Predict a failure

- The visitor learns the signed membership at the start. `Names` includes
  machines that are currently offline. A successful dial can still end
  before the first reply. Wait for the owner's answer before assuming
  anything about the result.

- The destination sends operator streams to `operator.sock` and member
  streams to `read.sock`. Keep both sockets private. Expose only selected
  data on the read socket. A forwarder gets its own permissions.
- Repeat `post invite` with the complete remaining list to remove a key.
  Visit a survivor to distribute the signed update. New streams follow
  the newest list the destination has seen. Open streams can survive.
  A disconnected machine can still accept an old grant.
- A missed update is fine for a current-value watch. Reconnect and read
  the snapshot first. For an interrupted command, inspect the effect.
  The library never repeats a command on your behalf.
- For a destructive step, collect the required names first. Ask each
  destination to install, persist and verify the outcome before replying.
  Keep both versions on any error. Retry the same change after inspection.

See [architecture and evidence](ARCHITECTURE.md) for what we deleted,
where direct streams fall short and the earlier replica at 19bcc8c.

## Observe a machine without a second network

Each machine owns a set of entries under each topic, such as one entry
per container. Only the owner can write them. Every other machine keeps
a copy, including after the owner goes offline. When anything changes,
only the changed entries travel. A reader can skip intermediate values.
The name identifies the writer in the trusted directory, never in the
payload.

```rust
let node = waypost::Node::open(dir).await?;
// Hand over the whole state. Only added, changed and removed keys are sent.
node.replace("containers", &BTreeMap::from([("web".into(), "running".into())]))?;
node.set("containers", "db", "starting")?;
node.delete("containers", "db")?;

// Every machine's entries, this one included. Then wait for anything newer.
let mut view = node.changes("containers", 0, None).await?;
loop {
    view = node.changes("containers", view.cursor, Some(&view.members)).await?;
    for c in &view.changes { /* c.owner, c.key, c.value, c.deleted */ }
}
```

```go
node := waypost.Open(filepath.Join(dir, "node.sock"))
_, err := node.Replace(ctx, "containers", map[string]string{"web": "running"})
if err != nil { return err }
view, err := node.Changes(ctx, "containers", nil)
for err == nil {
	// view.Changes holds new entries, view.Members the current machines.
	view, err = node.Changes(ctx, "containers", &view)
}
```

Setting an identical value sends nothing. A deleted entry arrives with
`deleted` set, so readers can drop it. Drop all entries whose owner leaves
`members`. `get` reads one entry and `next` waits for one owner's next
change under a topic.

Use the ordinary application stream for commands requiring a reply.
Removing a member makes its cached entries inaccessible. A new key with
the same name starts a new history. Restart the watch at zero.

The directory lists other machines. A successful dial can still end in EOF before the first
reply, including after revocation. Treat only a complete response as
confirmation. To edit one member, use `post admit DIR NAME KEY IP:PORT
machine` or `post remove DIR NAME`, then visit a remaining member. The Go
SDK provides Key, Admit, Share, Remove and Serve for this lifecycle.

For a live diagnostic, use `node.rtts()` in Rust or `node.RTTs(ctx)`
in Go. Each duration estimates the round trip of Iroh's current selected
path to a caught-up peer. It can change on migration. An absent sample
does not establish that the machine is down.

## Already running Iroh?

Give Waypost the endpoint you already own. Your application supplies the
names, endpoint IDs and addresses it trusts. Keep the node and router alive
for as long as you want the network to run.

```rust
let node = waypost::Node::attach(dir, "a", endpoint.clone())?;
node.set_peers(peers)?;
let router = iroh::protocol::Router::builder(endpoint)
    .accept(waypost::ALPN, node.protocol())
    .accept(b"app/1", app)
    .spawn();
node.set("inventory", "self", "[]")?;
// Serve the application here.
router.shutdown().await?;
```

[The executable version](tests/attached.rs) runs both protocols on two
real endpoints. They share the UDP socket, identity and address discovery.
Each protocol negotiates its own QUIC connection. The application still
decides which commands a peer can issue. Only an admitted owner can send
its own observations. Update membership with `set_peers` when it changes.

## When a machine is still offline

An invitation can include a short public value for each machine, such
as its allocated address range. The operator signs it. A machine can
publish observations as soon as it starts, but cannot change that
assignment by publishing a different value. Anyone who receives the
invitation, including readers, can see it.

```go
invitation, err := waypost.Admit(ctx, dir, "b", key, addr, "10.0.2.0/24")
// On an enrolled machine, including one that has never met b:
members, revision, err := node.Assignments(ctx, 0)
members, revision, err = node.Assignments(ctx, revision) // wait for another signed directory
```

```rust
let (members_revision, members) = node.assignments(0).await?;
let (_, next) = node.assignments(members_revision).await?;
```

A visiting CLI can also read its verified directory with
`visit.Assignments()` in Go or `session.assignments()` in Rust.
This is the snapshot from the start of the visit. Start a new visit
to see a later invitation.

The result includes all admitted machines.
Use `peers` to see which ones have a live observation connection.
An embedded application that manages its own membership already owns
this information. Only a node using a signed directory serves assignments.
