# Waypost

A Rust library (with a Go SDK) for building tools that manage a handful
of your own servers.

## Who is this for?

You're writing something like a self-hosted deploy tool or a small
cluster manager. You have a CLI on your laptop and 2 to 20 servers. You
need to:

- **Run commands on a server from your laptop**: "deploy this", "show me
  the logs", "what's running?"
- **Let servers see each other's state**: "server B is running these
  containers", "server C owns IP range 10.0.3.0/24".
- **Control who's allowed in**: add a server, remove a server, give a
  teammate read-only access.

The usual answers are SSH plus scripts, a VPN like Tailscale, or a
coordination service like etcd or Consul. Each one means another thing
to run, secure and keep alive. Waypost gives your tool all three, built
in. There's no central server, and your laptop doesn't run anything in
the background.

**Not for:** big clusters, public internet services, or anything that
needs a message queue. Waypost is an experiment. It is tested on Linux
and small networks only.

## A quick example

You run `mytool deploy web` on your laptop:

1. Your laptop knows one server's address, say `a`. It asks `a` who's in
   the cluster.
2. `a` replies with the member list, signed by your admin key. Your
   laptop checks the signature, so it doesn't have to trust `a`.
3. Your laptop connects straight to server `b` and sends "deploy web".
4. On `b`, Waypost passes the request to your tool's server-side code,
   which does the deploy and replies.

If `a` dies after step 2, nothing breaks, because your laptop is already
talking to `b` directly.

## How it works

```mermaid
flowchart LR
    admin["🔑 Admin key<br/>signs the member list"]
    you["💻 You<br/>(laptop / CLI)"]
    a["Machine A<br/>(any member)"]
    b["Machine B<br/>(the one you want)"]
    app["Your app on B<br/>(listens on a local socket)"]

    admin -. "signed list" .-> a
    admin -. "signed list" .-> b
    you -- "1. who's in the group?" --> a
    a -- "2. here's the signed list" --> you
    you == "3. open a stream directly" ==> b
    b -- "4. pass it on" --> app
```

1. **Admin signs a list.** The list says which machines are in, where to
   reach them, and what each may do (`machine` or `reader`).
2. **Ask any member.** Your laptop contacts one machine it knows and gets
   the signed list. It checks the signature, so it doesn't have to trust
   that machine.
3. **Connect directly.** Your laptop opens a stream straight to the
   machine you named. A goes out of the picture. A can even shut down.
4. **The app answers.** Machine B forwards the stream to your app over a
   local socket. Waypost only moves bytes. Your app decides what they mean.

Machines can also **share small values** (for example one entry per
container) that other members follow. That part is covered [further down](#share-a-live-value).

### The one rule to remember

**A connected stream doesn't mean your request worked.** The stream can
break before the reply comes back. If it breaks, ask the machine what
happened before you try again. Waypost never retries a command for you.

## What you get, what you don't

| You get | You don't get |
| --- | --- |
| One signed list of members, no central server | Automatic retries |
| Direct, encrypted streams (QUIC via [Iroh](https://iroh.computer)) | A message queue or a file cache |
| A laptop that needs only a key, with no background service | Multiple admins editing at once |
| Rust library, Go SDK, and the `post` CLI | Tested public NAT traversal or key rotation |

## Try it in five minutes

You need Linux, Rust 1.97, Go 1.22+, and Python 3.12. Run these from this
folder.

```sh
cargo build --locked --no-default-features --bin post --example streams
(cd go && go build -o ../target/debug/streams ./streams)
export PATH="$PWD/target/debug:$PATH"
python3 lab/streams.py     # Go and Rust apps talking across two networks
python3 lab/direct.py 1    # 2, 3 and 10 real nodes; kills and restarts some
python3 lab/outcomes.py    # checks when it's safe to clean up after a request
```

## Set up a network by hand

This puts every machine on one computer so you can watch it work. Each
machine gets its own folder and key. Only share the **public** key that
`post key` prints.

```mermaid
sequenceDiagram
    participant CLI as Admin (CLI)
    participant A as Machine A
    participant B as Machine B
    CLI->>A: post invite (signed list: A + B)
    Note over A: post serve
    B->>A: post join (asks A for the list)
    Note over B: post serve + app
    CLI->>B: dial "b" via A's list
```

```sh
d=$(mktemp -d)
admin=$(post key "$d/cli")
a=$(post key "$d/a")
b=$(post key "$d/b")

# Admin signs a list with A and B, and hands it to A.
post invite "$d/cli" a "$a" 127.0.0.1:44001 machine b "$b" 127.0.0.1:44002 machine > "$d/a/invite"
post serve "$d/a" & a_pid=$!

# B joins by asking A. B must already be on the signed list.
post join "$d/b" "$admin" "$a" 127.0.0.1:44001
post serve "$d/b" & b_pid=$!
streams "$d/b" host blue & app_pid=$!    # the app on B
```

Now talk to B. Kill A first to show you don't need it any more:

```sh
target/debug/examples/streams "$d/cli" a b inspect
kill "$a_pid"
printf 'green\n' | target/debug/examples/streams "$d/cli" b b session
streams "$d/cli" b inspect
kill "$app_pid" "$b_pid"
```

**Change membership:** `post admit DIR NAME KEY IP:PORT machine` adds one,
`post remove DIR NAME` drops one. Then visit any remaining member so the
new list spreads. New streams use the new list. Streams that are already
open can keep going.

**Behind NAT?** Direct addresses work by default. If some machines can't
reach each other over UDP, set `WAYPOST_RELAY` to your Iroh relay URL
when you make the first invitation. Machines using `post join` need it set
too, until they get the list.

## Use it from code

Rust runs everything in-process. Go starts a short-lived `post` process
for you, so put `post` on your PATH.

```rust
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use waypost::direct::Session;

async fn inspect(dir: &std::path::Path) -> anyhow::Result<String> {
    let net = Session::visit(dir, "a").await?; // ask A for the list
    println!("{:?}", net.names());
    let mut b = net.dial("b").await?;          // talk to B directly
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

`inspect`, `watch` and `session` are just words the example app
understands. You can send HTTP, gRPC or any bytes you like. Full examples:
[Go host and client](go/streams/main.go), [Rust client](examples/streams.rs).

Only visits signed by the administrator reach `operator.sock`. Visits from
machines and readers go to `read.sock`. Keep the socket directory private.

## Open a stream between two machines

Use `node.DialPeer(ctx, "b")` on A. On B, call `node.ListenPeers()` once,
then `listener.AcceptPeer()` for each connection. Both ends get a Go
`net.Conn` with the other machine's `Name`, public `Assignment` and the
local directory `Revision`. Check the assignment before sending data.

The stream uses an existing machine link. Dialing an offline machine
fails. Readers cannot open these streams. When either end learns of a
directory edit it closes the stream, so reconnect and check again.
Nothing sent on the stream goes into the observation cache.

## Share a live value

Each machine owns entries under a topic, for example one entry per
container. Other machines follow them. If they lose contact, they keep
the last copy. When anything changes, only the changed entries travel.

```mermaid
flowchart LR
    b["Machine B<br/>replace('containers', ...)"] -- "changed entries only" --> a["Machine A<br/>changes('containers', cursor)"]
    b -- "changed entries only" --> c["Machine C<br/>(keeps last copy if offline)"]
```

```rust
let node = waypost::Node::open(dir).await?;
// Hand over your whole state. Only added, changed and removed keys are sent.
node.replace("containers", &BTreeMap::from([("web".into(), "running".into())]))?;
node.set("containers", "db", "starting")?;
node.delete("containers", "db")?;

// Every machine's entries, yours included. Then wait for anything newer.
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

Things to know:

- Setting the same value again sends nothing.
- You may skip values in between. You always end up with the latest.
- A deleted entry arrives with `deleted` set. When an owner leaves
  `members`, drop all of its entries.
- Only B can write B's entries. The sender is checked against the
  signed list, not trusted from the message.
- Removing a member hides its entries. A new key under the same name
  starts fresh, so restart your watch from `0`.
- `get` reads one entry. `next` waits for one owner's next change.
- This is for status, not commands. For anything that needs a reply, use
  a normal stream.

To see latency, call `node.rtts()` (Rust) or `node.RTTs(ctx)` (Go). A
missing number doesn't mean the machine is down.

## Give machines settings before they come online

When you admit a machine, you can attach a short public value to it, such
as its IP range. The admin signs it, so the machine can't change it.
Every member can read it, even before that machine has ever connected.

```go
invitation, err := waypost.Admit(ctx, dir, "b", key, addr, "10.0.2.0/24")
// On any member, even one that has never met b:
members, revision, err := node.Assignments(ctx, 0)
members, revision, err = node.Assignments(ctx, revision) // wait for the next change
```

```rust
let (members_revision, members) = node.assignments(0).await?;
let (_, next) = node.assignments(members_revision).await?;
```

The administrator can change existing settings together with
`waypost.Assign(ctx, dir, map[string]string{"b": "10.0.3.0/24"})`.
Visit a member to distribute the edit. The command line equivalent,
`post assign DIR`, reads the JSON map from standard input.

A CLI visit can read the same thing with `visit.Assignments()` (Go) or
`session.assignments()` (Rust). It shows the list from when the visit
started. Use `peers` to see who is connected right now.

## Already using Iroh?

Plug Waypost into the endpoint you already have. You supply the member
list yourself, and the two protocols share one UDP socket and identity.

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

Call `set_peers` whenever membership changes. An attached node drops
cached observations on withdrawal, key replacement and cold start.
Your application is responsible for closing its own streams on withdrawal.

Use `Node::attach_key(dir, "a", endpoint, "inventory", "self")` for one
observation per owner. It refuses other topics and keys on both publish
and receive, including unrelated local entries at startup. A missing
observation in `watch_key` is unknown. A connection alone cannot prove
that a service is ready. See the [working test](tests/attached.rs).

## When things go wrong

| What happened | What to do |
| --- | --- |
| Stream broke after you sent a request | Ask the machine what it did, then retry the same request |
| A machine is listed but not answering | Normal. The list includes offline machines |
| Watch missed some updates | Reconnect. You get the current value first |
| You removed a machine | Visit a remaining member so the new list spreads. Open streams may still run, and an offline machine may still trust the old list |
| A risky change across several machines | Have each one save and verify before replying. Keep the old version until all succeed |

For design details, trade-offs and what was removed along the way, read
[ARCHITECTURE.md](ARCHITECTURE.md).
