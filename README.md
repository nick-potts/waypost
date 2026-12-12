# Waypost

Each machine tells its neighbours what it sees. You can read the last known
values on any machine, even offline. To change something, ask its owner.
To learn whether other machines acted on it, wait for their own reports.

## Try a cutover

One machine owns the route for a service. Any entry can forward an operator's
request to that owner. The owner chooses both readers before it publishes.
The example starts after the replacement has passed its health check.

```rust
let change = node.begin("web", previous, "green", &["east", "west"])?;
node.wait(&change).await?;
retire("blue")?;
```

```go
change, err := node.Begin(ctx, "web", previous, "green", []string{"east", "west"})
if err != nil { return err }
if err := node.Wait(ctx, change); err != nil { return err }
return retire("blue")
```

Each reader runs the same loop. It catches up immediately on startup.
Install must save the configuration used on restart and verify the live result.
An error stops the loop before it can acknowledge the change.

```rust
let mut seen = 0;
loop {
    let next = node.next("owner", "web", seen).await?;
    install(&next.value)?;
    node.applied(&next)?;
    seen = next.version;
}
```

```go
var seen uint64
for {
    next, err := node.Next(ctx, "owner", "web", seen)
    if err != nil { return err }
    if err := install(next.Value); err != nil { return err }
    if err := node.Applied(ctx, next); err != nil { return err }
    seen = next.Version
}
```

Use Publish for ordinary observations and Snapshot to read them locally.
A disconnected machine stays visible. Publish an empty inventory to withdraw.
Next waits for a newer value and can skip intermediate versions.

Begin checks the previous version and rejects competing writes while receipts
are outstanding. A timeout leaves the change pending. Fetch the current change
with Snapshot and resume Wait. Never reuse an old backend identifier.
Serialize installation per slot. Never roll back on restart. A receipt records
past success. It cannot guarantee that the reader stays alive.
