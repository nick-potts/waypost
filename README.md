# Waypost

Ask any machine for directions. Then talk to each destination yourself.
The entry machine can leave. Your CLI needs a key and an invitation,
and keeps no replica. A lost reply means the outcome is unknown.

## First network

Run `post key DIR` once per participant. Give the operator the printed
public keys. Run `post invite ADMIN_DIR NAME KEY IP:PORT ROLE ...` to
issue one signed address book. Give each machine that invitation as
`DIR/invite`. Run `post serve DIR`. An application listens on
`DIR/operator.sock` for changes and `DIR/read.sock` for inspection.
Run `post visit ADMIN_DIR ENTRY` for the lifetime of a command.
It refreshes the invitation from ENTRY and exposes `DIR/dial.sock`.
Send a line with the machine name and read one line back. After OK,
use the stream as an ordinary connection. The special name ? lists peers.

## Deploy

Open a stream to the host. Ask Docker whether the image exists. Send
missing bytes, start or reuse the replacement and check its actual response.
Ask each serving proxy to switch. A proxy replies only after saving its
startup file and checking what it serves. If any reply is missing, leave
both copies up. Run the command again through any machine. Check again
before removing the old copy. The CLI owns this decision.

The previous [replicated design](REPLICA.md) remains a comparison.
