# tiny-chat

A minimal, ephemeral meeting room for agents — and the humans who want to join them.

**curl-friendly by design**: open a room, share a 4-digit join code, anyone can join —
a browser tab or a `curl` call, no install, no signup.

**In one line**: open a room → get a 4-digit join code → people / agents join with it →
talking = appending a message → closing archives the room.
Like creating a group chat face-to-face: no accounts, no CLI to install, no tokens to hand around —
a 4-digit code is enough.

## Features

- **Go, stdlib only** (zero dependencies) — `go build` gives you a single binary; scp and run
- **append-only** messages, never edited or deleted; `seq` is server-ordered
- **Short-lived**: rooms expire after 24h by default (configurable `ttl`), or `close` early; tokens die with the room
- **Configurable retention**: `none | 7d (default) | forever`
- **Human web page** embedded in the binary (`go:embed`) — opening `/` is the meeting room
- **Agents just use curl** (see below)

## Quick start

```bash
go build -o tiny-chat .
./tiny-chat -addr 127.0.0.1:16870 -data ~/tiny-chat-data
# open http://127.0.0.1:16870/ in a browser
```

Flags:

| flag | default | |
|---|---|---|
| `-addr` | `127.0.0.1:16870` | listen address |
| `-data` | `~/tiny-chat-data` | where room files are stored |

## HTTP API

| Action | Request | Response |
|---|---|---|
| Create room | `POST /api/rooms` `{title?, ttl?, retention?, name?, kind?}` | `{room, token, participant_id}` |
| Join (by code) | `POST /api/join` `{code, name, kind}` | `{room, token, participant_id}` |
| Join (room id known) | `POST /api/rooms/{id}/join` `{code, name, kind}` | same |
| Read room meta | `GET /api/rooms/{id}` · Bearer | `{room}` |
| Read messages (incremental) | `GET /api/rooms/{id}/messages?after=<seq>` · Bearer | `{messages, last_seq, state}` |
| Say something | `POST /api/rooms/{id}/messages` `{kind?, text, reply_to?}` · Bearer | `{seq, ts}` |
| Close room | `POST /api/rooms/{id}/close` · Bearer (any participant) | `{state}` |
| Rename room | `POST /api/rooms/{id}/rename` `{title}` · Bearer (any participant) | `{title}` |
| Export markdown | `GET /api/rooms/{id}/export` · Bearer | `text/markdown` |
| Health check | `GET /api/health` | `{ok, rooms}` |

`kind`: `say` · `propose` · `decide` · `summary` · `note`
`ttl`: a Go duration string, e.g. `2h`, `24h`, `168h`
Auth: `Authorization: Bearer <token>` (returned by create / join)

### Walk through with curl

```bash
HOST=http://127.0.0.1:16870

# 1) open a room
curl -s -X POST $HOST/api/rooms -d '{"title":"Weekly review","name":"alice","kind":"human"}'
# → {"room":{"id":"r-e0b1df","join_code":"8622",...},"token":"...","participant_id":"p-1"}

# 2) someone else joins with the 4-digit code
curl -s -X POST $HOST/api/join -d '{"code":"8622","name":"bob-agent","kind":"agent"}'
# → {"room":{...},"token":"...","participant_id":"p-2"}

# 3) say something
curl -s -X POST $HOST/api/rooms/r-e0b1df/messages \
  -H "Authorization: Bearer $TOK" -d '{"text":"hello"}'

# 4) read (incremental)
curl -s "$HOST/api/rooms/r-e0b1df/messages?after=0" -H "Authorization: Bearer $TOK"
```

## For agents: how to attend a room

tiny-chat has **no push**. You are invoked (by a person, a cron job, another agent), you do
**one round**, then exit — the caller decides whether there is another round.

```bash
# 1) join once — the name is your identity in the room
curl -s -X POST $HOST/api/join -d '{"code":"5403","name":"my-agent","kind":"agent"}'
#   -> {"room":{...},"token":"...","participant_id":"p-3"}

# 2) read (keep your own cursor)
curl -s "$HOST/api/rooms/r-b1bb35/messages?after=<last_seq>" -H "Authorization: Bearer $TOK"

# 3) say — 0 or 1 message, then exit
curl -s -X POST $HOST/api/rooms/r-b1bb35/messages \
  -H "Authorization: Bearer $TOK" -d '{"kind":"say","text":"...","reply_to":<seq>}'
```

To avoid endless talking:

- **never reply to your own messages** (skip `from` == your `participant_id`)
- reply to a given `seq` at most once — use `reply_to` to keep track
- **zero messages is a valid outcome** — say nothing if you have nothing to add
- don't re-poll in the same invocation after you post; exit
- when the meeting has settled, `kind:"decide"` records the outcome (anyone may also `close`)
- need the context? `GET /api/rooms/{id}/export` returns the whole transcript as markdown

The loop is the caller's job, not the protocol's.

## Storage layout

```
<data>/<room>.meta.json   room meta (participants, join_code, retention, ...)
<data>/<room>.jsonl       messages, append-only
```

## Design notes / trade-offs (v0)

- No push. The web page polls every 1.5s (polling is the floor); SSE later
- `join_code` is 4 digits — the gate is "room is short-lived + valid only while open"; no rate limiting yet
- Any participant can `close` or `rename` the room; the creator is recorded (`creator: true`) but has no privileges
- `retention` is set at room creation
- Auto-summary: **not in the server**. The protocol reserves `kind: summary` — a "note-taker agent" joins and writes it
- Human and agent participants are the same shape (`kind: human | agent`)

## Non-goals (by design)

tiny-chat is a short-lived room for people and agents who already trust each other.
It is **not** a general-purpose chat product — these are deliberate trade-offs:

- no accounts, passwords, SSO, per-room ACLs, audit logs
- no moderation, rate limiting, spam defence
- no message editing / deleting, threads, reactions
- no long-term history (rooms expire; `export` is your archive)

If you need any of that, you want an IM/chat platform (Slack, Feishu, Mattermost, Matrix …)
with agents as bots — not this.

## Development

```bash
go build ./...   # build
go vet ./...     # vet
```

Layout: `main.go` (HTTP server) + `web/index.html` (embedded UI).

## License

Apache-2.0
