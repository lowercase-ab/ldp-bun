# LDP from the command line

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md) explains the concepts;
read it first). The `ldp` binary is the server, a data client, and the admin
tool. Use it for setup, scripts, debugging, migrations and typed-query checks.

## Getting it

```bash
cargo install --git https://github.com/lowercase-ab/ldp --tag v{{version}} ldp
# or, with no host install, inside a running container:
docker exec -it <ldp-container> ldp …
```

`ldp skill export [dir]` (default `.claude/skills/ldp`) writes this skill to
a folder with no node running; `ldp skill show [file]` prints one file.
Without the binary, the clients write the same files from a running node's
connection string: `bunx ldp-bun skill export`, or `ldp_client::skill::export_from` in Rust.

## Two kinds of commands

| | Data commands (`pub sub req kv-store queue sql collection lock`) | Admin commands (`ldp admin …`) |
| --- | --- | --- |
| Talks to | the binary port (7423) | the admin HTTP port (7421) |
| Address | `--seeds 'host:7423[,host2:7423]?pin=…'` (`-s`) / `LDP_SEEDS` (default `127.0.0.1:7423`, and on a server the pin comes from its data directory) | `--admin http://host:7421` / `LDP_ADMIN` (default `http://127.0.0.1:7421`) |
| Credentials | `--namespace` / `LDP_NAMESPACE` and `--token` / `LDP_TOKEN` (or `LDP_USER` + `LDP_PASSWORD`) | `--user` / `LDP_USER` and `--password` / `LDP_PASSWORD` (a cluster or namespace admin) |

Export the data variables once instead of repeating flags. Do not also
export `LDP_USER`: data commands refuse a token together with a user, so pass
admin credentials per command (`--user admin`, with `LDP_PASSWORD` set):

```bash
export LDP_SEEDS='127.0.0.1:7423?pin=…' LDP_NAMESPACE=shop LDP_TOKEN=ldp_…    # the connection string
export LDP_ADMIN=http://127.0.0.1:7421 LDP_PASSWORD=…        # then: ldp admin --user admin …
```

Admin commands take `--json` for machine-readable output.

A user with two-factor sign-in also needs `--code` / `LDP_CODE` (the current
code from their authenticator app) for `ldp admin`; without it, the command
asks on a terminal and fails otherwise. Such a user cannot run data commands
with `LDP_USER` + `LDP_PASSWORD`: use an API token. Administrators turn off
someone's two-factor sign-in with `ldp admin user two-factor-off <name>`.
When everyone is locked out, `ldp reset-user <name> --data-dir <dir>
[--two-factor-off] [--password …] [--make-admin] [--create]` on a server
(reads the cluster secret from the data directory; no sign-in).

## Setting things up (admin)

Ask the user before creating or deleting anything on a shared cluster.

```bash
ldp admin status                                              # cluster, nodes, warnings, namespaces, events
ldp admin ns create shop --description "web shop"
ldp admin ns show shop                                        # databases, KV stores, queues, locks, tokens, users
ldp admin token create orders_service -g shop=rw --raw        # prints only the ldp_… secret; roles: ro, rw, admin
ldp admin token access orders_service -g shop=rw -g reports=ro  # replace grants
ldp admin token revoke orders_service

ldp admin kv-store create users -n shop --publish-to kv.users       # durable, 3 copies; publishes updates to kv.users.<op>
ldp admin kv-store create sessions -n shop --tier memory --ttl 15m --max-size-mib 256 --when-full evict   # a cache
ldp admin kv-store publish users kv.users -n shop                   # set subject prefix (or `--clear` to stop publishing)
ldp admin kv-store list -n shop

ldp admin queue create order_events -n shop -s 'orders.>'     # collects these subjects; repeat -s for more
ldp admin queue create mail_jobs -n shop -s 'jobs.mail.>' --max-age 72h --ack-wait 1m
ldp admin queue create latest_prices -n shop -s 'prices.>' --latest-per-subject
ldp admin queue list -n shop
ldp admin queue peek mail_jobs -n shop --limit 25 [--order oldest] [--subject 'jobs.mail.>']
ldp admin queue get mail_jobs 42 -n shop
ldp admin queue delete-msg mail_jobs 42 43 -n shop
ldp admin queue purge mail_jobs -n shop --before-seq 100 | --subject 'jobs.mail.>' | --all [--limit 1000]
ldp admin queue requeue dead_letters -n shop --all [--limit 500] [--target-queue Q] [--target-subject S] [--keep]
ldp admin queue pause mail_jobs -n shop                        # or `resume`, or `controls --rate-max 50 --rate-per-ms 1000 --max-in-flight 32`
ldp admin queue consumer pause|resume|controls|delete mail_jobs mail_workers -n shop

ldp admin db create main -n shop                              # 3 voting copies by default (pass --no-backup to opt out of backups)
ldp admin db backup-policy main -n shop off|on                # opt an individual database out of (or back into) continuous backups
ldp admin db replication main -n shop --tolerance 2           # survive 2 node failures (5 copies)
ldp admin db preferred-primary main -n shop n1                # prefer n1 as primary (auto-failback when online & caught up); pass --clear to reset
ldp admin db handoff main -n shop [--to n1]                   # gracefully hand off primaryship to another caught-up voter
ldp admin db schema main -n shop                              # tables, columns, views
ldp admin db insights main -n shop                            # table/index sizes, slow queries, and index suggestions
ldp admin db outbox main -n shop [--json]                     # live outbox pending count, lanes, and recent drops
ldp admin db syncs main -n shop [--json]                      # declared SQL syncs, target health, and diagnostics
ldp admin db backups main -n shop                             # list base backups, WAL range, and active/queued backup
ldp admin db backup main -n shop [--no-wait]                  # start (or coalesce-queue) a base backup
ldp admin db backup-cancel main -n shop [--scope running|queued|all]   # cancel running and/or queued base backup
ldp admin db restore main_copy -n shop --from main [--until …] [--lsn …] [--backup] [--external review|drop|keep]  # restore into empty DB (backups default off; pauses in awaiting_review if external triggers/syncs exist)
ldp admin backups restore-finalize <job_id> [--default-action drop|keep] [--keep <id>] [--drop <id>] [--retarget <id>=<target>] [--cancel]  # finalize or cancel a restore paused in awaiting_review

ldp admin catalog create storefront -n shop                   # create a search catalog (3 voting copies by default)
ldp admin catalog list -n shop                                # list search catalogs in a namespace
ldp admin catalog replication storefront -n shop --tolerance 2 --read-replicas all
ldp admin catalog delete storefront -n shop                   # delete a search catalog and all its collections
ldp admin collection list -n shop -c storefront               # list collections in a catalog
ldp admin collection delete products -n shop -c storefront    # delete a collection

ldp admin backups keygen                                      # generate a 256-bit base64 encryption key (offline)
ldp admin backups get                                         # show continuous backup settings
ldp admin backups s3 --endpoint https://… --bucket … --access-key … --secret-key … --retention 30d --fast-track 6h --encryption-key …
ldp admin backups dir --path /var/backups/ldp --retention 30d --fast-track 6h --encryption-key …

ldp admin format                                              # show active format, per-node formats, and blocking nodes/clients
ldp admin format auto off                                     # disable automatic format finalization (stays off across upgrades)
ldp admin format finalize                                     # run upgrade steps and advance active_format (no rollback after)

ldp admin logs get                                            # show live cluster filter, node upper limit, and root-trace sample %
ldp admin logs set ldp::web=debug                             # narrow cluster logging within each node's RUST_LOG upper limit (--clear resets)
ldp admin logs sampling 2.5                                   # set live root-trace head-sampling percentage (0–100, default 100)
```

Nothing needs a replica count. Replication flags exist for when the default
(survive 1 node failure) is not what you want: `--tolerance 1|2` and
`--read-replicas N|all` on create, `ldp admin kv-store|queue|db|catalog replication NAME`,
and namespace defaults with `ldp admin ns defaults NS --component kv|queue|db|search`.
Only values the eligible nodes can hold are accepted; see `ldp admin <thing> --help`.

## Data commands

```bash
# Subjects
ldp pub orders.eu.created '{"orderId":1}' -H content-type=application/json
ldp pub jobs.mail.77 '{"orderId":77}' --stored --id order_77 [--sync]   # into collecting queues; prints how many
ldp sub 'orders.>' --headers                                          # prints `subject [headers] payload`
ldp sub prices.get --respond 'price of {}'                            # a responder
ldp req prices.get apples --timeout 2s

# Queues
ldp queue mail_jobs --consumer mail_workers                           # print and ack; --no-ack, --count N, --new, --sync

# KV stores
ldp kv-store users put users/42 '{"name":"Ada"}' -H content-type=application/json   # prints the version
ldp kv-store users put users/42 '…' --expect 7                              # compare-and-set (0: create-only); --ttl, --sync
ldp kv-store users get users/42 [--stale] [--headers]
ldp kv-store users scan --start users/ --end users0 --limit 50 [--stale]
ldp kv-store users del users/42
ldp kv-store users batch users/users/u2=bob users/by_email/bob@example.com=u2 --create   # atomic
ldp sub 'kv.users.*' --headers                                        # follow KV updates when publish_to = kv.users

# SQL
ldp sql main 'select * from items where id = $1' -p 7                 # -p per param, or --params '[7]'
ldp sql main @schema.sql                                              # a file; `-` for stdin
ldp sql main 'select count(*) from items' --stale --format json       # table | json | jsonl | tsv
ldp sql main                                                          # interactive prompt
ldp sql '' 'select o.id, u.name from @orders.orders o join @users.profiles u on u.id = o.user_id' --stale # namespace-level read-only SQL
LDP_NAMESPACE=_system ldp sql cluster 'select * from nodes'          # the cluster's own views (admin/ro grant on _system)

# Search catalogs & collections (`-c <catalog>` or `LDP_CATALOG`)
ldp catalog list [--json]
ldp catalog ensure storefront [--tolerance 2] [--read-replicas all]   # created | updated | unchanged (admin token)
ldp catalog delete storefront                                         # admin token
ldp collection -c storefront list [--json]
ldp collection -c storefront show products [--json]
ldp collection -c storefront ensure products @products.schema.json    # created | updated | unchanged (read_write token)
ldp collection -c storefront delete products                          # read_write token
ldp collection -c storefront put products '{"id":"1","title":"Red shoe","price":59}'
ldp collection -c storefront get products 1
ldp collection -c storefront patch products 1 '{"price":49}'
ldp collection -c storefront import products @products.ndjson         # JSON array or NDJSON
ldp collection -c storefront search products --q shoe --query-by title --where 'price < 100' --sort 'price asc' --facet brand --limit 20   # or --sort "random('seed', field)"
ldp collection -c storefront search products @query.json              # full JSON SearchQuery (flags override)
ldp collection -c storefront del products 1
ldp collection -c storefront del-where products --where 'price = 0'   # or --q / --query-by

# Delayed messages and schedules
ldp pub reminders.send '{"user":7}' --delay 15m --id reminder_7       # or --at 2026-12-24T18:00:00+01:00
ldp delayed cancel reminder_7
ldp schedule set cleanup jobs.cleanup --every 5m --payload '{"job":"cleanup"}' -H content-type=application/json
ldp schedule set report reports.daily --cron '0 6 * * mon-fri' --timezone Europe/Stockholm --missed latest
ldp schedule list | pause NAME | resume NAME | run NAME | delete NAME

# Locks
ldp lock nightly_report -- ./run-report.sh                            # run under the lock ($LDP_LOCK_TOKEN), then release
ldp lock deploy --wait 0                                              # exit 2 if not free now
ldp lock import --max-writers 3 -- ./worker.sh                        # up to 3 hold it at once (a counting lock); not with --read
```

## Migrations and typed queries

The `ldp` binary has no migration or type commands. Bun projects use the
`ldp-bun` CLI that ships with the client (`bunx ldp-bun migrate up`,
`bunx ldp-bun types`; see [bun.md]({{base}}/bun.md)); it needs only a
reachable server, so it works when the server runs in Docker. Rust projects
call `Migrator` from their own code or a small `src/bin/migrate.rs` (see
[rust.md]({{base}}/rust.md)).

Never run a migration `down` against a shared or production database without
the user's say-so.

## Testing simulator (`ldp simulate`)

Run a fast, in-memory single-node simulator (real SQL, Search, KV, Queues, Locks, Timers, and Outbox; no Raft or disk I/O) with `/_sim/*` control endpoints for tests:

```bash
ldp simulate --client-listen 127.0.0.1:0 --http-listen 127.0.0.1:0 --namespace app --print-json
# Options: --frozen (freeze virtual clock), --strict-auth, --token TOKEN

# From the Docker image (listens on 0.0.0.0 there; connection string reads 127.0.0.1):
docker run --rm -p 7422:7422 -p 7423:7423 ghcr.io/lowercase-ab/ldp:latest simulate
curl -s localhost:7422/_sim/status   # connectionString, pin (token: ldp_sim_localdevtoken unless --token)
```

The simulator also serves the web UI on its HTTP port (`http://localhost:7422/`, `uiUrl` in the readiness JSON): SQL editor, KV stores, queues, search, schedules. No sign-in; the browser acts as an admin of every namespace.

The readiness JSON (and `GET /_sim/status`) has `connection_string`: the
client address with `?pin=`, as for a cluster; connect with that.

Control endpoints on the simulator's HTTP port (absent from `ldp serve`):
- `GET /_sim/status`, `POST /_sim/reset` (`{"disconnect": false}`)
- `GET /_sim/clock`, `POST /_sim/clock/advance` (`{"ms": 60000}`), `POST /_sim/clock/set` (`{"unixMs": ...}`), `POST /_sim/clock/freeze`, `POST /_sim/clock/unfreeze`
- `POST /_sim/namespaces/{ns}/kv-stores/{name}/evict` (`{"keys": [...] | "prefix": "..." | "all": true, "emitEvents": false}`), `.../full` (`{"full": true}`), `.../stale_lag` (`{"enabled": true}`)
- `POST /_sim/namespaces/{ns}/databases/{db}/stale_lag` (`{"enabled": true}`), `POST /_sim/namespaces/{ns}/outbox/pause`, `POST /_sim/namespaces/{ns}/outbox/flush`
- `GET|POST|DELETE /_sim/faults`, `DELETE /_sim/faults/{id}` (`component`, `op`, `target`, `kind`: `conflict|unavailable|unknown|full|timeout|rate_limited|permission|not_found|internal|disconnect|delay`, `remaining`)
- `POST /_sim/tokens`, `DELETE /_sim/tokens/{token}`, `POST /_sim/disconnect`

