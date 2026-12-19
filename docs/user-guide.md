# User guide: from a fresh key to a safe read

This guide is for people who store and query data on the Sentio Network through a local HouseGate
agent. It covers installation, the account key, funding and the daily usage credit, creating a
database and tables, writing, reading, and operator keys. Operators running server-mode HouseGate should read the
[README](../README.md) instead.

The examples use **devnet2**, the network a key-only agent joins by default.

| | devnet2 |
|---|---|
| Chain id | `7892301` (native token ST) |
| Chain RPC | `https://sentio-devnet.test-rpc.sentio.xyz` |
| Explorer | `https://devnet-explorer.sentio.xyz` |
| AddressBook | `0xb7e9E56DFC27bcfA63698F2F5890e186426A0123` |
| Billing | `0x29308290173F324b7Fdb0596A94665144Df17C9b` |

## How it fits together

`clickhouse-client` talks to the agent on `127.0.0.1:9000`. The agent signs every query with your
key and forwards it to the indexer that hosts the database. An indexer admits a statement only
against the usage credit your account has set on chain for the current epoch (§3), and a change of
the database registry (`CREATE DATABASE`, `CREATE TABLE`, `GRANT`, ...) needs an authorization signed
for that one action (§5). Writes to storage-integrity (SI) tables
go through a signed statement lane: the network orders them, replicates them and later promotes them
to the verified ("safe") copy. Your address is your account: it owns the databases you create and
pays for the statements you run.

## 1. Install

You need `housegate` **v0.39.0 or newer** (older releases do not dial the indexer that hosts a
database; the signing command of §5 came with v0.38.0) and `clickhouse-client` **26.3 or newer**
(older clients cannot send inline `INSERT ... VALUES`; see §6).

```bash
# Homebrew (macOS / Linux)
brew tap housegate/housegate
brew install housegate

# or a release binary (linux-amd64 or darwin-arm64), from
#   https://github.com/housegate/housegate/releases
# or the container image
docker pull ghcr.io/housegate/housegate:latest
```

`foundry`'s `cast` sends the on-chain transactions below (the usage credit of §3, operators in §8)
and reads the chain. Any wallet that can call a contract does the same.

## 2. Create a key

Any Ethereum private key works. Keep it in a file only you can read and pass it to the agent through
the environment, never as a command-line argument: arguments, including a `$(cat key)` expansion,
are visible in process listings.

```bash
mkdir -p ~/.config/housegate && chmod 700 ~/.config/housegate
umask 077
cast wallet new --json > ~/.config/housegate/new-wallet.json
jq -r '.[0].private_key' ~/.config/housegate/new-wallet.json > ~/.config/housegate/agent.key
jq -r '.[0].address' ~/.config/housegate/new-wallet.json > ~/.config/housegate/agent.address
rm ~/.config/housegate/new-wallet.json
cat ~/.config/housegate/agent.address        # your account address
```

Your account sends a few transactions itself: the deposit and the usage credit of §3, the
latter once per epoch, and optionally operators (§8). To send them, import the same key once into foundry's
encrypted keystore (paste the key at the prompt, then choose a password) and sign with
`--account housegate`:

```bash
cast wallet import housegate --interactive
```

<a id="funding-an-account"></a>

## 3. Funding an account

Two things have to be in place before a statement is admitted: a balance in the **Billing**
contract, which pays, and a **usage credit**, which says how much each indexer may charge the
account in the current epoch. The commands of this guide use these variables:

```bash
rpc=https://sentio-devnet.test-rpc.sentio.xyz
ab=0xb7e9E56DFC27bcfA63698F2F5890e186426A0123          # AddressBook
billing=0x29308290173F324b7Fdb0596A94665144Df17C9b
```

### Billing balance

Every statement is charged to the paying account's balance in the **Billing** contract, not to its
plain token balance:

- each query is one unit, each `INSERT` one unit (two for an inline `INSERT ... VALUES`). A
  statement that was admitted is charged also when it is refused afterwards, for example for a
  missing authorization (§5); a refusal with `INSUFFICIENT_BALANCE` costs nothing;
- each `CREATE DATABASE` and each `CREATE TABLE` that succeeds is a one-time charge on top.

A new account's Billing balance is zero, so its first statement fails with:

```
INSUFFICIENT_BALANCE (code=1003): Insufficient balance: payer=0x… signer=0x…; fund the payer's Billing balance, …
```

**On devnet2 you bring your own ST**, the chain's native token. Your account needs it twice: as a
deposit in your Billing balance, which pays for your statements, and as a little left on the
account itself, which pays the gas of the transactions it sends (the deposit and the usage credit
below).

Deposit directly (`amount` in wei, and `--value` must equal it):

```bash
cast send $billing 'deposit(uint256)' 10000000000000000 --value 10000000000000000 \
  --rpc-url $rpc --account housegate
```

Check the balance (wei) at any time:

```bash
cast call $billing 'balances(address)(uint256)' "$(cat ~/.config/housegate/agent.address)" --rpc-url $rpc
```

`depositTo(account, amount)` funds another account the same way, and `withdraw(amount)` returns
an unspent balance as ST.

<a id="usage-credit"></a>

### Usage credit

An indexer admits a statement only against a usage credit: the most units and the most tokens it
may charge the paying account in the current epoch. The paying account sets it itself, on chain,
for each indexer it sends statements to; nobody can set it for another account, an operator key
included (§8).

An epoch is one day on devnet2. A credit ends with its epoch and cannot be set ahead, so **set it
again after every epoch change**, before the next statement. The block is complete on its own, for
a new shell on another day:

```bash
rpc=https://sentio-devnet.test-rpc.sentio.xyz
ab=0xb7e9E56DFC27bcfA63698F2F5890e186426A0123
usage=$(cast call $ab 'getAddress(string)(address)' usage_tracker --rpc-url $rpc)
epochs=$(cast call $ab 'getAddress(string)(address)' epoch_controller --rpc-url $rpc)
epoch=$(cast call $epochs 'currentEpoch()(uint256)' --rpc-url $rpc)
epoch=${epoch%% *}
for indexer in 0 1 2; do
  cast send $usage 'setUsageCredit(uint256,uint64,string,string,bool,uint256,uint256)' \
    "$epoch" "$indexer" query '' false 1000 1000000000000000 --rpc-url $rpc --account housegate
done
```

Each transaction has to report `status 1 (success)`. The last two arguments are the most units and
the most tokens (wei) that indexer may charge in this epoch. On devnet2 a unit costs 1e12 wei, so
1000 units and 1e15 wei are a day of light use. Sending it again replaces the two limits; what was
used so far still counts, so a credit that is used up needs higher limits, not the same ones. `0 0`
revokes the credit at once. The indexers that serve devnet2 today are 0, 1 and 2: a credit on each
of them needs no lookup of which one hosts a database. An indexer that joins later needs a credit of
its own.

When the epoch ends, and what is left of a credit on one indexer (`0` below; the answer is most
units, most tokens, used units, used tokens):

```bash
cast call $epochs 'currentEpochEndAt()(uint256)' --rpc-url $rpc        # unix time
cast call $usage 'usageCredit(address,uint256,uint64,string,string,bool)(uint256,uint256,uint256,uint256)' \
  "$(cat ~/.config/housegate/agent.address)" "$epoch" 0 query '' false --rpc-url $rpc
```

Without a credit that covers the statement, on the indexer that serves it and for the current
epoch, the statement fails with the same `INSUFFICIENT_BALANCE (code=1003)` as an empty Billing
balance: its text speaks of the Billing balance in both cases. Between the end of an epoch and the
start of the next one nothing is admitted and `setUsageCredit` reverts: wait until `currentEpoch()`
has gone up, then set the credit for the new epoch.

## 4. Start the agent

```bash
export HOUSEGATE_AGENT_KEY="$(cat ~/.config/housegate/agent.key)"
housegate        # agent mode, devnet2, listening on 127.0.0.1:9000
```

With only a key and no config file the agent joins devnet2, discovers the network and table state
itself and keeps its write sequence counters on disk (see the README's agent section for the
location). Run one agent per key at a time. For verified reads by default, start it with
`-si-read-mode safe` (see §7). Leave it running and use another terminal for the steps below.

## 5. Create a database and a table

`CREATE DATABASE`, `DROP DATABASE`, `CREATE TABLE` in your database, `GRANT` and `REVOKE` change
the on-chain database registry. Each needs an authorization for that one action, signed by the
account the statement runs as: your agent's account, or the owner it acts for with an operator key
(§8). `housegate database-authorize` signs it and prints a prefix that goes in front of the
statement. A database name is unique on the whole network, so choose your own in place of `mydb`:

```bash
sign() { housegate database-authorize "$@" -key-file ~/.config/housegate/agent.key; }
ch()   { clickhouse-client --host 127.0.0.1 --port 9000 "$@"; }       # reads the statement from stdin

p="$(sign create-database -database mydb -max-fee 10000000000000)" &&
  printf '%s' "${p}CREATE DATABASE mydb" | ch
p="$(sign create-table -database mydb -table events -max-fee 10000000000000)" &&
  printf '%s' "${p}CREATE TABLE mydb.events (id UInt64, kind String, ts DateTime64(3)) ENGINE = MergeTree ORDER BY id" \
    | ch --database mydb
```

Take the prefix first and send the statement only when signing succeeded, with nothing between the
two. A prefix is good for one statement and for two minutes, and until then anyone who holds it can
use it: sign right before sending, and pass the statement on stdin as above, not as an argument.
`-max-fee` is the most the creation may cost, in wei, from your Billing balance. A statement without
its prefix is refused with `... missing or invalid EIP-712 database authorization` and still costs a
query. A prefix that has expired or was used before is refused as well, not always with that text.
After an outcome you are not sure of, look at the state on chain before you sign again. The
README's [Signing registry mutations](../README.md#signing-registry-mutations) has every action and
flag.

The network assigns a new database to one of its indexers and registers it on chain with you as its
Owner. From then on connect with `--database mydb`, so that the session is on the indexer that
hosts it. It may take a few seconds until the agent knows the host of a new database: if the first
session fails right after the creation, try it again. A new table starts *pending*: writes to it
are refused with the retryable code 733 `... is pending activation (retryable)` until it turns
active, usually within a minute.

**Admitted column types.** Which types a table may declare is decided by the network's table
admission rules version, a consensus parameter.

- Admission rules v1: `String`, `FixedString(32)`, `Bool`, `Int8`…`Int64`, `UInt8`…`UInt64`,
  `Float32`, `Float64`, `Date`, `DateTime`, `DateTime('UTC')`, and `DateTime64(0..9)` with an
  optional `'UTC'`.
- Admission rules v2, once the network has activated it, adds `Date32`, `UUID`, `Int128`,
  `Int256`, `UInt128`, `UInt256`, `LowCardinality(String)`, and `Nullable(T)` for every type above
  except `LowCardinality(String)`.

Nothing else under either version: no `Decimal`, `Array`, `Map`, `Tuple`, `Enum`, no other
`LowCardinality` and no nested `Nullable`. A `PARTITION BY`, if any, must be a single `String`
column. A `CREATE TABLE` with another type is refused before anything is created (code 392
`... refused by table admission rules ...: column_type: ...; nothing was created`).

**Append-only.** SI tables accept `INSERT` only. `UPDATE`, `DELETE`, `ALTER`, `TRUNCATE` and
`RENAME` are refused; to change a schema, drop the table and create it again.

**No views.** `CREATE VIEW` and `CREATE MATERIALIZED VIEW` are refused in a database with SI
tables (code 392 `... is in a storage-integrity database; views and materialized views cannot be
created there`), and so is a view in another database whose body reads an SI table. Query the
tables directly, or put the view's `SELECT` in your query (a `WITH` clause works). `DROP VIEW` still
works, so a view created before this rule can be removed. Ordinary databases keep views and
materialized views.

### Views read only their own database

A view or materialized view may reference only the database it is created in: its body, every
subquery, `IN` operand, CTE, `UNION` arm and `view()` in it, and a materialized view's `TO` table.
Anything else is refused before ClickHouse sees it:

```
permission: CREATE_VIEW references table "secret" of database "db2"; a view or materialized view may only reference its own database "db1"
```

Holding Owner on both databases does not change this, and `system` tables are refused in a view
body too (they always were). Query the other database directly, or join it in your own `SELECT`.

For the same reason `RENAME TABLE` and `EXCHANGE TABLES` cannot move a table or view to another
database (`... cannot move a table or view to another database`): a view renamed out of its
database would keep reading it, and a materialized view keeps firing on a source, and writing into
a `TO` table, that was moved elsewhere. Renames within one database work as before. To move a
table's data, `INSERT INTO <db2>.<t> SELECT * FROM <db1>.<t>` and drop the old one.

Why: every account's views run as the one ClickHouse user the server shares, so ClickHouse's own
`SQL SECURITY` does not separate accounts. A view in `db1` over `db2` would let every reader of
`db1` (including a public grant) read `db2`, and would go on doing so after the creator lost access
to `db2`. A materialized view would copy `db2` into `db1` on every insert into `db2`, by anyone. A
body that read a database hosted by another indexer would also be rewritten into a `remote()` call
carrying this server's peer credentials (a peer-relay token, or the static peer credentials), and
ClickHouse would store them in the view's definition.

What revoking access means: a view belongs to its database, not to the account that created it.
Reading it needs Read on that database, as reading its tables does. An account that loses access to
the database keeps no access through views it created, and the views stay until someone with Write
runs `DROP VIEW`; `DROP DATABASE` drops them with the database.

**Upgrading a server (operators).** Views created before this rule are not removed or re-checked,
so a cross-database view keeps serving the other database. After upgrading, find them on each
ClickHouse server, with the physical database (`rewriter.physical_database`) in place of `phys`:

```sql
SELECT name, engine
FROM system.tables
WHERE database = 'phys' AND engine IN ('View', 'MaterializedView')
  AND (position(create_table_query, 'remote(') > 0
       OR arrayExists(d -> d != splitByChar('.', name)[1],
                      extractAll(create_table_query, 'phys\\.[`"]([^`".]+)\\.')))
```

Each row is `<database>.<view>`. Drop it through HouseGate (`DROP VIEW <database>.<view>`, which
needs Write on that database) or directly on ClickHouse (`` DROP VIEW phys.`<database>.<view>` ``), and
tell the database's owner.

### Granting access

As Owner (or Admin) you grant other accounts with ordinary `GRANT` statements, each with its signed
prefix (`sign` and `ch` as above); addresses are quoted identifiers, and the two below stand for
the accounts you grant:

```bash
# writer (implies read)
p="$(sign grant -database mydb -grantee 0x1111111111111111111111111111111111111111 -privileges write)" &&
  printf '%s' "${p}GRANT INSERT ON mydb.* TO \`0x1111111111111111111111111111111111111111\`" | ch --database mydb
# reader
p="$(sign grant -database mydb -grantee 0x2222222222222222222222222222222222222222 -privileges read)" &&
  printf '%s' "${p}GRANT SELECT ON mydb.* TO \`0x2222222222222222222222222222222222222222\`" | ch --database mydb
```

`-privileges` names what the statement's privileges stand for: `SELECT` is `read`, `INSERT` is
`write`. `write` is more than inserts: it includes reading, and creating and dropping tables.
`REVOKE` takes the action `revoke` with the same flags.

The grantee then runs its own agent with its own key and pays for its own statements: it needs a
Billing balance and a usage credit of its own (§3).

## 6. Write

```bash
# streamed formats: Native, Values (rows on stdin), CSV, TSV, JSONEachRow
printf '1,click,2026-11-10 00:00:00.000\n2,view,2026-11-10 00:00:01.000\n' \
  | clickhouse-client --host 127.0.0.1 --port 9000 --query 'INSERT INTO mydb.events FORMAT CSV'

# inline VALUES (clickhouse-client 26.3 or newer)
clickhouse-client --host 127.0.0.1 --port 9000 \
  --query "INSERT INTO mydb.events VALUES (3, 'click', now64(3))"
```

Client-side constraints on SI writes:

- native protocol only (port 9000 of the agent); there is no HTTP interface;
- no compression: the client does not compress to a loopback address by default; when the agent is
  on another host, pass `--compression=0` (a 26.8 or newer client also sends that option as the
  query setting `compression=false`, which the lane accepts and drops; `--compression=1` is
  refused);
- no other query settings on an SI `INSERT` (including `async_insert`);
- `--database <db>` is fine on an SI `INSERT` from the release after v0.39.0 on: recent 26.8 and
  newer clients send that option, or a `<database>` from their configuration file, as the query
  setting `database`, which the lane accepts and drops when it names the session's database. An
  agent of v0.39.0 or older refuses it like any other setting: there, name the table as
  `<db>.<table>`, leave `--database` out and remove `<database>` from the client configuration.
- the agent moves the `INSERT` to the indexer that hosts an active table by itself; while a new
  table is still pending it does not, so wait for the table before the first write;
- `INSERT ... SELECT` is not supported;
- a 25.x `clickhouse-client` sends inline `VALUES` in a shape the lane refuses: upgrade, or use
  `FORMAT Values` with the rows on stdin;
- at most 64 MiB per statement and 65536 rows per inline `VALUES`;
- in an inline `VALUES`, `now()`, `rand()` and `generateUUIDv4()` are replaced by constants before
  signing, so every row of one statement gets the same value.

A refusal that did not use up the statement's sequence number ends with `[client_seq unspent]`; the
agent reuses that number, and you can simply retry.

## 7. Read

Connect with `--database <db>`: the agent dials the indexer that hosts the database the session opens with. A `USE <db>` later in a session does not move it to another indexer, so open a new connection for a database that is hosted elsewhere:

```bash
clickhouse-client --host 127.0.0.1 --port 9000 --database mydb \
  --query "SELECT count() FROM events SETTINGS SQL_x_read_mode = 'safe'"
```

There are two read modes:

| Mode | Returns | Use it for |
|---|---|---|
| `safe` | only rows the network has verified and promoted. New rows appear after promotion, typically within minutes. | anything that must be final; the only mode a replica serves when the owning indexer is down |
| `unsafe_latest` | safe rows plus rows that are ordered but not yet promoted | dashboards that want the newest data and can tolerate rows that are not final |

The default is set by the indexer (devnet2 currently defaults to `unsafe_latest`). Choose per query
with `SETTINGS SQL_x_read_mode = 'safe'`, or for every query of an agent with
`housegate -si-read-mode safe`. When the owning indexer is unavailable the agent fails reads over to
a replica, which answers `safe` only and refuses `unsafe_latest`.

`SELECT *` and `DESCRIBE` hide the internal `_hg_row_id` column. `SHOW CREATE TABLE`, `EXPLAIN`,
session `SET`, `FINAL` and `PREWHERE` are refused on SI tables.

<a id="operator-keys"></a>

## 8. Operator keys

An account can let other keys act and pay on its behalf. This keeps the owning key offline and
gives each service its own key.

1. The owner adds the operator on chain. This is a transaction the owner sends itself, so the owner
   needs a little ST for gas:

   ```bash
   rpc=https://sentio-devnet.test-rpc.sentio.xyz
   ab=0xb7e9E56DFC27bcfA63698F2F5890e186426A0123
   perms=$(cast call $ab 'getAddress(string)(address)' permissions --rpc-url $rpc)
   cast send $perms 'addOperator(address)' <operator address> \
     --rpc-url $rpc --account housegate
   cast call $perms 'getOperators(address)(address[])' <owner address> --rpc-url $rpc
   ```

2. The operator runs its agent with its own key and names the owner:

   ```bash
   export HOUSEGATE_AGENT_KEY="$(cat ~/.config/housegate/operator.key)"
   housegate -agent-owner <owner address>
   ```

   Its queries are billed to the owner, and its writes to the owner's databases are admitted as the
   owner's. `removeOperator(address)` revokes it.

Two things stay with the owner's key. The usage credit (§3) is set by the paying account, which is
the owner: an operator cannot renew it. And the authorizations of §5 are signed by the owner's key,
while the operator's agent signs the query: give `housegate database-authorize` the owner's key
file with `-key-file` (the `sign` helper of §5 names the agent's key file, and a flag is not given
twice, so change the helper or call the command directly).

A query that names a payer whose operator list does not include the signing key fails with
`UNAUTHORIZED_SIGNER (code=1002)`.

## 9. Common errors

| Error | Meaning | What to do |
|---|---|---|
| `INSUFFICIENT_BALANCE (code=1003)` | the payer's Billing balance is zero, or the payer has no usage credit that covers the statement on that indexer in the current epoch (the text names the Billing balance either way) | §3: check the balance, then the credit of the current epoch on that indexer; set it if the epoch has changed, raise its limits if it is used up |
| `... missing or invalid EIP-712 database authorization` | a `CREATE DATABASE`, `DROP DATABASE`, `CREATE TABLE`, `GRANT` or `REVOKE` came without a signed prefix the indexer accepts: none, expired, or not signed by the account the statement runs as | sign it with `housegate database-authorize` right before sending (§5). A prefix that was used before, or that was signed for another action, table or privilege, passes this check and is refused by the contract instead, with the error of the creation or permission transaction |
| `Connection reset by peer` on a session without `--database` | the indexer the agent chose did not answer; an account that has no database yet is sent to any registered indexer | run the statement again; with a database, connect with `--database <db>` |
| `UNAUTHORIZED_SIGNER (code=1002)` | the signer is not an operator of the named payer | §8 |
| `QUERY_REJECTED (code=1001)` | the balance, credit or operator check could not complete | retry |
| 733 `... (retryable)` | the table is pending, or a source is restarting | retry shortly |
| 497 `... is not a writer of database <db>` | your key has no Owner or Write grant on `<db>` | ask its Owner for `GRANT INSERT` |
| 392 `... was refused: ...` | the table uses a type outside the admitted set | `DROP TABLE` and create it with admitted types (§5) |
| `... cannot move a table or view to another database` | a `RENAME TABLE` or `EXCHANGE TABLES` names two databases | rename within one database; copy data with `INSERT ... SELECT` (§5) |
| `... a view or materialized view may only reference its own database ...` | the view's body, or a materialized view's `TO` table, names another database or a `system` table | query the other database directly (§5) |
| 392 `... views and materialized views cannot be created there` | views are not supported in a database with SI tables | query the tables directly (§5) |
| `... is append-only: only INSERT and SELECT are accepted, ...` | SI tables are append-only: `UPDATE`, `DELETE`, `ALTER`, `TRUNCATE`, `GRANT` and other DDL on them are refused, and signing does not change that | use `INSERT`; to change a schema, `DROP TABLE` and create it again (§5) |
| `... can be read only by SELECT, or by INSERT ... SELECT or CREATE TABLE ... AS SELECT into an ordinary table; ...` | a view, a table engine, an `ALTER` / `UPDATE` / `DELETE` subquery or a write into an SI table reads an SI table | query the SI table with `SELECT`, or copy it into an ordinary table first |
| `Cannot load data for command line suggestions: ... system table system.completions is not accessible; ...` (printed once when an interactive `clickhouse-client` starts) | `system.completions` would show every account's database, table and column names, so it is refused; keyword completion still works | nothing; start `clickhouse-client` with `-A` (`--disable_suggestion`) to hide the line |
| `... database information_schema is not accessible; ...`, or `system table system.<t> is not accessible` | `information_schema` and most `system` tables are shared by every account and are refused | use `SHOW DATABASES`, `SHOW TABLES` and `DESCRIBE TABLE` instead |
| `... accepts INSERT only through the signed statement lane, which is not enabled on this server` | the server you reached has no SI ingress lane | send the `INSERT` through the agent to an indexer that hosts the database |
