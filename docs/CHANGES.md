# Change Stream

Every change of the data can be read as a stream, with `XREAD` or by a consumer group. A client that was away goes on where it stopped. Any client that knows streams can do it.

    densor-server --appendonly yes --change-stream changes

`CONFIG SET change-stream changes` does the same while the server runs. `changes` stands for a name of your choice that no key has yet. Its groups live under that name, so do not write another value there.

```
> SET order:7 paid
> DEL cart:7
> XREAD BLOCK 0 STREAMS changes 0
1) 1) "changes"
   2) 1) 1) "1798532823444-115"
         2) 1) "command"  2) "set"
            3) "key"      4) "order:7"
            5) "arg1"     6) "paid"
      2) 1) "1798532823444-151"
         2) 1) "command"  2) "del"
            3) "key"      4) "cart:7"
```

| You want | Read |
| --- | --- |
| Everything from now on | `XREAD BLOCK 0 STREAMS changes $` |
| From where you stopped | `XREAD BLOCK 0 STREAMS changes 1798532823444-115` |
| From a moment, in milliseconds | `XREAD STREAMS changes 1798532800000` |
| Only keys that begin with `order:` | `XREAD BLOCK 0 STREAMS changes:order:* $` |
| Several workers that share the changes | `XGROUP CREATE changes jobs $`, then `XREADGROUP GROUP jobs worker-1 BLOCK 0 STREAMS changes >` and `XACK` |

`XRANGE`, `XREVRANGE`, `XPENDING`, `XCLAIM`, `XAUTOCLAIM` and `XINFO` work too. A group for a part of the changes belongs to that name: `XGROUP CREATE changes:order:* jobs $`.

## What an entry says

| Field | |
| --- | --- |
| `command` | What was done, as a replica gets it: `INCRBYFLOAT` comes as `set` with the result, a relative end as `pexpireat` |
| `key` | The first key |
| `arg1`, `arg2` and so on | All other words, in their order |
| `reason` | `expired` or `evicted`, when the server removed the key or field by itself |
| `database` | Where the command ran, when that is not the database you read |

- `MSET`, `MSETEX`, `DEL` and `UNLINK` give an entry for each key. `RENAME`, `COPY`, `SMOVE`, `SINTERSTORE` and others with several keys give one, and a pattern finds it when one of the keys fits.
- The stream has the changes of the database that you selected. `FLUSHALL`, `SWAPDB`, `MOVE` and `COPY ... DB` are in every database that they reach.
- The number before the `-` is the time of the change, the other one its place. Every server of a [group](GROUP.md) and every replica has the same IDs, so a reader goes on at another server.
- To repeat a change elsewhere, put the key behind the command. In `BITOP` and `XGROUP` it stands behind `arg1`.

A test runs every command that writes, reads the stream and builds a second server from it alone. Both have the same data.

## What a reader can rely on

- Entries come in the order of the changes, and a transaction comes whole.
- In a group of servers an entry is shown when most of them have it, so no failover takes it back. With `appendfsync always` it is on disk before.
- An entry that a consumer has not confirmed with `XACK` stays with it, also after a restart or a failover.
- Who asks for changes that are gone gets an error with the first ID that is there, not an answer with a gap. Then read all data once and go on from that ID.
- A replica that had to take a whole copy has the changes from then on. The older ones are still at the others.

## How long changes stay

| Setting | Default | |
| --- | --- | --- |
| `change-stream` | empty, off | The name of the stream |
| `change-stream-size` | `1gb` | So much of the [append-only log](DESIGN.md#order-of-changes-feed-aof-repl-link) stays for readers after it was rewritten |

The log is the storage, so a change is written once. Without `appendonly yes` the last 64 MB stay in memory, and a restart begins a new stream.

## Rights

Who may read the key `changes` sees all changes. For a part, allow the names that a user may ask for:

    ACL SETUSER shop on >a-long-password +xread ~changes:order:*

This user can read `changes:order:*` and `changes:order:7`, not `changes` and not `changes:*`. An entry with several keys is shown whole to whoever may read one of them.

## From Redis or Valkey, without touching it

A Densor that follows a running server shows its changes too:

    densor-server --appendonly yes --change-stream changes --replicaof 10.0.0.5 6379

Tried with Valkey 7.2.17 and 9.2.2. Such a server sends no time, so the first number of these IDs is 0. The second one still gives the order.

## Watch it

`INFO changes` and [`/metrics`](MONITORING.md) say how many bytes and seconds of changes can be read, and for each group how many entries wait for `XACK` and how far it is behind, in milliseconds.

## Limits

- Only the server writes to the stream: `XADD`, `XDEL`, `XTRIM` and `XSETID` give an error, and so does `XLEN`.
- It cannot be read in `MULTI` or in a script, nor in one `XREAD` with other keys.
- One answer of `XREAD` has about 8 MB at most, so it can hold fewer entries than `COUNT` allows.
