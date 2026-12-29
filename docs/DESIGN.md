# Design

One process, one thread for each core, one index that all threads share. A command runs on the thread that read it from
the network. There is no message to another thread and no process that is forked. This page says how that stays correct
and why each part looks the way it does. Terms are in `PRODUCT.md`.

## Threads and requests (`net`, `ring`, `exec`)

A connection stays with one thread. That thread reads requests, runs them, and writes the replies.

- Each thread has an io_uring of its own. The kernel puts what clients send into buffers that belong to the thread, not
  to a connection, so ten thousand quiet connections need no buffers. The replies of one round go out with one system
  call. A reply waits for others at most 0.2 ms, and never while a command runs that may take long.
- Containers often forbid io_uring, and kernels before 6.1 lack parts of it. The thread uses epoll then. The log and
  `INFO` (`multiplexing_api`) say which of the two it is, the setting is `event-loop`.
- Ubuntu's kernel 6.8.0-139 refuses the call that hands over the buffers, because its test of the spare fields is the
  wrong way round. The thread tries once more with a spare field filled.
- Requests that came together are looked at together: the thread finds all commands and hashes all keys first, and asks
  the processor to fetch the parts of the index, then the records. When the commands run, their data is in the cache.
  With io_uring this also works across clients: up to 16 that sent one request each are looked at together.
- When a client asks for one key several times in a row and one of these requests writes, the lock of that key stays
  until the last of them, at most 10 µs. Then the others get it.
- A command is one of four kinds: it needs nothing (reads of one key), shared locks, write locks, or the world, which
  means that all other threads stop for a moment. All locks are taken before the command starts, in one order.
- A client that waits (`BLPOP`, `XREAD BLOCK`) is parked. The thread that brings the data runs the command for it and
  passes the reply to the thread that owns the connection.
- Values from 16 KB on are handed to the kernel at once.
- A client that was silent for a second and waits for nothing becomes a record of 96 bytes (`idle`). The first byte it
  sends makes a whole client of it again. `idle_clients` in `INFO` counts them.
- After work a thread waits ten times for at most 0.5 ms before it sleeps longer. A core that rests longer than that goes
  into a sleep from which it needs almost 0.2 ms to wake up.

## A long request delays only its sender (`net`, `epoch`)

`ZUNIONSTORE` over large sets, `KEYS`, or `SMEMBERS` of a million names keep a thread for a long time. The other clients
of that thread are served in between.

- Every loop over many elements counts its steps (`epoch::worked`). About every 10 µs the thread looks into memory that
  it shares with the kernel, whether something came. This needs no system call. With epoll it asks every 50 µs.
- When something came, a second worker of the same thread reads and runs these requests, then the long one goes on. The
  request that was there first keeps at least half of the time. Three more can be in the middle of each other.
- A long reply is made while it is sent, in pages of at most 64 KB (`flow`). `SMEMBERS` of a million names needs the
  memory of a few pages, and others get their turn between two of them. Who changes the set meanwhile copies the pieces
  that it changes, as with snapshots. With a limit in `client-output-buffer-limit normal` replies are made whole.
- A client that sends thousands of requests at once lets others in every 0.1 ms. While more than 128 KB of its requests wait
  for their turn, nothing more is read from it, so a fast sender waits and its requests do not pile up in the server.
- Large files are written in pieces of 128 KB and removed in steps of 1 MB (`files`). The kernel needs 0.2 s to take the
  pages of a file of 600 MB away, and with one call nobody else would get the core meanwhile.
- The same happens while a request waits for a lock, or for other threads to stop.
- A request never moves to another thread: the io_uring of its connection belongs to the thread, and so do the buffers.
- A long read of one large value holds on to the value and gives its lock back before others get their turn. Who writes
  meanwhile copies the pieces that it changes, as with snapshots. Commands that calculate from large values
  (`ZUNIONSTORE`, `SINTER`, `SORT`) do the same. Before they store the result they lock their keys again. If a source is
  another one by then, they calculate once more, this time without giving the locks away.
- What runs in the middle of another request never waits for a lock, because its own thread may have it. It is put aside
  and tried again when the long request is over.
- Scripts and commands that need all other threads to stop are not run in the middle of another request, nor is a
  transaction that contains one. They wait until it is over. Others can be served in the middle of a script or an
  `EXEC`.
- Commands that hold something there is only one of, such as `FLUSHALL` and `CONFIG SET`, are not interrupted.

## Records and blocks (`arena`, `record`)

Values live in a log: blocks of 2 MB, each filled by one thread. A record is flags, key, optional expiry, value. Nothing
in it points anywhere, so it can move. The number of a record (its byte offset / 2) fits 40 bits.

- Keys are stored short. A prefix that at least 1% of the keys share ("user:") becomes one byte. A number takes the bytes
  of its value, hexadecimal rests take half a byte for each character, UUIDs 16 bytes. The prefixes are learned from the
  data (`tidy`).
- What stands in front of key and value (kind, form of the key, prefix, length of the value) is the shape of a record.
  Shapes that many records share get a number and take one or two bytes instead of three to six.
- A key of 16 bytes such as `key:000001234567` with a value of 64 bytes is a record of 68 bytes.
- Small hashes, lists, sets and sorted sets (up to 1 KB) are one record too. Larger ones, all streams, and strings above
  16 KB live in their own memory, and the record holds the pointer.
- A string is overwritten in place when the new one has the same length. Everything else is written behind the last
  record and the old one becomes dead bytes.

## Index (`index`)

1,024 to 65,536 segments, chosen by the top bits of the hash. A segment has one lock word, one version and one leaf, or a
directory of leaves. A leaf has room for 3 to 62 keys in 16 to 320 bytes: for each key 8 bits of its hash, one bit that
marks large values, and the place of the record in 4 bytes, 5 when the data is larger than 8 GB.

- The index costs 5 to 6 bytes for each key. A leaf grows in 13 steps. A full one of the last size becomes two, by the
  next bit of the hash, which is read from the records. Two that are almost empty become one again.
- Finding a key compares 16 of the 8-bit marks at a time, then reads the record whose mark is the same.
- The directory follows 22 bits of the hash, and `SCAN` goes along them: every key that stays is returned exactly once,
  also when leaves split in between.
- When the data is at rest, leaves that lie in half-empty pages move together, and the pages go back to the system.
- Reading takes no lock. The reader notes the version, reads, and compares it again. Writers take the lock of the
  segment. A command with several keys takes all its locks in one order. It also makes the counter in the lock word odd
  while it runs, and readers without a lock wait for it: nobody sees half a transaction.

## When memory can be used again (`epoch`)

Every thread announces the moment it starts a turn (one round of its event loop). A block or a table that left the index
is used again only after every thread has started a newer turn. The same marks let one thread stop all others for a
moment. That is needed for `FLUSHALL`, `SWAPDB`, the start of a snapshot, and scripts that touch keys they did not name.

## Large values (`chunk`, `dict`, `seq`)

A large collection is made of packed pieces of 0.7 to 4 KB. Each piece counts its holders and is copied only when
somebody changes it while another one still holds it. A hash or set is a table of such pieces (linear hashing, no moment
where everything is rebuilt). A list, stream or sorted set is a sequence of them with counts, so ranks and positions are
found in a few steps. A sorted set also has a table from the hash of a member to its score, without the member itself.

## Snapshots (`snap`)

All threads stop for a moment, a number goes up, and they go on. From then on the first writer of a segment first copies
its entries, 8 bytes for each key. Records are not overwritten in place while a snapshot runs, and blocks are not used
again. A large value that is about to change is kept by a counter, and its pieces are copied when they change. The cost
is what is written meanwhile, never a copy of the memory and never a pause that grows with the data.

## A start with a saved file (`frames`)

A saved file carries a map of itself, so clients are served as soon as the map is read. A key that is not in memory yet is
loaded first, with its part of the file.

- The file is made of frames of about 64 KB. Each holds all keys of some segments of the index, with a checksum of its own.
- The map stands at the end of the file, in two extra fields that Redis, Valkey, Redict, KeyDB and Dragonfly skip. It tells
  where each frame is and how many keys it has, so `DBSIZE` is right from the first moment.
- A key finds its segment through a hash with a secret number. The map has this number, so that the next start puts each
  key into the same segment. It is as secret as the data beside it. With `instant-start no` the file has neither.
- Before a command runs, the server looks at its keys. When up to four frames are missing and the system has them in its
  cache, they are loaded on the spot. Otherwise they are read first, the client waits, and the others go on.
- The workers load all other frames beside their clients. `INFO` shows `instant_start_active` and the bytes that are left.
- What needs all keys waits for the end: `KEYS`, `SCAN`, `RANDOMKEY`, `FLUSHALL`, `SWAPDB`, `SAVE`, scripts and functions.
- A frame whose checksum is wrong ends the server, because going on would lose keys without a word. The next start reads
  the whole file first and says what is wrong with it.

A server with a log of changes (`appendonly yes`), a replica, a group, a cluster and a file of another product load
everything first, on all cores. Do not write into the file while a server loads it. Put a new one in its place by renaming.

## The background pass (`tidy`)

One thread does this all the time. The threads that serve clients help in two cases: when dead records, or keys whose
time is over, come faster than the one thread can clear them away, each gives a part of its time that grows with what
waits, in steps of at most 0.1 ms; and when they have nothing else to do.

- Expiry: each block knows the earliest expiry in it. Only blocks where something is due are read. Those in which nothing
  counts any more go first, as a whole, then the one that waits longest.
- Cleaning: when more than a tenth of all bytes in blocks is dead, the live records of the worst blocks move elsewhere.
- Packing: keys with one prefix and values of one type form a class. After 2 MB of values the class gets a list of
  phrases, learned from the values themselves, and a better one each time 8 times as much was written. A phrase has up
  to 64 bytes, a list up to 16,512 of them. A tenth of the samples is held back and decides whether a list is used at
  all, with its own memory counted. Blocks that would get a tenth smaller are rewritten. New data is packed 0.3 s after
  its block is full.
- A packed value of up to 1 KB is a row of numbers with one or two bytes: each stands for a phrase of the list, or for a
  piece from up to 511 bytes earlier in the same value. Reading one is a short copy for each number, about a third of the
  work of a zstd frame. Longer values, and data where phrases save clearly less, are zstd frames with a dictionary. While
  clients need most of the processors, the search for the shortest row looks less far ahead.
- The busiest records stay unpacked as long as they are less than a tenth of their block. A value that is changed is
  written unpacked and packed again later.
- Large values are visited one second after a change. A piece that was not changed between two visits is packed.
- Dictionaries are learned by a thread that takes no locks, so it can stay out of the way of all others. At most 16 of
  them are ready for use at once, for all threads together.
- Memory for new blocks is prepared ahead by another thread. It asks for large pages, which can take the kernel many
  milliseconds, and nobody waits for it.

This is on from the start and needs no setting. It is the reason the store needs half the memory or less for JSON.

## Memory that goes back to the system (`gather`, `memory`)

What a server counts as used and what its process holds are two numbers, and the bill is for the second one. Three things
keep the two close together.

- Blocks of records that are empty give their memory back at once. A few stay ready for the next writes, and after five
  quiet seconds these go back too.
- Large values lie in memory of the allocator. Its own threads give free pages back within ten seconds
  (`jemalloc-bg-thread`). Without them a page goes back only when the thread that once took it asks for memory again, and
  a thread whose clients are quiet does not.
- The allocator keeps pieces of one size together in runs of pages. When most pieces of a run are gone, because they were
  packed or their keys deleted, the few that are left still hold all of its pages. When more than a sixteenth of the room
  is lost in this way, a pass asks for each piece how full its run is, and moves it if more than an eighth is free. One
  step holds the lock of a segment for at most 48 KB of copies (`activedefrag`, `active_defrag_hits` in `INFO`).

`the_process_gets_smaller_too` checks all three: it fails when the threads or the pass are switched off.

## A limit for memory (`evict`)

With `maxmemory` set, data is packed before anything has to go. After that, whole blocks are judged, the oldest first.

- A block is new or was passed once. As long as new blocks hold more than a fifth of all bytes, the oldest of them is
  next, otherwise the oldest of the others. In a new block, records of common size stay when they were read at all, in
  the others when they were read again since. Large records need more reads. So a burst of keys that nobody reads
  again does not push out what is in use.
- Reads are counted in two bits of the record, at most three between two passes. There is no list to maintain and no
  clock for each key, which is why `OBJECT IDLETIME` is coarse.
- Every thread may take a small amount before it looks at the sum of all threads again. The amount shrinks near the
  limit. With eight writers at once the store stayed within 1.5 MB of a limit of 48 MB.
- Copies of the change stream for replicas and working memory of the packers do not count, as in Redis. Otherwise a full
  server would remove keys to make room for the news that keys were removed.

## When the machine runs out of memory (`machine`)

A server without `maxmemory` grows until the system kills it. That would also hit data that has room once it is packed,
because it can come in faster than it is packed. So the server looks ten times a second how much is left of the memory of
the machine, and of every group of processes around it that has a limit, such as the one of a container. On a machine whose
processors are all busy that look may come late. So every thread that writes looks as well: after its part of a quarter of
what was left, and when little is left as soon as the last look is a fifth of a second old.

- With less than a quarter left it works out how much data still fits. For that it takes what a byte of data cost at the
  best of the last minute. Memory that was just freed goes back to the system with a delay, so the numbers of this moment
  would say that nothing helps.
- 32 MB stay free, and 8 MB for each thread, or a 64th of the memory if that is more: a thread fills some blocks of 2 MB while
  it empties others. When only twice as much is left, every thread packs before it writes more. At the end a write waits
  until packing has made room. When all is packed it is refused with an `OOM` error, or keys go if `maxmemory-policy`
  allows that.
- When other programs have most of the memory, the server packs and refuses nothing. A replica takes all that its primary
  sends, after it has packed.
- Fewer blocks are prepared ahead, and freed memory goes back to the system at once.

`a_small_machine_gets_more_in` and `a_full_machine_ends_no_server` check it with the hidden setting `memory-guard-total`.
With a real limit of 1,500 MB, 8 million JSON records (4.4 GB) came in with eight threads, eight times out of eight. Without
the guard the system killed the server. `memory-guard no` switches it off, and `memory_guard` in `INFO` says how it stands.

## Order of changes (`feed`, `aof`, `repl`, `link`)

Every change goes to one feed, in the order in which the locks were held. The place in it is the replication offset. The
append-only file and all replicas read the same bytes from it.

- `appendfsync always` holds replies back until the disk has the change, also replies that only show a change of
  somebody else. With `everysec` the file is written before the reply goes out: killing the process loses nothing that
  was answered, losing power costs up to a second. No reply waits for the disk then. Who finds the file taken is called
  as soon as it is free, and the list of the files has a lock of its own.
- The files are those of Redis 7: a base in RDB format, then commands. A replica keeps the stream of its primary in its
  own log as it came. After a restart it says where it stopped and goes on from there, without a new copy of all data.
- [Change Stream](CHANGES.md) reads the same bytes: from memory, or from files of the log that stay a while for it. A mark with
  the time goes into the feed at most once in a millisecond. A place and the mark before it are the ID of an entry, so all
  servers have the same IDs, and a change is stored once. One thread reads for all clients that wait.
- One snapshot serves all replicas that wait for one, and goes from memory to the connection.
- `FAILOVER` stops writers, waits until the replica has everything, and changes the roles. When the connection breaks
  at the wrong moment this server stays a replica, so there are never two primaries.
- `MIGRATE` sends keys while clients go on writing to them, repeats what changed, and holds the locks only for the last
  round.

## A group of servers (`group`, crate `densor-group`)

[GROUP.md](GROUP.md) says what a group promises. The rules are those of Raft. The log of Raft is the stream of changes that
replication sends anyway, and a place in it is a number of bytes. So a confirmed write needs no second log and no message
of its own: the followers say how far they are, and an answer leaves once more than half of the servers have what it
depends on. The connection holds the answer until then, the thread goes on with other requests.

- The rules are a crate without a clock, a network, a disk or a thread. The server says what happened and does what comes
  back. A simulation can do the same with thousands of bad days in a minute.
- A new leader puts its term into the stream, as a `PING` that replicas of any maker accept. Nothing counts before that
  entry does. A server that joins says which terms its stream has, and both find the last place that they share. If the
  server has changes behind that place, nobody confirmed them, and it takes a whole copy.
- A server that lost its memory may have confirmed something that it does not have any more. Its vote does not count until
  it has the whole stream again. That is why a group works without a disk: a leader needs more than half of all votes from
  servers that lost nothing, or the votes of all.
- Who hears the leader chooses nobody else for `group-patience`. The leader counts that time from the moment when it sent
  its message, less an eighth for clocks that run at different speeds. So it can answer reads alone, without asking the
  others each time. The clock is looked at right before an answer leaves, because a process can stand still at any moment.
- When the leader changes, connections with answers that still wait are closed. The result is unknown then, and a closed
  connection is how every client learns that.
- A server asks first whether it would be chosen. One that comes back from a cut network disturbs nobody.
- Replication users of old settings have no right to `GROUP`, so a stranger who may copy data cannot take part in a vote.

## Scripts (`script`, `lua`)

A script runs with the locks of the keys it names and sees no change of others in between. A key that it did not name is
locked when nobody else has it, otherwise all other threads stop until the script ends. Scripts that write run one at a
time today. When a script takes longer than `lua-time-limit`, a second loop on the same thread serves its other clients,
so `SCRIPT KILL` always gets through. The interpreter is our own, without `unsafe` code, with limits on memory and depth.

## Encryption (`tls`, `certs`)

TLS runs on the threads that serve the clients, with [rustls](https://github.com/rustls/rustls) and the cryptography of
[aws-lc](https://github.com/aws/aws-lc-rs). OpenSSL is not part of the server.

- rustls has no buffers of its own here. A connection keeps only the bytes of a record that has not come whole. A quiet
  one costs 8 KB.
- Replies are encrypted right before they are sent, at most 256 KB at once, so a large value is not there twice.
- Clients that know ML-KEM get it. An older one gets X25519 with what it sent first. rustls alone would ask it to begin
  again with P-384. A client gets one ticket for its next connection.
- What a client sends counts as a request only after its certificate was checked.
- The server looks at the certificate files as often as `tls-auto-reload-interval` says. If new ones cannot be used, the
  log says why and the old ones stay. Connections that are open go on with what they agreed on.
- To another server it checks who signed the certificate and until when it is valid, but not the name in it. Valkey
  does the same, because replicas and clusters often know only an address.

What differs from Valkey: TLS 1.0 and 1.1, ciphers without forward secrecy and certificates of X.509 version 1 are
refused. `tls-dh-params-file`, `tls-session-cache-timeout` and `max-new-tls-connections-per-cycle` are accepted and have
no effect.

## Taking the place of a running server (`takeover`, `memcached_pool`)

Densor answers from the first second and fetches what is not here yet. A small table remembers which keys were here once, so a
key that a client deleted, or whose time is over, is never fetched again. A command looks for its keys, then at that table.
When one is missing the command is put aside like one that waits for `BLPOP`, a thread asks the old server, and the command
runs again. Threads in the background list the old server and bring the rest. They wait while memory is short, and packing
goes first.

Of a cluster Densor reads the map of slots from any server, asks all primaries for their keys at the same time and follows
`MOVED` and `ASK`. After each pass it looks at the map again. When slots have moved, a key may have slipped past the listing, so
there is another pass until a whole one saw no move. `takeover-pause-writes` sends `CLIENT PAUSE 30000 WRITE` to every primary
and repeats it every two seconds. Nothing is read before the writes wait, and without Densor the pause ends by itself.

Values of Redis-like servers come as `DUMP`. Garnet gives only strings that way, and Kvrocks turns a text such as `01` into 1. So
the keys of both are read type by type: `WATCH`, the value with its ends and groups, `EXEC`. If the key changed meanwhile,
`EXEC` tells, and it is read again. Garnet places the elements of a HyperLogLog by another hash. One that comes from there has
a mark and goes on counting its way. Garnet's map of positions reaches from pole to pole and ours, like that of Redis, to 85
degrees, so their scores are computed again.

When the old server gets every change from then on, the pause there has to end. Connections that still wait there are closed
first, because Kvrocks runs a waiting write even when its client has gone.

Values of Memcached come with `mg` or `get`. For a pool every server is asked for every
key, and of several copies the one that was used last wins. Which server a client library would ask does not matter then.

## Every change goes back as well (`mirror`)

Servers of a cluster refuse `REPLICAOF`, and Kvrocks and Garnet follow nobody. So Densor writes to the old servers as a client
does. One thread reads the stream of changes like a replica and sends each command on, to the server that has the slot of its
key.

Any doubt is settled by the whole value. When a command could end differently there, because that version does not know it, the
slot moves, an answer never came or the key is in its last seconds, the name of the key is noted. Then its value of now goes
there, as plain commands that Redis 5.0 knows too. It is read together with the place in the stream, so changes that are in the
value already are left out.

A copy begins with the names of the keys there: what is not here goes away. Then every key here follows. Servers of a cluster
tell their names twice, because a key that moved from one to another meanwhile may have been in no list.

On the way back, writes go on until less than 256 KB are missing there, or half of the time is over. Only then do they wait.

Data of others stays. Densor writes only to servers that were empty, that its data came from, or that `mirror-overwrite` allows.
After a restart it knows them again by their run and by how much was written there.

On the way back writes wait, everything arrives, and each server there takes a write that changes nothing. From then on this
server refuses requests for data, so at no moment do both sides take writes. The file `densor-mirror` keeps that over a restart.

In a group the leader does this, and sends only what cannot be undone: a value read a moment ago waits until the group has
confirmed it. With each beat the others hear up to which place the old servers have everything, and they keep the stream from
there on. So the next leader needs no copy. What the last one may have sent already goes again as whole values. Before the first
of them it ends the connections that the last leader left there, and an old leader that wakes up finds a newer name and stops.
That the data went back is an entry in the stream, so whoever has the data knows it as well.

## Clients of Memcached (`memcached`, `memcached_binary`)

The port has a parser of its own, and then the same path as everything else: rights, limits, the feed, replicas and the log.
Each request becomes a command such as `mc.get`. A binary request is turned into the words of a text command, and the reply
back into frames, so there is one set of rules for both. An item with flags has them in a small head in front of its value.

Memcached keeps eight bytes per item for `cas`. Here the number is a checksum of the content, so it costs no memory. It only
has to change when the content does. An item that `md I` marked as out of date, or a place that `N` made for a value to come,
gets a number of its own, so that an answer from before cannot replace a newer one.

## Record of who did what (`audit`)

One line of JSON for each login, refusal and administrative command, and for each use of the keys that `audit-keys`
names. A line begins with the SHA-384 of the line above it, so a changed, lost or moved line breaks the chain there. A
thread of its own signs the last line with ML-DSA-65, one second after it and at most every ten seconds, and brings the
file to the disk. The thread that runs the command writes the line, before the command: what stands in the record may
have failed, but nothing ran that is missing. With `audit-strict yes` a command whose line cannot be written is refused.
The command itself is hidden as in `MONITOR` and `SLOWLOG`: passwords never reach the file. [AUDIT.md](AUDIT.md) has
the form of the lines, the settings and the limits.

## Clients that keep copies (`tracking`)

The server notes which client read which key before it reads the value. A change looks for notes after it is made. With
a fence between the two steps on both sides, one of them always sees the other: a client that read an old value hears of
the change. The news leaves before the reply to whoever made the change. A client that does not read its news gets
one message that says to forget everything, instead of a queue without end.

## When something goes wrong (`crash`)

A thread that fails writes a report with registers, stack, clients and the command it ran, and the process ends. It
does not go on without that thread, because others would wait for it.

## Where the code is

| Crate | Job |
|---|---|
| `densor-store` | Index, records, packing, large collections, snapshots without a second process |
| `densor-server` | Network, commands, transactions, replication, settings |
| `densor-group` | The rules of a group of servers |
| `densor-rdb` | Reads and writes the files and `DUMP` payloads of Redis and Valkey |
| `densor-crc64` | The checksum of those files |
| `densor-lua` | Lua 5.1 with the libraries that scripts expect |

The parsers for foreign files and the script engine forbid `unsafe` code. The index, the network and the
checksum use it in about 240 places, each marked, and nobody from outside has audited them yet. For comparison: 12 of the
[17 advisories](https://github.com/valkey-io/valkey/security/advisories) that Valkey published in 2026 are about memory.
