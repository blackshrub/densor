# Design

One process, one thread for each core, one index that all threads share. A command runs on the thread that read it from
the network. There is no message to another thread and no process that is forked. This page says how that stays correct
and why each part looks the way it does. Terms are in `PRODUCT.md`, numbers against other servers in `SCOREBOARD.md`.

## Records and blocks (`arena`, `record`)

Values live in a log: blocks of 2 MB, each filled by one thread. A record is flags, key, optional expiry, value. Nothing
in it points anywhere, so it can move. The number of a record (its byte offset / 2) fits 40 bits.

- Keys are stored short. A prefix that at least 1% of the keys share ("user:") becomes one byte. Hexadecimal and decimal
  rests take half a byte for each character, UUIDs 16 bytes. The prefixes are learned from the data (`tidy`).
- Small hashes, lists, sets and sorted sets (up to 1 KB) are one record too. Larger ones, all streams, and strings above
  16 KB live in their own memory, and the record holds the pointer.
- A string is overwritten in place when the new one has the same length. Everything else is written behind the last
  record and the old one becomes dead bytes.

## Index (`index`)

1,024 to 65,536 segments, chosen by the top bits of the hash. A segment has one lock word and one table of 64-byte
buckets. A bucket has a version and 7 entries of 8 bytes: place of the record, 22 bits of the hash, two flags.

- A key can be in two buckets. A new key moves up to two others out of the way before the table grows. Tables are about
  88% full when they grow, by a fifth. The index costs 10 to 12 bytes for each key.
- The 22 bits alone decide both buckets. Growing never reads a record. The second bucket is one of 16 distances from the
  first, so `SCAN` can find all entries of a range of these bits: every key that stays is returned exactly once, also
  when the table grows in between.
- Reading takes no lock. The reader notes the versions, reads, and compares them again. Writers take the lock of the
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

## The background pass (`tidy`)

One thread for every four that serve commands, at low priority.

- Expiry: each block knows the earliest expiry in it. Only blocks where something is due are read.
- Cleaning: when more than a tenth of all bytes in blocks is dead, the live records of the worst blocks move elsewhere.
- Packing: keys with one prefix and values of one type form a class. After 2 MB of values the class gets a zstd
  dictionary, learned from the values themselves, and a better one each time 8 times as much was written. A tenth of the
  samples is held back and decides whether a dictionary is used at all. Blocks that would get a tenth smaller are
  rewritten. New data is packed 0.3 s after its block is full.
- The busiest records stay unpacked as long as they are less than a tenth of their block. A value that is changed is
  written unpacked and packed again later.
- Large values are visited one second after a change. A piece that was not changed between two visits is packed.

This is on from the start and needs no setting. It is the reason the store needs half the memory or less for JSON.

## Order of changes

Changes go to one feed, in the order in which their locks were held. The append-only file and the replicas read it.
