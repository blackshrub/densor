# Signed Audit Log

Densor can write down who logged in, who was refused, who ran administrative commands and who touched certain keys. Each line stands in the file before the client gets its answer, and a check finds every line that somebody changed, removed or added later.

    densor-server --audit-file audit.log

The file lies in `dir`. Beside it the first start makes `audit.log.key`, the key that signs the record.

## What is in it

One JSON object per line:

```json
{"n":17,"time":"2026-12-27T18:40:00.123Z","event":"login","user":"alice","address":"10.0.0.7:52344","client":42,"before":"5b1e…"}
{"n":18,"time":"2026-12-27T18:40:02.871Z","event":"command","user":"alice","address":"10.0.0.7:52344","client":42,"words":["config","set","maxmemory","4gb"],"before":"c03f…"}
```

| `event` | When | More in the line |
| --- | --- | --- |
| `login` | A password or a client certificate was right. Over HTTP once an hour for each user and address | |
| `denied` | A login failed, or the user has no right to a command, key, channel or database | `reason`, `object` |
| `command` | An administrative command runs, also in a transaction or a script | `words`, without passwords |
| `access` | A command reads or changes a key that `audit-keys` names | `command`, `keys`, never a value |
| `left-out` | There were more refusals than lines for them | `denied`, how many |
| `begin`, `start` | A file begins, or the server started | `key`, `torn` when a crash cut off the last line |
| `seal` | A signature for everything above it | `signature` |

`before` is the SHA-384 of the line above. A seal follows about a second after a line, and on a busy server every ten seconds. It is signed with ML-DSA-65 (FIPS 204), which also withstands quantum computers.

## Settings

| Setting | Default | |
| --- | --- | --- |
| `audit-file` | empty, off | Only at the start |
| `audit-events` | `command denied login` | Which events get a line |
| `audit-keys` | empty | Patterns such as `patient:* card:*`. Who reads or changes one of these keys gets an `access` line |
| `audit-strict` | `no` | `yes`: when a line cannot be written, a login, an administrative command or the access to a watched key is refused with `MISCONF`. `no`: the server goes on and counts the missing lines |
| `audit-file-size` | `1gb` | A longer file becomes `audit.log.000001`, and the record goes on in a new `audit.log`. 0: never |

Densor never deletes a file of the record. Move old ones away as your rules ask for.

Up to 1,000 refusals at once get a line each, and after that one in each second. The others are counted. So nobody can fill the disk by trying passwords.

## Check a record

    densor-server --check-audit audit.log.000001 audit.log

This needs no running server and no key:

```
whole: line 1 to 20481
events       19870
seals        611
key          8d2f0c…
last sealed  line 20480, 2026-12-27T18:41:09.402Z, command
Compare the key with the one you noted, or give it with --key.
```

When something was changed, it names the first line that is wrong and ends with 1. A file that cannot be read gives 2.

Do these two things once, or the check proves less than it could:

- **Note the fingerprint of the key.** The server writes it into its log at every start, and `--check-audit --key 8d2f0c… audit.log` compares it. Without it somebody could write a new record with a key of their own.
- **Watch the number of lines.** `INFO stats` has `audit_lines`, and [`/metrics`](MONITORING.md) has `densor_audit_lines_total`. A record that was cut off at its end is whole in itself, but it has fewer lines than your monitoring saw.

## What it does not prove

- Who can read `audit.log.key` can write a record that passes the check. Keep the account of the server for the server, and copy old files to another machine.
- Lines of the last seconds before a crash carry no seal until the server starts again.
- The keys of `SORT … GET pattern` and the names that `KEYS` or `SCAN` list do not count as access.
- Each server writes its own record. In a [group](GROUP.md) keep those of all servers.
