# Built-in Metrics

Densor answers monitoring tools over HTTP by itself. This is off until a port is set:

    densor-server --http-port 9121

`CONFIG SET http-port 9121` does the same while the server runs, and 0 switches it off. The port listens on the addresses of `bind`.

| Path | What it says | Login |
| --- | --- | --- |
| `/metrics` | The numbers of `INFO`, for Prometheus and OpenTelemetry | When the default user has a password |
| `/health` | 200 while the process answers, also while it loads data | Never |
| `/leader`, `/follower` | 200 when this server leads its [group](GROUP.md), or follows in it. Otherwise 503. For load balancers | Never |
| `/ready` | 200 when requests get their data. Otherwise 503 and one word: `loading`, `stopping`, `disconnected` for a replica without its primary, `handing-back` and then `handed-back` when the [old servers](SWITCHING.md#mirror-back) have the data again | Never |

Names, labels and units are those of [redis_exporter](https://github.com/oliver006/redis_exporter), so dashboards and alerts written for it work here. What the exporter reads from other commands than `INFO`, such as the slow log or the size of single keys, is not there. Numbers that only Densor has begin with `densor_`.

## Access

A user needs the right to run `INFO`:

    ACL SETUSER prometheus on >a-long-password +info

While the default user has no password, nobody has to log in, and protected mode answers only this machine, as on the normal port. Probes of Kubernetes come from another address: set a password, or `protected-mode no` in a closed network.

`http-tls yes` encrypts the port with the certificate of `tls-cert-file`. Without it the password can be read on the way. `tls-auth-clients` counts here too, and by default it asks every client for a certificate when a `tls-ca-cert-file` is set. Kubernetes cannot show one, so its probes then need `tls-auth-clients optional`.

## Prometheus

```yaml
scrape_configs:
  - job_name: densor
    basic_auth:
      username: prometheus
      password_file: /etc/prometheus/densor-password
    static_configs:
      - targets: ["densor-1:9121", "densor-2:9121"]
```

An OpenTelemetry collector takes the same block in its `prometheus` receiver, below `config`.

## Kubernetes

```yaml
livenessProbe:
  httpGet: { path: /health, port: 9121 }
readinessProbe:
  httpGet: { path: /ready, port: 9121 }
  periodSeconds: 5
```

A replica that loses its primary gets no more requests until the link is back. If old data is better than none, use `/health` for both probes.

## Alerts

```yaml
groups:
  - name: densor
    rules:
      - { alert: ServerGone, for: 1m, expr: 'up{job="densor"} == 0' }
      - { alert: NotReady, for: 5m, expr: densor_ready == 0 }
      - { alert: NobodyLeads, for: 10s, expr: sum(densor_group_leads) != 1 }      # with a group
      - { alert: MemoryNearlyFull, for: 5m, expr: redis_memory_max_bytes > 0 and redis_memory_used_bytes / redis_memory_max_bytes > 0.9 }
      - { alert: ClientsRefused, expr: 'increase(redis_rejected_connections_total[5m]) > 0' }
      - { alert: ReplicaWithoutPrimary, for: 1m, expr: redis_master_link_up == 0 }
      - { alert: SnapshotFailed, expr: redis_rdb_last_bgsave_status == 0 }
      - { alert: LogNotWritten, expr: redis_aof_last_write_status == 0 }
      - { alert: ThreadsFull, for: 5m, expr: 'avg by (instance) (rate(densor_thread_busy_seconds_total[1m])) > 0.9' }
      - { alert: MirrorBehind, for: 10m, expr: densor_mirror_following == 0 or densor_mirror_keys_refused > 0 }   # with a mirror
      - { alert: AuditIncomplete, expr: 'increase(densor_audit_errors_total[5m]) > 0' }   # with an audit file
      - { alert: CertificateEnds, expr: redis_tls_server_cert_expires_in_seconds < 14 * 86400 }
```

When keys must never be thrown away, add `rate(redis_evicted_keys_total[5m]) > 0`. When a primary must have two replicas, add `redis_connected_slaves < 2` for its instance.
