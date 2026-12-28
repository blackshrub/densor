# Encrypted connections

This is Quantum-Safe TLS. The settings have the names that Redis and Valkey use:

```sh
densor-server --port 0 --tls-port 6379 \
  --tls-cert-file server.crt --tls-key-file server.key --tls-ca-cert-file ca.crt
```

| To | Set |
|---|---|
| let clients in without a certificate | `tls-auth-clients no` |
| log in with the name in the certificate, without a password | `tls-auth-clients-user CN` |
| encrypt the connection to a primary, and that of `MIGRATE` | `tls-replication yes`, `tls-cluster yes` |
| look every minute for new certificates, without a restart | `tls-auto-reload-interval 60` |
| sign with ML-DSA, and keep a second certificate for older clients | `tls-cert-file`, with `tls-alt-cert-file` and `tls-alt-key-file` |
| refuse everybody whose keys a quantum computer could open | `tls-protocols TLSv1.3`, `tls-groups X25519MLKEM768:SecP384r1MLKEM1024:MLKEM1024` |

Clients that know X25519MLKEM768 use it without any setting, older ones X25519. TLS 1.0 and 1.1 and ciphers without
forward secrecy are not offered. Tried with OpenSSL 3.5.9.
