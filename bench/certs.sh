#!/bin/bash
# certs.sh FOLDER: makes certificates for measurements and trials: a signer (ca), a server and a client, all with P-256.
set -e
mkdir -p "$1"; cd "$1"
openssl ecparam -genkey -name prime256v1 -noout -out ca.key
openssl req -x509 -new -key ca.key -sha256 -days 3650 -subj "/CN=densor trial" -out ca.crt
for n in server client; do
  openssl ecparam -genkey -name prime256v1 -noout | openssl pkcs8 -topk8 -nocrypt -out $n.key
  openssl req -new -key $n.key -subj "/CN=$n" -out $n.csr
  openssl x509 -req -in $n.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 3650 -sha256 -out $n.crt \
    -extfile <(echo "subjectAltName=DNS:localhost,IP:127.0.0.1")
  rm $n.csr
done
rm ca.key ca.srl
chmod 600 *.key
