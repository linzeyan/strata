#!/usr/bin/env bash
# Logins by STRATA_AUTH (design.md D79), part of T4 (docs/testing.md): the aggregator restarted as
# trust, scram-sha-256 and cert, and with STRATA_TLS_REQUIRED, each login answered as Postgres
# answers it. Needs a cluster (STRATA_CLUSTER, scripts/lib.sh) and openssl. Every step logs to
# <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=auth
EXPECTED_STEPS=15
source "$(dirname "$0")/lib.sh"

# A certificate $2 signs for subject $3 into $OUT/$1{,-key}.pem, with the extensions $4. webpki
# takes only v3 certificates, which extensions make, and refuses a CA's (make_cert's has CA:TRUE)
# as a server's.
sign() {
  local name=$1 ca=$2 subject=$3
  printf '%b' "$4" >"$OUT/$name.cnf"
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "$subject" \
    -keyout "$OUT/$name-key.pem" -out "$OUT/$name.csr" || return
  openssl x509 -req -in "$OUT/$name.csr" -CA "$OUT/$ca.pem" -CAkey "$OUT/$ca-key.pem" \
    -CAcreateserial -days 1 -extfile "$OUT/$name.cnf" -out "$OUT/$name.pem"
}

# A CA that STRATA_TLS_CA names and the clients trust; the server's certificate for TLS_ENV; client
# certificates it signed for CN=au_cert and for no CN; and one for CN=au_cert another CA signed.
certs() {
  local client='extendedKeyUsage=clientAuth\n' ca
  for ca in ca rogue-ca; do
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
      -subj "/CN=strata-$ca" -keyout "$OUT/$ca-key.pem" -out "$OUT/$ca.pem" || return
  done
  sign tls ca /CN=strata \
    'extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\n' || return
  /bin/mv -f "$OUT/tls.pem" "$OUT/tls-cert.pem" || return
  sign client-au_cert ca /CN=au_cert "$client" || return
  sign client-nocn ca /O=strata "$client" || return
  sign client-rogue rogue-ca /CN=au_cert "$client"
}

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  run 03-certs certs || return
  start_aggregator 04-aggregator || return
  run 05-setup "$VERIFY" auth-setup
  stop_aggregator
  expect_refusal 06-refuse-method 'STRATA_AUTH=`md5`' STRATA_AUTH=md5
  expect_refusal 07-refuse-cert-without-ca 'STRATA_AUTH=cert needs STRATA_TLS_CA' \
    STRATA_AUTH=cert "${TLS_ENV[@]}"
  expect_refusal 08-refuse-required-without-tls 'need STRATA_TLS_CERT' STRATA_TLS_REQUIRED=true
  start_aggregator 09-aggregator-scram STRATA_AUTH=scram-sha-256 "${TLS_ENV[@]}" || return
  run 10-scram "$VERIFY" auth-scram "$OUT"
  stop_aggregator
  start_aggregator 11-aggregator-cert STRATA_AUTH=cert "${TLS_ENV[@]}" \
    STRATA_TLS_CA="$OUT/ca.pem" || return
  run 12-cert "$VERIFY" auth-cert "$OUT"
  stop_aggregator
  start_aggregator 13-aggregator-tls-required STRATA_TLS_REQUIRED=true "${TLS_ENV[@]}" || return
  run 14-tls-required "$VERIFY" auth-tls-required "$OUT"
  stop_aggregator
  # The certificate of another CA fails the handshake, which the aggregator logs.
  run 15-no-warnings no_warnings 'connection failed.*UnknownIssuer'
}

steps
summary
