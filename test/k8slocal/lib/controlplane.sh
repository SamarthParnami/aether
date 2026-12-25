# shellcheck shell=bash
# Control plane as unprivileged processes on 127.0.0.1: etcd, kube-apiserver, kube-controller-manager,
# kube-scheduler. Sourced by run.sh; expects STATE, BIN and the helpers from run.sh (log, die,
# free_port, start_bg, wait_for).

K8S_VERSION=${K8S_VERSION:-v1.38.0}
ETCD_VERSION=${ETCD_VERSION:-v3.7.5}

# fetch_binaries downloads the pinned releases into $BIN (outside the repo) and checks every file
# against the checksum published next to it. Nothing downloaded is ever committed.
fetch_binaries() {
  mkdir -p "$BIN"
  local b
  for b in kube-apiserver kube-controller-manager kube-scheduler; do
    [ -x "$BIN/$b" ] && continue
    log "download $b $K8S_VERSION"
    local d
    d=$(mktemp -d)
    curl -fsSL --retry 4 -o "$d/$b" "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/amd64/$b"
    curl -fsSL --retry 4 -o "$d/$b.sha256" "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/amd64/$b.sha256"
    (cd "$d" && echo "$(cat "$b.sha256")  $b" | sha256sum -c - >/dev/null) || die "checksum $b"
    chmod +x "$d/$b" && mv "$d/$b" "$BIN/$b" && rm -rf "$d"
  done
  if [ ! -x "$BIN/etcd" ]; then
    log "download etcd $ETCD_VERSION"
    local d t="etcd-$ETCD_VERSION-linux-amd64.tar.gz"
    d=$(mktemp -d)
    curl -fsSL --retry 4 -o "$d/$t" "https://github.com/etcd-io/etcd/releases/download/$ETCD_VERSION/$t"
    curl -fsSL --retry 4 -o "$d/SHA256SUMS" "https://github.com/etcd-io/etcd/releases/download/$ETCD_VERSION/SHA256SUMS"
    (cd "$d" && grep " $t\$" SHA256SUMS | sha256sum -c - >/dev/null) || die "checksum etcd"
    tar -xzf "$d/$t" -C "$d"
    mv "$d/etcd-$ETCD_VERSION-linux-amd64/etcd" "$BIN/etcd" && rm -rf "$d"
  fi
}

# gen_certs makes a throwaway CA, the apiserver serving cert, one admin client cert (system:masters,
# used by every component: no Node authorizer, see README) and the service-account key pair.
gen_certs() {
  local p="$STATE/pki"
  [ -f "$p/admin.crt" ] && return 0
  mkdir -p "$p" && chmod 700 "$p"
  (
    cd "$p" || exit 1
    openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 2 \
      -subj "/CN=k8slocal-ca" 2>/dev/null
    cat >apiserver.ext <<EOF
subjectAltName=IP:127.0.0.1,IP:10.96.0.1,DNS:localhost,DNS:kubernetes,DNS:kubernetes.default,DNS:kubernetes.default.svc
extendedKeyUsage=serverAuth
EOF
    openssl req -newkey rsa:2048 -nodes -keyout apiserver.key -out apiserver.csr -subj "/CN=kube-apiserver" 2>/dev/null
    openssl x509 -req -in apiserver.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out apiserver.crt \
      -days 2 -extfile apiserver.ext 2>/dev/null
    printf 'extendedKeyUsage=clientAuth\n' >client.ext
    openssl req -newkey rsa:2048 -nodes -keyout admin.key -out admin.csr -subj "/O=system:masters/CN=k8slocal-admin" 2>/dev/null
    openssl x509 -req -in admin.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out admin.crt \
      -days 2 -extfile client.ext 2>/dev/null
    openssl genrsa -out sa.key 2048 2>/dev/null
    openssl rsa -in sa.key -pubout -out sa.pub 2>/dev/null
    rm -f ./*.csr
  )
}

write_kubeconfig() {
  cat >"$STATE/kubeconfig" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: k8slocal
    cluster:
      server: https://127.0.0.1:$APISERVER_PORT
      certificate-authority: $STATE/pki/ca.crt
users:
  - name: admin
    user:
      client-certificate: $STATE/pki/admin.crt
      client-key: $STATE/pki/admin.key
contexts:
  - name: k8slocal
    context: {cluster: k8slocal, user: admin}
current-context: k8slocal
EOF
}

start_controlplane() {
  fetch_binaries
  gen_certs
  ETCD_PORT=$(free_port) ETCD_PEER_PORT=$(free_port) APISERVER_PORT=$(free_port)
  echo "ETCD_PORT=$ETCD_PORT ETCD_PEER_PORT=$ETCD_PEER_PORT APISERVER_PORT=$APISERVER_PORT" >>"$STATE/ports.env"
  write_kubeconfig
  local p="$STATE/pki"
  mkdir -p "$STATE/etcd"
  start_bg etcd "$BIN/etcd" --name k8slocal --data-dir "$STATE/etcd" \
    --listen-client-urls "http://127.0.0.1:$ETCD_PORT" --advertise-client-urls "http://127.0.0.1:$ETCD_PORT" \
    --listen-peer-urls "http://127.0.0.1:$ETCD_PEER_PORT" --initial-advertise-peer-urls "http://127.0.0.1:$ETCD_PEER_PORT" \
    --initial-cluster "k8slocal=http://127.0.0.1:$ETCD_PEER_PORT" --unsafe-no-fsync --log-level warn
  wait_for "etcd" 30 curl -fsS "http://127.0.0.1:$ETCD_PORT/health"

  # --endpoint-reconciler-type=none: the default/kubernetes Endpoints would carry the loopback
  # advertise address, which Endpoints validation refuses. Nothing here talks to that Service.
  start_bg kube-apiserver "$BIN/kube-apiserver" \
    --etcd-servers "http://127.0.0.1:$ETCD_PORT" \
    --bind-address 127.0.0.1 --advertise-address 127.0.0.1 --secure-port "$APISERVER_PORT" \
    --cert-dir "$STATE/pki/apiserver-certdir" \
    --tls-cert-file "$p/apiserver.crt" --tls-private-key-file "$p/apiserver.key" \
    --client-ca-file "$p/ca.crt" \
    --service-account-key-file "$p/sa.pub" --service-account-signing-key-file "$p/sa.key" \
    --service-account-issuer https://kubernetes.default.svc \
    --service-cluster-ip-range 10.96.0.0/16 \
    --authorization-mode RBAC \
    --endpoint-reconciler-type none \
    --allow-privileged=false \
    --profiling=false
  wait_for "kube-apiserver" 60 "$KUBECTL" --kubeconfig "$STATE/kubeconfig" get --raw /readyz

  # --controllers=* runs every default controller: deployment, replicaset, endpointslice,
  # disruption (PDB), nodelifecycle, garbage collector, serviceaccount. No cloud provider.
  start_bg kube-controller-manager "$BIN/kube-controller-manager" \
    --kubeconfig "$STATE/kubeconfig" --controllers '*' --leader-elect=false \
    --secure-port 0 --service-account-private-key-file "$p/sa.key" --root-ca-file "$p/ca.crt" \
    --use-service-account-credentials=false --allocate-node-cidrs=false \
    --cluster-signing-cert-file "$p/ca.crt" --cluster-signing-key-file "$p/ca.key" \
    --concurrent-deployment-syncs 2 --concurrent-replicaset-syncs 2
  start_bg kube-scheduler "$BIN/kube-scheduler" \
    --kubeconfig "$STATE/kubeconfig" --leader-elect=false --secure-port 0
}
