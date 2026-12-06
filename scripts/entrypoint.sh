#!/bin/bash
# https://github.com/Trendyol/couchbase-docker-image-for-testcontainers/blob/master/entrypoint.sh

set -euo pipefail

for port_var in REST_PORT CAPI_PORT QUERY_PORT FTS_PORT MEMCACHED_SSL_PORT MEMCACHED_PORT SSL_REST_PORT; do
  val="${!port_var:-}"
  if [[ ! "$val" =~ ^[0-9]+$ ]] || [ "$val" -lt 1 ] || [ "$val" -gt 65535 ]; then
    >&2 echo "ERROR: invalid port ${port_var}=${val}"
    exit 1
  fi
done

rm -rf /opt/couchbase/var/lib/couchbase/config/config.dat

{
  printf '{rest_port, %s}.\n' "${REST_PORT}"
  printf '{capi_port, %s}.\n' "${CAPI_PORT}"
  printf '{query_port, %s}.\n' "${QUERY_PORT}"
  printf '{fts_http_port, %s}.\n' "${FTS_PORT}"
  printf '{memcached_ssl_port, %s}.\n' "${MEMCACHED_SSL_PORT}"
  printf '{memcached_port, %s}.\n' "${MEMCACHED_PORT}"
  printf '{ssl_rest_port, %s}.\n' "${SSL_REST_PORT}"
} >> /opt/couchbase/etc/couchbase/static_config

sleep 1

set -m

/entrypoint.sh couchbase-server &

check_db() {
  curl --silent --fail --max-time 5 "http://127.0.0.1:${REST_PORT}/pools" > /dev/null
}

check_cluster_init() {
  bash /opt/couchbase/bin/couchbase-cli cluster-init -c "127.0.0.1:${REST_PORT}" \
    --cluster-username "${USERNAME}" --cluster-password "${PASSWORD}" \
    --services data,index,query,fts,analytics,eventing \
    --cluster-ramsize "${CLUSTER_RAMSIZE}" --cluster-index-ramsize "${CLUSTER_INDEX_RAMSIZE}" \
    --cluster-eventing-ramsize "${CLUSTER_EVENTING_RAMSIZE}" --cluster-fts-ramsize "${CLUSTER_FTS_RAMSIZE}" \
    --cluster-analytics-ramsize "${CLUSTER_ANALYTICS_RAMSIZE}" --index-storage-setting "${INDEX_STORAGE_SETTING}" > /dev/null
}

attempts=0
until check_db; do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 120 ]; then
    >&2 echo "ERROR: Couchbase Server did not become available in time"
    exit 1
  fi
  >&2 echo "Waiting for Couchbase Server to be available"
  sleep 1
done

echo "Couchbase server is online"

attempts=0
until check_cluster_init; do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 120 ]; then
    >&2 echo "ERROR: Couchbase cluster init failed to complete in time"
    exit 1
  fi
  >&2 echo "Waiting for cluster init"
  sleep 1
done

echo "Cluster initialized"

bash /opt/couchbase/bin/couchbase-cli user-manage -c "127.0.0.1:${REST_PORT}" -u "${USERNAME}" -p "${PASSWORD}" \
  --set --rbac-username "${BUCKET_NAME}" --rbac-password "${PASSWORD}" \
  --rbac-name "${BUCKET_NAME}" --roles admin --auth-domain local
sleep 3

echo "Bucket create"
bash /opt/couchbase/bin/couchbase-cli bucket-create -c "127.0.0.1:${REST_PORT}" --username "${USERNAME}" --password "${PASSWORD}" \
  --bucket "${BUCKET_NAME}" --bucket-type "${BUCKET_TYPE}" --bucket-ramsize "${BUCKET_RAMSIZE}" --enable-flush 1 --bucket-replica 0 --wait

sleep 3

# Attach to couchbase entrypoint
echo "Attaching to couchbase-server entrypoint"
echo "couchbase-dev started"
fg 1
