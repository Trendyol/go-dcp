#!/bin/bash

set -euo pipefail

DOCKER="${DOCKER:-docker}"
COUCHBASE_IMAGE="${COUCHBASE_IMAGE:-couchbase/server}"

POSITIONAL_ARGS=()

VERSION=8.0.3
NAME_PREFIX="couchbase_node_"
SUBNET="13.37.11.0/24"
TOTAL_NODE=3
REST_PORT=8091
MEMORY_AS_MB=512
USERNAME=user
PASSWORD=123456
HOSTS_PATH=""
SKIP_TRAVEL_SAMPLE=false

require_arg() {
  if [ "$#" -lt 2 ] || [ -z "${2+x}" ]; then
    >&2 echo "ERROR: option $1 requires an argument"
    exit 1
  fi
}

while [[ $# -gt 0 ]]; do
  case $1 in
    -v|--version)
      require_arg "$@"
      VERSION="$2"
      shift 2;;
    -np|--name-prefix)
      require_arg "$@"
      NAME_PREFIX="$2"
      shift 2;;
    -s|--subnet)
      require_arg "$@"
      SUBNET="$2"
      shift 2;;
    -tn|--total-node)
      require_arg "$@"
      TOTAL_NODE="$2"
      shift 2;;
    -rp|--rest-port)
      require_arg "$@"
      REST_PORT="$2"
      shift 2;;
    -mam|--memory-as-mb)
      require_arg "$@"
      MEMORY_AS_MB="$2"
      shift 2;;
    -u|--username)
      require_arg "$@"
      USERNAME="$2"
      shift 2;;
    -p|--password)
      require_arg "$@"
      PASSWORD="$2"
      shift 2;;
    -hp|--hosts-path)
      require_arg "$@"
      HOSTS_PATH="$2"
      shift 2;;
    --skip-travel-sample)
      SKIP_TRAVEL_SAMPLE=true
      shift;;
    -*|--*)
      echo "Unknown option $1"
      exit 1;;
    *)
      POSITIONAL_ARGS+=("$1")
      shift;;
  esac
done

set -- "${POSITIONAL_ARGS[@]}"

echo "NAME_PREFIX = $NAME_PREFIX"
echo "VERSION = $VERSION"
echo "SUBNET = $SUBNET"
echo "TOTAL_NODE = $TOTAL_NODE"
echo "REST_PORT = $REST_PORT"
echo "MEMORY_AS_MB = $MEMORY_AS_MB"
echo "USERNAME = $USERNAME"
echo "PASSWORD = *****"
echo "HOSTS_PATH = $HOSTS_PATH"
echo "---------------------------"

MASTER=""
KNOWN_NODES=""

echo "creating network"
$DOCKER network create couchbase --subnet="$SUBNET"

check_db() {
  URL="http://$1:$REST_PORT/pools"
  curl --silent --fail --max-time 5 "$URL" > /dev/null
}

get_buckets() {
  URL="http://$1:$REST_PORT/pools/default/buckets"
  curl --silent --max-time 5 "$URL" -X 'GET' -u "$USERNAME:$PASSWORD" || true
}

get_tasks() {
  URL="http://$1:$REST_PORT/pools/default/tasks"
  curl --silent --max-time 5 "$URL" -X 'GET' -u "$USERNAME:$PASSWORD" || true
}

get_rebalance_progress() {
  URL="http://$1:$REST_PORT/pools/default/rebalanceProgress"
  curl --silent --max-time 5 "$URL" -X 'GET' -u "$USERNAME:$PASSWORD" || true
}

get_pools_default() {
  URL="http://$1:$REST_PORT/pools/default"
  curl --silent --max-time 5 "$URL" -X 'GET' -u "$USERNAME:$PASSWORD" || true
}

# auth_mode (auth|unauth), url, curl data args...
do_post_args() {
  local mode="$1"
  local url="$2"
  shift 2
  local attempt response

  for attempt in 1 2 3 4 5; do
    if [ "$mode" = "auth" ]; then
      response=$(curl -s --max-time 30 -w ",status_code_%{http_code}" "$url" -X 'POST' -u "$USERNAME:$PASSWORD" "$@" || true)
    else
      response=$(curl -s --max-time 30 -w ",status_code_%{http_code}" "$url" -X 'POST' "$@" || true)
    fi

    if [[ "$response" == *"status_code_200" ]] || [[ "$response" == *"status_code_202" ]]; then
      echo "$response"
      return 0
    fi

    >&2 echo "attempt $attempt failed when POST $url = $response"
    sleep 2
  done

  >&2 echo "ERROR: POST $url failed after retries"
  return 1
}

do_post() {
  do_post_args "auth" "$1" --data "$2"
}

install_travel_sample() {
  local response
  response=$(do_post "http://$1:$REST_PORT/sampleBuckets/install" '["travel-sample"]')
  echo "install_travel_sample > $response"
}

node_init() {
  local response
  response=$(do_post_args "unauth" "http://$1:$REST_PORT/node/controller/rename" --data-urlencode "hostname=$1")
  echo "node_init rename > $response"
}

create_cluster() {
  local response
  response=$(do_post_args "unauth" "http://$1:$REST_PORT/node/controller/rename" --data-urlencode "hostname=$1")
  echo "create_cluster rename > $response"

  response=$(do_post_args "unauth" "http://$1:$REST_PORT/pools/default" --data-urlencode "memoryQuota=$MEMORY_AS_MB")
  echo "create_cluster memoryQuota > $response"

  response=$(do_post_args "unauth" "http://$1:$REST_PORT/node/controller/setupServices" --data-urlencode "services=kv")
  echo "create_cluster setupServices > $response"

  response=$(do_post_args "unauth" "http://$1:$REST_PORT/settings/web" \
    --data-urlencode "port=SAME" \
    --data-urlencode "username=$USERNAME" \
    --data-urlencode "password=$PASSWORD")
  echo "create_cluster settings/web > $response"
}

join_cluster() {
  local response
  response=$(do_post_args "unauth" "http://$2:$REST_PORT/node/controller/doJoinCluster" \
    --data-urlencode "hostname=$1" \
    --data-urlencode "user=$USERNAME" \
    --data-urlencode "password=$PASSWORD" \
    --data-urlencode "services=kv")
  echo "join_cluster > $response"
}

rebalance() {
  local response
  response=$(do_post "http://$1:$REST_PORT/controller/rebalance" "knownNodes=$2&ejectedNodes=")
  echo "rebalance > $response"
}

echo "creating nodes"
for (( i=1; i<=TOTAL_NODE; i++ ))
do
  NAME="$NAME_PREFIX$i"
  $DOCKER run -d --pull missing --name "$NAME" --net couchbase "$COUCHBASE_IMAGE:$VERSION"
done

echo "waiting nodes"
for (( i=1; i<=TOTAL_NODE; i++ ))
do
  NAME="$NAME_PREFIX$i"
  IP=$($DOCKER inspect "$NAME" -f '{{range.NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
  KNOWN_NODES="${KNOWN_NODES}ns_1%40${IP}"
  if [ "$i" != "$TOTAL_NODE" ]; then
    KNOWN_NODES="${KNOWN_NODES}%2C"
  fi

  echo "$NAME IP=$IP"

  READY_ATTEMPTS=0
  until check_db "$IP"; do
    READY_ATTEMPTS=$((READY_ATTEMPTS + 1))
    if [ "$READY_ATTEMPTS" -ge 60 ]; then
      >&2 echo "ERROR: $NAME ($IP) did not become available in time"
      exit 1
    fi
    >&2 echo "waiting $NAME to be available"
    sleep 5
  done

  echo "$NAME ready"

  if [ "$i" == 1 ]; then
    echo "creating cluster"
    create_cluster "$IP"
    MASTER="$IP"
  else
    echo "$NAME joining cluster"
    node_init "$IP"
    join_cluster "$MASTER" "$IP"
  fi
done

echo "rebalancing"

rebalance "$MASTER" "$KNOWN_NODES"

sleep 2
REBALANCE_ATTEMPTS=0
while true; do
  PROG=$(get_rebalance_progress "$MASTER")
  if [[ "$PROG" == *"\"status\":\"none\""* ]]; then
    ACTIVE_NODES=$({ get_pools_default "$MASTER" | grep -o '"clusterMembership":"active"' || true; } | wc -l | tr -d ' ')
    if [ "${ACTIVE_NODES:-0}" -ge "$TOTAL_NODE" ]; then
      break
    fi
  fi
  REBALANCE_ATTEMPTS=$((REBALANCE_ATTEMPTS + 1))
  if [ "$REBALANCE_ATTEMPTS" -ge 60 ]; then
    >&2 echo "ERROR: rebalance did not complete in time; progress=$PROG"
    exit 1
  fi
  >&2 echo "waiting rebalance to be done ($PROG)"
  sleep 5
done

echo "rebalance done"

if [ "$SKIP_TRAVEL_SAMPLE" != "true" ]; then
echo "installing travel-sample"

install_travel_sample "$MASTER"

MAJOR_VERSION="${VERSION%%.*}"
if [[ "$MAJOR_VERSION" =~ ^[0-9]+$ ]] && [ "$MAJOR_VERSION" -ge 7 ]; then
  EXPECTED_TRAVEL_SAMPLE_ITEMS=63288
else
  EXPECTED_TRAVEL_SAMPLE_ITEMS=31591
fi

SAMPLE_ATTEMPTS=0
STABLE_COUNT=0
LAST_ITEM_COUNT=0
while true; do
  BUCKETS_JSON=$(get_buckets "$MASTER")
  if [[ "$BUCKETS_JSON" == *"\"itemCount\":${EXPECTED_TRAVEL_SAMPLE_ITEMS}"* ]]; then
    break
  fi

  ITEM_COUNT=$({ echo "$BUCKETS_JSON" | grep -o '"itemCount":[0-9]*' || true; } | head -n 1 | cut -d: -f2)
  ITEM_COUNT="${ITEM_COUNT:-0}"
  TASKS_JSON=$(get_tasks "$MASTER")
  if [ "$ITEM_COUNT" -ge 31591 ] && [[ "$TASKS_JSON" != *"loadingSampleBucket"* ]]; then
    if [ "$ITEM_COUNT" -eq "$LAST_ITEM_COUNT" ]; then
      STABLE_COUNT=$((STABLE_COUNT + 1))
      if [ "$STABLE_COUNT" -ge 3 ]; then
        echo "travel-sample stabilized at itemCount=$ITEM_COUNT"
        break
      fi
    else
      STABLE_COUNT=0
    fi
  else
    STABLE_COUNT=0
  fi
  LAST_ITEM_COUNT="$ITEM_COUNT"

  SAMPLE_ATTEMPTS=$((SAMPLE_ATTEMPTS + 1))
  if [ "$SAMPLE_ATTEMPTS" -ge 60 ]; then
    >&2 echo "ERROR: travel-sample did not finish loading in time (itemCount=$ITEM_COUNT, expected=$EXPECTED_TRAVEL_SAMPLE_ITEMS)"
    exit 1
  fi
  >&2 echo "waiting travel-sample to be installed (itemCount=$ITEM_COUNT, expected=$EXPECTED_TRAVEL_SAMPLE_ITEMS)"
  sleep 5
done

echo "travel-sample installed"
fi

URL="http://$MASTER:$REST_PORT"

echo "---------------------------"
echo "username $USERNAME"
echo "password *****"
echo "---------------------------"
echo "ui       $URL"
echo "---------------------------"
RAW=""
HOSTS="hosts:"
HOSTS_AS_GO_ARR="[]string{"
for (( i=1; i<=TOTAL_NODE; i++ ))
do
  NAME="$NAME_PREFIX$i"
  IP=$($DOCKER inspect "$NAME" -f '{{range.NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
  RAW="$RAW$IP:$REST_PORT"
  HOSTS="$HOSTS\n  - $IP:$REST_PORT"
  HOSTS_AS_GO_ARR="${HOSTS_AS_GO_ARR}\"$IP:$REST_PORT\""
  if [ "$i" != "$TOTAL_NODE" ]; then
    RAW="$RAW\n"
    HOSTS_AS_GO_ARR="${HOSTS_AS_GO_ARR}, "
  fi
done
HOSTS_AS_GO_ARR="${HOSTS_AS_GO_ARR}}"
echo -e "$HOSTS"
echo "---------------------------"
echo "$HOSTS_AS_GO_ARR"
echo "---------------------------"

if [ "$HOSTS_PATH" != "" ]; then
  echo "writing hosts to $HOSTS_PATH"
  printf '%b\n' "$RAW" > "$HOSTS_PATH"
fi
