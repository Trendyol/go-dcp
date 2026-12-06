#!/bin/bash

set -euo pipefail

DOCKER="${DOCKER:-docker}"
NAME_PREFIX="${NAME_PREFIX:-couchbase_node_}"

echo "deleting nodes matching prefix ${NAME_PREFIX}"

while IFS= read -r CID; do
  [ -n "$CID" ] && "$DOCKER" rm -f "$CID"
done < <("$DOCKER" ps -aq --filter "name=^/${NAME_PREFIX}")

if "$DOCKER" network inspect couchbase >/dev/null 2>&1; then
  while IFS= read -r ATTACHED; do
    if [ -n "$ATTACHED" ]; then
      if [[ "$ATTACHED" == "${NAME_PREFIX}"* ]]; then
        "$DOCKER" rm -f "$ATTACHED" || true
      else
        echo "disconnecting non-couchbase container ${ATTACHED} from couchbase network"
        "$DOCKER" network disconnect -f couchbase "$ATTACHED" || true
      fi
    fi
  done < <("$DOCKER" network inspect couchbase --format '{{range .Containers}}{{printf "%s\n" .Name}}{{end}}' 2>/dev/null || true)

  echo "deleting network"
  "$DOCKER" network rm couchbase || true
fi
