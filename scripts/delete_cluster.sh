#!/bin/bash

DOCKER="${DOCKER:-docker}"

echo "deleting nodes"

NODES=$($DOCKER network inspect couchbase --format '{{range .Containers}}{{printf "%s\n" .Name}}{{end}}' 2>/dev/null || true)

if [ -n "$NODES" ]; then
  echo "$NODES" | while read -r NAME ; do
    [ -n "$NAME" ] && $DOCKER rm -f "$NAME"
  done
fi

echo "deleting network"

$DOCKER network rm couchbase || true