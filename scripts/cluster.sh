#!/bin/bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

bash "${SCRIPT_DIR}/create_cluster.sh" "$@"

read -r -p "press enter to delete cluster _ "

bash "${SCRIPT_DIR}/delete_cluster.sh"
