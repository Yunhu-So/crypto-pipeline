#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../dbt"
dbt deps
dbt build  # runs models + tests in dependency order
