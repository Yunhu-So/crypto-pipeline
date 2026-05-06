#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../great_expectations"
great_expectations checkpoint run raw_checkpoint
great_expectations checkpoint run mart_checkpoint
