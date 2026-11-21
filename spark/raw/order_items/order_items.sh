#!/usr/bin/env bash
set -euo pipefail

job_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec bash "$job_dir/../../submit.sh" load-order-items "$job_dir/order_items.py" "$@"
