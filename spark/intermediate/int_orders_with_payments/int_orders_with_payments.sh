#!/usr/bin/env bash
set -euo pipefail

job_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec bash "$job_dir/../../submit.sh" build-int-orders-with-payments "$job_dir/int_orders_with_payments.py" "$@"
