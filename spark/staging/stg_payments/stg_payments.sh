#!/usr/bin/env bash
set -euo pipefail

job_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec bash "$job_dir/../../submit.sh" build-stg-payments "$job_dir/stg_payments.py" "$@"
