#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
log_file="$script_dir/checks.log"
dates=()

while (($#)); do
    case "$1" in
        --log-file)
            if [[ $# -lt 2 ]]; then
                echo 'Usage: bash runner.sh [--log-file FILE] [YYYY-MM-DD ...]' >&2
                exit 2
            fi
            log_file=$2
            shift 2
            ;;
        *)
            dates+=("$1")
            shift
            ;;
    esac
done

if ((${#dates[@]} == 0)); then
    dates=(2026-03-05 2026-03-06)
fi

failed=()
for load_date in "${dates[@]}"; do
    if ! bash "$script_dir/run_check.sh" --load-date "$load_date" --log-file "$log_file"; then
        failed+=("$load_date")
    fi
done

if ((${#failed[@]})); then
    echo "Pipeline verification failed for: ${failed[*]}" >&2
    exit 1
fi
