#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(dirname -- "$script_dir")
load_date=''
log_file="$script_dir/checks.log"

usage() {
    echo 'Usage: bash run_check.sh --load-date YYYY-MM-DD [--log-file FILE]' >&2
}

while (($#)); do
    case "$1" in
        --load-date)
            [[ $# -ge 2 ]] || { usage; exit 2; }
            load_date=$2
            shift 2
            ;;
        --log-file)
            [[ $# -ge 2 ]] || { usage; exit 2; }
            log_file=$2
            shift 2
            ;;
        *) usage; exit 2 ;;
    esac
done

if [[ ! "$load_date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
    usage
    exit 2
fi

run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
context="[run_id=$run_id load_date=$load_date]"
snapshot=$(mktemp)
trap 'rm -f -- "$snapshot"' EXIT

record() {
    printf '%s %s\n' "$context" "$*" | tee -a -- "$log_file"
}

run() {
    local label=$1
    shift
    record "START $label"
    if "$@" 2>&1 | awk -v prefix="$context" '{ print prefix " " $0; fflush() }' | tee -a -- "$log_file"; then
        record "OK $label"
    else
        local status=$?
        record "FAIL $label (exit $status)"
        return "$status"
    fi
}

record 'START pipeline verification'
run 'snapshot outside partitions' \
    bash "$repo_dir/spark/submit.sh" check-outside-partitions "$script_dir/check.py" \
    --load-date "$load_date" --write-outside-snapshot "$snapshot"

for table in customers products product_categories order_items; do
    run "raw/$table" bash "$repo_dir/spark/raw/$table/$table.sh"
done

for entry in raw/orders raw/payments raw/events staging/stg_orders staging/stg_payments \
    intermediate/int_orders_with_payments marts/fct_orders; do
    run "$entry" bash "$repo_dir/spark/$entry/${entry##*/}.sh" --load-date "$load_date"
done

run 'verify rows and preserved partitions' \
    bash "$repo_dir/spark/submit.sh" check-store-hse "$script_dir/check.py" \
    --load-date "$load_date" --compare-outside-snapshot "$snapshot"
record 'PASS pipeline verification'
