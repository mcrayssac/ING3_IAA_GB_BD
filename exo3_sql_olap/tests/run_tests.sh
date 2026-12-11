#!/bin/sh
# Tests creation.sql, insertion.sql, and the query files of queries/ on a disposable database
# of the Compose postgres service, which must be running. The database gets a unique name and
# is dropped on exit, also after a failure. The nyc_taxi database is never opened. The
# comparison with the zone lookup runs only when reference snapshot 20260919T204934Z is staged
# under data/reference/.

set -eu

tests_dir=$(cd "$(dirname "$0")" && pwd)
sql_dir=$(dirname "$tests_dir")
repository_root=$(dirname "$sql_dir")
lookup="$repository_root/data/reference/tlc/20260919T204934Z/taxi_zone_lookup.csv"
lookup_sha256=1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed
database="m42_test_$(date -u +%Y%m%dT%H%M%SZ)_$$"
work_dir=$(mktemp -d)

cd "$repository_root"

in_postgres() {
    docker compose exec -T -e PGOPTIONS='-c client_min_messages=warning' postgres "$@"
}

run_sql() {
    in_postgres sh -c 'psql -X -q -A -t -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1"' \
        sh "$database"
}

run_test() {
    cat "$tests_dir/helpers.sql" "$tests_dir/$1" | run_sql
}

# Sends the text of each query file as a row of query_file, quoted with the tag $query_file$,
# then queries_test.sql, which runs the stored texts.
run_query_test() {
    for query in "$sql_dir"/queries/bq*.sql; do
        if grep -qF '$query_file$' "$query"; then
            echo "$query contains the quote tag \$query_file\$" >&2
            exit 1
        fi
    done
    {
        cat "$tests_dir/helpers.sql"
        echo 'CREATE TEMPORARY TABLE query_file (name text PRIMARY KEY, body text NOT NULL);'
        for query in "$sql_dir"/queries/bq*.sql; do
            printf "INSERT INTO query_file VALUES ('%s', \$query_file\$" "$(basename "$query")"
            cat "$query"
            printf '$query_file$);\n'
        done
        cat "$tests_dir/queries_test.sql"
    } | run_sql
}

dump_dw() {
    in_postgres sh -c 'pg_dump --restrict-key=exo3tests -U "$POSTGRES_USER" -n dw "$1"' \
        sh "$database"
}

cleanup() {
    in_postgres sh -c 'dropdb -U "$POSTGRES_USER" --if-exists "$1"' sh "$database" \
        > /dev/null 2>&1 || true
    rm -rf "$work_dir"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

in_postgres sh -c 'createdb -U "$POSTGRES_USER" "$1"' sh "$database"
echo "disposable database: $database"

run_sql < "$sql_dir/creation.sql"
run_sql < "$sql_dir/insertion.sql"
dump_dw > "$work_dir/first_run.sql"
run_sql < "$sql_dir/creation.sql"
run_sql < "$sql_dir/insertion.sql"
dump_dw > "$work_dir/second_run.sql"
if ! cmp -s "$work_dir/first_run.sql" "$work_dir/second_run.sql"; then
    echo "second run of creation.sql and insertion.sql changed the schema dw" >&2
    diff "$work_dir/first_run.sql" "$work_dir/second_run.sql" >&2 || true
    exit 1
fi
echo "second run: schema dw and its rows unchanged"

run_test schema_test.sql
run_test reference_data_test.sql
run_test constraints_test.sql
run_query_test

if [ -f "$lookup" ]; then
    actual_sha256=$(in_postgres sha256sum < "$lookup" | cut -d ' ' -f 1)
    if [ "$actual_sha256" != "$lookup_sha256" ]; then
        echo "staged zone lookup has SHA-256 $actual_sha256, expected $lookup_sha256" >&2
        exit 1
    fi
    echo 'CREATE TABLE public.zone_lookup (
        location_id integer, borough text, zone text, service_zone text
    );' | run_sql
    in_postgres sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1" \
        -c "\copy public.zone_lookup FROM pstdin WITH (FORMAT csv, HEADER true)"' \
        sh "$database" < "$lookup"
    run_test zone_lookup_test.sql
else
    echo "zone lookup comparison skipped: $lookup is absent"
fi

run_sql < "$tests_dir/replay_prepare.sql"
run_sql < "$sql_dir/insertion.sql"
run_test replay_verify.sql

echo "all exo3 SQL tests passed"
