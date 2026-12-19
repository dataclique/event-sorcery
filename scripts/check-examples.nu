#!/usr/bin/env nu
# Format, lint, test, and run every example crate.
#
# Examples are excluded from the workspace so the workspace `cargo` commands
# do not see them. This script applies the same checks that workspace CI
# runs, scoped per example via `--manifest-path`.
#
# `simple` runs against SQLite with `DATABASE_URL` cleared so it proves no
# PostgreSQL dependency. `complex` runs against an isolated ephemeral
# PostgreSQL database over a private Unix socket.

def check-crate [example: string, run_env: record] {
    let manifest = $"examples/($example)/Cargo.toml"
    print $"==> ($example)"
    ^cargo fmt --manifest-path $manifest -- --check
    ^cargo clippy --locked --manifest-path $manifest --all-targets -- -D warnings
    with-env $run_env {
        ^cargo nextest run --locked --manifest-path $manifest
        ^cargo run --locked --manifest-path $manifest
    }
}

def with-ephemeral-postgres [action: closure] {
    let tmp = (mktemp -d)
    let pgdata = ($tmp | path join data)
    let sock = ($tmp | path join sock)
    let log = ($tmp | path join postgres.log)
    mkdir $sock

    try {
        ^initdb --no-locale --encoding=UTF8 --username=postgres --auth-local=trust --auth-host=reject -D $pgdata | ignore
        let escaped_sock = ($sock | str replace -a "'" "'\\''")
        ^pg_ctl -D $pgdata -l $log -o $"-k '($escaped_sock)' -h ''" -w start | ignore
        ^createdb --host $sock --username postgres event_sorcery_complex
        let query = ({ host: $sock } | url build-query)
        let url = $"postgresql://postgres@localhost/event_sorcery_complex?($query)"
        do $action $url
    } catch { |err|
        do -i { ^pg_ctl -D $pgdata -m immediate stop } | complete | ignore
        rm -rf $tmp
        error make { msg: $err.msg }
    }

    do -i { ^pg_ctl -D $pgdata -m fast stop } | complete | ignore
    rm -rf $tmp
}

def main [] {
    # Prove `simple` runs against SQLite without PostgreSQL configuration.
    hide-env -i DATABASE_URL
    check-crate "simple" {}

    # Run `complex` against a fresh PostgreSQL database.
    with-ephemeral-postgres { |url|
        check-crate "complex" { DATABASE_URL: $url }
    }
}
