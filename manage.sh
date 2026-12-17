#!/usr/bin/env bash
set -euo pipefail
umask 077
script=$(realpath -- "${BASH_SOURCE[0]}")
cd -- "$(dirname -- "$script")"
directory=/opt/spreadex-executor
shortcut=/usr/local/bin/spreadex

fail() { printf '%s\n' "$*" >&2; exit 1; }
lock_installation() {
    exec 9>.executor.lock
    flock -n 9 || fail 'Another setup, account or update command is running. Finish it first.'
}
compose() { docker compose --file compose.yml --env-file .env "$@"; }
db() { compose exec -T postgres psql -X -U postgres -d executor -v ON_ERROR_STOP=1 "$@"; }
db_schema() { db "$@" -Atc 'select name from schema_migrations order by name'; }
setting() { sed -n "s/^$1=//p" .env; }
save_setting() {
    local name=$1 value=$2 settings
    settings=$(mktemp .env.XXXXXXXX)
    {
        printf '%s=%s\n' "$name" "$value"
        sed "/^$name=/d" .env
    } > "$settings"
    mv -- "$settings" .env
    sync -f .env
}
check_bot_token() {
    [[ $1 =~ ^[a-zA-Z0-9:_-]+$ ]] || fail 'Invalid Telegram bot token.'
}
quiet() {
    local output
    output=$("$@" 2>&1) || { printf '%s\n' "$output" >&2; return 1; }
}
fetch_image() { docker image inspect "$1" >/dev/null 2>&1 || quiet docker pull "$1"; }
require_digest() {
    [[ $1 =~ ^[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}$ ]] || fail 'The release does not specify a verified image.'
}
journal_idle() {
    [[ $(db -Atc "select not exists (select 1 from guard_execution_attempts where state in ('dispatching', 'unknown'))") == t ]]
}
mark_verifying() {
    if [[ ! -s $backup && -f $verifying ]]; then
        # A failed repair before its first backup leaves the earlier journal intact.
        rm -- "$pending"
    else
        mv -- "$pending" "$verifying"
    fi
    sync -f .executor-update
}
finish_verification() {
    rm -f -- "$verifying"
    sync -f .executor-update
}
resume_installed() {
    local already_verifying=false
    [[ ! -f $verifying ]] || already_verifying=true
    rm -f -- "$backup"
    mark_verifying
    EXECUTOR_IMAGE="$installed_image" compose up -d --no-deps --no-build --wait --wait-timeout 60 executor || \
        fail "$1 The previous version could not restart. Run update again to retry."
    [[ $already_verifying == true ]] || finish_verification
    fail "$1 The previous version is running."
}
available_image() {
    if [[ -z $EXECUTOR_RELEASE_URL && -z $EXECUTOR_RELEASE_KEY ]]; then
        [[ -n $phase ]] && return 0
        fail 'Supply the image version for this source installation.'
    fi
    export EXECUTOR_RELEASE_URL EXECUTOR_RELEASE_KEY
    fetch_image "$installed_image" >&2 || return
    docker run --rm -e EXECUTOR_RELEASE_URL -e EXECUTOR_RELEASE_KEY \
        --entrypoint python "$installed_image" -I -m executor.releases latest
}
image_schema() {
    docker run --rm --network none --entrypoint python "$1" -I -c '
from pathlib import Path
import executor

for path in sorted(Path(executor.__file__).with_name("migrations").glob("*.sql")):
    print(path.name)
'
}
check_migration_history() {
    [[ -n $current_schema && ( $expected_schema == "$current_schema" || $expected_schema == "$current_schema"$'\n'* ) ]] || \
        fail 'The image does not contain the current migration history. Use a compatible image.'
}

# The signed installer supplies the channel. Source builds do not inherit it.
EXECUTOR_RELEASE_URL= EXECUTOR_RELEASE_KEY=
if [[ $# == 4 && $1 == bootstrap && -n ${signed_release_key:-} ]]; then
    [[ $EUID == 0 ]] || fail 'Run the installer with sudo.'
    EXECUTOR_RELEASE_URL=$signed_release_url EXECUTOR_RELEASE_KEY=$signed_release_key EXECUTOR_ENGINE_URL=$3
    IFS= read -rp 'Owner ID from Spreadex: ' EXECUTOR_OWNER
    [[ $EXECUTOR_OWNER =~ ^[1-9][0-9]{0,18}$ ]] || fail 'Invalid owner ID.'
    [[ ! -L $directory ]] || fail 'The installation directory must be a regular directory.'
    install -d -m 0755 -- "$directory"
    cd -- "$directory"
    action=install image=$2
else
    case "$#:${1:-}" in
        2:install|2:update|1:update|1:restore) action=$1 image=${2:-} ;;
        1:add-account|[13]:rotate-account|[13]:recheck-account|[13]:disconnect-account) action=account ;;
        1:enable|1:disable) action=$1 ;;
        *) fail 'Usage: manage.sh install IMAGE | add-account | rotate-account | recheck-account | disconnect-account | disable | enable | update [IMAGE] | restore' ;;
    esac
fi

# The owner must be able to stop a running Executor even during an interactive wizard.
if [[ $action != disable ]]; then lock_installation; fi
[[ ! -L .env ]] || fail 'The installation settings must be a regular file.'
[[ ! -L .executor-update ]] || fail 'Update state must be a local directory.'
mkdir -p -m 755 .executor-update
pending=.executor-update/pending
verifying=.executor-update/verifying
phase=
backup=
target_image=
if [[ $action != disable && ( -f $pending || -f $verifying ) ]]; then
    [[ $action == update || $action == restore ]] || fail 'An update was interrupted. Run update or restore.'
    phase=$verifying
    [[ ! -f $pending ]] || phase=$pending
    read -r backup previous_image target_image < "$phase"
fi

installed_image=
if [[ -f .env ]]; then
    installed_image=$(setting EXECUTOR_IMAGE)
elif [[ $action != install ]]; then
    fail 'Install the executor first.'
fi
if [[ $action != install && -z $installed_image ]]; then
    fail 'Complete the initial installation first.'
fi
if [[ $action == enable || $action == disable ]]; then
    compose exec -T executor spreadex-executor "$action"
    exit
fi
if [[ $action == account ]]; then
    compose exec executor spreadex-executor "$@"
    exit
fi
if [[ $1 == install || $1 == update ]]; then
    if [[ -f .env ]]; then
        EXECUTOR_RELEASE_URL=$(setting EXECUTOR_RELEASE_URL)
        EXECUTOR_RELEASE_KEY=$(setting EXECUTOR_RELEASE_KEY)
    fi
    if [[ -n ${signed_release_key:-} || -n $EXECUTOR_RELEASE_URL || -n $EXECUTOR_RELEASE_KEY ]]; then
        [[ $1 == update && $# == 1 ]] || fail 'For official installations, run sudo spreadex update without an image.'
        [[ -n ${signed_release_key:-} && $EXECUTOR_RELEASE_URL == "$signed_release_url" &&
           $EXECUTOR_RELEASE_KEY == "$signed_release_key" ]] || fail 'The release settings differ from the signed installer.'
        require_digest "$installed_image"
        if [[ -n $phase ]]; then require_digest "$target_image"; fi
    fi
fi
[[ ! -L engine.pub && ( -f engine.pub || $1 == bootstrap && -z $installed_image ) ]] || \
    fail 'Place the Engine public key in engine.pub.'

if [[ $action == install ]]; then
    export COMPOSE_PROGRESS=quiet
    printf 'Preparing Spreadex Executor...\n'
    if [[ $PWD == "$directory" ]]; then
        [[ ! -e $shortcut && ! -L $shortcut || $shortcut -ef manage.sh ]] || fail "$shortcut is already in use."
    fi
fi

if [[ $1 == bootstrap ]]; then
    scratch=$(mktemp -d .install.XXXXXXXX)
    trap 'rm -rf -- "$scratch"' EXIT
    printf '%s' "$4" | base64 -d > "$scratch/engine.pub"
    if [[ -e engine.pub ]]; then
        cmp -s engine.pub "$scratch/engine.pub" || fail 'The installed Spreadex public key is different.'
    fi
    if [[ -f .env ]]; then
        [[ $EXECUTOR_OWNER == "$(setting EXECUTOR_OWNER)" ]] || fail 'This installation belongs to another owner.'
        [[ $EXECUTOR_RELEASE_KEY == "$(setting EXECUTOR_RELEASE_KEY)" &&
           $EXECUTOR_RELEASE_URL == "$(setting EXECUTOR_RELEASE_URL)" &&
           $EXECUTOR_ENGINE_URL == "$(setting EXECUTOR_ENGINE_URL)" ]] || fail 'The installed connection or release settings differ.'
    fi
    # Repeating setup can renew pairing, but only update may change an installed release.
    image=${installed_image:-$image}
    require_digest "$image"
    packages=()
    apt_options=(--yes)
    if command -v docker >/dev/null; then
        apt_options+=(--no-install-recommends)
    else
        packages+=(docker.io)
    fi
    docker compose version >/dev/null 2>&1 || packages+=(docker-compose-v2)
    if ((${#packages[@]})); then
        quiet apt-get update
        quiet apt-get install "${apt_options[@]}" "${packages[@]}"
    fi
elif [[ $action == install ]]; then
    [[ -z $installed_image || $installed_image == "$image" ]] || fail 'Use the update command to change the installed image.'
elif [[ $action == restore ]]; then
    [[ -n $phase ]] || fail 'No interrupted update to restore.'
    image=$previous_image
    if [[ -n ${signed_release_key:-} ]]; then require_digest "$image"; fi
elif [[ $action == update && -z $image ]]; then
    retry_image=
    if [[ $phase == "$pending" ]]; then
        [[ -n $target_image ]] || fail 'The interrupted update is missing its image. Run restore.'
        retry_image=$target_image
    elif [[ $phase == "$verifying" ]]; then
        retry_image=$installed_image
    fi
    # Before a backup, finish the checks for the image already selected.
    if [[ $phase != "$pending" || -s $backup ]]; then
        if ! image=$(available_image); then
            [[ -n $retry_image ]] || exit 1
            image=
        fi
        if [[ -n $image ]]; then
            require_digest "$image"
        fi
        if [[ $phase == "$verifying" && $installed_image == "$previous_image" && $image == "$target_image" ]]; then
            image=
        fi
    fi
    image=${image:-$retry_image}
    if [[ -z $image ]]; then
        printf 'No newer compatible release is available.\n'
        exit 0
    fi
fi
[[ $image =~ ^[a-zA-Z0-9./:@_-]+$ && ${image##*/} == *:* && ${image##*:} != latest ]] || \
    fail 'Use a versioned executor image.'
fetch_image "$image"

if [[ $1 == bootstrap && -z $installed_image ]]; then
    docker run --rm --network none --entrypoint cat "$image" /usr/share/doc/spreadex-executor/compose.yml > "$scratch/compose.yml"
    [[ -s $scratch/compose.yml ]] || fail 'The image has no Compose configuration.'
    install -m 0644 "$scratch/engine.pub" engine.pub
    install -m 0600 "$scratch/compose.yml" compose.yml
    install -m 0700 "$script" "$scratch/manage.sh"
    mv -T -- "$scratch/manage.sh" manage.sh
fi

created_settings=false
if [[ ! -f .env ]]; then
    owner=${EXECUTOR_OWNER:-} ip=${EXECUTOR_DIRECT_IP:-}
    url=${EXECUTOR_ENGINE_URL:-} token=${EXECUTOR_TELEGRAM_TOKEN:-}
    if [[ -z $owner ]]; then read -rp 'Owner ID: ' owner; fi
    if [[ -z $ip ]]; then read -rp 'Server static IPv4: ' ip; fi
    if [[ -z $url ]]; then read -rp 'Engine WSS URL: ' url; fi
    if [[ -z $token ]]; then read -rsp 'Telegram bot token: ' token; printf '\n'; fi
    [[ $url == wss://?* && $url != *[[:space:]\$\#]* ]] || fail 'Invalid Engine WSS URL.'
    check_bot_token "$token"
    docker run --rm --network none --entrypoint python "$image" -I -c '
from ipaddress import IPv4Address
from sys import argv

from executor.connection import validate_endpoint

try:
    owner = int(argv[1])
    if not 0 < owner < 2**63 or str(owner) != argv[1]:
        raise ValueError
except ValueError:
    raise SystemExit("Invalid owner ID.")
try:
    IPv4Address(argv[2])
except ValueError:
    raise SystemExit("Invalid static IPv4 address.")
try:
    validate_endpoint(argv[3])
except ValueError:
    raise SystemExit("Invalid Engine WSS URL.")
' "$owner" "$ip" "$url"
    admin_password=$(openssl rand -hex 32)
    runtime_password=$(openssl rand -hex 32)
    settings=$(mktemp .env.XXXXXXXX)
    printf '%s\n' 'EXECUTOR_IMAGE=' "EXECUTOR_OWNER=$owner" "EXECUTOR_DIRECT_IP=$ip" \
        "EXECUTOR_ENGINE_URL=$url" "EXECUTOR_TELEGRAM_TOKEN=$token" \
        "EXECUTOR_RELEASE_URL=${EXECUTOR_RELEASE_URL:-}" "EXECUTOR_RELEASE_KEY=${EXECUTOR_RELEASE_KEY:-}" \
        "EXECUTOR_POSTGRES_ADMIN_PASSWORD=$admin_password" \
        "EXECUTOR_POSTGRES_RUNTIME_PASSWORD=$runtime_password" > "$settings"
    mv -- "$settings" .env
    sync -f .env
    created_settings=true
fi

admin_password=$(setting EXECUTOR_POSTGRES_ADMIN_PASSWORD)
runtime_password=$(setting EXECUTOR_POSTGRES_RUNTIME_PASSWORD)
[[ $admin_password =~ ^[0-9a-f]{64}$ && $runtime_password =~ ^[0-9a-f]{64}$ ]] || fail 'Invalid local database settings.'
# Compose gives shell variables precedence over the settings file.
unset EXECUTOR_POSTGRES_ADMIN_PASSWORD EXECUTOR_POSTGRES_RUNTIME_PASSWORD \
      EXECUTOR_ENGINE_URL EXECUTOR_TELEGRAM_TOKEN EXECUTOR_RELEASE_URL EXECUTOR_RELEASE_KEY
export EXECUTOR_IMAGE="$image"
printf 'Starting PostgreSQL...\n'
quiet compose up -d --wait --wait-timeout 90 postgres

maintenance() {
    local database_oid
    database_oid=$(db -Atc 'select oid from pg_database where datname=current_database()')
    [[ $database_oid =~ ^[0-9]+$ ]] || fail 'Could not identify the executor database.'
    EXECUTOR_MIGRATION_DSN="postgresql://postgres:$admin_password@postgres/executor" \
        EXECUTOR_MIGRATION_DATABASE_OID="$database_oid" \
        compose run --rm -T --no-deps -e EXECUTOR_MIGRATION_DSN -e EXECUTOR_MIGRATION_DATABASE_OID executor "$@"
}

if [[ $action == install ]]; then
    pairing=
    owner=$(setting EXECUTOR_OWNER)
    installed_owner=
    chat_linked=
    owner_table=$(db -Atc "select to_regclass('public.executor_owner') is not null")
    if [[ $owner_table == t ]]; then
        existing=$(db -Atc 'select user_id, telegram_chat_id is not null from executor_owner')
        IFS='|' read -r installed_owner chat_linked <<< "$existing"
    fi
    [[ -z $installed_owner || $installed_owner == "$owner" ]] || fail 'This database belongs to another owner.'
    if [[ -z $installed_image ]]; then
        expected_schema=$(image_schema "$image")
        [[ -n $expected_schema ]] || fail 'The image contains no executor migrations.'
        migration_table=$(db -Atc "select to_regclass('public.schema_migrations') is not null")
        if [[ $migration_table == t ]]; then
            current_schema=$(db_schema)
            [[ -z $current_schema ]] || check_migration_history
        fi
    fi
    if [[ $chat_linked != t ]]; then
        replacement_token=
        if [[ $created_settings == false && -t 0 ]]; then
            read -rsp 'Telegram bot token (press Enter to keep the saved token): ' replacement_token
            printf '\n'
            [[ -z $replacement_token ]] || check_bot_token "$replacement_token"
        fi
        if [[ -n $installed_image && -n $installed_owner ]]; then
            quiet compose stop executor
        fi
        if [[ -n $replacement_token && $replacement_token != "$(setting EXECUTOR_TELEGRAM_TOKEN)" ]]; then
            token_replaceable=t
            if [[ -n $installed_owner ]]; then
                # A different bot has its own update queue.
                token_replaceable=$(db -Atc 'with reset as (
                    update executor_owner set telegram_offset=0
                    where singleton and telegram_chat_id is null returning 1
                ) select exists(select 1 from reset)')
            fi
            if [[ $token_replaceable == t ]]; then
                save_setting EXECUTOR_TELEGRAM_TOKEN "$replacement_token"
            fi
        fi
        pairing=$(maintenance init --owner "$owner" --direct-ip "$(setting EXECUTOR_DIRECT_IP)")
        [[ -z $pairing || $pairing =~ ^[A-Za-z0-9_-]+$ ]] || fail 'Unexpected Telegram pairing output.'
    elif [[ -z $installed_image ]]; then
        maintenance migrate
    fi
    if [[ -z $installed_image ]]; then
        [[ $(db_schema) == "$expected_schema" ]] || fail 'Initial database migration is incomplete. Run the installer again.'
    fi
    db -q -v password="$runtime_password" <<'SQL'
SELECT format('CREATE ROLE executor_runtime LOGIN PASSWORD %L', :'password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'executor_runtime')
\gexec
REVOKE CONNECT ON DATABASE executor FROM PUBLIC;
GRANT CONNECT ON DATABASE executor TO executor_runtime;
GRANT nda_executor TO executor_runtime;
SQL
else
    expected_schema=$(image_schema "$image")
    [[ -n $expected_schema ]] || fail 'The image contains no executor migrations.'
    if [[ $phase == "$verifying" && $image == "$installed_image" ||
          $action == restore && ( $phase == "$verifying" || ! -s $backup ) ]]; then
        # Keep the journal if migration never began or the executor may have opened it again.
        current_schema=$(db_schema)
        [[ $expected_schema == "$current_schema" ]] || \
            fail 'The current journal uses a different schema. Run update with a corrected image. The journal was kept.'
        if [[ $image != "$installed_image" ]]; then
            compose stop executor
            printf 'Restoring the previous image with the current journal.\n'
        fi
    elif [[ $action == update ]]; then
        current_schema=$(db_schema)
        check_migration_history
        if [[ $phase != "$pending" || ! -s $backup ]]; then
            if ! journal_idle; then
                [[ $phase != "$pending" ]] || resume_installed 'An order needs reconciliation.'
                fail 'Some orders are still being reconciled. Run the update again later.'
            fi
        fi
        if [[ $phase != "$pending" || ! -s $backup || $image != "$target_image" ]] && \
            ! compose run --rm -T --no-deps executor update-check; then
            message='The new image could not verify the journal or Spreadex connection.'
            if [[ $phase == "$pending" ]]; then
                [[ -s $backup ]] || resume_installed "$message"
                fail "$message The interrupted update and its backup were kept."
            fi
            fail "$message The installed version was kept."
        fi
        if [[ $phase != "$pending" ]]; then
            mkdir -p backups
            backup=$(mktemp backups/executor.XXXXXXXX.dump)
            previous_image=$installed_image
        fi
        state=$(mktemp .executor-update/pending.XXXXXXXX)
        printf '%s %s %s\n' "$backup" "$previous_image" "$image" > "$state"
        mv -- "$state" "$pending"
        sync -f "$pending"
        compose stop executor
        if [[ ! -s $backup ]]; then
            journal_idle || resume_installed 'An order needs reconciliation.'
            dump=$(mktemp backups/.dump.XXXXXXXX)
            if ! compose exec -T postgres pg_dump -U postgres -Fc executor > "$dump"; then
                rm -f -- "$dump"
                resume_installed 'Database backup failed.'
            fi
            mv -- "$dump" "$backup"
            sync -f "$backup"
        fi
        printf 'Database backup: %s\n' "$backup"
        maintenance migrate
        current_schema=$(db_schema)
        [[ $expected_schema == "$current_schema" ]] || fail 'Migration is incomplete. The executor is stopped.'
    else
        compose stop executor
        suffix=$(openssl rand -hex 8)
        restored=executor_restored_$suffix archived=executor_interrupted_$suffix
        compose exec -T postgres createdb -U postgres --template template0 "$restored"
        compose exec -T postgres pg_restore -U postgres -d "$restored" --exit-on-error --single-transaction < "$backup"
        restored_schema=$(db_schema -d "$restored")
        [[ $expected_schema == "$restored_schema" ]] || \
            fail 'The backup schema does not match the previous image. The current journal was kept.'
        db -d postgres -v restored="$restored" -v archived="$archived" <<'SQL'
BEGIN;
ALTER DATABASE executor RENAME TO :"archived";
ALTER DATABASE :"archived" WITH ALLOW_CONNECTIONS false;
ALTER DATABASE :"restored" RENAME TO executor;
REVOKE CONNECT ON DATABASE executor FROM PUBLIC;
GRANT CONNECT ON DATABASE executor TO executor_runtime;
COMMIT;
SQL
        printf 'Restored %s. Interrupted database retained as %s.\n' "$backup" "$archived"
    fi
fi

if [[ $image != "$installed_image" ]]; then
    save_setting EXECUTOR_IMAGE "$image"
fi
if [[ -f $pending ]]; then
    # The runtime may now touch the journal. Keep the previous image for a
    # rollback that can use the live journal.
    mark_verifying
fi

printf 'Starting Spreadex Executor...\n'
if ! quiet compose up -d --no-deps --no-build --wait --wait-timeout 60 executor; then
    [[ $action == install ]] && fail 'Executor could not start. Check docker compose logs executor.'
    fail 'Executor could not start. Retry update or restore the previous compatible image.'
fi
if [[ $action == install ]]; then
    public_key=$(compose exec -T executor cat /var/lib/nda-runtime/identity/identity.pub)
    [[ -n $public_key ]] || fail 'Executor did not return a public key.'
    if [[ $PWD == "$directory" ]]; then
        chmod u+x manage.sh
        [[ $shortcut -ef manage.sh ]] || ln -sT -- "$PWD/manage.sh" "$shortcut"
        add_account='sudo spreadex add-account'
    else
        printf -v add_account 'cd %q && sudo bash manage.sh add-account' "$PWD"
    fi
    printf '\nSpreadex Executor is running.\n'
    step=1
    if [[ -n $pairing ]]; then
        printf '\n1. TELEGRAM — Send the entire line below to your personal bot in a private chat.\n'
        printf 'Include the code, then wait for the bot to confirm.\n\n/start %s\n' "$pairing"
        step=2
    fi
    printf '\n%d. SPREADEX — Paste all lines including BEGIN and END into Registration.\n' "$step"
    printf 'Select Register server, then complete Activation with the Telegram code.\n\n%s\n' "$public_key"
    printf '\n%d. VPS TERMINAL — After activation, run this command to add an exchange.\n\n%s\n' "$((step+1))" "$add_account"
else
    for attempt in {1..30}; do
        engine_enabled=$(db -Atc "select coalesce((to_jsonb(o)->>'engine_enabled')::boolean, true) from executor_owner o where singleton")
        health_args=()
        [[ $engine_enabled != t ]] || health_args=(--connected)
        if [[ $engine_enabled == t || $engine_enabled == f ]] && \
            compose exec -T executor python -I -m executor health "${health_args[@]}" >/dev/null 2>&1; then
            finish_verification
            if [[ $engine_enabled == t ]]; then
                printf 'Executor running and connected to Spreadex.\n'
            else
                printf 'Executor running. Spreadex access remains disabled.\n'
            fi
            exit 0
        fi
        sleep 1
    done
    fail 'Engine connection has not been confirmed. Run update again to retry, or restore the previous compatible image.'
fi
