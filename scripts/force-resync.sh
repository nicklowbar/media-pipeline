#!/usr/bin/env bash
# Force a fresh download of one or more directories: delete their staged
# copies and their pipeline DB rows so the next walk re-detects them as new.
#
# Deleting the DB rows alone is not enough: with no recorded hash, the walk
# trusts any staged file whose size matches the remote, so a right-sized
# partial copy would be kept.
#
# Usage:
#   force-resync.sh [--context NAME] [--container NAME] [--yes] <fragment>...
#
# Each fragment is matched against directories.remote_path with
# LIKE '%fragment%' and must match at least one row. The pipeline container
# must be stopped; the script works through one-off containers from its
# image, with its /data and /staging bind mounts. It backs up the DB to
# pipeline.db.bak.<UTC timestamp> next to it, prints every matching row and
# staged path, and asks before deleting unless --yes is given. It does not
# restart the pipeline.
#
# Defaults: --context deploy-physalis, --container media-pipeline
#
# Example:
#   ./force-resync.sh "Rent.2005" "American Gangster 2007"

set -euo pipefail

CONTEXT="deploy-physalis"
CONTAINER="media-pipeline"
ASSUME_YES=0
FRAGMENTS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --context) CONTEXT="$2"; shift 2 ;;
        --container) CONTAINER="$2"; shift 2 ;;
        --yes) ASSUME_YES=1; shift ;;
        -h|--help) sed -n '2,22p' "$0"; exit 0 ;;
        -*) echo "error: unknown flag '$1'" >&2; exit 64 ;;
        *) FRAGMENTS+=("$1"); shift ;;
    esac
done
if [[ ${#FRAGMENTS[@]} -eq 0 ]]; then
    echo "usage: $0 [--context NAME] [--container NAME] [--yes] <fragment>..." >&2
    exit 64
fi

dk() { docker --context "$CONTEXT" "$@"; }

state=$(dk inspect "$CONTAINER" --format '{{.State.Status}}')
if [[ "$state" == "running" ]]; then
    echo "error: $CONTAINER is running on $CONTEXT; stop it first" >&2
    exit 1
fi
image=$(dk inspect "$CONTAINER" --format '{{.Config.Image}}')
user=$(dk inspect "$CONTAINER" --format '{{.Config.User}}')
mount_src() {
    dk inspect "$CONTAINER" --format "{{range .Mounts}}{{if eq .Destination \"$1\"}}{{.Source}}{{end}}{{end}}"
}
data_src=$(mount_src /data)
staging_src=$(mount_src /staging)
if [[ -z "$data_src" || -z "$staging_src" ]]; then
    echo "error: could not find the /data and /staging mounts of $CONTAINER" >&2
    exit 1
fi
echo "context=$CONTEXT container=$CONTAINER ($state) image=$image user=${user:-default}"
echo "/data <- $data_src   /staging <- $staging_src"

# run: one-off container with the pipeline's user and mounts; args after the
# entrypoint are passed through unchanged, so paths need no shell quoting.
run() {
    local entry="$1"; shift
    dk run --rm -i ${user:+--user "$user"} --entrypoint "$entry" \
        -v "$data_src:/data" -v "$staging_src:/staging" "$image" "$@"
}

sql_escape() { printf '%s' "$1" | sed "s/'/''/g"; }

ids=()
paths=()
for frag in "${FRAGMENTS[@]}"; do
    rows=$(run sqlite3 -readonly -separator $'\t' /data/pipeline.db \
        "SELECT id, state, staging_path FROM directories WHERE remote_path LIKE '%$(sql_escape "$frag")%';")
    if [[ -z "$rows" ]]; then
        echo "error: no directory matches '$frag'" >&2
        exit 1
    fi
    while IFS=$'\t' read -r id st path; do
        case "$path" in
            /staging/?*/?*) ;;
            *) echo "error: refusing staging_path '$path' (id $id)" >&2; exit 1 ;;
        esac
        echo "match '$frag': id=$id state=$st $path"
        ids+=("$id")
        paths+=("$path")
    done <<< "$rows"
done

echo "staged copies:"
run sh -c 'for p in "$@"; do if [ -e "$p" ]; then du -sh "$p"; else echo "(absent) $p"; fi; done' sh "${paths[@]}"

if [[ "$ASSUME_YES" -ne 1 ]]; then
    read -r -p "Delete ${#ids[@]} DB row(s) and their staged copies? [y/N] " ans
    [[ "$ans" == "y" || "$ans" == "Y" ]] || { echo "aborted"; exit 1; }
fi

backup="/data/pipeline.db.bak.$(date -u +%Y%m%dT%H%M%S)"
run sqlite3 /data/pipeline.db ".backup '$backup'"
echo "backed up DB to $data_src/${backup#/data/}"

run rm -rf -- "${paths[@]}"
run sh -c 'for p in "$@"; do if [ -e "$p" ]; then echo "error: still present: $p" >&2; exit 1; fi; done' sh "${paths[@]}"
echo "deleted ${#paths[@]} staged path(s)"

id_list=$(IFS=,; echo "${ids[*]}")
run sqlite3 /data/pipeline.db \
    "PRAGMA foreign_keys=ON;
     BEGIN;
     DELETE FROM file_downloads WHERE dir_id IN ($id_list);
     DELETE FROM file_hashes WHERE dir_id IN ($id_list);
     DELETE FROM files WHERE dir_id IN ($id_list);
     DELETE FROM directories WHERE id IN ($id_list);
     COMMIT;"
left=$(run sqlite3 -readonly /data/pipeline.db "SELECT COUNT(*) FROM directories WHERE id IN ($id_list);")
if [[ "$left" != "0" ]]; then
    echo "error: $left row(s) remain after delete" >&2
    exit 1
fi
echo "deleted DB rows: $id_list"
echo "start the pipeline to re-detect: docker --context $CONTEXT start $CONTAINER"
