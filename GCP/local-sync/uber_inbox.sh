#!/bin/bash
# Uploads the Uber exports saved in Gastos/Uber/inbox (iCloud) to the Uber bucket's inbox/,
# where ingest-uber loads them (finance-backend plans/uber-ingestion.md §3.2). Run by launchd
# every 30 minutes (com.finances.uber-inbox.plist).
#
# For each zip: ask iCloud to download it, wait until its size is the same on two looks
# 10 seconds apart, upload it, and only then move it to Gastos/Uber/processed/ - a file already
# there is never overwritten. A zip that is still arriving, or whose upload fails, stays in the
# inbox for the next run. One log line per zip and per run in ~/Library/Logs/finance-uber-sync.log.
#
# Install (once):
#   mkdir -p ~/Library/Scripts
#   cp GCP/local-sync/uber_inbox.sh ~/Library/Scripts/finance-uber-inbox.sh
#   cp GCP/local-sync/com.finances.uber-inbox.plist ~/Library/LaunchAgents/
#   launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.finances.uber-inbox.plist
# Then give /bin/bash Full Disk Access (System Settings > Privacy & Security), or every run
# logs "Operation not permitted" on ~/Documents. Run it now and read the log:
#   launchctl kickstart -k gui/$(id -u)/com.finances.uber-inbox
#   tail ~/Library/Logs/finance-uber-sync.log
# After changing this script, copy it to ~/Library/Scripts again; launchd runs the copy.
#
# The upload runs as the service account uber-inbox-uploader, from a gcloud configuration of
# its own (finance-backend plans/uber-export-format.md D-3). The Mac user's own gcloud login is
# not used: Workspace ends that session every so often, and uploads then failed until someone
# logged in again. The account may only create objects under inbox/ of the Uber bucket, so the
# zip is sent to the Cloud Storage API with curl: gcloud storage cp first looks the destination
# up and lists the bucket, which that account may not do.
# Set it up (once; --condition needs the bucket's uniform access, which it has):
#   PROJECT=finances-314506
#   SA=uber-inbox-uploader@$PROJECT.iam.gserviceaccount.com
#   gcloud iam service-accounts create uber-inbox-uploader --project=$PROJECT \
#     --display-name="Uber inbox uploader (Mac job)"
#   gcloud storage buckets add-iam-policy-binding gs://finance_uber_data \
#     --member="serviceAccount:$SA" --role=roles/storage.objectCreator \
#     --condition='title=inbox-only,expression=resource.name.startsWith("projects/_/buckets/finance_uber_data/objects/inbox/")'
#   mkdir -p ~/.config/finance && chmod 700 ~/.config/finance
#   gcloud iam service-accounts keys create ~/.config/finance/uber-inbox-uploader.json --iam-account=$SA
#   sleep 60   # a new key is refused ("Invalid JWT Signature") for its first moments
#   CLOUDSDK_CONFIG=~/.config/finance/gcloud-uber-inbox \
#     gcloud auth activate-service-account --key-file ~/.config/finance/uber-inbox-uploader.json \
#     && rm ~/.config/finance/uber-inbox-uploader.json   # the configuration keeps its own copy
# To withdraw it: gcloud iam service-accounts keys list / delete --iam-account=$SA.

set -uo pipefail

GASTOS="$HOME/Documents/Pessoal/Gastos"
INBOX="$GASTOS/Uber/inbox"
PROCESSED="$GASTOS/Uber/processed"
BUCKET="gs://finance_uber_data"
LOG="$HOME/Library/Logs/finance-uber-sync.log"
UPLOADER="$HOME/.config/finance/gcloud-uber-inbox"

log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" >> "$LOG"; }

mkdir -p "$INBOX" "$PROCESSED"
# Without Full Disk Access, macOS hands a launchd job an empty listing of ~/Documents rather
# than an error, and every run would log "0 zip(s)" for ever. ls reports the refusal.
if ! ls "$INBOX" > /dev/null 2>> "$LOG"; then
  log "cannot read $INBOX: give /bin/bash Full Disk Access (System Settings > Privacy & Security)"
  exit 1
fi
shopt -s nullglob nocaseglob

# Older macOS keeps a file iCloud has not downloaded as .<name>.icloud; ask for it now, and it
# is a zip here on a later run.
for placeholder in "$INBOX"/.*.zip.icloud; do
  brctl download "$placeholder" 2>/dev/null || true
done

zips=("$INBOX"/*.zip)
log "run: ${#zips[@]} zip(s) in the inbox"
# macOS's /bin/bash (3.2) calls an empty array unbound under set -u, so the loop below must not
# see one: without this, every run with an empty inbox ended in an error.
[[ ${#zips[@]} -eq 0 ]] && exit 0
if [[ ! -d "$UPLOADER" ]]; then
  log "no upload account at $UPLOADER: set it up as this script's header says; the zip(s) stay in the inbox"
  exit 1
fi

for zip in "${zips[@]}"; do
  name="$(basename "$zip")"
  brctl download "$zip" 2>/dev/null || true
  before="$(stat -f %z "$zip" 2>/dev/null || echo 0)"
  sleep 10
  after="$(stat -f %z "$zip" 2>/dev/null || echo 0)"
  if [[ "$before" != "$after" || "$after" -eq 0 ]]; then
    log "skipped $name: still arriving ($before then $after bytes)"
    continue
  fi
  # One request creates inbox/<name>, and only if no object has that name (ifGenerationMatch=0).
  # The name goes in the address with every byte percent-encoded, so a space or an accent cannot
  # be read as anything else. The token goes to curl on its standard input, so it never shows in
  # the process list.
  object="$(printf 'inbox/%s' "$name" | od -An -tx1 | tr -d ' \n' | sed 's/../%&/g')"
  token="$(CLOUDSDK_CONFIG="$UPLOADER" gcloud auth print-access-token 2>> "$LOG")"
  if [[ -z "$token" ]] || ! printf 'Authorization: Bearer %s\n' "$token" | curl -sS --fail-with-body \
      -X POST -H @- -H 'Content-Type: application/zip' --data-binary @"$zip" \
      "https://storage.googleapis.com/upload/storage/v1/b/${BUCKET#gs://}/o?uploadType=media&ifGenerationMatch=0&fields=name,size&name=$object" \
      >> "$LOG" 2>&1; then
    log "upload failed: $name stays in the inbox"
    continue
  fi
  target="$PROCESSED/$name"
  if [[ -e "$target" ]]; then
    target="$PROCESSED/${name%.*} ($(date '+%Y-%m-%d %H%M')).zip"
  fi
  if mv "$zip" "$target"; then
    log "uploaded $name ($after bytes); moved to processed/$(basename "$target")"
  else
    log "uploaded $name, but could not move it to processed/: it will be uploaded again next run"
  fi
done
