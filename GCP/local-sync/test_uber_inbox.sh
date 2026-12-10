#!/bin/bash
# Checks GCP/local-sync/uber_inbox.sh with fake brctl, gcloud, curl, ls, stat and sleep, on macOS or Linux:
#   bash GCP/local-sync/test_uber_inbox.sh "$PWD/GCP/local-sync/uber_inbox.sh"
SCRIPT="$1"; ROOT="$(mktemp -d)"; FAIL=0
setup() {
  rm -rf "$ROOT"; mkdir -p "$ROOT/home/Documents/Pessoal/Gastos/Uber/inbox" "$ROOT/bin" "$ROOT/bucket" "$ROOT/home/Library/Logs" "$ROOT/home/.config/finance/gcloud-uber-inbox"
  export HOME="$ROOT/home" PATH="$ROOT/bin:/usr/bin:/bin"
  INBOX="$HOME/Documents/Pessoal/Gastos/Uber/inbox"; PROCESSED="$HOME/Documents/Pessoal/Gastos/Uber/processed"
  cat > "$ROOT/bin/brctl" <<'B'
#!/bin/bash
echo "$*" >> "$HOME/brctl.calls"
B
  cat > "$ROOT/bin/sleep" <<'B'
#!/bin/bash
exit 0
B
  # stat -f %z FILE: the real size, or (when FILE.grow exists) one byte more on every call
  cat > "$ROOT/bin/stat" <<'B'
#!/bin/bash
f="${@: -1}"
if [[ -e "$f.grow" ]]; then n=$(cat "$f.grow"); echo $((n + 1)) > "$f.grow"; echo "$n"; else wc -c < "$f" | tr -d ' '; fi
B
  # gcloud auth print-access-token -> a token, unless gcloud.fail exists; anything else is refused
  cat > "$ROOT/bin/gcloud" <<'B'
#!/bin/bash
[[ -e "$HOME/gcloud.fail" ]] && { echo "ERROR: offline" >&2; exit 1; }
[[ "$1 $2" == "auth print-access-token" ]] || exit 2
echo "${CLOUDSDK_CONFIG:-}" >> "$HOME/gcloud.config"
echo "tok-123"
B
  # curl ... --data-binary @FILE URL?...&name=<percent-encoded object>: FILE -> $ROOT/bucket/<object>,
  # refused when curl.fail exists or the object is already there (as ifGenerationMatch=0 does).
  # As curl does, a refusal is an error only with --fail-with-body, and an address is only taken
  # when the name in it is fully percent-encoded.
  cat > "$ROOT/bin/curl" <<'B'
#!/bin/bash
printf '%s\n' "$@" > "$HOME/curl.args"; cat > "$HOME/curl.stdin"
refuse() { echo "{\"error\": {\"code\": $1}}"; [[ " $ARGS " == *" --fail-with-body "* ]] && exit 22; exit 0; }
ARGS="$*"
[[ -e "$HOME/curl.fail" ]] && refuse 403
file=""; prev=""; for a in "$@"; do [[ "$prev" == "--data-binary" ]] && file="${a#@}"; prev="$a"; done
url="${@: -1}"; [[ "$url" == https://storage.googleapis.com/upload/storage/v1/b/finance_uber_data/o\?* ]] || exit 3
[[ "${url##*&name=}" =~ ^(%[0-9a-f][0-9a-f])+$ ]] || exit 3
object="$(printf '%b' "$(printf '%s' "${url##*&name=}" | sed 's/%/\\x/g')")"
[[ -e "$ROOT_BUCKET/$object" ]] && refuse 412
mkdir -p "$(dirname "$ROOT_BUCKET/$object")"; cp "$file" "$ROOT_BUCKET/$object"
B
  # ls fails as macOS does when the job may not read ~/Documents (no Full Disk Access)
  cat > "$ROOT/bin/ls" <<'B'
#!/bin/bash
[[ -e "$HOME/ls.fail" ]] && { echo "ls: Operation not permitted" >&2; exit 1; }
exec /bin/ls "$@"
B
  export ROOT_BUCKET="$ROOT/bucket"
  chmod +x "$ROOT/bin/"*
}
check() { if eval "$2"; then echo "ok   $1"; else echo "FAIL $1"; FAIL=1; fi; }
run() { bash "$SCRIPT"; }

setup; run 2> "$ROOT/err"; code=$?
check "empty inbox: one log line, nothing uploaded" '[[ $(grep -c "0 zip" "$HOME/Library/Logs/finance-uber-sync.log") == 1 && -z "$(ls "$ROOT/bucket")" ]]'
check "and the run succeeds, with nothing on stderr" '[[ $code -eq 0 && ! -s "$ROOT/err" ]]'

setup; echo zipdata > "$INBOX/Uber Data Request A895E707 2.zip"; run
check "stable zip uploaded under its own name" '[[ -f "$ROOT/bucket/inbox/Uber Data Request A895E707 2.zip" ]]'
check "stable zip moved to processed" '[[ -f "$PROCESSED/Uber Data Request A895E707 2.zip" && ! -e "$INBOX/Uber Data Request A895E707 2.zip" ]]'
check "brctl download asked for it" 'grep -q "download" "$HOME/brctl.calls"'
check "the token is the service account's, not the user's login" '[[ $(cat "$HOME/gcloud.config") == "$HOME/.config/finance/gcloud-uber-inbox" ]]'
check "the token reaches curl on stdin and is not among its arguments" '[[ $(cat "$HOME/curl.stdin") == "Authorization: Bearer tok-123" ]] && ! grep -q "tok-123" "$HOME/curl.args"'
check "the upload may not replace an object" 'grep -q "ifGenerationMatch=0" "$HOME/curl.args"'

setup; echo zipdata > "$INBOX/Año (1) & b+c.zip"; run
check "a name with spaces, accents and signs arrives as it is" '[[ -f "$ROOT/bucket/inbox/Año (1) & b+c.zip" && -f "$PROCESSED/Año (1) & b+c.zip" ]]'

setup; mkdir -p "$ROOT/bucket/inbox"; echo first > "$ROOT/bucket/inbox/a.zip"; echo second > "$INBOX/a.zip"; run
check "a name still in the bucket is not replaced, and the zip stays in the inbox" '[[ $(cat "$ROOT/bucket/inbox/a.zip") == first && -f "$INBOX/a.zip" ]] && grep -q "upload failed" "$HOME/Library/Logs/finance-uber-sync.log"'

setup; echo zipdata > "$INBOX/a.zip"; touch "$HOME/curl.fail"; run
check "an upload the bucket refuses leaves the zip in the inbox" '[[ -f "$INBOX/a.zip" && ! -e "$PROCESSED/a.zip" ]] && grep -q "upload failed" "$HOME/Library/Logs/finance-uber-sync.log"'

setup; echo zipdata > "$INBOX/a.zip"; echo 100 > "$INBOX/a.zip.grow"; run
check "growing zip skipped and left in the inbox" '[[ -f "$INBOX/a.zip" && ! -e "$ROOT/bucket/inbox/a.zip" ]]'
rm "$INBOX/a.zip.grow"; run
check "the next run uploads it" '[[ -f "$ROOT/bucket/inbox/a.zip" && -f "$PROCESSED/a.zip" ]]'

setup; echo zipdata > "$INBOX/a.zip"; touch "$HOME/gcloud.fail"; run
check "failed upload leaves the zip in the inbox" '[[ -f "$INBOX/a.zip" && ! -e "$PROCESSED/a.zip" ]]'
check "failed upload is logged" 'grep -q "upload failed" "$HOME/Library/Logs/finance-uber-sync.log"'
check "without a token nothing is sent" '[[ ! -e "$HOME/curl.args" ]]'

setup; mkdir -p "$PROCESSED"; echo old > "$PROCESSED/a.zip"; echo new > "$INBOX/a.zip"; run
check "processed/ is never overwritten" '[[ $(cat "$PROCESSED/a.zip") == old && $(cat "$PROCESSED"/a\ \(*\).zip) == new ]]'

setup; touch "$INBOX/.b.zip.icloud"; run
check "an iCloud placeholder is asked to download" 'grep -q ".b.zip.icloud" "$HOME/brctl.calls"'

setup; echo zipdata > "$INBOX/a.zip"; touch "$HOME/ls.fail"; run; code=$?
check "an inbox it may not read is logged as such, not as empty" 'grep -q "Full Disk Access" "$HOME/Library/Logs/finance-uber-sync.log" && ! grep -q "0 zip" "$HOME/Library/Logs/finance-uber-sync.log"'
check "and the run fails" '[[ $code -ne 0 && -f "$INBOX/a.zip" ]]'

setup; rmdir "$HOME/.config/finance/gcloud-uber-inbox"; echo zipdata > "$INBOX/a.zip"; run; code=$?
check "no upload account: logged, and the run fails" 'grep -q "no upload account" "$HOME/Library/Logs/finance-uber-sync.log" && [[ $code -ne 0 ]]'
check "and nothing is uploaded or moved" '[[ -f "$INBOX/a.zip" && ! -e "$HOME/gcloud.config" && ! -e "$HOME/curl.args" && -z "$(ls "$ROOT/bucket")" ]]'
setup; rmdir "$HOME/.config/finance/gcloud-uber-inbox"; run; code=$?
check "no upload account and an empty inbox: the run still succeeds" '[[ $code -eq 0 ]]'

rm -rf "$ROOT"; exit $FAIL
