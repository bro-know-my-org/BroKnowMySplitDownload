#!/usr/bin/env bash
# Run from the repository root after cargo build --release.
set -euo pipefail
case "${1:-}" in
    "") template=bkmsd.service; mode=serve; config=proxy.toml ;;
    --forward) template=bkmsd-forward.service; mode=forward; config=forward.toml ;;
    *) echo "Usage: $0 [--forward]" >&2; exit 2 ;;
esac
: "${XDG_RUNTIME_DIR:?}"
dir=$(mktemp -d "$XDG_RUNTIME_DIR/bkmsd.XXXXXXXXXX")
unit="bkmsd-test-${dir##*/}.service"
file="$XDG_RUNTIME_DIR/systemd/user/$unit"
cleanup() {
    systemctl --user stop "$unit" || true
    systemctl --user reset-failed "$unit" 2>/dev/null || true
    rm -f "$file" "$dir/$config" "$dir/bkmsd"
    rmdir "$dir"
}
trap cleanup EXIT
mkdir -p "$(dirname "$file")"
ln -s "$PWD/target/release/bkmsd" "$dir/bkmsd"
cat > "$dir/$config" <<'TOML'
[proxy]
stats_secs = 1
listen = "127.0.0.1:0"
upstream = "http://127.0.0.1:1"
[forward]
stats_secs = 1
listen = "127.0.0.1:0"
TOML
runtime="%t/${dir##*/}"
sed "s|%h/.local/bin/bkmsd|$runtime/bkmsd|;s|%E/bkmsd/$config|$runtime/$config|" \
    "packaging/systemd/$template" > "$file"
grep -Fxq "ExecStart=$runtime/bkmsd --config $runtime/$config $mode" "$file"
"$dir/bkmsd" --config "$dir/$config" "$mode" --check
systemd-analyze --user verify "$file"
property() {
    systemctl --user show "$unit" -p "$1" --value
}
wait_ready() {
    for ((i=0; i<100; i++)); do
        pid=$(property MainPID)
        if [[ "$pid" -gt 1 && "$pid" != "$1" ]] &&
            journalctl --user -u "$unit" "_PID=$pid" --no-pager -o cat | grep -q '^Listening on http://127.0.0.1:'; then
            return 0
        fi
        sleep 0.1
    done
    journalctl --user -u "$unit" -n 10 --no-pager
    return 1
}
systemctl --user start "$unit"
wait_ready 0
systemctl --user kill --signal=SIGKILL "$unit"
wait_ready "$pid"
systemctl --user restart "$unit"
wait_ready "$pid"
systemctl --user stop "$unit"
test "$(property ActiveState)" = inactive
test "$(property Result)" = success

# journald may index the last line just after systemctl reports inactive.
for ((i=0; i<30; i++)); do
    if journalctl --user -u "$unit" "_PID=$pid" -o cat --no-pager |
        grep -F '"event":"proxy_stats"' | grep -Fq '"phase":"stopped"'; then
        exit 0
    fi
    sleep 0.1
done
echo "Missing final service counters" >&2
exit 1
