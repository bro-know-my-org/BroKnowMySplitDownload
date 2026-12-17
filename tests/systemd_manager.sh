#!/usr/bin/env bash
set -euo pipefail

manager="$(dirname "$0")/../packaging/systemd/bkmsd-service"
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
export HOME="$dir/home with spaces" TRACE="$dir/trace"
export PATH="$dir/bin:$PATH"
mkdir -p "$HOME/.local/bin" "$dir/bin"

cat > "$HOME/.local/bin/bkmsd" <<'STUB'
#!/usr/bin/env bash
set -eu
echo check >> "$TRACE"
[[ $# == 4 && $1 == --config && $2 == "$EXPECTED_CONFIG" && $3 == "${EXPECTED_MODE:-serve}" && $4 == --check ]]
if [[ $(<"$2") != valid ]]; then
    echo 'invalid config' >&2
    exit 17
fi
echo '{"ok":true}'
STUB
cat > "$dir/bin/systemctl" <<'STUB'
#!/usr/bin/env bash
set -eu
echo "systemctl $*" >> "$TRACE"
if [[ $2 == show ]]; then printf '%s\n' "$PROPERTIES"; fi
exit "${SYSTEMCTL_RC:-0}"
STUB
cat > "$dir/bin/journalctl" <<'STUB'
#!/usr/bin/env bash
echo "journalctl $*" >> "$TRACE"
exit "${JOURNAL_RC:-0}"
STUB
chmod +x "$HOME/.local/bin/bkmsd" "$dir/bin/systemctl" "$dir/bin/journalctl"

expect() {
    local code=$1 trace=$2 actual=0
    shift 2
    : > "$TRACE"
    "$manager" "$@" > "$dir/out" 2> "$dir/err" || actual=$?
    if [[ $actual != "$code" || $(<"$TRACE") != "$trace" ]]; then
        printf 'args [%s], exit %s, calls [%s]\n' "$*" "$actual" "$(<"$TRACE")" >&2
        cat "$dir/err" >&2
        exit 1
    fi
}

unset XDG_CONFIG_HOME
export EXPECTED_CONFIG="$HOME/.config/bkmsd/proxy.toml"
mkdir -p "$(dirname "$EXPECTED_CONFIG")"
echo valid > "$EXPECTED_CONFIG"
expect 0 check check
grep -Fxq '{"ok":true}' "$dir/out"
expect 0 $'check\nsystemctl --user start bkmsd.service' start
[[ ! -s $dir/out ]]

export XDG_CONFIG_HOME="$dir/custom config"
export EXPECTED_CONFIG="$XDG_CONFIG_HOME/bkmsd/proxy.toml"
mkdir -p "$(dirname "$EXPECTED_CONFIG")"
echo valid > "$EXPECTED_CONFIG"
expect 0 $'check\nsystemctl --user restart bkmsd.service' restart
[[ ! -s $dir/out ]]
SYSTEMCTL_RC=9 expect 9 $'check\nsystemctl --user restart bkmsd.service' restart

echo invalid > "$EXPECTED_CONFIG"
for action in check start restart; do
    expect 17 check "$action"
    grep -Fxq 'invalid config' "$dir/err"
done
expect 0 'systemctl --user stop bkmsd.service' stop
expect 2 ''
expect 2 '' unknown
expect 2 '' check extra

export EXPECTED_CONFIG="$XDG_CONFIG_HOME/bkmsd/forward.toml" EXPECTED_MODE=forward
echo valid > "$EXPECTED_CONFIG"
expect 0 check --forward check
expect 0 $'check\nsystemctl --user start bkmsd-forward.service' --forward start
[[ ! -s $dir/out ]]
expect 0 $'check\nsystemctl --user restart bkmsd-forward.service' --forward restart
[[ ! -s $dir/out ]]
echo invalid > "$EXPECTED_CONFIG"
expect 17 check --forward restart
expect 0 'systemctl --user stop bkmsd-forward.service' --forward stop
expect 2 '' --forward

# Both configs are invalid. Inspection must bypass preflight.
for unit in bkmsd.service bkmsd-forward.service; do
    set --
    if [[ $unit == bkmsd-forward.service ]]; then set -- --forward; fi
    show="systemctl --user show $unit --all --property=LoadState,ActiveState,SubState,MainPID,NRestarts,MemoryCurrent,ExecMainStartTimestamp"
    for state in active/running active/exited inactive/dead; do
        export PROPERTIES="ActiveState=${state%/*}"$'\n'"SubState=${state#*/}"
        code=3
        if [[ $state == active/running ]]; then code=0; fi
        expect "$code" "$show" "$@" status
        [[ $(<"$dir/out") == "$PROPERTIES" ]]
    done
    SYSTEMCTL_RC=8 expect 8 "$show" "$@" status
    logs="journalctl --user --unit=$unit --lines=100 --no-pager"
    expect 0 "$logs" "$@" logs
    JOURNAL_RC=7 expect 7 "$logs" "$@" logs
done
