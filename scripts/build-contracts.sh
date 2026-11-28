#!/usr/bin/env bash
set -euo pipefail

if [[ $# -gt 1 || ( $# -eq 1 && $1 != --check ) ]]; then
    echo "usage: $0 [--check]" >&2
    exit 2
fi

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
root_dir=$(cd "${script_dir}/.." && pwd -P)
contracts_dir="$root_dir/contracts"
build_dir="$contracts_dir/build"
manifest="$root_dir/cli/res/contract-code-hashes.json"
check_mode=false
[[ ${1:-} == --check ]] && check_mode=true

cd "$contracts_dir"
build_log=$(mktemp)
trap 'rm -f "$build_log"' EXIT
if ! yarn build --all > "$build_log" 2>&1; then
    cat "$build_log" >&2
    exit 1
fi

verify_code() {
    local name=$1 target=${2:-} artifact="$build_dir/$1.compiled.json"
    local expected_root expected_sha actual_root actual_sha generated
    expected_root=$(jq -er --arg name "$name" '.[$name].code_root' "$manifest")
    expected_sha=$(jq -er --arg name "$name" '.[$name].boc_sha256' "$manifest")
    actual_root=$(jq -er '.hash' "$artifact")
    generated=$(mktemp)
    jq -er '.hex' "$artifact" | xxd -r -p > "$generated"
    actual_sha=$(sha256sum "$generated")
    actual_sha=${actual_sha%% *}
    if [[ $actual_root != "$expected_root" || $actual_sha != "$expected_sha" ]]; then
        echo "$name: compiled code differs from pinned source hashes" >&2
        rm -f "$generated"
        return 1
    fi
    if [[ -n $target ]]; then
        if [[ $check_mode == true ]]; then
            if ! cmp -s "$generated" "$target"; then
                echo "$name: embedded BOC differs from compiled code" >&2
                rm -f "$generated"
                return 1
            fi
        else
            cp "$generated" "$target"
        fi
    fi
    rm -f "$generated"
    echo "$name: $actual_root $actual_sha"
}

verify_code Config "$root_dir/cli/res/config_code.boc"
verify_code Elector "$root_dir/cli/res/elector_code.boc"
verify_code ElectorPoA
verify_code Slasher "$root_dir/cli/res/slasher_code.boc"
