#!/usr/bin/env bash
# The C compiler `$FFI_CC` for `scripts/build-ffi-blood.sh`. When Blood links a library it passes a
# file with the names to export, which has only those of Blood functions: add `$FFI_NAMES`.
set -euo pipefail
apple=
for arg in "$@"; do
  case "$arg" in
    --version-script=*)
      list="${arg#*=}"
      # Quoted as Blood quotes its own.
      { sed '/^  local: /,$d' "$list"; sed 's/.*/    "&";/' "$FFI_NAMES"; sed -n '/^  local: /,$p' "$list"; } >"$list.all"
      mv "$list.all" "$list"
      ;;
    -exported_symbols_list) apple=1 ;;
    -Xlinker) ;;
    *)
      if [[ -n "$apple" ]]; then sed 's/^/_/' "$FFI_NAMES" >>"$arg"; fi
      apple=
      ;;
  esac
done
exec "$FFI_CC" "$@"
