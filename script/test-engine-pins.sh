#!/bin/bash
# The engine must not be older than the patch level recorded here, and every
# file that names its version must name the same one. No network: the vendored
# files are checked by img/fetch-engine.sh with curl turned off.
# How to bump: AGENTS.md, "Bump the engine".
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"

# --- this plugin ------------------------------------------------------------
# <variable in the img/ scripts> <minimum> <vendored file prefix> <its release line>
# The minimum is the oldest patch release without a known security hole that
# matters here. Raise it when a newer release closes one.
PINS=(
  'PG_VERSION 16.16 postgresql- 16\.[0-9]+'
  'POSTGIS_VERSION 3.5.2 postgis- 3\.5\.[0-9]+'
  'PGROUTING_VERSION 3.7.3 pgrouting- 3\.7\.[0-9]+'
  'TIMESCALEDB_VERSION 2.17.2 timescaledb- 2\.17\.[0-9]+'
)
# The pin that instances report as ENGINE_VERSION, and how much of it: "full",
# or "line" for only the start of it.
REPORTED=PG_VERSION
REPORTS=full
# --- the same in every database plugin --------------------------------------

failed=0
fail() {
  echo "engine pins: $*" >&2
  failed=1
}

# pin FILE VARIABLE
pin() {
  sed -nE "s/^$2=\"([^\"]+)\"\$/\\1/p" "$1"
}

# older A B: version A is older than version B.
older() {
  [[ "$1" != "$2" && "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1)" == "$1" ]]
}

# Every dotted number in docs, scripts, manifests and Go code, as file:line:number.
numbers="$(find . \( -name .git -o -name .plugin-build-cache -o -name dist -o -name coverage \) -prune \
  -o -type f \( -name '*.md' -o -name '*.sh' -o -name '*.json' -o -name '*.yaml' -o -name '*.yml' \
  -o -name '*.go' -o -name Dockerfile \) ! -name '*_test.go' ! -name test-engine-pins.sh \
  -exec grep -noE '[0-9]+(\.[0-9]+)+' /dev/null {} +)"

for entry in "${PINS[@]}"; do
  read -r var min prefix line <<<"${entry}"
  want="$(pin img/fetch-engine.sh "${var}")"
  if [[ -z "${want}" ]]; then
    fail "img/fetch-engine.sh does not set ${var}"
    continue
  fi
  if older "${want}" "${min}"; then
    fail "${var} is ${want}, older than the minimum ${min}"
  fi
  got="$(pin img/packages.sh "${var}")"
  if [[ "${got}" != "${want}" ]]; then
    fail "img/packages.sh sets ${var} to '${got}', img/fetch-engine.sh to '${want}'"
  fi
  found=0
  for file in "img/${prefix}"*; do
    [[ -e "${file}" ]] || continue
    if [[ "${file}" == *"${want}"* ]]; then
      found=1
    else
      fail "${file} is not version ${want}; remove it"
    fi
  done
  if [[ "${found}" == 0 ]]; then
    fail "img/ has no ${prefix}*${want}*; run img/fetch-engine.sh"
  fi
  while IFS=: read -r file number version; do
    if [[ "${version}" =~ ^${line}$ && "${version}" != "${want}" ]]; then
      fail "${file}:${number} names ${version}, the pin is ${want}"
    fi
  done <<<"${numbers}"
done

digests() {
  grep -oE '[0-9a-f]{64,}' "$1" | sort -u
}
if [[ "$(digests img/fetch-engine.sh)" != "$(digests img/packages.sh)" ]]; then
  fail "img/fetch-engine.sh and img/packages.sh check different digests"
fi

engine="$(pin img/fetch-engine.sh "${REPORTED}")"
# reports WHERE VERSION
reports() {
  if [[ "$2" == "${engine}" || "${REPORTS}" == line && -n "$2" && "${engine}" == "$2".* ]]; then
    return
  fi
  fail "$1 is '$2', the pin is '${engine}'"
}
reports "ENGINE_VERSION in flynn-plugin.json" "$(sed -nE 's/^ *"ENGINE_VERSION": "([^"]*)".*/\1/p' flynn-plugin.json)"
reports "DefaultEngineVersion in version.go" "$(sed -nE 's/^const DefaultEngineVersion = "([^"]*)"$/\1/p' version.go)"
reports "the ENGINE_VERSION default in start.sh" "$(sed -nE 's/.*\$\{ENGINE_VERSION:-([^}]*)\}.*/\1/p' start.sh)"

if [[ "${failed}" == 0 ]]; then
  curl() {
    echo "a vendored file is missing; run img/fetch-engine.sh" >&2
    return 1
  }
  export -f curl
  if ! out="$(bash img/fetch-engine.sh 2>&1)"; then
    echo "${out}" >&2
    fail "the vendored files in img/ do not match the pinned digests"
  fi
fi

if [[ "${failed}" != 0 ]]; then
  exit 1
fi
echo "ok engine pins are current and the same everywhere (${REPORTED} ${engine})"
