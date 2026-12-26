#!/bin/bash
# Test code runs in the CI test job, so it must not be able to write to the
# repository: the workflow token is read-only, it is never written to git
# config on disk, and only the module download step sees it (DATA-41).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
workflow="${1:-${ROOT}/.github/workflows/ci.yml}"

fail() {
  echo "$*" >&2
  echo "  in ${workflow}" >&2
  exit 1
}

# Entries of the workflow-level permissions block (or its inline value).
top_permissions() {
  awk '
    /^permissions:/ { inblock = 1; sub(/^permissions:[[:space:]]*/, ""); if ($0 != "") print; next }
    inblock && /^[^[:space:]#]/ { inblock = 0 }
    inblock && /^  [^[:space:]#]/ { sub(/^[[:space:]]+/, ""); print }
  ' "${workflow}"
}

# The job ids under "jobs:".
jobs_list() {
  awk '/^jobs:/{j=1;next} j && /^[^[:space:]#]/{j=0} j && /^  [^[:space:]#]/{n=$1; sub(/:$/,"",n); print n}' "${workflow}"
}

# The body of one job.
job_body() {
  awk -v job="$1" '
    /^jobs:/ { injobs = 1; next }
    injobs && /^[^[:space:]#]/ { injobs = 0 }
    injobs && /^  [^[:space:]#]/ { cur = $1; sub(/:$/, "", cur); next }
    injobs && cur == job { print }
  ' "${workflow}"
}

perms="$(top_permissions)"
[[ "${perms}" == "contents: read" ]] || fail "top-level permissions must be exactly 'contents: read', got: ${perms}"

for job in $(jobs_list); do
  body="$(job_body "${job}")"
  if [[ "${job}" == "coverage-badge" ]]; then
    grep -Eq '^      contents:[[:space:]]*write' <<<"${body}" || fail "coverage-badge needs contents: write"
  elif grep -Eq "^[[:space:]]+[\"']?permissions[\"']?[[:space:]]*:" <<<"${body}"; then
    # YAML has many ways to write a grant, and the default is read-only.
    fail "job ${job} must not set its own permissions"
  fi
done

test_job="$(job_body test)"
[[ -n "${test_job}" ]] || fail "no test job"

checkouts="$(grep -c 'uses: actions/checkout@' <<<"${test_job}" || true)"
nopersist="$(grep -Ec '^[[:space:]]+persist-credentials:[[:space:]]*false[[:space:]]*$' <<<"${test_job}" || true)"
[[ "${checkouts}" -ge 1 && "${checkouts}" == "${nopersist}" ]] ||
  fail "every checkout in the test job must set persist-credentials: false"

# Outside coverage-badge, the token may appear only in a step that runs
# nothing but "go mod download".
awk '
  function flush() {
    if (token && !(download && runs == 1)) bad = 1
    if (token) uses++
    token = 0; download = 0; runs = 0
  }
  /^jobs:/ { injobs = 1 }
  injobs && /^  [^[:space:]#]/ { flush(); job = $1; sub(/:$/, "", job) }
  job == "coverage-badge" { next }
  /^      - / || /^  [^[:space:]#]/ { flush() }
  /^[[:space:]]*#/ { next }
  # toJSON(github) and github.* have the token too. Expressions ignore case.
  tolower($0) ~ /secrets|github[[:space:]]*(\.[[:space:]]*(token|\*)|\[)|tojson\([[:space:]]*github[[:space:]]*\)/ { token = 1 }
  /^[[:space:]]+(- )?run:/ {
    runs++
    if ($0 ~ /run:[[:space:]]*go mod download[[:space:]]*$/) download = 1
  }
  END { flush(); exit (bad || uses != 1) }
' "${workflow}" || fail "the token must be given to exactly one step, and that step must only run 'go mod download'"

if grep -Eq 'git config .*(--global|--system)|go env -w' <<<"${test_job}"; then
  fail "the test job must not write git or go config that outlives its step"
fi

grep -Eq '^[[:space:]]+(run:[[:space:]]*)?go vet \./\.\.\.[[:space:]]*$' <<<"${test_job}" || fail "the test job must run go vet ./..."
grep -Eq '^[[:space:]]+(run:[[:space:]]*)?go test -race \./\.\.\.[[:space:]]*$' <<<"${test_job}" || fail "the test job must run go test -race ./..."

# Without an argument the checks have to refuse these too. Each is a line of the
# test job: 4 spaces for a key of the job, 8 for one of a step.
if [[ $# -eq 0 ]]; then
  copy="$(mktemp)"
  trap 'rm -f "${copy}"' EXIT
  while IFS= read -r line; do
    awk -v line="${line}" '{ print } /^  test:/ { print line }' "${workflow}" >"${copy}"
    if "$0" "${copy}" >/dev/null 2>&1; then
      fail "the checks accept this in the test job: ${line}"
    fi
  done <<'LINES'
    permissions: write-all
    permissions: 'write-all'
    permissions: {contents: write}
    "permissions": {contents: write}
    permissions: { contents: read, packages: write } # comment
        env: { T: "${{ secrets.GITHUB_TOKEN }}" }
        env: { T: "${{ toJSON(secrets) }}" }
        env: { T: "${{ toJson( github ) }}" }
        env: { T: "${{ GitHub.Token }}" }
        env: { T: "${{ github['token'] }}" }
        env: { T: "${{ join(github.*, ' ') }}" }
        env: { T: "${{ toJSON(github . *) }}" }
LINES
fi

echo "ci permissions: ok"
