#!/bin/bash
# Exercise the release script without building or publishing an image.
set -euo pipefail
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cat > "$tmp/docker" <<'DOCKER'
#!/bin/bash
set -eu
case "$1 $2" in
    "build "*)
        printf '%s\n' "$@" > "$0.args"
        cat > "$0.recipe"
        ;;
    "image inspect") echo linux/arm64 ;;
    *) exit 1 ;;
esac
DOCKER
chmod +x "$tmp/docker"
PATH="$tmp:$PATH" /bin/bash fml/build-arm64.sh >/dev/null

# A cache-only builder can leave an older ARM64 tag that passes inspect.
grep -qx -- '--load' "$tmp/docker.args" || {
    echo "Build did not request a local image" >&2
    exit 1
}

# Only copies in the last stage ship to users.
awk '$1 == "FROM" { found=0 }
     $0 == "COPY LICENSE THIRD_PARTY_NOTICES.md /licenses/" { found=1 }
     END { exit !found }' "$tmp/docker.recipe" || {
    echo "Missing runtime licenses" >&2
    exit 1
}
grep -Fxq '!THIRD_PARTY_NOTICES.md' .dockerignore || {
    echo "Third-party notices excluded from the build context" >&2
    exit 1
}
