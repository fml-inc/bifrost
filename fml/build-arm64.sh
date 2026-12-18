#!/bin/bash
# Build the public ARM64 image locally. Publishing is a separate docker push.
set -euo pipefail
cd "$(dirname "$0")/.."

version=$(sed -n 's/^  _VERSION: //p' fml/cloudbuild.yaml)
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+-fml\.[0-9]+$ ]]; then
    echo "Expected one FML release version in fml/cloudbuild.yaml" >&2
    exit 1
fi
image="ghcr.io/fml-inc/bifrost:v$version"

# Keep the local Go workspace and pinned base images from the fork's recipe.
# TypeScript exceeds Node's default 2 GiB heap on smaller ARM64 builders.
{
    sed 's/RUN npm run build-enterprise/RUN NODE_OPTIONS=--max-old-space-size=6144 npm run build-enterprise/' \
        transports/Dockerfile.local
    printf '\nCOPY LICENSE THIRD_PARTY_NOTICES.md /licenses/\n'
} | docker build --load --platform linux/arm64 --file - --build-arg "VERSION=$version" \
    --label "org.opencontainers.image.source=https://github.com/fml-inc/bifrost" \
    --tag "$image" .

arch=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")
[[ "$arch" == linux/arm64 ]] || exit 1
echo "Built $image ($arch)"
