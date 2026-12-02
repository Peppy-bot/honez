#!/usr/bin/env sh
# Smoke test of an image built from peppy-image/Dockerfile: honezd starts, says
# which version it was built from, and loads its REST plugin. With <release>,
# the version must be that release.
# Usage: peppy-image/smoke.sh <image> [<release>]
set -eu
image=$1
release=${2:-}
port=${SMOKE_REST_PORT:-18000}

version=$(docker run --rm "$image" --version | tail -n 1)
case "$version" in
  "honezd v"*" built with rustc "*) ;;
  *) echo "smoke: unexpected version line: $version" >&2; exit 1 ;;
esac
if [ -n "$release" ]; then
  case "$version" in
    "honezd v$release built with rustc "*) ;;
    *) echo "smoke: the version line does not name the release $release: $version" >&2; exit 1 ;;
  esac
fi
echo "smoke: $version"

config=$(mktemp)
trap 'rm -f "$config"; [ -n "${id:-}" ] && docker rm -f "$id" > /dev/null 2>&1' EXIT
cat > "$config" <<'JSON5'
{
  "mode": "router",
  "listen": { "endpoints": ["tcp/0.0.0.0:7447"] },
  "scouting": { "multicast": { "enabled": false } },
  "plugins": { "rest": { "http_port": "0.0.0.0:8000", "__required__": true } }
}
JSON5
chmod a+r "$config"
id=$(docker run -d --read-only -p "127.0.0.1:$port:8000" \
  -v "$config:/etc/honez/router.json5:ro" "$image" -c /etc/honez/router.json5)
for _ in $(seq 1 30); do
  if answer=$(curl -sf "http://127.0.0.1:$port/@/local/router"); then
    case "$answer" in
      *'"path":"/libhonez_plugin_rest.so"'*) echo "smoke: the REST plugin answers"; exit 0 ;;
      *) echo "smoke: the router does not list the REST plugin: $answer" >&2; exit 1 ;;
    esac
  fi
  sleep 1
done
docker logs "$id" >&2
echo "smoke: the REST plugin never answered" >&2
exit 1
