# The image docker.io/peppybot/zenoh: honezd and its REST plugin, built from
# this checkout on Alpine, with the layout of the upstream image eclipse/zenoh
# (`/honezd`, and the plugin next to it, where honezd searches by default).
#
# The workflow .github/workflows/peppybot-zenoh.yml builds and pushes it for
# each release of the fork (PEPPY.md), and peppy-image/smoke.sh tests it. The
# build stage uses the toolchain of rust-toolchain.toml, and .cargo/config.toml
# turns off `crt-static` for the musl targets, so that honezd links musl
# dynamically and can load the plugin.
#
# Both stages are pinned by tag and digest, on the same Alpine release: the
# runtime has the musl that the build stage linked against.
FROM rust:1.97.1-alpine3.24@sha256:3c38f3f82c2f3d73da3b38e18d279393a04cb43ddded0e35088a8c3324d40900 AS build

# honezd takes its version from `git describe` at compile time (`git_version!`):
# the context keeps `.git`, and the build stage has git and trusts the checkout,
# which another user owns.
RUN apk add --no-cache git \
 && git config --global --add safe.directory /src

WORKDIR /src
COPY . .
RUN cargo build --release --locked -p honezd -p honez-plugin-rest

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

# honezd links musl and libgcc_s dynamically (no `crt-static`).
RUN apk add --no-cache libgcc

COPY --from=build /src/target/release/honezd /honezd
COPY --from=build /src/target/release/libhonez_plugin_rest.so /libhonez_plugin_rest.so

# The ports of honezd: TCP 7447 for sessions, UDP 7446 for scouting, TCP 8000
# for the REST plugin. Metadata only: the listeners are what the configuration names.
EXPOSE 7446/udp 7447/tcp 8000/tcp

ENTRYPOINT ["/honezd"]
