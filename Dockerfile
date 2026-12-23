# syntax=docker/dockerfile:1
#
# Bellows in a container — and the details below are all consequences of measurements in
# docs/PORTABILITY.md, not habits:
#
#  • The runtime stage is plain Debian slim with NOTHING but libc/libm/ld.so. The published CLI is a
#    NativeAOT binary: `ldd` shows exactly those three, so there is no .NET runtime to install and no
#    ASP.NET layer to carry. That is the whole "single binary, no runtime install" claim, containerized.
#  • Debian 12 (bookworm) ships glibc 2.36, which clears the binary's GLIBC_2.34 requirement with room.
#    An Alpine/musl base would NOT work — the AOT binary is glibc-linked and the loader mismatch is why
#    scripts/install.sh rejects musl outright. Do not "optimize" this stage to alpine.
#  • Both base images must resolve for the SAME platform as the target. This repo keeps an arm64 SDK
#    and an arm64 debian around from M8's container legs, and the legacy (non-buildx) builder prefers a
#    locally cached tag over the registry manifest — so an amd64 build silently picks arm64 layers and
#    dies with "exec format error". Pull with --platform, or use buildx, before assuming the file broke.
#  • The build is NATIVE per architecture (TARGETARCH picks the RID). Cross-publishing linux-arm64 from
#    an x64 host needs the arm64 ilc toolpack + cross-clang, which this repo has never set up (§M8);
#    `docker buildx --platform linux/arm64` gives an emulated arm64 builder instead, which works.
#  • clang is required only in the build stage (ilc invokes it to link) and is deliberately absent from
#    the runtime image.

ARG BUILDIMAGE=mcr.microsoft.com/dotnet/nightly/sdk:11.0-aot
FROM ${BUILDIMAGE} AS build
# TARGETARCH is a BuildKit built-in; the legacy builder leaves it unset, so it is declared with a
# default and can always be overridden (--build-arg TARGETARCH=arm64 together with
# --platform linux/arm64). Selecting the RID from it is what keeps an amd64 daemon from picking a
# cached arm64 SDK image and dying with "exec format error" — which is exactly how the first build of
# this file failed, since this repo already keeps an arm64 image around for M8's container legs.
ARG TARGETARCH=amd64
# Re-declared here, not above: an ARG declared before FROM is a *global* build argument and is NOT
# visible inside a stage unless the stage declares it again. The first build of this file passed
# -p:Version= (empty) and died in the SDK's GetAssemblyVersion task with a message that names neither
# the file nor the cause. Version/revision come from CI or --build-arg; the defaults keep local usable.
ARG VERSION=0.1.4
ARG REVISION=unknown
RUN apt-get update && apt-get install -y --no-install-recommends clang \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
# Copy the build definition first so a source-only change reuses the restore layer.
COPY Directory.Build.props Directory.Packages.props Bellows.slnx ./
COPY src/Bellows/Bellows.csproj src/Bellows/
COPY src/Bellows.Client/Bellows.Client.csproj src/Bellows.Client/
COPY src/Bellows.Messaging/Bellows.Messaging.csproj src/Bellows.Messaging/
COPY src/Bellows.Messaging.Generators/Bellows.Messaging.Generators.csproj src/Bellows.Messaging.Generators/
COPY tools/Bellows.Cli/Bellows.Cli.csproj tools/Bellows.Cli/
RUN dotnet restore tools/Bellows.Cli/Bellows.Cli.csproj

COPY src/ src/
COPY tools/ tools/

# RID follows the target platform; `linux-arm64` legs use the emulated builder noted above.
RUN if [ "$TARGETARCH" = "arm64" ]; then RID=linux-arm64; else RID=linux-x64; fi \
 && echo "publishing NativeAOT for $RID" \
 && dotnet publish tools/Bellows.Cli/Bellows.Cli.csproj -c Release -r "$RID" \
      -p:Version=${VERSION} -p:SourceRevisionId=${REVISION} \
      -p:PublishSingleFile=false -o /out \
 && /out/Bellows.Cli --version

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --uid 10001 bell \
 && mkdir -p /var/lib/bellows && chown bell:bell /var/lib/bellows

COPY --from=build /out/Bellows.Cli /usr/local/bin/bell
RUN chmod 0755 /usr/local/bin/bell && bell --version

USER bell
WORKDIR /var/lib/bellows

# 4222 clients (BWP), 4223 route mesh (--route-port default is client+1), 4224 NATS bridge,
# 4225 WebSocket (opt-in via --ws-port 4225 / BELLOWS_WS_PORT=4225 — off by default like the bridge).
# The ops endpoint is opt-in and unlisted here: it is a debug surface, not something to publish
# blindly from a container host (DESIGN §12 posture).
EXPOSE 4222 4223 4224 4225

ENV BELLOWS_ID=bellows-docker \
    BELLOWS_PORT=4222

# The health probe is the product's own client, not a shell trick: /dev/tcp is a bashism (Debian's
# /bin/sh is dash, where it fails) and a TCP connect alone would report healthy while the broker is
# wedged. `bell ping` proves the handshake, the WELCOME and the PONG path end to end.
HEALTHCHECK --interval=10s --timeout=3s --start-period=4s --retries=3 \
  CMD ["/usr/local/bin/bell", "ping", "--url", "127.0.0.1:4222"]

ENTRYPOINT ["/usr/local/bin/bell"]
CMD ["serve"]
