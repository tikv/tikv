# syntax=docker/dockerfile:1
# Builds an Antithesis-instrumented tikv-server from a TiKV source tree (the
# build context): upstream v8.5.6 plus the Antithesis SDK assertions. Rust code
# and the RocksDB/Titan C++ sources get coverage instrumentation, which is what
# lets Antithesis pause individual threads inside TiKV.
FROM rockylinux:8 AS build
RUN dnf install -y gcc gcc-c++ make cmake git perl-core python3 unzip which findutils diffutils binutils clang clang-devel \
    && dnf clean all
RUN curl https://sh.rustup.rs -sSf | sh -s -- --no-modify-path --default-toolchain none -y
ENV PATH=/root/.cargo/bin:$PATH
# The same protoc version the build would otherwise compile from source. With no
# protoc on PATH the build script's probe misbehaves under amd64 emulation.
RUN case "$(uname -m)" in aarch64) arch=aarch_64 ;; *) arch=x86_64 ;; esac \
    && curl -sSfL -o /tmp/protoc.zip https://github.com/protocolbuffers/protobuf/releases/download/v21.5/protoc-21.5-linux-$arch.zip \
    && unzip -q /tmp/protoc.zip -d /usr/local bin/protoc 'include/*' && rm /tmp/protoc.zip && protoc --version
COPY --from=wrapper sancov-cc.sh /usr/local/bin/sancovcc
RUN ln -s sancovcc /usr/local/bin/sancovcxx
WORKDIR /tikv
COPY rust-toolchain.toml .
RUN rustup show active-toolchain || rustup toolchain install
COPY . .
ARG TIKV_GIT_HASH=unknown
ENV TIKV_BUILD_GIT_HASH=$TIKV_GIT_HASH TIKV_BUILD_GIT_TAG=v8.5.6-antithesis TIKV_BUILD_GIT_BRANCH=antithesis-v8.5.6
# An explicit --target keeps the coverage flags off build scripts and proc macros.
# TIKV_RUSTFLAGS="" builds the Rust code without coverage: enough for the step
# counters in a local run, and the only way the ARM build finishes.
ARG TIKV_RUSTFLAGS="-Ccodegen-units=1 -Cpasses=sancov-module -Cllvm-args=-sanitizer-coverage-level=3 -Cllvm-args=-sanitizer-coverage-trace-pc-guard -Cllvm-args=-sanitizer-coverage-pc-table -Clink-args=-Wl,--build-id"
# On ARM one rustc compiling the `server` crate as a single codegen unit with
# debug info needs more than 23 GB, so that build splits it up.
ARG TIKV_CODEGEN_UNITS=1
ARG SANCOV_DISABLE=
ARG TIKV_DEBUG=line-tables-only
ENV CC=sancovcc CXX=sancovcxx \
    CARGO_PROFILE_RELEASE_LTO=false \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=$TIKV_CODEGEN_UNITS \
    CARGO_PROFILE_RELEASE_DEBUG=$TIKV_DEBUG \
    RUSTFLAGS=$TIKV_RUSTFLAGS \
    SANCOV_DISABLE=$SANCOV_DISABLE
# Build scripts in the target cache are native binaries, so each platform
# needs its own cache.
ARG TARGET_CACHE=/tikv/target
RUN --mount=type=cache,id=$TARGET_CACHE,target=/tikv/target \
    --mount=type=cache,target=/root/.cargo/registry \
    --mount=type=cache,target=/root/.cargo/git \
    export CARGO_BUILD_TARGET="$(uname -m)-unknown-linux-gnu" \
    && make release \
    && mkdir -p /out/symbols \
    && B=target/$CARGO_BUILD_TARGET/release/tikv-server \
    && nm $B | grep -c antithesis_load_libvoidstar \
    && { [ -n "$SANCOV_DISABLE" ] || readelf -S $B | grep sancov; } \
    && objcopy --only-keep-debug $B /out/symbols/tikv-server.debug \
    && objcopy --strip-debug --add-gnu-debuglink=/out/symbols/tikv-server.debug $B /out/tikv-server \
    && ls -la /out /out/symbols

FROM scratch
COPY --from=build /out/ /
