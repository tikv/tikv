# TiDB v8.5.6 upstream binaries, fetched with tiup at build time: the Antithesis
# sandbox has no network. tikv-server is replaced by the instrumented build of
# the same source, made by scripts/build-tikv.sh.
ARG TIKV_IMAGE=tikv-antithesis-build:v8.5.6
FROM ${TIKV_IMAGE} AS tikv

FROM debian:trixie-slim AS fetch
ARG TIDB_VERSION=v8.5.6
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl binutils \
    && rm -rf /var/lib/apt/lists/*
RUN curl --proto '=https' --tlsv1.2 -sSf https://tiup-mirrors.pingcap.com/install.sh | sh
RUN /root/.tiup/bin/tiup install pd:${TIDB_VERSION} tikv:${TIDB_VERSION} tidb:${TIDB_VERSION} ctl:${TIDB_VERSION}
RUN mkdir /out \
    && cp /root/.tiup/components/pd/${TIDB_VERSION}/pd-server /out/ \
    && cp /root/.tiup/components/tikv/${TIDB_VERSION}/tikv-server /out/ \
    && cp /root/.tiup/components/tidb/${TIDB_VERSION}/tidb-server /out/ \
    && cp /root/.tiup/components/ctl/${TIDB_VERSION}/pd-ctl /root/.tiup/components/ctl/${TIDB_VERSION}/tikv-ctl /out/ \
    && strip --strip-debug /out/tikv-server
# Without the strip, the first stack trace TiKV prints loads the binary's debug
# info into memory, about 1.7 GB per TiKV. Function symbols are kept.

FROM debian:trixie-slim
# curl, jq and the mysql client are debug tools for `snouty runs exec`.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl jq default-mysql-client \
    && rm -rf /var/lib/apt/lists/*
COPY --from=fetch /out/ /usr/local/bin/
COPY --from=tikv /tikv-server /usr/local/bin/tikv-server
# Antithesis reads symbols for instrumented binaries from /symbols.
COPY --from=tikv /symbols/ /symbols/
RUN ln -s /usr/local/bin/tikv-server /symbols/tikv-server
COPY sut/pd.toml sut/tikv.toml sut/tidb.toml /etc/tidb-cluster/
COPY sut/start-pd.sh sut/start-tikv.sh sut/start-tidb.sh /usr/local/bin/
RUN chmod 755 /usr/local/bin/start-*.sh && mkdir -p /data
