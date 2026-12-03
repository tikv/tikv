#!/bin/sh
# Compiler wrapper: clang for everything, coverage instrumentation only for the
# RocksDB and Titan sources. Invoked as sancovcc or sancovcxx: a dash in the
# name makes autotools builds read the prefix as a host triple.
case "$0" in *cxx) real=clang++ ;; *) real=clang ;; esac
# SANCOV_DISABLE=1 turns the wrapper into plain clang.
[ -n "${SANCOV_DISABLE:-}" ] && exec "$real" "$@" -Wno-error
for arg in "$@"; do
    case "$arg" in
        */rocksdb/*.cc | */titan/*.cc | */crocksdb/*.cc)
            exec "$real" "$@" -fsanitize-coverage=trace-pc-guard,pc-table -Wno-error
            ;;
    esac
done
exec "$real" "$@" -Wno-error
