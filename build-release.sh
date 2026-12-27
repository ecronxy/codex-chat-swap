#!/usr/bin/env bash
# Build the patched client for the local bridge. The official npm binary runs the server.
set -euo pipefail
src=${1:-"$HOME/.cache/codex-chat-swap/codex-0.180.0"}
cd "$src/codex-rs"
grep -q 'AppCommand::SwapAccount' tui/src/app/thread_routing.rs
export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_DEBUG=0
export CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
export CARGO_PROFILE_RELEASE_OPT_LEVEL=2
export CARGO_INCREMENTAL=0
if command -v mold >/dev/null; then
    export RUSTFLAGS="${RUSTFLAGS:-} -C link-arg=-fuse-ld=mold"
fi
exec nice -n 12 cargo build --locked --release --bin codex -p codex-cli -j "${BUILD_JOBS:-2}"
