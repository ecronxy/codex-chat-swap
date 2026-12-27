# Codex /swap

Run `codex-swap-yolo --version` to check the patched TUI and official app-server versions. This launcher reads the shared `~/.codex/config.toml` and runs without sandbox restrictions or approval prompts. Check the current model and effort with `/status`. Use `/model` to change them.

Sign in to a second account once with `codex-swap add second`. The launcher registers the current Codex login as `main`.

Open `codex-swap` for a new chat or `codex-swap resume` for an existing one. Enter `/swap` to switch to the next saved account. The selected model needs to be available on both accounts.

Add a third account with `codex-swap add third` and reopen the launcher to include it in the pool. Before sending a message, the launcher switches away from an account with 0% of its five-hour limit remaining when another account has usable quota.

The launcher uses the original `CODEX_HOME` for chats and configuration. The xswap bridge runs a separate local app-server and changes its in-memory login between turns. It handles `/swap` before the command can reach the model or a shell.

The terminal command is in [the Codex 0.180.0 patch](codex-0.180.0.patch). The bridge builds on [xswap 0.9.3](https://github.com/intellieffect/xswap/tree/v0.9.3) with [local launcher changes](xswap-0.9.3.patch).

## Install the Linux x86-64 release

The [v0.180.0-swap.1 release](https://github.com/ecronxy/codex-chat-swap/releases/tag/v0.180.0-swap.1) includes the patched terminal client in a tarball. It needs glibc 2.39 or newer, OpenSSL 3, libbz2 and libgcc. Install the official Codex 0.180.0 CLI separately and keep it on PATH as `codex`. The bridge requires Python 3.11 or newer. Run these commands from a fresh checkout of this repository with Git and the GitHub CLI installed.

```sh
git checkout v0.180.0-swap.1
python3 -m venv .venv
git clone --branch v0.9.3 --depth 1 https://github.com/intellieffect/xswap.git .venv/xswap-src
git -C .venv/xswap-src apply "$PWD/xswap-0.9.3.patch"
git -C .venv/xswap-src apply "$PWD/xswap-runtime-fixes.patch"
.venv/bin/python -m pip install ./.venv/xswap-src
gh release download v0.180.0-swap.1 -p '*.tar.gz' -p SHA256SUMS -D .venv
(cd .venv && sha256sum -c SHA256SUMS)
tar -xzf .venv/codex-swap-0.180.0-linux-x86_64-gnu.tar.gz bin/codex bin/codex.sha256
sha256sum -c bin/codex.sha256
./codex-swap-yolo --version
```

Add the checkout directory to PATH or symlink both launchers into a directory on PATH. Use `codex-swap` for standard permissions. The separate `codex-recap` utility expects a locally cached npm Codex 0.179.0 and bubblewrap. It is optional and is never executed by the launcher.

## Local performance build

The `codex-swap-yolo` entry point is a symlink to `codex-swap`. The latter selects YOLO by the entry point name, and still accepts the original leading `--yolo` flag. Keep the two entry points together. The bridge and official server remain isolated per invocation so changing accounts in one window cannot change the active login in another.

Apply `codex-0.180.0.patch` and `codex-0.180.0-workspace.patch` with `git apply` at the root of the upstream `rust-v0.180.0` checkout (`cc8ab2ea5654c15673ca3095fee461c88429a0c3`). The workspace patch records the release build's lockfile and excludes unused V8 targets. Then run `./build-release.sh /path/to/codex`. With no argument it uses the local patched checkout in `~/.cache/codex-chat-swap/codex-0.180.0`. Set `BUILD_JOBS` to control parallelism. The result is `codex-rs/target/release/codex`. The app-server still comes from the official Codex installation. Keep the existing patched xswap environment, including both `xswap-0.9.3.patch` and `xswap-runtime-fixes.patch`.

The TUI coalesces pending redraws at the earliest deadline. It writes directly to the terminal. The bridge prints the saved resume command on exit. Set `XSWAP_RAW_EXIT=1` for the upstream socket hints when debugging.

The transport limits the ordinary outbound backlog by both count and bytes. A single valid message may exceed the 4 MiB flow-control watermark, up to 256 MiB. Large frames are fragmented as one WebSocket text message. A completed chat no longer retains its last input for retry. A terminal hangup triggers cleanup of the private server process group. Pending quota replies from a previous login cannot overwrite the current quota.

## Checks

- Run `.venv/bin/python -m unittest -q` for the bridge and its transport.
- Run `./smoke-tui.sh` for an end-to-end terminal test with temporary homes, synthetic accounts and a local HTTPS fixture. It needs tmux, openssl, zstd, the official 0.180.0 server and the local model catalog from the checkout. Use `SWAP_SMOKE_CLIENT=/path/to/candidate ./smoke-tui.sh` before replacing a client. The test sends messages, switches accounts, exits, resumes the same thread, and checks prior context and shutdown.
- Check `codex-swap-yolo --version` and `/status` after restarting a session.
