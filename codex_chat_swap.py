"""Manual account switching for an open Codex CLI conversation."""

import asyncio
from functools import partial
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from xswap.core.errors import LiveError, SwapError
from xswap.core.quota import window_percent
from xswap.manager import Manager
from xswap.providers.codex import codex_cli
from xswap.providers.codex.live import (
    AccountPool, SignInRequired, buckets_available, failure_reason, token_emails,
)
from xswap.providers.codex.usage import CODEX_QUOTA, normalize_limits

from swap_transport import StreamingBridge


ROOT = Path(__file__).resolve().parent
STATE = Path.home() / ".local/share/codex-chat-swap"
MARKER = ": codex-chat-swap"


class LauncherPool(AccountPool):
    """Reuse the active app-server for the first usage read of a valid login."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.starting = True

    def prepare(self, name, require_quota=True):
        if self.starting and not require_quota:
            self.starting = False
            # Keep xswap's regular authentication and refresh path for stale,
            # disabled or previously rejected logins. Manual switches always
            # use the original preparation path, including the usage probe.
            from xswap.manager import identity
            try:
                if self.manager.auth_failure(name, identity(self.homes[name])) is None:
                    return self.credentials(name), None
            except (LiveError, SwapError, OSError):
                pass
        return super().prepare(name, require_quota=require_quota)


class ManualBridge(StreamingBridge):
    def __init__(self, pool, server_command, *args, yolo=False, **kwargs):
        if yolo:
            # The remote TUI rejects permission flags when resuming a thread.
            server_command = [
                *server_command,
                "-c", 'sandbox_mode="danger-full-access"',
                "-c", 'approval_policy="never"',
            ]
        super().__init__(pool, server_command, *args, **kwargs)
        self.turns_idle = asyncio.Event()
        self.ephemeral = set()
        self.retry_after = 0
        self.login_generation = 0

    async def before_turn(self, model=None):
        if self.active:
            return
        now = time.monotonic()
        if now - self.checked_at >= 30 and now >= self.retry_after:
            # Query the already authenticated server. Starting another Codex
            # process for each check is expensive in a multi-window session.
            try:
                try:
                    raw = await self.rpc("account/rateLimits/read", {}, timeout=8)
                except LiveError:
                    # An older server may only support the separate usage probe.
                    raw = None
                if isinstance(raw, dict) and self.five_hour_remaining(raw) is not None:
                    self.last_quota = raw
                else:
                    _, self.last_quota = await asyncio.to_thread(self.pool.prepare, self.current)
                self.checked_at = time.monotonic()
                self.quota_known = self.last_quota is not None
            except Exception as error:
                # The app-server may already be retrying. Don't block each
                # subsequent key submission during a usage-service outage.
                self.retry_after = time.monotonic() + 10
                self.status("quota-check-failed", exc=error)
                return
        if self.five_hour_remaining(self.last_quota) == 0:
            await self.choose({self.current}, model)

    def discard_turn(self, thread):
        self.starts.pop(thread, None)
        self.failed.pop(thread, None)
        self.attempted.pop(thread, None)
        self.attempted_ids.pop(thread, None)

    async def continue_failed(self):
        if self.five_hour_remaining(self.last_quota) == 0:
            await super().continue_failed()
        else:
            for thread in list(self.failed):
                self.discard_turn(thread)
        # No retry was possible, or the retry's RPC failed before a turn began.
        for thread in list(self.starts):
            if thread not in self.active and thread not in self.failed:
                self.discard_turn(thread)

    @staticmethod
    def five_hour_remaining(raw):
        return window_percent(normalize_limits(raw or {}), 300, CODEX_QUOTA)

    async def choose(self, excluded, model=None, excluded_ids=None):
        seen_ids = set(excluded_ids or ())
        seen_ids.add(self.current_id)
        for name in self.pool.names:
            if name in excluded:
                continue
            try:
                credentials, raw = await asyncio.to_thread(self.pool.prepare, name)
                if credentials["chatgptAccountId"] in seen_ids:
                    continue
                remaining = self.five_hour_remaining(raw)
                if remaining is None or remaining <= 0:
                    continue
                if buckets_available(normalize_limits(raw), model) is not True:
                    continue
                await self.install(name, credentials, raw)
                self.emit({"method": "account/rateLimits/updated", "params": raw})
                return True
            except Exception as error:
                self.status("candidate-unavailable", exc=error, candidate=name)
        self.status("no-available-account", reason="no other account with usable five-hour quota")
        return False

    async def install(self, name, credentials, raw=None):
        await super().install(name, credentials, raw)
        self.login_generation += 1
        self.retry_after = 0

    async def send(self, message):
        if message.get("method") in {"thread/list", "thread/search"}:
            params = message.get("params") or {}
            message = {**message, "params": {**params, "currentAccountOnly": False}}
        await super().send(message)

    def remember_thread(self, value):
        # Temporary title generators should never become the resume target.
        if value not in self.ephemeral:
            super().remember_thread(value)

    async def on_client(self, message):
        await self.outbox.writable.wait()
        params = message.get("params") or {}
        method = message.get("method")
        key = message.get("id")
        thread = params.get("threadId")
        if method == "thread/shellCommand" and params.get("command") == MARKER:
            if key is not None:
                await self.swap(key, thread)
            return
        if method == "thread/unsubscribe" and thread and key is not None:
            self.unsubscribe_requests[key] = thread
        elif method == "account/rateLimits/read" and key is not None:
            self.quota_reads[key] = (self.current_id, self.login_generation)
        elif method == "turn/interrupt":
            self.discard_turn(thread)
        if method != "turn/start":
            await super().on_client(message)
            return
        try:
            await super().on_client(message)
        finally:
            # The base bridge copies the entire request into starts. Its retry
            # constructs a fresh continuation input. Keep only the options.
            if thread in self.starts:
                self.starts[thread].pop("input", None)

    def forget_thread(self, thread, *, closed):
        self.loaded_threads.discard(thread)
        self.ephemeral.discard(thread)
        if closed:
            self.active.discard(thread)
            for key, pending in list(self.client_requests.items()):
                if pending == thread:
                    self.client_requests.pop(key)
        if thread not in self.active:
            self.discard_turn(thread)

    async def on_server(self, message):
        await self.outbox.writable.wait()
        method = message.get("method")
        params = message.get("params") or {}
        key = message.get("id")
        was_active = bool(self.active)
        ended = None
        if method is None:
            # A late reply to a timed-out internal RPC is never a TUI reply.
            if isinstance(key, str) and key.startswith(self.request_prefix) and key not in self.requests:
                return
            result = message.get("result") or {}
            if key in self.quota_reads:
                login = self.quota_reads.pop(key)
                if login != (self.current_id, self.login_generation):
                    # An in-flight status request can straddle /swap. Resolve
                    # the original id without displaying the old account.
                    if self.last_quota is None:
                        message = {"id": key, "error": {
                            "code": -32000, "message": "Account changed. Refresh usage limits.",
                        }}
                    else:
                        message = {"id": key, "result": self.last_quota}
                elif isinstance(result, dict) and self.five_hour_remaining(result) is not None:
                    self.last_quota = result
                    self.checked_at = time.monotonic()
                    self.quota_known = True
            if key in self.unsubscribe_requests:
                target = self.unsubscribe_requests.pop(key)
                if "error" not in message:
                    self.forget_thread(target, closed=False)
            if key in self.thread_requests and isinstance(result, dict):
                thread = result.get("thread") or {}
                if thread.get("ephemeral") and thread.get("id"):
                    self.ephemeral.add(thread["id"])
            if "error" in message:
                ended = self.client_requests.get(key)
        elif method in ("thread/closed", "thread/deleted"):
            self.forget_thread(params["threadId"], closed=True)
        elif method == "turn/completed":
            ended = params["threadId"]
        await super().on_server(message)
        if ended is not None and ended not in self.failed:
            self.discard_turn(ended)
        if was_active and not self.active:
            self.turns_idle.set()

    async def swap(self, request_id, thread_id):
        reply = {"id": request_id}
        async with self.gate:
            try:
                if not self.initialized or thread_id not in self.loaded_threads:
                    raise LiveError("Open a local chat before using /swap.")
                if thread_id in self.active:
                    raise LiveError("Wait for the current turn to finish, then enter /swap.")
                if self.active:
                    # The terminal also starts short background turns, such as naming the chat.
                    self.turns_idle.clear()
                    try:
                        await asyncio.wait_for(self.turns_idle.wait(), timeout=20)
                    except TimeoutError:
                        raise LiveError("Codex is still working in the background. Try /swap again once it finishes.") from None
                if thread_id not in self.loaded_threads:
                    raise LiveError("The chat was closed before switching accounts.")
                names = self.pool.names
                next_index = names.index(self.current) + 1
                sign_in_errors = []
                for candidate in (*names[next_index:], *names[:next_index - 1]):
                    try:
                        credentials, limits = await asyncio.to_thread(
                            self.pool.prepare, candidate, require_quota=False,
                        )
                    except SignInRequired as error:
                        sign_in_errors.append(str(error))
                        continue
                    if (credentials["chatgptAccountId"] == self.current_id
                            and (self.verified_identity or "").casefold() in token_emails(credentials["accessToken"])):
                        sign_in_errors.append(f"{candidate} is the same ChatGPT account. Run codex-swap login {candidate}.")
                        continue
                    break
                else:
                    raise LiveError(". ".join(sign_in_errors) or "No other account is available.")
                await self.install(candidate, credentials, limits)
                if limits is not None:
                    self.emit({"method": "account/rateLimits/updated", "params": limits})
                reply["result"] = {}
            except Exception as error:
                reason = failure_reason(error).replace("xswap login", "codex-swap login")
                reply["error"] = {"code": -32000, "message": f"/swap: {reason}"}
        self.emit(reply)


async def serve_until_hangup(*args, **kwargs):
    # Closing a terminal sends SIGHUP to the foreground process group. The
    # app-server has a private process group, so let serve_cli shut that down
    # before the Python launcher exits. Ctrl-C still goes directly to the TUI.
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    hanging_up = False

    def hangup():
        nonlocal hanging_up
        if not hanging_up:
            hanging_up = True
            task.cancel()

    loop.add_signal_handler(signal.SIGHUP, hangup)
    try:
        return await codex_cli.serve_cli(*args, **kwargs)
    except asyncio.CancelledError:
        if not hanging_up:
            raise
        return 128 + signal.SIGHUP
    finally:
        loop.remove_signal_handler(signal.SIGHUP)


def main(args):
    # codex-swap-yolo prepends this flag before forwarding user arguments.
    yolo = bool(args and args[0] == "--yolo")
    if yolo:
        args = args[1:]

    binary = ROOT / "bin/codex"
    if args in (["-V"], ["--version"]):
        official = Manager(root=STATE).codex()
        for label, executable in (("TUI /swap", binary), ("app-server", official)):
            version = subprocess.check_output([executable, "--version"], text=True).strip()
            print(f"{label}: {version}")
        return 0

    if args in (["-h"], ["--help"]):
        print(
            "codex-swap add NAME   sign in to another ChatGPT account once\n"
            "codex-swap login NAME   refresh a saved login\n"
            "codex-swap [resume [ID]]   open Codex, then enter /swap in the chat\n"
            "codex-swap --version   show the /swap client and app-server versions"
        )
        return 0

    manager = Manager(root=STATE)
    os.environ["CODEX_SWAP_HOME"] = str(manager.root)
    if "main" not in manager.read()["accounts"]:
        manager.register("main", manager.source)
    if args and args[0] in ("add", "login"):
        from xswap.cli import main as xswap
        return xswap(args)

    names = [name for name, home in manager.enabled_accounts() if (home / "auth.json").is_file()]
    if len(names) < 2:
        raise LiveError("Sign in to the second account once with: codex-swap add second")
    if not codex_cli.interactive_args(args):
        raise LiveError("Use codex-swap for interactive chats or to resume a chat.")

    if not binary.is_file():
        raise LiveError("The Codex client with /swap has not finished building.")
    official = manager.codex()
    pool = LauncherPool(manager, names, official)
    env = manager.env(manager.source)
    env["CODEX_CHAT_SWAP"] = "1"
    run_dir = codex_cli.new_run_dir(manager)
    with tempfile.TemporaryDirectory(prefix="codex-swap-", dir="/tmp") as temporary:
        return asyncio.run(
            serve_until_hangup(
                pool, str(binary), args, env, run_dir / "status.json",
                Path(temporary) / "rpc.sock",
                bridge_class=partial(ManualBridge, yolo=yolo),
                # Patched TUI omits transient socket instructions itself.
                stdout_relay=False,
                resume_launcher="codex-swap-yolo" if yolo else "codex-swap",
                server_executable=official,
            ),
        )


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except (LiveError, SwapError) as error:
        sys.exit(f"codex-swap: {error}")
