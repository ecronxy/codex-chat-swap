"""Bounded local JSON-RPC transport for the patched Codex terminal."""

import asyncio
import contextlib
import json
import os
import re
import signal

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosedOK
from xswap.core.errors import LiveError
from xswap.providers.codex.codex_cli import WebSocketBridge
from xswap.providers.codex.live import failure_reason


# The app-server supports large history pages and embedded images. This is a
# per-message limit, not the amount of unread data to buffer in every pipe.
MAX_FRAME = 256 * 1024 * 1024
CHUNK = 64 * 1024
FRAGMENT = 256 * 1024

# These server notifications don't participate in any account/thread state.
# Unknown shapes always go through normal decoding and dispatch.
STREAM_PREFIXES = (
    b'{"method":"item/',
    b'{"method":"codex/event/',
    b'{"method":"thread/tokenUsage/updated",',
    b'{"method":"turn/diff/updated",',
    b'{"method":"turn/plan/updated",',
    b'{"method":"command/exec/outputDelta",',
)
NUMERIC_RESULT = re.compile(rb'^\{"id":(-?[0-9]{1,20}),"result":')


def encode(message):
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8", "backslashreplace"
    )


class FlowControlledOutbox:
    """FIFO bounded by bytes and entries, with room for synchronous RPC replies."""

    def __init__(self, capacity=512, byte_limit=4 * 1024 * 1024):
        self._queue = asyncio.Queue(maxsize=capacity)
        self.maxsize = capacity
        self.byte_limit = byte_limit
        self.pending_bytes = 0
        self.writable = asyncio.Event()
        self.writable.set()

    def qsize(self):
        return self._queue.qsize()

    def empty(self):
        return self._queue.empty()

    def put_nowait(self, message):
        frame = message if isinstance(message, (bytes, bytearray)) else encode(message)
        self._queue.put_nowait(frame)
        self.pending_bytes += len(frame)
        if self.qsize() >= self.maxsize * 3 // 4 or self.pending_bytes >= self.byte_limit:
            self.writable.clear()

    def _take(self, frame):
        self.pending_bytes -= len(frame)
        self._queue.task_done()
        if self.qsize() <= self.maxsize // 2 and self.pending_bytes <= self.byte_limit // 2:
            self.writable.set()
        return frame

    def clear(self):
        while not self.empty():
            self._take(self._queue.get_nowait())

    async def get_frame(self):
        return self._take(await self._queue.get())

    # Preserve the decoded API used by non-WebSocket consumers of the bridge.
    async def get(self):
        return json.loads(await self.get_frame())

    def get_nowait(self):
        return json.loads(self._take(self._queue.get_nowait()))


class StreamingBridge(WebSocketBridge):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.outbox = FlowControlledOutbox()
        self.unsubscribe_requests = {}
        self.quota_reads = {}
        self._server_source = None
        self._client_source = None
        self.emit = self._enqueue

    def _enqueue(self, message):
        # The base router replaces filtered responses rather than modifying
        # them in place. Never reuse wire data for a rewritten reply.
        if self._server_source is not None and message is self._server_source[0]:
            message = self._server_source[1]
        self.outbox.put_nowait(message)

    async def send(self, message):
        # Keep each JSON line atomic across concurrent account and TUI RPCs.
        if self._client_source is not None and message is self._client_source[0]:
            data = self._client_source[1]
        else:
            data = encode(message)
        self.process.stdin.write(data)
        self.process.stdin.write(b"\n")
        await self.process.stdin.drain()

    def passthrough(self, frame):
        if self.booting:
            return False
        if frame.startswith(STREAM_PREFIXES):
            return True
        match = NUMERIC_RESULT.match(frame)
        if not match:
            return False
        # Internal RPCs and the secondary picker use namespaced string ids.
        key = int(match[1])
        return not any(key in pending for pending in (
            self.client_requests, self.thread_requests, self.list_requests,
            self.requests, self.unsubscribe_requests, self.quota_reads,
        ))

    async def dispatch_frame(self, frame):
        await self.outbox.writable.wait()
        if self.passthrough(frame):
            self.emit(frame)
            return
        try:
            message = json.loads(frame)
        except (ValueError, RecursionError):
            raise LiveError("invalid app-server protocol message") from None
        if not isinstance(message, dict):
            raise LiveError("expected an app-server RPC object")
        self._server_source = (message, frame)
        try:
            await self.on_server(message)
        finally:
            self._server_source = None

    async def server_reader(self):
        # A small pipe high-water mark throttles the child even when one history
        # page is much larger. Grow only the current incomplete frame.
        pending = bytearray()
        while chunk := await self.process.stdout.read(CHUNK):
            start = 0
            while start < len(chunk):
                end = chunk.find(b"\n", start)
                stop = len(chunk) if end < 0 else end
                if len(pending) + stop - start > MAX_FRAME:
                    raise LiveError("app-server message exceeds 256 MiB")
                if end < 0:
                    pending.extend(chunk[start:])
                    break
                if pending:
                    pending.extend(chunk[start:end])
                    await self.dispatch_frame(pending)
                    pending = bytearray()
                elif end > start:
                    await self.dispatch_frame(chunk[start:end])
                start = end + 1
        if pending:
            await self.dispatch_frame(pending)
        raise LiveError("app-server exited")

    async def receive_frame(self, data):
        try:
            message = json.loads(data)
        except (ValueError, RecursionError):
            raise LiveError("invalid terminal protocol message") from None
        if not isinstance(message, dict):
            raise LiveError("expected a terminal RPC object")
        # A WebSocket message may contain pretty-printed JSON. Only reuse
        # compact UTF-8 frames that can be written as a single stdio line.
        if isinstance(data, bytes) and b"\n" not in data and b"\r" not in data and b"\0" not in data:
            self._client_source = (message, data)
        try:
            await self.on_client(message)
        finally:
            self._client_source = None

    async def _receive(self):
        if isinstance(self.socket, ServerConnection):
            try:
                while True:
                    await self.receive_frame(await self.socket.recv(decode=False))
            except ConnectionClosedOK:
                return
        else:
            async for text in self.socket:
                await self.receive_frame(text)
                del text

    async def _write(self):
        while True:
            frame = await self.outbox.get_frame()
            if len(frame) <= FRAGMENT:
                await self.socket.send(frame, text=True)
            else:
                # A single text message, fragmented on the wire. The library
                # handles drain between chunks instead of copying a 256 MiB page.
                parts = (memoryview(frame)[i:i + FRAGMENT] for i in range(0, len(frame), FRAGMENT))
                await self.socket.send(parts, text=True)
                del parts
            del frame

    async def client_reader(self):
        # A blocked writer must be cancelled when the remote terminal exits.
        if isinstance(self.socket, ServerConnection):
            await run_until_first(self._receive(), self._write(), self.socket.wait_closed())
        else:
            await run_until_first(self._receive(), self._write())

    async def _stop_server(self):
        process = self.process
        process.stdin.close()
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGTERM)
        # Process.wait() can hang if a paused stdout pipe isn't drained.
        async def reap():
            while await process.stdout.read(CHUNK):
                pass
            await process.wait()
        try:
            await asyncio.wait_for(reap(), 2)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await asyncio.wait_for(reap(), 2)

    async def run(self):
        self.process = await asyncio.create_subprocess_exec(
            *self.argv, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, env=self.env, start_new_session=True,
            limit=CHUNK,
        )
        failure = None
        try:
            await run_until_first(self.server_reader(), self.client_reader(), self.manual_switch_reader())
        except Exception as exc:
            failure = exc
            self.failure = failure_reason(exc)
            raise
        finally:
            self.stopping = True
            tasks = list(self.tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            # serve_cli retains the bridge for its exit notice. Release any
            # unsent frames and per-thread data before waiting on child pipes.
            self.outbox.clear()
            for state in (
                self.starts, self.failed, self.attempted, self.attempted_ids,
                self.active, self.loaded_threads, self.thread_requests,
                self.client_requests, self.list_requests, self.quota_reads,
                self.unsubscribe_requests,
            ):
                state.clear()
            try:
                await self._stop_server()
            finally:
                self.status("stopped", **({"exc": failure} if failure else {}))


async def run_until_first(*coroutines):
    tasks = [asyncio.create_task(coro) for coro in coroutines]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
