"""Small UDP plumbing used by the simulation.

A single asyncio event loop runs in a background thread.  Three UDP sockets
are bound inside it:

* ``sender``  -- the scanning/edge side that emits probes and data packets
* ``center``  -- the sorting centre that acknowledges probes and registers records
* ``relay``   -- a one-hop "loss relay" that probes travel through

Every datagram that leaves a side is an ordinary UDP datagram sent to
``127.0.0.1``; the simulation layer decides the destination port and applies
the per-tunnel payload ceiling.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Callable

log = logging.getLogger("tunnel")


class Runtime:
    """A private asyncio loop running in a daemon thread."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, name="udp-loop", daemon=True)
        self._ready = threading.Event()
        self._closed = False

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.call_soon(self._ready.set)
        self.loop.run_forever()
        self.loop.close()

    def start(self) -> None:
        self._thread.start()
        if not self._ready.wait(5.0):
            raise RuntimeError("UDP event loop failed to start")

    def call(self, fn: Callable, *args) -> None:
        """Schedule a plain callable from any thread."""
        if self._closed:
            return
        try:
            self.loop.call_soon_threadsafe(fn, *args)
        except RuntimeError:  # loop already shut down
            pass

    def schedule(self, coro) -> None:
        """Schedule a coroutine on the loop without blocking the caller."""
        if self._closed:
            return
        try:
            asyncio.run_coroutine_threadsafe(coro, self.loop)
        except RuntimeError:  # loop already shut down
            coro.close()

    def submit(self, coro, timeout: float = 5.0):
        """Run a coroutine on the loop and block until it finishes."""
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)

    def stop(self) -> None:
        self._closed = True
        try:
            self.loop.call_soon_threadsafe(self.loop.stop)
        except RuntimeError:
            pass
        self._thread.join(timeout=3.0)


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, sink: Callable[[bytes], None]) -> None:
        self._sink = sink

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001
        try:
            self._sink(data)
        except Exception:  # a broken handler must not kill the transport
            log.exception("datagram handler failed")


class Endpoint:
    """A bound UDP socket with a callback for received datagrams."""

    def __init__(self, runtime: Runtime, on_datagram: Callable[[bytes], None]) -> None:
        self.runtime = runtime
        self._on_datagram = on_datagram
        self.transport: asyncio.DatagramTransport | None = None
        self.port: int | None = None

    def bind(self, host: str = "0.0.0.0") -> None:
        self.runtime.submit(self._bind(host))

    async def _bind(self, host: str) -> None:
        loop = asyncio.get_running_loop()
        self.transport, _ = await loop.create_datagram_endpoint(
            lambda: _Protocol(self._on_datagram),
            local_addr=(host, 0),
        )
        self.port = self.transport.get_extra_info("sockname")[1]

    def send(self, payload: bytes, port: int, host: str = "127.0.0.1") -> None:
        def _send() -> None:
            transport = self.transport
            if transport is not None and not transport.is_closing():
                transport.sendto(payload, (host, port))

        self.runtime.call(_send)

    def close(self) -> None:
        def _close() -> None:
            if self.transport is not None:
                self.transport.close()

        self.runtime.call(_close)
