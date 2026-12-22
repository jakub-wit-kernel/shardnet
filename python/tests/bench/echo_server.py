# SPDX-License-Identifier: Apache-2.0
"""Stand-alone TCP+UDP echo server for subprocess tests.

It behaves like the C ``snserver`` as far as the bench scripts care: it
prints ``listening tcp=<port> udp=<port>`` once ready, echoes until
SIGTERM or SIGINT, then prints ``stopped`` and exits 0. ``--port`` binds
a fixed TCP port (for ``{port}`` templates); ``--exit-code`` makes the
shutdown unclean on purpose.
"""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys


class UdpEcho(asyncio.DatagramProtocol):
    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport: asyncio.DatagramTransport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.transport.sendto(data, addr)


async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def main(port: int, exit_code: int) -> int:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    server = await asyncio.start_server(echo, "127.0.0.1", port)
    udp, _ = await loop.create_datagram_endpoint(UdpEcho, local_addr=("127.0.0.1", 0))
    tcp_port = server.sockets[0].getsockname()[1]
    udp_port = udp.get_extra_info("sockname")[1]
    print(f"listening tcp={tcp_port} udp={udp_port}", flush=True)
    await stop.wait()
    server.close()
    udp.close()
    print("stopped", flush=True)
    return exit_code


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--exit-code", type=int, default=0)
    args = parser.parse_args()
    sys.exit(asyncio.run(main(args.port, args.exit_code)))
