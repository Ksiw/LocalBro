"""MQTT 3.1.1 cross-client delivery check. Run against an isolated Mio listener."""
import argparse
import asyncio
import json
import secrets
import struct


def topic(i):
    return b"m/" + str(i).encode()


def field(data):
    return struct.pack(">H", len(data)) + data


def packet(header, data):
    if len(data) >= 128:
        raise ValueError("this check uses single-byte remaining lengths")
    return bytes([header, len(data)]) + data


async def receive(reader):
    header, length = await reader.readexactly(2)
    if length >= 128:
        raise ValueError("unexpected frame length")
    return header, await reader.readexactly(length)


async def expect(reader, header, body):
    frame = await receive(reader)
    if frame != (header, body):
        raise ValueError(f"expected {(header, body)}, got {frame}")


async def check(args):
    prefix = secrets.token_hex(6).encode()
    n, qos = args.clients, args.qos
    streams = {}
    durable = {i for i in range(n) if args.mode == "persistent" or
               (args.mode == "mixed" and i % 2 == 0)}

    async def connect(i, resume=False):
        reader, writer = await asyncio.open_connection(args.host, args.port)
        streams[i] = reader, writer
        flags = 0 if i in durable else 2
        body = b"\x00\x04MQTT\x04" + bytes([flags, 0, 120]) + field(prefix + str(i).encode())
        writer.write(packet(0x10, body))
        await expect(reader, 0x20, bytes([resume, 0]))
        if not resume:
            writer.write(packet(0x82, b"\0\1" + field(topic(i)) + bytes([qos])))
            await expect(reader, 0x90, bytes([0, 1, qos]))

    async def disconnect(i):
        reader, writer = streams.pop(i)
        try:
            writer.write(b"\xe0\0")
            await writer.drain()
            if await reader.read(1):
                raise ValueError("unexpected extra delivery on disconnect")
        finally:
            writer.close()

    async def setup(indices, resume=False):
        for start in range(0, len(indices), 64):
            await asyncio.gather(*(connect(i, resume) for i in indices[start:start+64]))

    async def exchange(i, start):
        reader, writer = streams[i]
        source = (i - 1) % n
        end = start + args.window
        outbound = set(range(start, end))
        waiting = set()
        incoming = set()
        seq = start
        target = field(topic((i + 1) % n))
        writer.write(b"".join(packet(0x30 | (qos << 1), target + struct.pack(">HH", j, i)
                                     + j.to_bytes(5, "big")) for j in range(start, end)))
        while outbound or waiting or incoming or seq < end:
            header, body = await receive(reader)
            if header == 0x30 | (qos << 1):
                pid = body[-9:-7]
                expected = field(topic(i)) + pid + struct.pack(">H", source) + seq.to_bytes(5, "big")
                if seq >= end or body != expected or pid == b"\0\0" or pid in incoming:
                    raise ValueError(f"bad delivery at client {i}, sequence {seq}")
                seq += 1
                if qos == 2:
                    incoming.add(pid)
                writer.write(packet(0x40 if qos == 1 else 0x50, pid))
            elif header == 0x62 and qos == 2:
                incoming.remove(body)
                writer.write(packet(0x70, body))
            elif len(body) == 2 and header == (0x40 if qos == 1 else 0x50):
                pid = int.from_bytes(body, "big")
                outbound.remove(pid)
                if qos == 2:
                    waiting.add(pid)
                    writer.write(packet(0x62, body))
            elif header == 0x70 and qos == 2 and len(body) == 2:
                waiting.remove(int.from_bytes(body, "big"))
            else:
                raise ValueError(f"unexpected frame {header:#x} at client {i}")
        writer.write(b"\xc0\0")
        await expect(reader, 0xd0, b"")

    try:
        await setup(list(range(n)))
        for iteration in range(args.rounds):
            if iteration == 1 and durable:
                await asyncio.gather(*(disconnect(i) for i in durable))
                await setup(sorted(durable), True)
            await asyncio.gather(*(exchange(i, iteration * args.window + 1) for i in range(n)))
        await asyncio.gather(*(disconnect(i) for i in range(n)))
        print(json.dumps(dict(qos=qos, mode=args.mode, clients=n, resumed=len(durable),
                              verified=n * args.window * args.rounds, window=args.window,
                              rounds=args.rounds)), flush=True)
    finally:
        for _, writer in streams.values():
            writer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("--port", type=int, default=22883)
    parser.add_argument("--clients", type=int, default=1024)
    parser.add_argument("--mode", choices=["clean", "persistent", "mixed"], required=True)
    parser.add_argument("--qos", type=int, choices=[1, 2], required=True)
    parser.add_argument("--window", type=int, default=64)
    parser.add_argument("--rounds", type=int, default=2)
    args = parser.parse_args()
    if not (2 <= args.clients <= 65535 and args.rounds >= 2 and args.window > 0
            and args.rounds * args.window <= 65535):
        parser.error("need 2..65535 clients, at least two rounds and 1..65535 packet IDs")
    asyncio.run(asyncio.wait_for(check(args), 120))
