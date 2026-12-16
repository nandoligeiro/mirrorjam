#!/usr/bin/env python3
"""Classic OffsetCommit v2 fixture for a disposable single-broker Kafka cluster."""
import socket
import struct
import sys


def string(value):
    data = value.encode()
    return struct.pack(">h", len(data)) + data


def read_exact(sock, count):
    data = bytearray()
    while len(data) < count:
        chunk = sock.recv(count - len(data))
        if not chunk:
            raise RuntimeError("unexpected Kafka EOF")
        data.extend(chunk)
    return bytes(data)


def commit(group, member, generation, topic, offset):
    # v2 uses the classic request header and includes retention_time_ms.
    request = struct.pack(">hhi", 8, 2, 17) + string("mirrorjam-fence-oracle")
    request += string(group) + struct.pack(">i", generation) + string(member)
    request += struct.pack(">qi", -1, 1) + string(topic)
    request += struct.pack(">iiq", 1, 0, offset) + string("")
    with socket.create_connection(("127.0.0.1", 19092), timeout=3) as sock:
        sock.settimeout(3)
        sock.sendall(struct.pack(">i", len(request)) + request)
        size, = struct.unpack(">i", read_exact(sock, 4))
        assert 0 < size <= 4096
        response = read_exact(sock, size)
    correlation, topics, length = struct.unpack_from(">iih", response)
    assert correlation == 17 and topics == 1 and length >= 0
    assert response[10:10 + length].decode() == topic
    partitions, partition, error = struct.unpack_from(">iih", response, 10 + length)
    assert partitions == 1 and partition == 0 and len(response) == 20 + length
    return error


mode, group, member, topic, *rest = sys.argv[1:]
if mode == "capture":
    # Discover the generation only through a successful broker-acknowledged
    # no-op commit of offset zero; never assume a specific generation.
    for generation in range(1, 9):
        error = commit(group, member, generation, topic, 0)
        if error == 0:
            print(generation)
            break
        assert error == 22, f"unexpected live commit error {error}"
    else:
        raise RuntimeError("could not establish live generation")
elif mode == "reject":
    error = commit(group, member, int(rest[0]), topic, 1)
    assert error in (22, 25), f"expected illegal generation or unknown member, got {error}"
    print(f"broker rejected stale generation: {error}")
else:
    raise RuntimeError("invalid fixture mode")
