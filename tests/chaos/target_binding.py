"""Check target binding and address refresh through the installed C API on two real CS processes."""
import ctypes as c
import os
import socket
from pathlib import Path

from aio import frame, require, response
from aio_image import physical_cpus, simulated_cpu_pool


def run(suite):
    from chunk_client import ClientOptions

    class Options(c.Structure):
        _fields_ = [("base", ClientOptions), ("connections", c.c_uint32), ("batch", c.c_uint32),
                    ("sample", c.c_uint64)]

    class Endpoint(c.Structure):
        _fields_ = [("ip", c.c_char * 16), ("port", c.c_uint16)]

    resolver_type = c.CFUNCTYPE(c.c_int, c.c_void_p, c.c_char_p, c.c_char_p, c.c_uint64,
                                c.POINTER(Endpoint), c.c_void_p)

    class Target(c.Structure):
        _fields_ = [("node", c.c_char_p), ("disk", c.c_char_p), ("failures", c.c_uint32),
                    ("resolve", resolver_type), ("context", c.c_void_p)]

    a, b = suite.node("routed-disk-a"), suite.node("routed-disk-b")
    cores = physical_cpus()
    a.cpu, b.cpu = cores[:2] if len(cores) == 2 else ("auto", "auto")
    a.start()
    b.start(extra=[f"--node-config-dir={a.image_directory / 'node-config'}",
                   f"--cpu-lock-file={simulated_cpu_pool(a.image_directory, 'b')}"])
    require(os.sched_getaffinity(a.process.pid).isdisjoint(os.sched_getaffinity(b.process.pid)),
            "disks on one host must have distinct RTC CPUs")
    require(a.node_id == b.node_id and a.disk_id != b.disk_id, "expected two disks on the same node")
    for cs in (a, b):
        cs.ok(1, 91, 32768)
    for origin in (0, 1 << 56):
        with socket.create_connection(("127.0.0.1", b.port), timeout=2) as unbound:
            unbound.sendall(frame(origin | 1, 93))
            require(response(unbound)[0] == 26, "unbound Create reached storage")
    require(b.call(7, 93)[0] == 2, "unbound Create changed disk B")

    node, disk = a.node_id.encode(), a.disk_id.encode()
    expected = bytes((len(node), len(disk))) + node + disk
    actual_disk = b.disk_id.encode()
    actual = bytes((len(node), len(actual_disk))) + node + actual_disk
    with socket.create_connection(("127.0.0.1", b.port), timeout=2) as stream:
        stream.sendall(frame(16, 0, 0, len(expected), expected))
        require(response(stream) == (4, actual), "wrong disk did not identify itself in its rejection")
    with b.connect() as stream:
        stream.sendall(frame(16, 0))
        require(response(stream)[0] == 26, "an active connection accepted a second bind")

    queries = []
    @resolver_type
    def lookup(context, want_node, want_disk, timeout, out, error):
        queries.append((want_node, want_disk, timeout))
        out.contents.ip = b"127.0.0.1"
        out.contents.port = a.port
        return 0

    lib = c.CDLL(str(a.binary.parent / "libkytestore_client.so"))
    options, handle, error = Options(), c.c_void_p(), c.create_string_buffer(256)
    lib.kytestore_client_options_v2_init(c.byref(options))
    options.base.port = b.port
    options.connections = 1
    target = Target(node, disk, 1, lookup, None)
    lib.kytestore_client_open_target.argtypes = [c.POINTER(Options), c.POINTER(Target), c.POINTER(c.c_void_p), c.c_void_p]
    lib.kytestore_chunk_append.argtypes = [c.c_void_p, c.c_uint64, c.c_uint64, c.c_uint64, c.c_char_p, c.c_uint64, c.c_void_p]
    lib.kytestore_client_close.argtypes = [c.c_void_p]
    require(lib.kytestore_client_open_target(c.byref(options), c.byref(target), c.byref(handle), error) == 0,
            f"stale target hint did not refresh: {error.value!r}")
    uid = a.unique_id(91)
    try:
        require(len(queries) == 1 and lib.kytestore_chunk_append(handle, 91, uid, 0, b"first", 5, error) == 0,
                "initial routed append failed")
        require(b.info(91)[0] == 0 and a.ok(3, 91, 0, 5) == b"first", "write reached the wrong disk")
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            replacement_port = reserved.getsockname()[1]
            a.stop(crash=True)
        a.start(port=replacement_port)
        # A lost reply belongs to the caller. Reconcile the local EOF before submitting again.
        code = lib.kytestore_chunk_append(handle, 91, uid, 5, b"next", 4, error)
        require(code in (0, 11, 12), f"unexpected result after peer restart: {code}")
        eof = a.info(91)[0]
        if eof == 5:
            require(code != 0 and lib.kytestore_chunk_append(handle, 91, uid, 5, b"next", 4, error) == 0,
                    "could not resume after reconciling the prefix")
        require(a.info(91)[0] == 9 and a.ok(3, 91, 0, 9) == b"firstnext" and b.info(91)[0] == 0,
                "reconnection changed confirmed data or wrote to the other disk")
        require(len(queries) >= 2 and all(n == node and d == disk and t > 0 for n, d, t in queries),
                "refresh changed the logical target")
        suite.record("target_binding", same_node=True, unbound_rejected=2, lookups=len(queries),
                     restart_code=code, target_bytes=9, wrong_disk_bytes=0)
    finally:
        lib.kytestore_client_close(handle)
        a.stop()
        b.stop()
