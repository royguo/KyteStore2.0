"""Exercise multiple TCP owners against one disk with independently journaled sparse images."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier
import re
import socket
import struct
import time

from aio_image import physical_cpus
from aio import pattern, require
from crash import HEADER, PAYLOAD, frame, response_with_offset

VERSION = 0x4B59520200000000
PARTITIONS = 7
MASK = (1 << 64) - 1


def owner(chunk, workers):
    # Independent wire oracle. This must also work for strided / nonsequential IDs.
    value = ((chunk ^ (chunk >> 33)) * 0xFF51AFD7ED558CCD) & MASK
    value = ((value ^ (value >> 33)) * 0xC4CEB9FE1A85EC53) & MASK
    return (value ^ (value >> 33)) % PARTITIONS % workers


def bind(node, count, index, error=0, probe=False):
    stream = socket.create_connection(("127.0.0.1", node.port), timeout=6)
    try:
        target = bytes((len(node.node_id), len(node.disk_id))) + node.node_id.encode() + node.disk_id.encode()
        word = VERSION | (PARTITIONS << 16) | (count << 8) | index
        if probe:
            stream.sendall(frame(16, 0, unique_id=VERSION))
            require(response_with_offset(stream) == (0, word, target), "bad worker discovery")
        stream.sendall(frame(16, 0, length=len(target), body=target, unique_id=VERSION if probe else word))
        code, selected, identity = response_with_offset(stream)
        require(code == error, f"unexpected RTC bind result {code}, expected {error}")
        if not error:
            require((selected, identity) == (word, target), "wrong worker or disk")
        return stream
    except BaseException:
        stream.close()
        raise


def contend(node, count, chunk, seed, rounds):
    """Contend with ten negotiated sockets at each exact EOF."""
    clients = 10
    barrier = Barrier(clients, timeout=8)
    expected = bytearray()
    with ThreadPoolExecutor(clients) as pool, ExitStack() as stack:
        lanes = [stack.enter_context(bind(node, count, owner(chunk, count)))
                 for i in range(clients)]

        def append(i):
            body = pattern(seed + turn, i + 1, PAYLOAD + 17)
            barrier.wait()
            code, _ = node.call(2, chunk, len(expected), len(body), body, stream=lanes[i])
            return code, body

        for turn in range(rounds):
            outcomes = list(pool.map(append, range(clients)))
            winners = [body for code, body in outcomes if code == 0]
            require(len(winners) == 1 and all(code in (0, 16) for code, _ in outcomes),
                    f"expected one append and offset mismatches, got {[code for code, _ in outcomes]}")
            expected.extend(winners[0])
            # Exercise the next header after an early rejection with unread body bytes.
            for i, lane in enumerate(lanes):
                require(node.ok(3, chunk, 0, len(expected), stream=lane) == expected,
                        f"wrong committed prefix on contender {i} in round {turn}")
    return bytes(expected)


def reset_readers(node, count, live):
    """Recycle handler slots under abortive closes while other streams verify data."""
    readers = 4 * count
    barrier = Barrier(readers, timeout=10)

    def run_reader(i):
        chunk = list(live)[i % count]
        worker, expected = owner(chunk, count), live[chunk]
        with bind(node, count, worker) as stable:
            barrier.wait()
            for turn in range(12):
                # Drop a partial request or reset during an outstanding reply.
                # The fd number may immediately reappear on a different VCPU.
                with bind(node, count, (worker + 1) % count) as broken:
                    victim = next(c for c in live if owner(c, count) == (worker + 1) % count)
                    broken.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    packet = frame(3, victim, 0, len(live[victim]), trace_id=1+i, force_log=turn == 0)
                    broken.sendall(packet if turn % 2 else packet[:HEADER.size - 1])
                require(node.ok(3, chunk, 0, len(expected), stream=stable) == expected,
                        f"fd reuse changed the response on worker {worker}")

    with ThreadPoolExecutor(readers) as pool:
        list(pool.map(run_reader, range(readers)))
    return 12 * readers


def run(suite):
    # The fifth SPDK thread used to exhaust the shared iobuf pools. Start
    # six on large hosts and exercise five again during crash recovery.
    count = min(6, len(physical_cpus()) - 1)
    if count < 2:
        suite.record("multi_rtc", skipped="needs two physical RTC cores and a helper")
        return
    node = suite.node("multi-rtc", 128 << 20)
    node.rtc_workers = count
    common = [f"--partition-count={PARTITIONS}", "--spdk-memory-mib=512", "--memory-limit-mib=2048", "--request-timeout-us=5000000", "--metrics-sample-every=1"]
    node.start([("spdk.resume", 1000000, 0, 1, 24, 600000)], [f"--rtc-workers={count}", *common])
    chunks = [next(i for i in range(1, 1000) if owner(i, count) == lane) for lane in range(count)]
    for chunk in chunks:
        node.ok(1, chunk)
    target, other = chunks[-1], chunks[0]
    worker = count - 1
    with bind(node, count, 0, probe=True), bind(node, count, count, error=4), bind(node, count + 1, 0, error=4):
        pass
    with bind(node, count, 0) as wrong:
        code, _ = node.call(2, target, 0, 1, b"x", stream=wrong)
        require(code == 4, "wrong RTC accepted an append")
    with bind(node, count, worker) as wrong:
        require(node.call(7, other, stream=wrong)[0] == 4,
                "Info executed on a foreign RTC")
    with bind(node, count, worker) as corrupt:
        body = pattern(suite.seed, target, PAYLOAD + 5)
        request = node.append_frame(target, 0, len(body), body)
        corrupt.sendall(request[:-1] + bytes([request[-1] ^ 1]))
        require(response_with_offset(corrupt)[0] == 22 and node.info(target)[0] == 0,
                "CRC fault reached storage")

    expected = contend(node, count, target, suite.seed, 8)
    live = {target: expected}
    for chunk in chunks[:-1]:
        body = pattern(suite.seed + 1, chunk, PAYLOAD * 3)
        with bind(node, count, owner(chunk, count)) as stream:
            node.ok(2, chunk, 0, len(body), body, stream=stream)
        live[chunk] = body
    with ThreadPoolExecutor(2) as pool, bind(node, count, worker) as writer, bind(node, count, worker) as reader:
        # The delayed append owns the mutation lock. Its stable prefix, another
        # RTC and the admin socket must all remain usable.
        node.arm()
        extra = pattern(suite.seed, 73, 2 * PAYLOAD)
        append = pool.submit(node.call, 2, target, len(expected), len(extra), extra, stream=writer)
        node.wait_hit("spdk.resume")
        require(node.ok(3, target, 0, len(expected), stream=reader) == expected, "dirty prefix")
        require(node.ok(3, other, 0, len(live[other])) == live[other], "unrelated RTC stalled")
        node.configure(request_timeout_us=4500000)
        require(not append.done() and append.result()[0] == 0, "delayed writer blocked the server or failed")
        node.disarm()
        live[target] += extra
    for chunk, body in live.items():
        node.ok(4, chunk, len(body), unique_id=node.uids[chunk])

    reset_count = reset_readers(node, count, live)
    # Hold an unfinished append across Delete and recreate. The old UID must
    # fail even if the header check ran while the original incarnation was live.
    victim = 1000
    while owner(victim, count) == 0:
        victim += 1
    node.ok(1, victim)
    old_uid = node.uids[victim]
    with bind(node, count, owner(victim, count)) as late:
        stale_body = pattern(suite.seed, victim, PAYLOAD + 13)
        packet = node.append_frame(victim, 0, len(stale_body), stale_body)
        late.sendall(packet[:-1])
        node.ok(5, victim, unique_id=old_uid)
        node.wait_reclaimed(victim)
        node.ok(1, victim)
        require(node.uids[victim] != old_uid, "reused incarnation")
        late.sendall(packet[-1:])
        require(response_with_offset(late)[0] == 4 and node.info(victim)[0] == 0, "old writer modified new Chunk")

    metrics = node.metrics(after=time.time())
    lanes = dict(re.findall(r'^kytestore_chunkserver_rtc_data_bytes_total\{[^}]*worker="(\d+)"[^}]*\} (\d+)$',
                            metrics, re.M))
    require(set(lanes) == set(map(str, range(count))) and min(map(int, lanes.values())) > 0, f"idle lanes: {lanes}")

    # Kill with outstanding partial messages and change the layout. The old
    # routing table cannot bind. Reopen the same disk and verify every byte.
    with ExitStack() as stack:
        for i in range(24):
            lane = stack.enter_context(bind(node, count, worker))
            packet = node.append_frame(target, len(live[target]), len(extra), extra)
            lane.sendall(packet[:HEADER.size + i])
        node.stop(crash=True)
    new_count = count - 1
    node.rtc_workers = new_count
    node.start(extra=[f"--rtc-workers={new_count}", *common])
    with bind(node, count, worker, error=4):
        pass
    for chunk, body in live.items():
        with bind(node, new_count, owner(chunk, new_count)) as stream:
            require(node.ok(3, chunk, 0, len(body), stream=stream) == body and node.info(chunk)[0] == len(body),
                    "recovery lost acknowledged bytes or applied a torn append")
    node.stop()
    # SIGTERM must interrupt header/body waits without waiting for RPC timeouts.
    node.rtc_workers = count
    node.start(extra=[f"--rtc-workers={count}", f"--max-connections={count * 32}",
                      "--request-timeout-us=30000000", *common[1:3]])
    with ExitStack() as stack:
        for i in range(32):
            lane = stack.enter_context(bind(node, count, worker))
            if i % 2:
                lane.sendall(node.append_frame(target, len(live[target]), len(extra), extra)[:-1])
        # A saturated remote owner must close before acknowledging BindTarget.
        # Otherwise a client could send a mutation on an unusable connection.
        try:
            with bind(node, count, worker):
                raise AssertionError("exhausted RTC acknowledged a new connection")
        except RuntimeError as exc:
            require(str(exc) == "unexpected EOF", str(exc))
        except ConnectionResetError:
            pass
        with bind(node, count, 0) as healthy:
            require(node.ok(3, other, 0, len(live[other]), stream=healthy) == live[other],
                    "worker saturation stopped independent reads")
        node.stop()
    suite.record("multi_rtc", workers=count, same_eof_attempts=80, tcp_resets=reset_count, old_uid_fenced=True, recovered=new_count,
                 verified_bytes=sum(map(len, live.values())), worker_bytes=lanes)
    remount(suite, count)


def inventory(node, count, expected, obsolete=None):
    def fetch(cursor, limit):
        with bind(node, count, 0) as stream:
            stream.sendall(frame((1 << 56) | 8, cursor[0], cursor[1], limit, unique_id=cursor[2]))
            code, _, body = response_with_offset(stream)
        return code, body

    if obsolete:
        require(fetch(obsolete, 1)[0] == 4, "restart reused a stale inventory incarnation")
    cursor, found, first = (0, 0, 0), {}, None
    while True:
        limit = 1 + cursor[1] % 13
        code, body = fetch(cursor, limit)
        require(not code, f"inventory returned {code}")
        prior, cursor = cursor, struct.unpack_from("!3Q", body)
        first = first or cursor
        require(cursor[1] == min(prior[1] + limit, cursor[2]), "partition cursor gap")
        for chunk, uid, _, _ in struct.iter_unpack("!4Q", body[24:]):
            require(chunk not in found, "duplicate slot during inventory")
            found[chunk] = uid
        if cursor[1] == cursor[2]:
            break
    require(found == expected, "inventory lost or resurrected an acknowledged chunk")
    return first


def backing_sample_failure(node, chunks, model):
    # A name lookup fails on just one secondary partition. The original
    # descriptors remain open, so every RTC must still serve existing reads.
    def wait_budget(available):
        deadline = time.monotonic() + 18
        while time.monotonic() < deadline:
            text = node.metrics(after=time.time())
            sample = re.search(r"^kytestore_chunkserver_disk_admission_bytes\{[^}]*\} (\S+)", text, re.M)
            if sample and (float(sample[1]) > 0) == available:
                return
        raise AssertionError(f"disk admission did not change to available={available}")

    image = node.image.parent / "device.img.part-1"
    hidden = image.with_suffix(".hidden")
    image.rename(hidden)
    try:
        wait_budget(False)
        for chunk in chunks:
            data = model[chunk]
            require(node.ok(3, chunk, 0, len(data)) == data, "accounting failure interrupted reads")
            require(node.call(2, chunk, len(data), 1, b"x")[0] == 25, "append bypassed disk protection")
        require(node.call(1, 9001)[0] == 25, "create bypassed disk protection")
    finally:
        hidden.rename(image)
    wait_budget(True)
    # Subsequent crash/remount rounds must recover the accepted byte only.
    for chunk in chunks:
        node.ok(2, chunk, len(model[chunk]), 1, b"y")
        model[chunk] += b"y"
        node.ok(4, chunk, len(model[chunk]), unique_id=node.uids[chunk])


def remount(suite, workers):
    # A prime-sized layout makes hash % RTC give the wrong owner. Cross
    # both directions, including P>1 on a single RTC, and preserve disk UID.
    node = suite.node("rtc-remount", 256 << 20)
    ids = [next(k for k in range(100 * j + 1, 100 * j + 100) if owner(k, PARTITIONS) == j % PARTITIONS)
           for j in range(3 * PARTITIONS)]
    model, old, identity = {}, None, None
    rounds = [workers, 1, 2, workers, 1]
    for turn, n in enumerate(rounds):
        node.rtc_workers = n
        extra = [f"--rtc-workers={n}", "--memory-limit-mib=2048", "--spdk-memory-mib=512",
                 "--request-timeout-us=5000000", "--chunk-meta-checkpoint-interval-us=80000",
                 "--journal-segment-records=4"]
        if turn == 0:
            extra.append(f"--partition-count={PARTITIONS}")
        if turn == 2:
            extra.append("--spdk-aio-interrupts")
        node.start(extra=extra)
        identity = identity or node.disk_id
        require(node.disk_id == identity, "RTC count changed the disk identity")
        if turn:
            old = inventory(node, n, {k: node.uids[k] for k in model}, old)
        with ThreadPoolExecutor(8) as pool:
            def mutate(chunk):
                with bind(node, n, owner(chunk, n)) as stream:
                    if chunk in model:
                        prior = model[chunk]
                        require(node.ok(3, chunk, 0, len(prior), stream=stream) == prior,
                                f"post-remount mismatch chunk={chunk} turn={turn}")
                        if (turn + chunk) % 5 == 0:
                            node.ok(5, chunk, stream=stream, unique_id=node.uids[chunk])
                            del model[chunk]
                            return
                    else:
                        node.ok(1, chunk, stream=stream)
                        model[chunk] = b""
                    tail = pattern(suite.seed + turn, chunk, (1 + chunk % 7) * PAYLOAD + turn + 1)
                    node.ok(2, chunk, len(model[chunk]), len(tail), tail, stream=stream)
                    model[chunk] += tail
                    node.ok(4, chunk, len(model[chunk]), stream=stream, unique_id=node.uids[chunk])
            list(pool.map(mutate, ids))
        if turn == 0:
            backing_sample_failure(node, ids[:PARTITIONS], model)
            suite.record("rtc_backing_recovery", workers=n, partitions=PARTITIONS)
        old = inventory(node, n, {k: node.uids[k] for k in model})
        node.stop(crash=turn % 2 == 0)
    table = node.meta / "partitions.v1"
    data = table.read_bytes()
    table.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    node.start(expected_error="partition table format")
    table.write_bytes(data)
    node.start(extra=["--partition-count=6"], expected_error="partition-count differs")
    # The final missing partition belongs to a secondary worker. All
    # successfully opened earlier partitions must unwind without registration.
    image = node.image.parent / "device.img.part-5"
    image.rename(image.with_suffix(".saved"))
    node.start(extra=["--rtc-workers=2", "--memory-limit-mib=2048", "--spdk-memory-mib=512"],
               expected_error="missing or resized partition image")
    image.with_suffix(".saved").rename(image)
    node.rtc_workers = 1
    node.start(extra=["--memory-limit-mib=2048", "--spdk-memory-mib=512"])
    inventory(node, 1, {k: node.uids[k] for k in model}, old)
    for k, data in model.items():
        require(node.ok(3, k, 0, len(data)) == data, "failed mount damaged a healthy partition")
    node.stop()
    suite.record("rtc_remount", workers=rounds, chunks=len(ids), verified_bytes=sum(map(len, model.values())))
