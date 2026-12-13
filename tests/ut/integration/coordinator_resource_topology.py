"""Verify resource transfers through independent Coordinator processes sharing one durable backend."""
from concurrent.futures import ThreadPoolExecutor
import socket
import threading
import time
import uuid


class ResourceTransfers:
    def __init__(self, cluster):
        self.cluster = cluster
        self.directory = uuid.uuid4().hex
        self.winner = None

    def call(self, port, revision=0, request="", changes=(), drop=False, namespace=12):
        body = "".join(f"{resource}\t{before}\t{after}\n" for resource, before, after in changes).encode()
        fields = ["KTR1", self.cluster, namespace, self.directory, revision, "", request, len(body)]
        frame = "\t".join(map(str, fields)).encode().ljust(384, b"\0")
        with socket.create_connection(("127.0.0.1", port), timeout=5) as conn:
            conn.sendall(frame + body)
            if drop:
                conn.shutdown(socket.SHUT_WR)
                return
            with conn.makefile("rb") as stream:
                header = stream.read(384)
                assert len(header) == 384
                tag, code, _, _, cluster, rev, more, size = header.rstrip(b"\0").decode().split("\t")
                assert (tag, int(cluster), more) == ("KTS1", self.cluster, "0")
                page = stream.read(int(size))
                assert len(page) == int(size)
        owners = {}
        for line in page.decode().splitlines():
            parts = line.split("\t")
            if parts[0] == "G":
                owners[parts[1]] = []
            else:
                assert parts[0] == "R"
                owners[parts[2]].append(int(parts[1]))
        return int(code), int(rev), owners

    @staticmethod
    def moves(before, after):
        return [(key, before, after) for key in (5, 6, 7)]

    def check_map(self, port):
        code, revision, owners = self.call(port)
        assert code == 0 and "A" in owners and "B" in owners
        assignments = {resource: group for group, ids in owners.items() for resource in ids}
        assert sum(map(len, owners.values())) == len(assignments) == 7
        assert all(assignments[i] == "A" for i in range(1, 5))
        assert assignments[5] == assignments[6] == assignments[7]
        if revision >= 2:
            assert owners["B"] == []
        return revision, assignments[5]

    def exercise(self, a, b):
        seed = [(i, "", "A" if i < 5 else "B") for i in range(1, 8)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            seeds = [pool.submit(self.call, port, 0, "seed", seed) for port in (a, b)]
            assert all(job.result() == (0, 1, {}) for job in seeds)
        assert self.check_map(b) == (1, "B")
        self.call(a, 1, "move", self.moves("B", "A"), drop=True)
        until = time.monotonic() + 5
        while self.check_map(b) == (1, "B"):
            assert time.monotonic() < until
            time.sleep(0.01)
        assert self.check_map(b) == (2, "A")
        assert self.call(b, 1, "move", self.moves("B", "A")) == (0, 2, {})
        barrier = threading.Barrier(3)

        def compete(port, group):
            barrier.wait(timeout=5)
            return self.call(port, 2, group, self.moves("A", group))

        with ThreadPoolExecutor(max_workers=2) as pool:
            left, right = pool.submit(compete, a, "C"), pool.submit(compete, b, "D")
            barrier.wait(timeout=5)
            for _ in range(12):
                assert self.check_map(b) in ((2, "A"), (3, "C"), (3, "D"))
            outcomes = [left.result(), right.result()]
        assert sorted(outcomes) == [(0, 3, {}), (4, 0, {})], outcomes
        self.winner = "C" if outcomes[0][0] == 0 else "D"
        assert self.check_map(a) == (3, self.winner)
        assert self.call(a, namespace=13) == (0, 0, {})

    def restarted(self, port):
        assert self.call(port, 1, "move", self.moves("B", "A")) == (0, 2, {})
        assert self.call(port, 1, "move", self.moves("B", "D"))[0] == 4
        assert self.check_map(port) == (3, self.winner)
