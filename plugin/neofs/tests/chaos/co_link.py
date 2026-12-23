"""An isolated, test-only link between one local NM and its local Coordinator."""
import select
import socket
import socketserver
import threading


class _Link(socketserver.BaseRequestHandler):
    def handle(self):
        # No protocol inspection. Established connections and reconnects use
        # the same fault state. All other processes dial the fixture directly.
        try:
            with socket.create_connection(self.server.co, timeout=2) as co:
                nm = self.request
                nm.settimeout(2)
                while not self.server.done.is_set():
                    for source in select.select((nm, co), (), (), 0.1)[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        if self.server.discard("reply" if source is co else "request"):
                            # Abandon this connection. Resuming mid-frame could
                            # create a different fault on the next renewal.
                            return
                        (nm if source is co else co).sendall(data)
        except OSError:
            return  # The fixture may have deliberately killed either endpoint.


class CoordinatorLink(socketserver.ThreadingTCPServer):
    def __init__(self, port):
        super().__init__(("127.0.0.1", 0), _Link)
        self.co = ("127.0.0.1", port)
        self.done = threading.Event()
        self.dropped = threading.Event()
        self.lock = threading.Lock()
        self.drop = None
        self.address = f"127.0.0.1:{self.server_address[1]}"

    def __enter__(self):
        self.worker = threading.Thread(target=self.serve_forever, args=(0.05,))
        self.worker.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.shutdown()
        self.worker.join()
        self.server_close()

    def cut(self, direction):
        with self.lock:
            self.dropped.clear()
            self.drop = direction

    def discard(self, direction):
        with self.lock:
            if direction != self.drop:
                return False
            if direction == "reply":
                self.drop = None  # Drop exactly one reply, including across concurrent connections.
            self.dropped.set()
            return True

    def restore(self):
        with self.lock:
            self.drop = None
        if not self.dropped.is_set():
            raise RuntimeError("no Coordinator traffic crossed the selected fault boundary")
