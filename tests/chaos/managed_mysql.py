"""An optional, exclusively owned MySQL process for role changes and crash recovery tests."""
from pathlib import Path
import os
import secrets
import socket
import subprocess
import tempfile
import time


class ManagedMysql:
    def __init__(self, binary, log):
        self.binary = binary.resolve(strict=True)
        self.log = log.resolve()
        self.process = None
        self.temp = None

    def __enter__(self):
        self.temp = tempfile.TemporaryDirectory(prefix="kyte-coordinator-mysql-")
        try:
            directory = Path(self.temp.name)
            base = self.binary.parent.parent
            self.data = directory / "data"
            self.data.mkdir()
            self.common = [self.binary,"--no-defaults",f"--basedir={base}",f"--datadir={self.data}",
                           f"--log-error={self.log}","--secure-file-priv=NULL"]
            if messages := next((base/"share").glob("mysql*/english/errmsg.sys"), None):
                self.common.append(f"--lc-messages-dir={messages.parents[1]}")
            if (base/"lib/mysql/plugin").is_dir():
                self.common.append(f"--plugin-dir={base/'lib/mysql/plugin'}")
            # MySQL requires an explicit daemon user when a local CI container runs as root.
            if os.geteuid() == 0:
                self.common.append("--user=root")
            subprocess.run([*self.common,"--initialize-insecure"],check=True,timeout=60)
            with socket.socket() as reserve:
                reserve.bind(("127.0.0.1",0))
                port = reserve.getsockname()[1]
            self.command = [*self.common,"--bind-address=127.0.0.1",f"--port={port}","--mysqlx=OFF","--skip-name-resolve",
                            "--transaction-isolation=READ-UNCOMMITTED",
                            f"--socket={directory/'mysql.sock'}",f"--pid-file={directory/'mysql.pid'}"]
            user = "coordinator_chaos"
            secret = secrets.token_hex(24)
            self.env = dict(os.environ,KYTE_TEST_MYSQL_HOST="127.0.0.1",KYTE_TEST_MYSQL_PORT=str(port),
                            KYTE_TEST_MYSQL_USER=user,KYTE_TEST_MYSQL_PASSWORD=secret)
            self.env.pop("KYTE_TEST_MYSQL_TLS_CA",None)
            self.ping = ["mysql","--no-defaults","--protocol=TCP","-h127.0.0.1",f"-P{port}",f"-u{user}","-e","SELECT 1"]
            setup = directory / "initialize.sql"
            setup.write_text(f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{secret}';\n"
                             f"CREATE USER '{user}'@'127.0.0.1' IDENTIFIED BY '{secret}';\n"
                             f"GRANT ALL PRIVILEGES ON *.* TO '{user}'@'127.0.0.1';\n")
            self.start([f"--init-file={setup}"])
            setup.unlink()
            return self
        except BaseException:
            self.__exit__(None,None,None)
            raise

    def start(self, extra=()):
        self.process = subprocess.Popen([*self.command,*extra],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        end = time.monotonic()+30
        while self.process.poll() is None and time.monotonic()<end:
            if subprocess.run(self.ping,env=dict(self.env,MYSQL_PWD=self.env["KYTE_TEST_MYSQL_PASSWORD"]),
                              stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=3).returncode==0:
                return
            time.sleep(0.1)
        raise RuntimeError(f"private mysqld failed to become ready; see {self.log}")

    def crash(self):
        assert self.process.poll() is None
        self.process.kill()
        assert self.process.wait(timeout=10) == -9
        self.process = None

    def __exit__(self, *args):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.crash()
        self.temp.cleanup()
