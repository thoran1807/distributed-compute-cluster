"""Runs a real scheduler, real workers and real clients, and watches their output."""

import os
import re
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TIMEOUT = float(os.environ.get("DCC_TEST_TIMEOUT", "20"))
# printed by a sanitized build when it finds a bug, whether or not a test noticed
SANITIZER_REPORT = re.compile(r"(AddressSanitizer|LeakSanitizer|ThreadSanitizer|runtime error):")


def free_port(kind=socket.SOCK_STREAM):
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Process:
    """A child process whose output can be waited on."""

    def __init__(self, args, cwd, env=None):
        self.proc = subprocess.Popen(
            args, cwd=cwd, env={**os.environ, **(env or {})}, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.output = ""
        self.cursor = 0
        self.changed = threading.Condition()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        while True:
            chunk = os.read(self.proc.stdout.fileno(), 4096)
            with self.changed:
                if chunk:
                    self.output += chunk.decode(errors="replace")
                self.changed.notify_all()
            if not chunk:
                return

    def expect(self, pattern, timeout=TIMEOUT):
        """Wait for pattern after the previous match, and return the match."""
        regex = re.compile(pattern)
        deadline = time.monotonic() + timeout
        with self.changed:
            while True:
                match = regex.search(self.output, self.cursor)
                if match:
                    self.cursor = match.end()
                    return match
                left = deadline - time.monotonic()
                if left <= 0 or not self.reader.is_alive():
                    raise AssertionError(
                        f"did not see {pattern!r} in:\n{self.output[-3000:]}")
                self.changed.wait(min(left, 0.2))

    def send(self, line):
        self.proc.stdin.write((line + "\n").encode())
        self.proc.stdin.flush()

    def interrupt(self):
        self.proc.send_signal(signal.SIGINT)

    def stop(self, sig=signal.SIGKILL):
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.reader.join(timeout=5)
        self.proc.stdin.close()
        self.proc.stdout.close()
        # a killed worker cannot remove its own job directory
        for path in re.findall(r"Job directory: (/tmp/dcc-worker-\w+)", self.output):
            shutil.rmtree(path, ignore_errors=True)
        report = SANITIZER_REPORT.search(self.output)
        if report:
            raise AssertionError("sanitizer report: " + self.output[report.start():][:4000])


class Client(Process):
    def command(self, line, pattern=r"client> "):
        """Send a command and return the text printed up to pattern."""
        self.cursor = len(self.output)
        start = self.cursor
        self.send(line)
        self.expect(pattern)
        return self.output[start:self.cursor]

    def submit(self, command, cores=1, ram=64, time_limit=30, prio=2, extra=""):
        text = self.command(
            f"submit {command} -cores {cores} -ram {ram} -time {time_limit} "
            f"-prio {prio} {extra}", r"ID assigned: \d+|Error[^\n]*")
        match = re.search(r"ID assigned: (\d+)", text)
        if not match:
            raise AssertionError(f"submit failed: {text}")
        return int(match.group(1))

    def wait_state(self, job, state, timeout=TIMEOUT):
        deadline = time.monotonic() + timeout
        while True:
            text = self.command(f"status {job}", rf"\[Job {job}\] Assigned to: [^\n]*\n(?:.*\n)*?client> ")
            if re.search(rf"Status: {state}\b", text):
                return text
            if time.monotonic() > deadline:
                raise AssertionError(f"job {job} never reached {state}:\n{text}")
            time.sleep(0.2)


class ClusterTest(unittest.TestCase):
    algorithm = "PRIORITY"

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="dcc-test-")
        os.chmod(self.tmp, 0o755)
        self.processes = []
        shutil.copy(os.path.join(ROOT, "tests", "jobs", "testjob"), self.tmp)
        self.port = free_port()
        self.discovery = free_port(socket.SOCK_DGRAM)
        self.scheduler = self.start_scheduler()

    def tearDown(self):
        # workers first, so that they kill their jobs while still connected
        for p in reversed(self.processes):
            p.stop(signal.SIGTERM if p is self.scheduler else signal.SIGKILL)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _spawn(self, cls, args, cwd=None, env=None):
        process = cls(args, cwd or self.tmp, env)
        self.processes.append(process)
        return process

    def start_scheduler(self):
        scheduler = self._spawn(Process, [
            os.path.join(ROOT, "scheduler"), str(self.port), self.algorithm,
            "-discovery-port", str(self.discovery)])
        scheduler.expect(r"Listening for incoming connections")
        return scheduler

    def start_worker(self, cores=2, ram=512, gpu=0, env=None):
        home = tempfile.mkdtemp(prefix="worker-", dir=self.tmp)
        os.chmod(home, 0o755)
        worker = self._spawn(Process, [
            os.path.join(ROOT, "worker"), "-cores", str(cores), "-ram", str(ram),
            "-gpu", str(gpu), "-discovery-port", str(self.discovery)], cwd=home, env=env)
        worker.home = home
        worker.id = int(worker.expect(r"Registered successfully\. ID: (\d+)").group(1))
        return worker

    def start_client(self, user="alice", cwd=None):
        client = self._spawn(Client, [
            os.path.join(ROOT, "client"), "-user", user,
            "-discovery-port", str(self.discovery)], cwd=cwd)
        client.expect(rf"Logged in as {user}\.[\s\S]*client> ")
        return client
