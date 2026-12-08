"""Hostile and malformed network input, spoken directly over sockets."""

import os
import socket
import struct
import tempfile
import unittest

from harness import ROOT, TIMEOUT, ClusterTest, Process, free_port

MAGIC = 0x44434331
HEADER = struct.Struct(">IHHI")

LOGIN, LOGIN_RESP, SUBMIT, SUBMIT_RESP = 200, 201, 202, 203
REGISTER, REGISTER_RESP, HEARTBEAT, DISPATCH = 300, 301, 302, 303
OUTPUT, FINISHED, CACHE_MISS = 304, 305, 311
OK, INVALID, ERROR = 0, 3, 4
COMPLETED, FAILED = 3, 4


def text(value, size):
    return value.encode().ljust(size, b"\0")


class Peer:
    """One side of a protocol connection."""

    def __init__(self, sock):
        self.sock = sock
        self.sock.settimeout(TIMEOUT)

    def send(self, kind, payload=b"", status=OK):
        self.sock.sendall(HEADER.pack(MAGIC, kind, status, len(payload)) + payload)

    def _exactly(self, size):
        data = b""
        while len(data) < size:
            chunk = self.sock.recv(size - len(data))
            if not chunk:
                raise ConnectionError("closed")
            data += chunk
        return data

    def receive(self):
        """The next message that is not a heartbeat, as (type, status, payload)."""
        while True:
            magic, kind, status, size = HEADER.unpack(self._exactly(HEADER.size))
            assert magic == MAGIC
            payload = self._exactly(size)
            if kind != HEARTBEAT:
                return kind, status, payload

    def closed_by_peer(self):
        try:
            while self.sock.recv(4096):
                pass
            return True
        except ConnectionError:
            return True
        except socket.timeout:
            return False


def submission(cores=1, dependencies=0, program_size=0):
    return (text("true", 512)
            + struct.pack(">8I", cores, 64, 30, 2, 0, 0, 0, dependencies)
            + bytes(4 * 64) + b"\0" + struct.pack(">I", program_size))


class SchedulerInput(ClusterTest):
    def connect(self):
        peer = Peer(socket.create_connection(("127.0.0.1", self.port)))
        self.addCleanup(peer.sock.close)
        return peer

    def assert_still_serving(self):
        client = self.start_client()
        self.assertIn("Cluster Status", client.command("nodes"))

    def test_drops_peers_that_do_not_speak_the_protocol(self):
        for junk in (b"GET / HTTP/1.1\r\nHost: x\r\n\r\n",
                     HEADER.pack(MAGIC, LOGIN, OK, 0xFFFFFFFF),
                     HEADER.pack(MAGIC, LOGIN, OK, 128 * 1024)):
            peer = self.connect()
            peer.sock.sendall(junk)
            self.assertTrue(peer.closed_by_peer(), junk[:16])
        self.assert_still_serving()

    def test_drops_a_silent_peer(self):
        self.assertTrue(self.connect().closed_by_peer())

    def test_refuses_a_worker_whose_cache_list_is_truncated(self):
        peer = self.connect()
        peer.send(REGISTER, struct.pack(">4I", 4, 512, 0, 1000))
        kind, status, _ = peer.receive()
        self.assertEqual((kind, status), (REGISTER_RESP, ERROR))
        self.assert_still_serving()

    def test_rejects_invalid_submissions(self):
        peer = self.connect()
        peer.send(LOGIN, text("mallory", 32))
        self.assertEqual(peer.receive()[:2], (LOGIN_RESP, OK))
        for bad in (b"short", submission(cores=0), submission(dependencies=10_000),
                    submission(program_size=1_000_000)):
            peer.send(SUBMIT, bad)
            self.assertEqual(peer.receive()[:2], (SUBMIT_RESP, INVALID))
        self.assert_still_serving()

    def test_a_worker_cannot_report_on_another_workers_job(self):
        self.start_worker()
        client = self.start_client()
        job = client.submit("./testjob sleep 3")
        client.wait_state(job, "RUNNING")

        impostor = self.connect()
        impostor.send(REGISTER, struct.pack(">4I", 1, 64, 0, 0))
        self.assertEqual(impostor.receive()[:2], (REGISTER_RESP, OK))
        impostor.send(OUTPUT, struct.pack(">I", job) + b"forged output")
        impostor.send(FINISHED, struct.pack(">5I", job, FAILED, 1, 0, 0) + text("forged", 256))

        status = client.wait_state(job, "COMPLETED")
        self.assertNotIn("forged", status + client.command(f"logs {job}"))


class WorkerInput(unittest.TestCase):
    """A worker connected to a scheduler that sends it bad dispatches."""

    def setUp(self):
        home = tempfile.TemporaryDirectory(prefix="dcc-test-")
        self.addCleanup(home.cleanup)
        server = socket.create_server(("127.0.0.1", 0))
        server.settimeout(TIMEOUT)
        self.addCleanup(server.close)

        self.worker = Process([
            os.path.join(ROOT, "worker"), "127.0.0.1", str(server.getsockname()[1]),
            "-cores", "1", "-ram", "64",
            "-discovery-port", str(free_port(socket.SOCK_DGRAM))], home.name)
        self.addCleanup(self.worker.stop)

        self.peer = Peer(server.accept()[0])
        self.addCleanup(self.peer.sock.close)
        self.assertEqual(self.peer.receive()[0], REGISTER)
        self.peer.send(REGISTER_RESP, struct.pack(">I", 1001))

    def dispatch(self, job, command="true", digest="", program=b"", claimed=None):
        size = len(program) if claimed is None else claimed
        self.peer.send(DISPATCH, struct.pack(">6I", job, 64, 10, 0, 0, size)
                       + text(digest, 41) + text(command, 512) + program)

    def result(self):
        """Collect output until the job finishes."""
        output = b""
        while True:
            kind, _, payload = self.peer.receive()
            if kind == OUTPUT:
                output += payload[4:]
            elif kind == FINISHED:
                job, state = struct.unpack_from(">2I", payload)
                return job, state, payload[20:].rstrip(b"\0").decode(), output

    def test_refuses_a_hash_that_is_a_path(self):
        self.dispatch(1, digest="../../etc/passwd")
        self.assertIn("invalid program hash", self.result()[2])

    def test_refuses_a_program_that_does_not_match_its_hash(self):
        self.dispatch(1, digest="0" * 40, program=b"#!/bin/sh\necho tampered\n")
        _, state, diagnosis, output = self.result()
        self.assertEqual((state, output), (FAILED, b""))
        self.assertIn("corrupted", diagnosis)

    def test_reports_a_cache_miss(self):
        self.dispatch(1, digest="0" * 40)
        self.assertEqual(self.peer.receive()[0], CACHE_MISS)

    def test_survives_a_truncated_dispatch(self):
        self.dispatch(1, claimed=100)
        self.dispatch(2, command="echo still here")
        job, state, _, output = self.result()
        self.assertEqual((job, state, output), (2, COMPLETED, b"still here\n"))


if __name__ == "__main__":
    unittest.main()
