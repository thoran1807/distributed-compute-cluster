"""What a job can and cannot do to the machine it runs on."""

import os
import re
import shutil
import tempfile
import time
import unittest

from harness import ROOT, ClusterTest


class Isolation(ClusterTest):
    def setUp(self):
        super().setUp()
        self.client = self.start_client()

    def run_job(self, command, state="COMPLETED", **options):
        job = self.client.submit(command, **options)
        status = self.client.wait_state(job, state)
        return job, status, self.client.command(f"logs {job}")

    def test_the_memory_limit_covers_child_processes(self):
        self.start_worker()
        _, status, _ = self.run_job("./testjob forkleak", "FAILED")
        self.assertIn("Memory limit exceeded", status)

    def test_memory_shared_by_forked_processes_is_counted_once(self):
        self.start_worker()
        self.run_job("./testjob forkshare", ram=128)

    def test_no_process_outlives_its_job(self):
        self.start_worker()
        shared = tempfile.mkdtemp(dir=self.tmp)
        os.chmod(shared, 0o777)
        marker = os.path.join(shared, "survived")
        self.run_job(f"./testjob orphan {marker}")
        time.sleep(3)
        self.assertFalse(os.path.exists(marker))

    def test_a_checkpoint_symlink_is_not_followed(self):
        self.start_worker()
        secret = os.path.join(self.tmp, "secret")
        with open(secret, "w") as f:
            f.write("not for the cluster")
        job, _, _ = self.run_job(f"./testjob linkstate {secret}")
        self.assertNotIn(f"Job {job}: checkpoint", self.scheduler.output)

    def test_the_workers_environment_is_not_inherited(self):
        self.start_worker(env={"DCC_TEST_SECRET": "hunter2"})
        _, _, logs = self.run_job("./testjob env DCC_TEST_SECRET")
        self.assertIn("DCC_TEST_SECRET=(unset)", logs)

    def test_the_job_directory_is_removed_afterwards(self):
        worker = self.start_worker()
        _, _, logs = self.run_job("./testjob pwd")
        directory = re.search(r"cwd=(\S+)", logs).group(1)
        self.assertFalse(os.path.exists(directory))
        worker.send("drain")
        self.assertEqual(worker.proc.wait(timeout=10), 0)
        self.assertFalse(os.path.exists(os.path.dirname(os.path.dirname(directory))))

    def test_a_program_only_the_client_has_is_uploaded(self):
        self.start_worker()
        home = tempfile.mkdtemp(dir=self.tmp)
        shutil.copy(os.path.join(ROOT, "tests", "jobs", "testjob"), os.path.join(home, "mine"))
        self.client = self.start_client("bob", cwd=home)
        _, _, logs = self.run_job("./mine hello")
        self.assertIn("hello from the cluster", logs)


@unittest.skipUnless(os.geteuid() == 0, "privilege dropping needs a root worker")
class RootWorker(ClusterTest):
    def setUp(self):
        super().setUp()
        self.client = self.start_client()
        self.start_worker()

    def logs_of(self, command):
        job = self.client.submit(command)
        self.client.wait_state(job, "COMPLETED")
        return self.client.command(f"logs {job}")

    def test_jobs_do_not_run_as_root(self):
        self.assertRegex(self.logs_of("./testjob whoami"), r"uid=[1-9]\d*")

    def test_jobs_cannot_write_outside_their_directory(self):
        target = os.path.join(self.tmp, "forbidden")
        self.assertIn("write denied", self.logs_of(f"./testjob write {target}"))
        self.assertFalse(os.path.exists(target))


if __name__ == "__main__":
    unittest.main()
