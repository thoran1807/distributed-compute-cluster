import os
import re
import unittest

from harness import ClusterTest


class FaultTolerance(ClusterTest):
    def setUp(self):
        super().setUp()
        self.client = self.start_client()

    def worker_running(self, job, workers):
        text = self.client.wait_state(job, "RUNNING")
        chosen = int(re.search(r"Assigned to: Worker (\d+)", text).group(1))
        return next(w for w in workers if w.id == chosen)

    def test_a_job_resumes_from_its_checkpoint_when_its_worker_dies(self):
        workers = [self.start_worker(), self.start_worker()]
        job = self.client.submit("./testjob count 12", time_limit=60)
        victim = self.worker_running(job, workers)
        self.scheduler.expect(rf"Job {job}: checkpoint #3")
        victim.stop()
        self.client.wait_state(job, "COMPLETED", timeout=40)
        self.assertIn("resumed at", self.client.command(f"logs {job}"))

    def test_migrate_moves_a_job_and_keeps_its_progress(self):
        workers = [self.start_worker(), self.start_worker()]
        job = self.client.submit("./testjob count 15", time_limit=60)
        source = self.worker_running(job, workers)
        self.scheduler.expect(rf"Job {job}: checkpoint #2")
        self.assertIn("Migrating", self.client.command(f"migrate {job}"))
        self.client.expect(r"moved back to QUEUED")
        target = int(self.client.expect(r"RUNNING on Worker (\d+)").group(1))
        self.assertNotEqual(target, source.id)
        self.client.wait_state(job, "COMPLETED", timeout=40)
        self.assertIn("resumed at", self.client.command(f"logs {job}"))

    def test_gives_up_after_three_lost_attempts(self):
        job = self.client.submit("./testjob sleep 60", time_limit=90)
        for _ in range(3):
            worker = self.start_worker()
            self.client.wait_state(job, "RUNNING")
            worker.stop()
        self.client.wait_state(job, "FAILED_PERMANENT")

    def test_drain_finishes_running_jobs_then_exits(self):
        worker = self.start_worker()
        job = self.client.submit("./testjob sleep 2")
        self.client.wait_state(job, "RUNNING")
        worker.send("drain")
        worker.expect(r"Drain complete")
        self.client.wait_state(job, "COMPLETED")
        self.assertEqual(worker.proc.wait(timeout=10), 0)

    def test_everyone_reconnects_after_a_scheduler_restart(self):
        worker = self.start_worker()
        self.scheduler.stop()
        self.scheduler = self.start_scheduler()
        self.client.expect(r"Reconnected and logged in as alice")
        worker.expect(r"Registered successfully")
        job = self.client.submit("./testjob")
        self.client.wait_state(job, "COMPLETED")


class BinaryCache(ClusterTest):
    def setUp(self):
        super().setUp()
        self.client = self.start_client()

    def run_job(self, command="./testjob"):
        job = self.client.submit(command)
        self.client.wait_state(job, "COMPLETED")
        return job

    def test_sends_a_program_once(self):
        self.start_worker()
        self.run_job()
        second = self.run_job()
        self.assertRegex(self.scheduler.output, rf"Job {second}: .* already cached")

    def test_resends_a_program_that_vanished_from_the_cache(self):
        worker = self.start_worker()
        self.run_job()
        cache = os.path.join(worker.home, "cache")
        for name in os.listdir(cache):
            os.remove(os.path.join(cache, name))
        self.run_job()
        self.assertIn("cache miss", self.scheduler.output)

    def test_evicts_the_least_recently_used_program(self):
        self.start_worker(env={"DCC_CACHE_SIZE_MB": "2"})
        with open(os.path.join(self.tmp, "testjob"), "rb") as f:
            program = f.read()
        for name in "abc":
            path = os.path.join(self.tmp, name)
            with open(path, "wb") as f:
                f.write(program + name.encode() * 700_000)
            os.chmod(path, 0o755)
        for name in "abac":
            self.run_job(f"./{name} hello")
        again_a = self.run_job("./a hello")
        again_b = self.run_job("./b hello")
        self.assertRegex(self.scheduler.output, rf"Job {again_a}: .* already cached")
        self.assertRegex(self.scheduler.output, rf"Job {again_b}: sent ")


if __name__ == "__main__":
    unittest.main()
