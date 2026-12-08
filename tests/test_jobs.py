import unittest

from harness import ClusterTest


class JobLifecycle(ClusterTest):
    def setUp(self):
        super().setUp()
        self.worker = self.start_worker()
        self.client = self.start_client()

    def test_runs_a_program_and_keeps_its_output(self):
        job = self.client.submit("./testjob")
        self.client.wait_state(job, "COMPLETED")
        self.assertIn("hello from the cluster", self.client.command(f"logs {job}"))

    def test_runs_a_command_from_path_with_arguments(self):
        job = self.client.submit("echo one two")
        self.client.wait_state(job, "COMPLETED")
        self.assertIn("one two", self.client.command(f"logs {job}"))

    def test_explains_why_a_job_failed(self):
        cases = [
            ("./testjob exit 3", "Exited with code 3"),
            ("./testjob segv", "SIGSEGV"),
            ("./does-not-exist", "code 127"),
        ]
        for command, reason in cases:
            with self.subTest(command=command):
                job = self.client.submit(command)
                self.assertIn(reason, self.client.wait_state(job, "FAILED"))

    def test_enforces_the_time_limit(self):
        job = self.client.submit("./testjob sleep 30", time_limit=1)
        self.assertIn("Wall-clock timeout", self.client.wait_state(job, "FAILED"))

    def test_enforces_the_memory_limit(self):
        job = self.client.submit("./testjob leak", ram=40)
        self.assertIn("Memory limit exceeded", self.client.wait_state(job, "FAILED"))

    def test_follows_output_until_the_job_ends(self):
        job = self.client.submit("./testjob sleep 2")
        text = self.client.command(f"logs {job} -f", r"-- Job \d+ finished --")
        self.assertLess(text.index("sleeping"), text.index("awake"))

    def test_cancels_running_and_queued_jobs(self):
        running = self.client.submit("./testjob sleep 30", cores=2)
        queued = self.client.submit("./testjob", cores=2)
        self.client.wait_state(running, "RUNNING")
        self.client.command(f"cancel {queued}")
        self.client.command(f"cancel {running}")
        self.client.wait_state(queued, "CANCELLED")
        self.client.wait_state(running, "CANCELLED")
        self.assertRegex(self.client.command("nodes"), r"2 / 2")

    def test_reports_live_telemetry(self):
        job = self.client.submit("./testjob sleep 30")
        text = self.client.wait_state(job, "RUNNING")
        self.assertIn("Current RAM:", text)
        self.assertIn("CPU Time:", text)


class Dependencies(ClusterTest):
    def setUp(self):
        super().setUp()
        self.start_worker()
        self.client = self.start_client()

    def test_waits_for_its_parent(self):
        parent = self.client.submit("./testjob sleep 1")
        child = self.client.submit("./testjob", extra=f"-depends-on {parent}")
        self.client.wait_state(child, "WAITING")
        self.client.wait_state(child, "COMPLETED")

    def test_cancels_the_chain_when_a_parent_fails(self):
        parent = self.client.submit("./testjob sleep 30", time_limit=1)
        child = self.client.submit("./testjob", extra=f"-depends-on {parent}")
        grandchild = self.client.submit("./testjob", extra=f"-depends-on {child}")
        self.client.wait_state(child, "CANCELLED")
        self.client.wait_state(grandchild, "CANCELLED")

    def test_depends_on_a_whole_group(self):
        self.client.submit("./testjob", extra="-group 7")
        self.client.submit("./testjob sleep 1", extra="-group 7")
        child = self.client.submit("./testjob", extra="-depends-on g7")
        self.client.wait_state(child, "COMPLETED")

    def test_rejects_unknown_dependencies(self):
        text = self.client.command(
            "submit ./testjob -cores 1 -ram 64 -time 5 -prio 2 -depends-on 99")
        self.assertIn("does not exist", text)


if __name__ == "__main__":
    unittest.main()
