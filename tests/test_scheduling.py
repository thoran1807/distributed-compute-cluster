import time
import unittest

from harness import ClusterTest


class Priority(ClusterTest):
    def setUp(self):
        super().setUp()
        self.start_worker(cores=1)
        self.client = self.start_client()

    def test_higher_priority_starts_first(self):
        blocker = self.client.submit("./testjob sleep 1")
        low = self.client.submit("./testjob", prio=3)
        high = self.client.submit("./testjob", prio=1)
        self.client.wait_state(low, "COMPLETED")
        self.client.wait_state(blocker, "COMPLETED")
        log = self.scheduler.output
        self.assertLess(log.index(f"Job {high} QUEUED -> RUNNING"),
                        log.index(f"Job {low} QUEUED -> RUNNING"))

    def test_preempts_a_preemptible_job_and_runs_it_later(self):
        victim = self.client.submit("./testjob sleep 3", prio=3, extra="-preemptible")
        self.client.wait_state(victim, "RUNNING")
        urgent = self.client.submit("./testjob", prio=1)
        self.client.wait_state(urgent, "COMPLETED")
        self.client.wait_state(victim, "COMPLETED")
        self.assertIn(f"Job {urgent} preempted Job {victim}", self.scheduler.output)


class Fifo(ClusterTest):
    algorithm = "FIFO"

    def test_a_blocked_job_holds_back_the_queue(self):
        self.start_worker(cores=2)
        client = self.start_client()
        client.submit("./testjob sleep 30")
        big = client.submit("./testjob", cores=2)
        small = client.submit("./testjob")
        time.sleep(2)
        client.wait_state(big, "QUEUED")
        client.wait_state(small, "QUEUED")


class FairShare(ClusterTest):
    algorithm = "FIFO"

    def test_another_user_jumps_ahead_of_one_over_quota(self):
        self.start_worker(cores=4)
        heavy = self.start_client("heavy")
        light = self.start_client("light")
        heavy.submit("./testjob sleep 30", cores=3)
        queued = heavy.submit("./testjob", cores=2)
        quick = light.submit("./testjob")
        light.wait_state(quick, "COMPLETED")
        heavy.wait_state(queued, "QUEUED")
        self.assertIn("quota exceeded", self.scheduler.output)


class Cron(ClusterTest):
    def test_injects_runs_until_cancelled(self):
        self.start_worker()
        client = self.start_client()
        template = client.submit("./testjob", extra="-every 1")
        client.expect(rf"Cron {template} injected Job \d+ \(run #2\)")
        self.assertIn("testjob", client.command("crons"))
        self.assertIn("cancelled successfully", client.command(f"cancel-cron {template}"))
        self.assertIn("already cancelled", client.command(f"cancel-cron {template}"))


class QueueLimit(ClusterTest):
    def test_rejects_submissions_past_1024_waiting_jobs(self):
        client = self.start_client()
        for _ in range(1024):
            client.submit("true")
        text = client.command("submit true -cores 1 -ram 64 -time 5 -prio 2")
        self.assertIn("queue is full", text)


if __name__ == "__main__":
    unittest.main()
