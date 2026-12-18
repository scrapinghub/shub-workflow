import os
import time
from typing import Dict, List, Optional
from unittest import TestCase
from unittest.mock import patch

from shub_workflow.utils.contexts import script_args
from shub_workflow.utils.monitor import BaseMonitor


class Monitor(BaseMonitor):
    pass


def job(key: str, spider: str, close_reason: Optional[str]) -> Dict:
    jobdict = {"key": key, "spider": spider, "finished_time": (time.time() - 3600) * 1000}
    if close_reason is not None:
        jobdict["close_reason"] = close_reason
    return jobdict


JOBS = [
    job("999/1/1", "spider_a", "finished"),
    job("999/1/2", "spider_a", "finished"),
    job("999/1/3", "spider_a", "finished"),
    job("999/1/4", "spider_a", "memusage_exceeded"),
    job("999/2/1", "spider_b", "finished"),
    job("999/3/1", "py:deliver.py", "cancelled"),
    job("999/3/2", "py:deliver.py", "finished"),
]


@patch("shub_workflow.script.BaseScript.get_sc_project_settings", new=lambda _: {})
class JobOutcomesTest(TestCase):
    def setUp(self):
        os.environ["SH_APIKEY"] = "ffff"
        os.environ["PROJECT_ID"] = "999"

    def run_monitor(self, jobs: List[Dict], **attrs) -> Monitor:
        with script_args([]):
            monitor = Monitor()
        for attr, value in attrs.items():
            setattr(monitor, attr, value)
        with patch.object(monitor, "get_jobs", side_effect=lambda **kwargs: iter(jobs)):
            monitor.run()
        return monitor

    def test_default_threshold_alerts_on_any_abnormal_outcome(self):
        monitor = self.run_monitor(JOBS)
        self.assertEqual(
            monitor.messages,
            [
                "py:deliver.py: 1 of 2 finished jobs (50.0%) ended abnormally (cancelled: 1). Max allowed: 0.0%.",
                "spider_a: 1 of 4 finished jobs (25.0%) ended abnormally (memusage_exceeded: 1). Max allowed: 0.0%.",
            ],
        )
        stats = monitor.stats.get_stats()
        self.assertEqual(stats["job_outcomes/spider_a/total"], 4)
        self.assertEqual(stats["job_outcomes/spider_a/abnormal/memusage_exceeded"], 1)
        self.assertEqual(stats["job_outcomes/spider_a/abnormal_ratio"], 0.25)
        self.assertEqual(stats["job_outcomes/py:deliver.py/abnormal/cancelled"], 1)
        # only jobs with abnormal outcomes generate stats
        self.assertFalse([stat for stat in stats if stat.startswith("job_outcomes/spider_b")])

    def test_ratio_at_or_below_threshold_does_not_alert(self):
        monitor = self.run_monitor(JOBS, max_abnormal_outcome_ratio=0.5)
        self.assertEqual(monitor.messages, [])
        self.assertEqual(monitor.stats.get_value("job_outcomes/spider_a/abnormal_ratio"), 0.25)

    def test_none_disables_the_check(self):
        monitor = self.run_monitor(JOBS, max_abnormal_outcome_ratio=None)
        self.assertEqual(monitor.messages, [])

    def test_per_job_threshold_first_full_match_wins(self):
        monitor = self.run_monitor(
            JOBS,
            max_abnormal_outcome_ratio_per_job={r"py:.*": None, r"spider_.*": 0.1, r"spider_a": 0.9},
        )
        self.assertEqual(len(monitor.messages), 1)
        self.assertTrue(monitor.messages[0].startswith("spider_a: 1 of 4"))
        self.assertTrue(monitor.messages[0].endswith("Max allowed: 10.0%."))
        # a partial match does not apply
        monitor = self.run_monitor(JOBS, max_abnormal_outcome_ratio_per_job={r"spider": None})
        self.assertEqual(len(monitor.messages), 2)

    def test_normal_close_reasons(self):
        monitor = self.run_monitor(JOBS, normal_close_reasons=("finished", "cancelled"))
        self.assertEqual(len(monitor.messages), 1)
        self.assertTrue(monitor.messages[0].startswith("spider_a:"))

    def test_additional_project_jobs_are_named_with_their_project(self):
        monitor = self.run_monitor(
            [job("222/5/1", "py:deliver.py", "failed"), job("999/3/1", "py:deliver.py", "finished")]
        )
        self.assertEqual(
            monitor.messages,
            ["222/py:deliver.py: 1 of 1 finished jobs (100.0%) ended abnormally (failed: 1). Max allowed: 0.0%."],
        )

    def test_missing_close_reason_is_abnormal(self):
        monitor = self.run_monitor([job("999/1/1", "spider_a", None)])
        self.assertEqual(monitor.stats.get_value("job_outcomes/spider_a/abnormal/no close reason"), 1)
        self.assertEqual(len(monitor.messages), 1)
