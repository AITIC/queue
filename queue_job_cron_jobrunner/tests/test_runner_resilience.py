# Copyright 2026 AITIC S.A.S (https://aitic.com.ar)
# License AGPL-3.0 or later (https://www.gnu.org/licenses/agpl).

import time
from datetime import timedelta
from unittest import mock

from freezegun import freeze_time
from psycopg2 import OperationalError

from odoo import fields
from odoo.tests.common import TransactionCase
from odoo.tools import mute_logger

from odoo.addons.queue_job.exception import RetryableJobError
from odoo.addons.queue_job.job import Job

LOGGER = "odoo.addons.queue_job_cron_jobrunner.models.queue_job"


class SerializationError(OperationalError):
    """psycopg2 errors expose pgcode/pgerror as read-only attributes; a
    subclass is the simplest way to fake one."""

    pgcode = "40001"
    pgerror = "ERROR:  could not serialize access due to concurrent update\n"


class TestRunnerResilience(TransactionCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.env = cls.env(context=dict(cls.env.context, tracking_disable=True))
        cls.QueueJob = cls.env["queue.job"]
        cls.Partner = cls.env["res.partner"]
        cls.default_cron = cls.env.ref("queue_job_cron_jobrunner.queue_job_cron")
        cls.env["ir.cron.trigger"].search([]).unlink()

    def _patch_perform(self, exception, consume_retry=True):
        """Make every job raise ``exception`` the way Job.perform does."""

        def perform(job):
            if consume_retry:
                job.retry += 1
            raise exception

        return mock.patch.object(Job, "perform", autospec=True, side_effect=perform)

    # ------------------------------------------------------------------
    # Concurrency errors are bounded
    # ------------------------------------------------------------------
    @mute_logger(LOGGER)
    def test_concurrency_error_fails_after_max_retries(self):
        """A deterministic serialization conflict ends as failed instead of
        being retried for ever (incident of the invoice batch runs 44/45)."""
        job = self.Partner.with_delay(max_retries=3).create({"name": "x"}).db_record()
        with self._patch_perform(SerializationError()):
            for attempt in range(1, 4):
                job.eta = False
                job._process()
                if attempt < 3:
                    self.assertEqual(job.state, "pending")
                    self.assertEqual(job.retry, attempt)
                    self.assertTrue(job.eta)
        self.assertEqual(job.state, "failed")
        self.assertIn("Max. retries (3) reached", job.exc_info)

    @mute_logger(LOGGER)
    def test_concurrency_error_backoff_grows(self):
        self.assertEqual(self.QueueJob._concurrency_retry_seconds(1), 5)
        self.assertEqual(self.QueueJob._concurrency_retry_seconds(2), 10)
        self.assertEqual(self.QueueJob._concurrency_retry_seconds(4), 40)
        self.assertEqual(self.QueueJob._concurrency_retry_seconds(30), 600)

    # ------------------------------------------------------------------
    # Retry delays asked by the job are honoured
    # ------------------------------------------------------------------
    @freeze_time("2026-11-10 12:00:00")
    @mute_logger(LOGGER)
    def test_retryable_error_honours_seconds(self):
        job = self.Partner.with_delay().create({"name": "x"}).db_record()
        with self._patch_perform(
            RetryableJobError("later", seconds=120, ignore_retry=True), consume_retry=False
        ):
            job._process()
        self.assertEqual(job.state, "pending")
        self.assertEqual(job.retry, 0, "ignore_retry must not consume retries")
        self.assertEqual(job.eta, fields.Datetime.now() + timedelta(seconds=120))

    # ------------------------------------------------------------------
    # Time budget
    # ------------------------------------------------------------------
    @mute_logger(LOGGER)
    def test_runner_stops_when_budget_spent(self):
        job = self.Partner.with_delay().create({"name": "budget"}).db_record()
        with mock.patch.object(
            type(self.QueueJob), "_job_runner_deadline", return_value=time.monotonic() - 1
        ):
            self.QueueJob._job_runner(commit=False)
        self.assertEqual(job.state, "pending", "No job starts after the deadline")
        self.QueueJob._job_runner(commit=False)
        self.assertEqual(job.state, "done")

    def test_time_budget_parameter(self):
        self.env["ir.config_parameter"].sudo().set_param(
            "queue_job_cron_jobrunner.time_budget", "42"
        )
        self.assertEqual(self.QueueJob._job_runner_time_budget(), 42)

    def test_deadline_shared_within_execution(self):
        model = self.QueueJob.with_context(cron_id=self.default_cron.id, cron_end_time=123.0)
        self.assertEqual(model._job_runner_deadline(), model._job_runner_deadline())

    # ------------------------------------------------------------------
    # Channel isolation
    # ------------------------------------------------------------------
    @mute_logger(LOGGER)
    def test_channel_scoped_runners(self):
        invoicing_cron = self.default_cron.copy(
            {"name": "Runner invoicing", "queue_job_channels": "root.invoicing"}
        )
        job_inv = (
            self.Partner.with_delay(channel="root.invoicing.batch")
            .create({"name": "inv"})
            .db_record()
        )
        job_other = self.Partner.with_delay().create({"name": "other"}).db_record()

        self.QueueJob.with_context(cron_id=self.default_cron.id)._job_runner(commit=False)
        self.assertEqual(job_other.state, "done")
        self.assertEqual(job_inv.state, "pending", "Claimed by the invoicing runner")

        self.QueueJob.with_context(cron_id=invoicing_cron.id)._job_runner(commit=False)
        self.assertEqual(job_inv.state, "done")

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------
    def test_health_check_alerts_once(self):
        self.default_cron.write(
            {"failure_count": 5, "first_failure_date": fields.Datetime.now()}
        )
        IrCron = type(self.env["ir.cron"])
        with mock.patch.object(IrCron, "_notify_admin") as notify:
            self.QueueJob._cron_check_runner_health()
            self.QueueJob._cron_check_runner_health()
        self.assertEqual(notify.call_count, 1, "Same problem notified only once")
        self.assertIn("failed 5 times", notify.call_args[0][0])

    def test_health_check_waiting_jobs(self):
        with freeze_time(fields.Datetime.now() - timedelta(hours=3)):
            self.Partner.with_delay().create({"name": "old"})
        IrCron = type(self.env["ir.cron"])
        with mock.patch.object(IrCron, "_notify_admin") as notify:
            self.QueueJob._cron_check_runner_health()
        self.assertEqual(notify.call_count, 1)
        self.assertIn("ready job(s) waiting", notify.call_args[0][0])
