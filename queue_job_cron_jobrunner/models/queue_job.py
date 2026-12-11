# Copyright 2022 Camptocamp SA (https://www.camptocamp.com).
# @author Iván Todorovich <ivan.todorovich@camptocamp.com>
# Copyright 2026 AITIC S.A.S (https://aitic.com.ar) - time budget, bounded
#   concurrency retries, retry patterns, channel-scoped runners, health check.
# License AGPL-3.0 or later (https://www.gnu.org/licenses/agpl).

import logging
import time
import traceback
from datetime import timedelta
from io import StringIO

from psycopg2 import OperationalError

from odoo import api, fields, models, tools
from odoo.service.model import PG_CONCURRENCY_ERRORS_TO_RETRY
from odoo.tools import SQL, config

from odoo.addons.queue_job.controllers.main import PG_RETRY
from odoo.addons.queue_job.exception import FailedJobError, RetryableJobError
from odoo.addons.queue_job.job import Job

_logger = logging.getLogger(__name__)

# Default wall-clock budget (seconds) of one runner execution. Kept well below
# the usual cron time limit (Odoo.sh: 900 s) because a cron worker runs every
# ready cron of the database in the same pass, under a single watchdog.
DEFAULT_TIME_BUDGET = 300
# Fraction of limit_time_real_cron a runner may use when that limit is known.
TIME_BUDGET_RATIO = 1 / 3
# Upper bound (seconds) of the backoff applied to concurrency errors.
MAX_CONCURRENCY_BACKOFF = 600

# Deadlines of the runner executions in progress, keyed by
# (dbname, cron_id, cron_end_time). ir.cron calls the runner up to
# MIN_RUNS_PER_JOB times per execution while it reports remaining work: every
# call of the same execution must share one deadline.
_RUN_DEADLINES = {}


class QueueJob(models.Model):
    _inherit = "queue.job"

    # ------------------------------------------------------------------
    # Channel scoping
    # ------------------------------------------------------------------
    @api.model
    def _runner_channel_scope(self):
        """Return ``(include, exclude)`` channel name lists for the runner
        cron executing this call (``cron_id`` in context).

        A runner cron with channels only takes jobs of those channels (and
        their sub-channels). A runner cron without channels takes every job
        not claimed by another active runner cron, so the default cron keeps
        working for everything else.
        """
        runners = (
            self.env["ir.cron"]
            .sudo()
            .with_context(active_test=True)
            .search([("queue_job_runner", "=", True)])
        )
        cron_id = self.env.context.get("cron_id")
        current = runners.filtered(lambda c: c.id == cron_id)
        if current and current._queue_job_channel_list():
            return current._queue_job_channel_list(), []
        claimed = []
        for cron in runners - current:
            claimed += cron._queue_job_channel_list()
        return [], claimed

    @api.model
    def _channel_condition(self, include, exclude):
        def match(names):
            return SQL(" OR ").join(
                SQL("channel = %s OR channel LIKE %s", name, f"{name}.%")
                for name in names
            )

        conditions = []
        if include:
            conditions.append(SQL("(%s)", match(include)))
        if exclude:
            conditions.append(SQL("NOT (%s)", match(exclude)))
        return SQL(" AND ").join(conditions) if conditions else SQL("TRUE")

    # ------------------------------------------------------------------
    # Acquisition
    # ------------------------------------------------------------------
    @api.model
    def _acquire_one_job(self, include=None, exclude=None):
        """Acquire the next job to be run.

        :param include: only take jobs of these channels (and sub-channels)
        :param exclude: never take jobs of these channels (and sub-channels)
        :returns: queue.job record (locked for update)
        """
        self.env.flush_all()
        self.env.cr.execute(
            SQL(
                """
                SELECT id
                FROM queue_job
                WHERE state = 'pending'
                AND (eta IS NULL OR eta <= (now() AT TIME ZONE 'UTC'))
                AND %s
                ORDER BY priority, date_created
                LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED
                """,
                self._channel_condition(include or [], exclude or []),
            )
        )
        row = self.env.cr.fetchone()
        return self.browse(row and row[0])

    @api.model
    def _count_ready_jobs(self, include=None, exclude=None):
        self.env.cr.execute(
            SQL(
                """
                SELECT count(*)
                FROM queue_job
                WHERE state = 'pending'
                AND (eta IS NULL OR eta <= (now() AT TIME ZONE 'UTC'))
                AND %s
                """,
                self._channel_condition(include or [], exclude or []),
            )
        )
        return self.env.cr.fetchone()[0]

    # ------------------------------------------------------------------
    # Processing
    # ------------------------------------------------------------------
    @api.model
    def _concurrency_retry_seconds(self, retry):
        """Exponential backoff for PostgreSQL concurrency errors."""
        return min(PG_RETRY * 2 ** max(retry - 1, 0), MAX_CONCURRENCY_BACKOFF)

    def _process(self, commit=False):
        """Process the job"""
        self.ensure_one()
        job = Job._load_from_db_record(self)
        # Set it as started
        job.set_started()
        job.store()
        _logger.debug("%s started", job.uuid)
        # TODO: Commit the state change so that the state can be read from the UI
        #       while the job is processing. However, doing this will release the
        #       lock on the db, so we need to find another way.
        # if commit:
        #     self.env.flush_all()
        #     self.env.cr.commit()

        # Actual processing
        try:
            try:
                with self.env.cr.savepoint():
                    job.perform()
                    job.set_done()
                    job.store()
            except OperationalError as err:
                # Automatically retry the typical transaction serialization
                # errors, but never forever: a deterministic conflict (the
                # job itself writing a row it also updated from another
                # cursor) would otherwise be retried for ever and keep the
                # whole queue busy.
                if err.pgcode not in PG_CONCURRENCY_ERRORS_TO_RETRY:
                    raise
                message = tools.ustr(err.pgerror, errors="replace")
                if job.max_retries and job.retry >= job.max_retries:
                    raise FailedJobError(
                        f"Max. retries ({job.max_retries}) reached on a "
                        f"concurrency error: {message}"
                    ) from err
                job.postpone(
                    result=message,
                    seconds=self._concurrency_retry_seconds(job.retry),
                )
                job.set_pending(reset_retry=False)
                job.store()
                _logger.debug("%s OperationalError, postponed", job)

        except RetryableJobError as err:
            # Delay the job later and requeue it, honouring the delay asked by
            # the job (``seconds``) or else the retry pattern of its function.
            job.postpone(result=str(err), seconds=err.seconds)
            job.set_pending(reset_retry=False)
            job.store()
            _logger.debug("%s postponed", job)

        except (FailedJobError, Exception):
            with StringIO() as buff:
                traceback.print_exc(file=buff)
                _logger.error(buff.getvalue())
                job.set_failed(exc_info=buff.getvalue())
                job.store()

        if commit:  # pragma: no cover
            self.env.flush_all()
            self.env.cr.commit()  # pylint: disable=invalid-commit

        _logger.debug("%s enqueue depends started", job)
        job.enqueue_waiting()
        _logger.debug("%s enqueue depends done", job)

    # ------------------------------------------------------------------
    # Runner
    # ------------------------------------------------------------------
    @api.model
    def _job_runner_time_budget(self):
        """Seconds one runner execution may spend processing jobs."""
        param = self.env["ir.config_parameter"].sudo().get_param(
            "queue_job_cron_jobrunner.time_budget"
        )
        if param:
            try:
                return max(int(param), 1)
            except ValueError:
                _logger.warning("Invalid queue_job_cron_jobrunner.time_budget: %s", param)
        limit = config.get("limit_time_real_cron") or 0
        if limit < 0:
            limit = config.get("limit_time_real") or 0
        if limit > 0:
            return max(min(DEFAULT_TIME_BUDGET, int(limit * TIME_BUDGET_RATIO)), 1)
        return DEFAULT_TIME_BUDGET

    @api.model
    def _job_runner_deadline(self):
        """Monotonic deadline shared by every call of the current runner
        execution."""
        ctx = self.env.context
        now = time.monotonic()
        if "cron_end_time" not in ctx:
            return now + self._job_runner_time_budget()
        key = (self.env.cr.dbname, ctx.get("cron_id"), ctx["cron_end_time"])
        for stale in [k for k, v in _RUN_DEADLINES.items() if v < now - 3600]:
            _RUN_DEADLINES.pop(stale, None)
        if key not in _RUN_DEADLINES:
            _RUN_DEADLINES[key] = now + self._job_runner_time_budget()
        return _RUN_DEADLINES[key]

    @api.model
    def _job_runner(self, commit=True):
        """Short-lived job runner, triggered by async crons.

        Processes ready jobs of its channels until the queue is empty or its
        time budget is spent. In the latter case it reports the remaining
        work through the ir.cron progress API, so Odoo reschedules it as soon
        as possible instead of the worker being killed by the cron time limit
        (which would roll back the job in progress and count as a failure).
        """
        include, exclude = self._runner_channel_scope()
        deadline = self._job_runner_deadline()
        while time.monotonic() < deadline:
            job = self._acquire_one_job(include, exclude)
            if not job:
                break
            job._process(commit=commit)
            if commit:
                self.env["ir.cron"]._commit_progress(
                    1, remaining=self._count_ready_jobs(include, exclude)
                )
        else:
            remaining = self._count_ready_jobs(include, exclude)
            if remaining:
                _logger.info(
                    "Queue job runner: time budget spent, %s ready job(s) left "
                    "for the next execution",
                    remaining,
                )
                if commit:
                    self.env["ir.cron"]._commit_progress(0, remaining=remaining)

    @api.model
    def _cron_trigger(self, at=None):
        """Trigger the cron job runners

        Odoo will prevent concurrent cron jobs from running.
        So, to support parallel execution, we'd need to have (at least) the
        same number of ir.crons records as cron workers.

        All crons should be triggered at the same time.
        """
        crons = self.env["ir.cron"].sudo().search([("queue_job_runner", "=", True)])
        for cron in crons:
            cron._trigger(at=at)

    def _ensure_cron_trigger(self):
        """Create cron triggers for these jobs"""
        records = self.filtered(lambda r: r.state == "pending")
        if not records:
            return
        # Trigger immediate runs
        immediate = any(not rec.eta for rec in records)
        if immediate:
            self._cron_trigger()
        # Trigger delayed eta runs
        delayed_etas = {rec.eta for rec in records if rec.eta}
        if delayed_etas:
            self._cron_trigger(at=list(delayed_etas))

    @api.model_create_multi
    def create(self, vals_list):
        # When jobs are created, also create the cron trigger
        records = super().create(vals_list)
        records._ensure_cron_trigger()
        return records

    def write(self, vals):
        # When a job state or eta changes, make sure a cron trigger is created
        res = super().write(vals)
        if "state" in vals or "eta" in vals:
            self._ensure_cron_trigger()
        return res

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------
    @api.model
    def _cron_check_runner_health(self):
        """Warn the administrators before the queue silently stops.

        Odoo deactivates a cron after MIN_FAILURE_COUNT_BEFORE_DEACTIVATION
        consecutive failures spread over MIN_DELTA_BEFORE_DEACTIVATION, which
        for a runner cron means no background job runs any more. Alert when a
        runner keeps failing, or when a ready job has been waiting too long.
        Each problem is notified at most once per ``alert_interval_hours``.
        """
        icp = self.env["ir.config_parameter"].sudo()
        max_failures = int(icp.get_param("queue_job_cron_jobrunner.alert_failure_count", 3))
        max_wait = int(icp.get_param("queue_job_cron_jobrunner.alert_wait_minutes", 60))
        interval = int(icp.get_param("queue_job_cron_jobrunner.alert_interval_hours", 6))
        now = fields.Datetime.now()
        problems = []

        runners = self.env["ir.cron"].sudo().with_context(active_test=False).search(
            [("queue_job_runner", "=", True)]
        )
        for cron in runners:
            if not cron.active:
                problems.append(
                    self.env._(
                        "Queue runner cron '%(name)s' (id %(id)s) is inactive: its "
                        "background jobs are not processed.",
                        name=cron.name,
                        id=cron.id,
                    )
                )
            elif cron.failure_count >= max_failures:
                problems.append(
                    self.env._(
                        "Queue runner cron '%(name)s' (id %(id)s) failed %(count)s "
                        "times in a row since %(since)s. Odoo deactivates it if it "
                        "keeps failing for 7 days.",
                        name=cron.name,
                        id=cron.id,
                        count=cron.failure_count,
                        since=cron.first_failure_date,
                    )
                )

        limit = now - timedelta(minutes=max_wait)
        self.env.cr.execute(
            """
            SELECT channel, count(*), min(coalesce(eta, date_created))
            FROM queue_job
            WHERE state = 'pending'
            AND coalesce(eta, date_created) <= %s
            GROUP BY channel
            """,
            (limit,),
        )
        for channel, count, oldest in self.env.cr.fetchall():
            problems.append(
                self.env._(
                    "Channel %(channel)s: %(count)s ready job(s) waiting since %(oldest)s.",
                    channel=channel,
                    count=count,
                    oldest=oldest,
                )
            )

        if not problems:
            icp.set_param("queue_job_cron_jobrunner.last_alert", "")
            return
        signature = " | ".join(sorted(problems))
        last = icp.get_param("queue_job_cron_jobrunner.last_alert") or ""
        last_sig, _sep, last_at = last.partition("@@")
        if last_sig == signature and last_at:
            if fields.Datetime.to_datetime(last_at) > now - timedelta(hours=interval):
                return
        message = self.env._("Background job queue:") + "\n- " + "\n- ".join(problems)
        self.env["ir.cron"]._notify_admin(message)
        icp.set_param(
            "queue_job_cron_jobrunner.last_alert",
            f"{signature}@@{fields.Datetime.to_string(now)}",
        )
