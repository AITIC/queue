# Copyright 2022 Camptocamp SA (https://www.camptocamp.com).
# @author Iván Todorovich <ivan.todorovich@camptocamp.com>
# License AGPL-3.0 or later (https://www.gnu.org/licenses/agpl).

from odoo import fields, models


class IrCron(models.Model):
    _inherit = "ir.cron"

    queue_job_runner = fields.Boolean(
        help="If checked, the cron is considered to be a queue.job runner.",
    )
    queue_job_channels = fields.Char(
        string="Queue Job Channels",
        help="Comma-separated channel names (e.g. root.invoicing) this runner "
        "processes, sub-channels included. Leave empty to process every job "
        "not claimed by another runner cron.",
    )

    def _queue_job_channel_list(self):
        self.ensure_one()
        return [
            name.strip()
            for name in (self.queue_job_channels or "").split(",")
            if name.strip()
        ]
