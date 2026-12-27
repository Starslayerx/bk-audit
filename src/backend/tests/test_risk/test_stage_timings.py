from datetime import timedelta
from unittest.mock import patch

from bk_resource import resource
from django.db.models import Q
from django.test import override_settings
from django.utils import timezone

from services.web.risk.constants import RiskStatus
from services.web.risk.handlers.ticket import CloseRisk, NewRisk, ReOpen
from services.web.risk.models import Risk
from services.web.risk.stage_monitor import report_stage_day
from tests.test_risk.test_tickets.base import RiskContext, TicketTest


class StageTimingTest(TicketTest):
    def setUp(self):
        super().setUp()
        permissions = patch.object(Risk, "iam_risk_filter", return_value=Q(pk__isnull=False))
        permissions.start()
        self.addCleanup(permissions.stop)

    def test_manual_and_reopen(self):
        with RiskContext({"status": RiskStatus.NEW}) as risk, patch.object(
            Risk, "iam_risk_filter", return_value=Q(pk__isnull=False)
        ):
            args = {"risk_id": risk.risk_id, "operator": "admin"}
            NewRisk(**args).run()
            CloseRisk(**args).run(description="first close")
            ReOpen(**args).run(new_operators=["admin"])
            CloseRisk(**args).run(description="second close")
            rounds = resource.risk.retrieve_stage_timings.request({"risk_id": risk.risk_id})["rounds"]
            self.assertEqual(
                [[s["stage"] for s in r["stages"]] for r in rounds], [["creation", "dispatch", "manual"], ["manual"]]
            )
            self.assertTrue(all(r["stages"][-1]["state"] == "finished" for r in rounds))

    @override_settings(LOG_EXPORT_STATUS_DATA_ID=1, LOG_EXPORT_STATUS_ACCESS_TOKEN="test")
    def test_daily_report_retries_and_deduplicates(self):
        with RiskContext() as risk:
            day = timezone.localdate(risk.created_at)
            risk.event_time = risk.created_at - timedelta(seconds=10)
            risk.save(update_fields=["event_time"])
            with patch(
                "services.web.risk.stage_monitor.api.bk_monitor.report_metric",
                side_effect=[RuntimeError("unavailable"), {"results": [True]}],
            ) as send:
                report_stage_day(day)
                report_stage_day(day)
                self.assertEqual(send.call_count, 2)
                row = send.call_args.args[0]["data"][0]
                self.assertEqual(row["metrics"]["risk_stage_duration_p95_seconds"], 10)
                self.assertEqual(row["dimension"]["stage"], "creation")
                self.assertNotIn("risk_id", row["dimension"])

    @override_settings(
        LOG_EXPORT_STATUS_DATA_ID=1, LOG_EXPORT_STATUS_ACCESS_TOKEN="test", RISK_STAGE_MONITOR_SUPPORTS_CORRECTION=True
    )
    def test_late_sample_during_report(self):
        with RiskContext() as risk:
            risk.event_time = risk.created_at - timedelta(seconds=20)
            risk.save(update_fields=["event_time"])
            day = timezone.localdate(risk.created_at)

            def receive(payload):
                Risk.objects.create(
                    risk_id="late",
                    raw_event_id="late",
                    strategy_id=risk.strategy_id,
                    event_time=risk.created_at - timedelta(seconds=10),
                    created_at=risk.created_at,
                )
                from services.web.risk.stage_timings import record_creation

                record_creation(Risk.objects.get(risk_id="late"), None, None)
                return {"results": [True]}

            with patch(
                "services.web.risk.stage_monitor.api.bk_monitor.report_metric",
                side_effect=receive,
            ) as send:
                report_stage_day(day)
                send.side_effect = None
                send.return_value = {"results": [True]}
                report_stage_day(day)
                report_stage_day(day)
                self.assertEqual(send.call_count, 2)
                sent = [call.args[0]["data"][0]["metrics"]["risk_stage_duration_count"] for call in send.call_args_list]
                self.assertEqual(sent, [1, 2])

    def test_creation_and_authorized_summary(self):
        with RiskContext() as risk:
            end = timezone.localtime(risk.created_at).replace(hour=12, minute=0, second=0, microsecond=0)
            for i, seconds in enumerate((10, 20, 30, -1, 900)):
                risk_id = str(i)
                Risk.objects.create(
                    risk_id=risk_id,
                    strategy_id=risk.strategy_id,
                    raw_event_id=risk_id,
                    created_at=end,
                    event_time=end - timedelta(seconds=seconds),
                )
            with patch.object(Risk, "iam_risk_filter", return_value=Q(risk_id__in=["0", "1", "2", "3"])):
                data = resource.risk.retrieve_stage_timings.request({"risk_id": "0"})
                self.assertEqual(data["rounds"][0]["stages"][0]["duration_seconds"], 10)
                day = end.date().isoformat()
                summary = resource.risk.stage_timing_summary.request(
                    {"strategy_id": risk.strategy_id, "start_date": day, "end_date": day, "stage": "creation"}
                )
                self.assertEqual(summary["total"][0]["count"], 3)
                self.assertEqual([summary["total"][0][k] for k in ("p50", "p90", "p95")], [20, 28, 29])
