from datetime import timedelta
from unittest.mock import patch

from bk_resource import resource
from django.db.models import Q
from django.test import override_settings
from django.utils import timezone

from services.web.risk.constants import RiskStatus
from services.web.risk.handlers.ticket import (
    AutoProcess,
    CloseRisk,
    ForApprove,
    NewRisk,
    ReOpen,
)
from services.web.risk.models import Risk
from services.web.risk.stage_monitor import report_stage_day
from services.web.risk.stage_results import fetch_approval_times
from services.web.risk.tasks import (
    apply_sops_task_callback,
    refresh_auto_process_detail,
    sync_one_auto_result,
)
from tests.test_risk.test_tickets.base import RiskContext, RuleContext, TicketTest


class StageTimingTest(TicketTest):
    def setUp(self):
        super().setUp()
        permissions = patch.object(Risk, "iam_risk_filter", return_value=Q(pk__isnull=False))
        permissions.start()
        self.addCleanup(permissions.stop)

    def test_close_and_callback_order(self):
        for first in ("close", "callback"):
            with self.subTest(first=first), RuleContext(pa_info={"need_approve": False}) as (
                _,
                rule,
            ), RiskContext() as risk:
                risk.rule_id = rule.rule_id
                risk.rule_version = rule.version
                risk.status = RiskStatus.AUTO_PROCESS
                risk.save()
                args = {"risk_id": risk.risk_id, "operator": "admin"}
                with patch(
                    "services.web.risk.handlers.ticket.api.bk_sops.get_template_info",
                    return_value={"pipeline_tree": {"constants": {}}},
                ), patch(
                    "services.web.risk.handlers.ticket.api.bk_sops.create_task", return_value={"task_id": "123"}
                ), patch(
                    "services.web.risk.handlers.ticket.api.bk_sops.start_task"
                ), patch(
                    "services.web.risk.handlers.ticket.api.bk_sops.get_task_status", return_value={"state": "RUNNING"}
                ), patch(
                    "services.web.risk.handlers.ticket.resource.risk.force_revoke_auto_process",
                    side_effect=RuntimeError("offline"),
                ), patch(
                    "services.web.risk.tasks.process_one_risk.delay"
                ), patch(
                    "services.web.risk.tasks._schedule_callback_detail_refresh"
                ), patch.object(
                    Risk, "iam_risk_filter", return_value=Q(pk__isnull=False)
                ):
                    AutoProcess(**args).run()
                    node = risk.last_history
                    if first == "close":
                        CloseRisk(**args).run(description="early")
                    apply_sops_task_callback(str(node.id), True, 1)
                    CloseRisk(**args).run(description="final")
                    rows = resource.risk.retrieve_stage_timings.request({"risk_id": risk.risk_id})["rounds"][0][
                        "stages"
                    ]
                self.assertEqual(
                    [s["result"] for s in rows if s["stage"] == "auto"],
                    ["interrupted" if first == "close" else "success"],
                )
                self.assertEqual(sum(s["stage"] == "wait_close" for s in rows), int(first == "callback"))

    @override_settings(BKAPP_ENABLE_ITSM_V4=False)
    def test_approval_detail_and_rejection(self):
        with RuleContext() as (_, rule), RiskContext() as risk:
            risk.rule_id = rule.rule_id
            risk.rule_version = rule.version
            risk.status = RiskStatus.FOR_APPROVE
            risk.save()
            now = timezone.now()
            with patch(
                "services.web.risk.handlers.ticket.resource.itsm.get_service_detail", return_value={"fields": []}
            ), patch("services.web.risk.handlers.ticket.api.bk_itsm.create_ticket", return_value={"sn": "test"}), patch(
                "services.web.risk.handlers.ticket.api.bk_itsm.ticket_approve_result",
                side_effect=[
                    [{"current_status": "RUNNING"}],
                    [{"current_status": "FINISHED", "approve_result": False}],
                ],
            ), patch(
                "services.web.risk.tasks.timezone.now", return_value=now
            ) as clock:
                ForApprove(risk_id=risk.risk_id, operator="admin").run()
                clock.return_value = now + timedelta(minutes=30)
                with patch.object(fetch_approval_times, "delay") as delay, self.captureOnCommitCallbacks(
                    execute=True
                ), patch(
                    "services.web.risk.stage_results.api.bk_itsm.get_ticket_info",
                    return_value={
                        "create_at": (now + timedelta(minutes=1)).isoformat(),
                        "end_at": (now + timedelta(minutes=25)).isoformat(),
                    },
                ):
                    ForApprove(risk_id=risk.risk_id, operator="admin").run()
                    fetch_approval_times(str(risk.last_history.id), "test")
                delay.assert_called_once()
            with patch.object(Risk, "iam_risk_filter", return_value=Q(pk__isnull=False)):
                rows = resource.risk.retrieve_stage_timings.request({"risk_id": risk.risk_id})["rounds"][0]["stages"]
            by_stage = {s["stage"]: s for s in rows}
            self.assertEqual(by_stage["approval"]["result"], "rejected")
            self.assertEqual(by_stage["approval"]["duration_seconds"], 1800)
            self.assertEqual(by_stage["approval_external"]["duration_seconds"], 1440)
            self.assertEqual(by_stage["approval_sync"]["duration_seconds"], 300)
            self.assertEqual(by_stage["manual"]["state"], "running")

    @override_settings(LOG_EXPORT_STATUS_DATA_ID=1, LOG_EXPORT_STATUS_ACCESS_TOKEN="test")
    def test_retry_across_midnight(self):
        with RuleContext(pa_info={"need_approve": False}) as (_, rule), RiskContext() as risk:
            risk.rule_id = rule.rule_id
            risk.rule_version = rule.version
            risk.status = RiskStatus.AUTO_PROCESS
            risk.save()
            start = timezone.localtime().replace(hour=23, minute=40, second=0, microsecond=0)

            def stamp(minutes):
                return start + timedelta(minutes=minutes)

            failed = {
                "state": "FAILED",
                "start_time": start.isoformat(),
                "finish_time": stamp(5).isoformat(),
                "children": {
                    "a": {
                        "id": "a",
                        "state": "FAILED",
                        "start_time": start.isoformat(),
                        "finish_time": stamp(5).isoformat(),
                    }
                },
            }
            success = {
                "state": "FINISHED",
                "start_time": start.isoformat(),
                "finish_time": stamp(137).isoformat(),
                "children": {
                    "a": {
                        "id": "a",
                        "state": "FINISHED",
                        "start_time": stamp(127).isoformat(),
                        "finish_time": stamp(137).isoformat(),
                    }
                },
            }
            with patch("services.web.risk.tasks.timezone.now", return_value=start) as clock, patch(
                "services.web.risk.handlers.ticket.api.bk_sops.get_template_info",
                return_value={"pipeline_tree": {"constants": {}}},
            ), patch(
                "services.web.risk.handlers.ticket.api.bk_sops.create_task", return_value={"task_id": "123"}
            ), patch(
                "services.web.risk.handlers.ticket.api.bk_sops.start_task"
            ), patch(
                "services.web.risk.tasks.api.bk_sops.get_task_status",
                side_effect=[{"state": "RUNNING"}, failed, {"state": "RUNNING"}, success],
            ), patch(
                "services.web.risk.resources.risk.api.bk_sops.get_node_data", return_value={"inputs": {}}
            ), patch(
                "services.web.risk.resources.risk.api.bk_sops.operate_node"
            ), patch(
                "services.web.risk.resources.risk.get_request_username", return_value="admin"
            ), patch(
                "services.web.risk.tasks.process_one_risk.delay"
            ), patch(
                "services.web.risk.tasks._schedule_callback_detail_refresh"
            ), patch(
                "services.web.risk.resources.risk.sync_auto_result.apply_async"
            ):
                AutoProcess(risk_id=risk.risk_id, operator="admin").run()
                node = risk.last_history
                clock.return_value = stamp(6)
                apply_sops_task_callback(str(node.id), False, 1)
                with patch(
                    "services.web.risk.stage_monitor.api.bk_monitor.report_metric", return_value={"results": [True]}
                ) as send:
                    report_stage_day(start.date())
                    self.assertEqual(send.call_count, 1)
                clock.return_value = stamp(126)
                resource.risk.retry_auto_process.request({"risk_id": risk.risk_id, "node_id": str(node.id)})
                clock.return_value = stamp(138)
                sync_one_auto_result(str(node.id))
                apply_sops_task_callback(str(node.id), True, 2)
                clock.return_value = stamp(150)
                CloseRisk(risk_id=risk.risk_id, operator="admin").run(description="close")
            with patch.object(Risk, "iam_risk_filter", return_value=Q(pk__isnull=False)):
                rows = resource.risk.retrieve_stage_timings.request({"risk_id": risk.risk_id})["rounds"][0]["stages"]
                summary = resource.risk.stage_timing_summary.request(
                    {
                        "strategy_id": risk.strategy_id,
                        "start_date": start.date().isoformat(),
                        "end_date": stamp(138).date().isoformat(),
                        "stage": "auto",
                    }
                )
            self.assertEqual([s["count"] for day in summary["daily"] for s in day["stages"]], [0, 1])
            durations = {s["stage"]: s["duration_seconds"] for s in rows}
            self.assertEqual(
                [durations[k] for k in ("auto", "wait_retry", "redispatch", "retry", "wait_close")],
                [8280, 7200, 60, 600, 720],
            )
            self.assertEqual([s["sync_method"] for s in rows if s["stage"] == "sync"], ["callback", "poll"])
            with patch(
                "services.web.risk.stage_monitor.api.bk_monitor.report_metric", return_value={"results": [True]}
            ) as send:
                report_stage_day(start.date())
                send.assert_not_called()
                with override_settings(RISK_STAGE_MONITOR_SUPPORTS_CORRECTION=True):
                    report_stage_day(start.date())
                    report_stage_day(start.date())
                send.assert_called_once()
                corrected = [row for row in send.call_args.args[0]["data"] if row["dimension"]["stage"] == "auto"]
                self.assertEqual(corrected[0]["metrics"], {"risk_stage_duration_count": 0})

    def test_callback_and_late_detail(self):
        with RuleContext(pa_info={"need_approve": False}) as (_, rule), RiskContext() as risk:
            risk.rule_id = rule.rule_id
            risk.rule_version = rule.version
            risk.status = RiskStatus.AUTO_PROCESS
            risk.save()
            with patch(
                "services.web.risk.handlers.ticket.api.bk_sops.get_template_info",
                return_value={"pipeline_tree": {"constants": {}}},
            ), patch(
                "services.web.risk.handlers.ticket.api.bk_sops.create_task", return_value={"task_id": "123"}
            ), patch(
                "services.web.risk.handlers.ticket.api.bk_sops.start_task"
            ), patch(
                "services.web.risk.handlers.ticket.api.bk_sops.get_task_status", return_value={"state": "RUNNING"}
            ):
                AutoProcess(risk_id=risk.risk_id, operator="admin").run()
            node = risk.last_history
            now = timezone.now() + timedelta(seconds=100)
            status = {
                "state": "FINISHED",
                "start_time": (now - timedelta(seconds=65)).isoformat(),
                "finish_time": (now - timedelta(seconds=5)).isoformat(),
            }
            with patch("services.web.risk.tasks.process_one_risk.delay"), patch(
                "services.web.risk.tasks._schedule_callback_detail_refresh"
            ), patch("services.web.risk.tasks.timezone.now", return_value=now) as clock, patch(
                "services.web.risk.tasks.api.bk_sops.get_task_status", return_value=status
            ):
                apply_sops_task_callback(str(node.id), True, 1)
                clock.return_value = now + timedelta(minutes=10)
                refresh_auto_process_detail(str(node.id))
            with patch.object(Risk, "iam_risk_filter", return_value=Q(pk__isnull=False)):
                rows = resource.risk.retrieve_stage_timings.request({"risk_id": risk.risk_id})["rounds"][0]["stages"]
            by_stage = {s["stage"]: s for s in rows}
            self.assertEqual(by_stage["sync"]["duration_seconds"], 5)
            self.assertEqual(by_stage["sync"]["sync_method"], "callback")
            self.assertEqual(by_stage["execution"]["duration_seconds"], 60)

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
