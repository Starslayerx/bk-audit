from datetime import datetime, time, timedelta

from bk_resource import api
from blueapps.utils.logger import logger
from django.conf import settings
from django.utils import timezone

from apps.permission.handlers.actions import ActionEnum
from core.tenant import get_platform_operator
from services.web.risk.models import Risk, RiskStageReport, RiskStageTiming, TicketNode
from services.web.risk.observability import RiskStageTimingMetric
from services.web.risk.stage_timings import summary


def report_stage_day(day):
    """按策略独立确认上报，失败重跑时跳过已成功的策略。"""
    if not RiskStageTimingMetric().is_configured:
        return
    tz = timezone.get_default_timezone()
    start = timezone.make_aware(datetime.combine(day, time.min), tz)
    end = timezone.make_aware(datetime.combine(day + timedelta(days=1), time.min), tz)
    risks = Risk.load_iam_authed_risks(ActionEnum.LIST_RISK, username=get_platform_operator())
    strategies = risks.filter(created_at__gte=start, created_at__lt=end).values_list("strategy_id", flat=True)
    stages = RiskStageTiming.objects.filter(
        ended_at__gte=start, ended_at__lt=end, risk_id__in=risks.values("risk_id")
    ).values_list("strategy_id", flat=True)
    stale = RiskStageReport.objects.filter(day=day, needs_review=True).values_list("strategy_id", flat=True)
    historical = risks.filter(
        risk_id__in=TicketNode.objects.filter(
            is_test=False,
            timestamp__gte=start.timestamp(),
            timestamp__lt=end.timestamp(),
            action__in=("ConfirmRisk", "ConfirmAsMisReport", "CloseRisk", "ForApprove", "AutoProcess"),
        ).values("risk_id")
    ).values_list("strategy_id", flat=True)
    for strategy_id in strategies.union(stages, stale, historical):
        receipt, _ = RiskStageReport.objects.get_or_create(day=day, strategy_id=strategy_id)
        if receipt.reported_at and not receipt.needs_review:
            continue
        # 先消费待核对标记，汇总和发送期间产生的新变化必须留给下一轮。
        if receipt.needs_review:
            RiskStageReport.objects.filter(pk=receipt.pk).update(needs_review=False)
        rows = summary(risks, strategy_id, day, day)["total"]
        if receipt.reported_at:
            if receipt.groups == rows:
                continue
            # 只有接收端确认能覆盖同日同维度且能清空旧分位数时才重发。
            if not getattr(settings, "RISK_STAGE_MONITOR_SUPPORTS_CORRECTION", False):
                RiskStageReport.objects.filter(pk=receipt.pk).update(needs_review=True)
                logger.warning("Risk stage report needs review day=%s strategy=%s", day, strategy_id)
                continue
        keys = {(row["stage"], row["result"], row["sync_method"]) for row in rows}
        removed = [row for row in receipt.groups if (row["stage"], row["result"], row["sync_method"]) not in keys]
        records = [
            {
                "dimension": {
                    "strategy_id": strategy_id,
                    "stage": row["stage"],
                    "result": row["result"],
                    "sync_method": row["sync_method"],
                },
                "metrics": {
                    "risk_stage_duration_count": row["count"],
                    **{f"risk_stage_duration_{p}_seconds": row[p] for p in ("p50", "p90", "p95")},
                },
                "timestamp": int(end.timestamp() * 1000) - 1,
            }
            for row in rows
            if row["count"]
        ]
        for old in removed:
            records.append(
                {
                    "dimension": {
                        "strategy_id": strategy_id,
                        "stage": old["stage"],
                        "result": old["result"],
                        "sync_method": old["sync_method"],
                    },
                    "metrics": {"risk_stage_duration_count": 0},
                    "timestamp": int(end.timestamp() * 1000) - 1,
                }
            )
        if not records:
            if not receipt.reported_at:
                receipt.reported_at = timezone.now()
                receipt.save(update_fields=["reported_at"])
            continue
        metric = RiskStageTimingMetric(records=records)
        for attempt in range(3):
            try:
                response = api.bk_monitor.report_metric(metric.to_json())
                if (
                    not response
                    or not response.get("results")
                    or any(
                        item is False or isinstance(item, dict) and item.get("result") is False
                        for item in response["results"]
                    )
                ):
                    raise ValueError("monitor rejected stage metrics")
            except Exception:
                logger.exception(
                    "Risk stage report failed day=%s strategy=%s attempt=%s", day, strategy_id, attempt + 1
                )
            else:
                receipt.groups = rows
                receipt.reported_at = timezone.now()
                receipt.save(update_fields=["groups", "reported_at"])
                break
        else:
            RiskStageReport.objects.filter(pk=receipt.pk).update(needs_review=True)
