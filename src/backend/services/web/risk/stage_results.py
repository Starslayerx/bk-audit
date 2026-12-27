from contextlib import AbstractContextManager
from typing import cast

from bk_resource import api
from blueapps.core.celery import celery_app
from celery import Task
from django.db import transaction
from django.utils import timezone

from apps.itsm.constants import TicketStatus
from services.web.risk.constants import ItsmVersion
from services.web.risk.models import RiskStageTiming
from services.web.risk.stage_timings import finish, mark_for_review
from services.web.risk.utils.utils import parse_sops_time


def segment(parent, stage, start, end, attempt, result, method="", source="recorded"):
    return RiskStageTiming.objects.create(
        risk_id=parent.risk_id,
        strategy_id=parent.strategy_id,
        round_no=parent.round_no,
        occurrence_no=parent.occurrence_no,
        node_id=parent.node_id,
        stage=stage,
        attempt_no=attempt,
        started_at=start,
        ended_at=end,
        state="running" if stage in ("wait_close", "wait_failure", "redispatch") or not result else "finished",
        result=result,
        sync_method=method,
        time_source=source,
    )


def record_result(node, method, at=None):
    if node.is_test or node.action != "ForApprove":
        return
    status = node.process_result.get("status") or {}
    if status.get("current_status") not in TicketStatus.get_finished_status():
        return
    parent = RiskStageTiming.objects.select_for_update().filter(node_id=str(node.id), stage="approval").first()
    if not parent or parent.state == "finished":
        return
    at = at or timezone.now()
    state = status["current_status"]
    result = "approved" if status.get("approve_result") else "rejected"
    if state in TicketStatus.get_failed_status():
        result = "failed"
    finish(parent, at, result, method)
    segment(parent, "approval_external", None, None, 0, result, source="itsm")
    segment(parent, "approval_sync", None, at, 0, result, method)
    if node.itsm_version == ItsmVersion.V3 and node.process_result.get("ticket", {}).get("sn"):
        sn = node.process_result["ticket"]["sn"]
        task = cast(Task, fetch_approval_times)
        transaction.on_commit(lambda: task.delay(str(node.id), sn), robust=True)


@celery_app.task(queue="risk", autoretry_for=(Exception,), retry_backoff=True, max_retries=2)
def fetch_approval_times(node_id, sn):
    info = api.bk_itsm.get_ticket_info(sn=sn)
    start, end = parse_sops_time(info.get("create_at")), parse_sops_time(info.get("end_at"))
    with cast(AbstractContextManager, transaction.atomic()):
        save_approval_times(node_id, start, end)


def save_approval_times(node_id, start, end):
    rows = RiskStageTiming.objects.filter(node_id=node_id)
    approval = rows.filter(stage="approval").first()
    if not approval:
        return
    changed = 0
    if start:
        changed += rows.filter(stage="approval_external", started_at=None).update(started_at=start)
    if end:
        changed += rows.filter(stage="approval_external", ended_at=None).update(ended_at=end)
        changed += rows.filter(stage="approval_sync", started_at=None).update(started_at=end)
    if changed:
        mark_for_review(approval.strategy_id, approval.ended_at)
        mark_for_review(approval.strategy_id, end)
