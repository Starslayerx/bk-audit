from contextlib import AbstractContextManager
from typing import cast

from bk_resource import api
from blueapps.core.celery import celery_app
from celery import Task
from django.db import transaction
from django.utils import timezone

from apps.itsm.constants import TicketStatus
from apps.sops.constants import SOPSTaskStatus
from services.web.risk.constants import ItsmVersion
from services.web.risk.models import RiskStageTiming
from services.web.risk.stage_timings import finish, mark_for_review
from services.web.risk.utils.utils import (
    _resolve_task_finish_raw,
    _resolve_task_start_raw,
    get_execution_round,
    parse_sops_time,
)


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


def task_bounds(status, attempt, requested):
    return parse_sops_time(_resolve_task_start_raw(status)), parse_sops_time(_resolve_task_finish_raw(status))


def fill_execution(node, attempt, *, terminal=True):
    rows = RiskStageTiming.objects.filter(node_id=str(node.id), attempt_no=attempt)
    execution = rows.filter(stage="execution" if attempt == 1 else "retry").first()
    if not execution:
        return
    dispatch = None
    start, end = task_bounds(
        node.process_result.get("status") or {}, attempt, dispatch.started_at if dispatch else None
    )
    changed = False
    if start and not execution.started_at:
        changed = True
        execution.started_at = start
        execution.save(update_fields=["started_at"])
        if dispatch and not dispatch.ended_at:
            finish(dispatch, start)
    if terminal and end and not execution.ended_at:
        changed = True
        execution.ended_at = end
        execution.save(update_fields=["ended_at"])
        rows.filter(stage="sync", started_at=None).update(started_at=end)
    if changed:
        mark_for_review(execution.strategy_id, execution.ended_at)
        sync = rows.filter(stage="sync").first()
        if sync:
            mark_for_review(sync.strategy_id, sync.ended_at)


def record_result(node, method, at=None, *, confirmed_only=False):
    """首次确认与节点写回同事务，后续补查只填外部时间。"""
    if node.is_test or node.action not in ("AutoProcess", "ForApprove"):
        return
    is_auto = node.action == "AutoProcess"
    status = node.process_result.get("status") or {}
    state = status.get("state" if is_auto else "current_status")
    terminal = state in (SOPSTaskStatus if is_auto else TicketStatus).get_finished_status()
    if not terminal and not is_auto:
        return
    parent = (
        RiskStageTiming.objects.select_for_update()
        .filter(node_id=str(node.id), stage="auto" if is_auto else "approval")
        .first()
    )
    if parent is None:
        return
    attempt = get_execution_round(node.process_result) if is_auto else 0
    if not terminal:
        if parent.state == "running":
            if attempt == 1 and not RiskStageTiming.objects.filter(node_id=str(node.id), stage="execution").exists():
                segment(parent, "execution", None, None, attempt, "", source="sops")
            fill_execution(node, attempt, terminal=False)
        return
    if parent.state == "finished":
        if is_auto and parent.result != "interrupted":
            fill_execution(node, attempt)
        return
    at = at or timezone.now()
    if is_auto:
        result = "success" if state in SOPSTaskStatus.get_success_status() else "failed"
        if state in (SOPSTaskStatus.REVOKED, SOPSTaskStatus.EXPIRED):
            result = "interrupted"
        finish(parent, at, result, method)
        execution = RiskStageTiming.objects.filter(
            node_id=str(node.id), attempt_no=attempt, stage="execution" if attempt == 1 else "retry"
        ).first()
        if execution:
            execution.state = "finished"
            execution.result = result
            execution.save(update_fields=["state", "result"])
        else:
            segment(parent, "execution" if attempt == 1 else "retry", None, None, attempt, result, source="sops")
        segment(parent, "sync", None, at, attempt, result, method)
        if not confirmed_only:
            fill_execution(node, attempt)
        if result != "interrupted":
            segment(parent, "wait_close" if result == "success" else "wait_failure", at, None, attempt, result)
    else:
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
