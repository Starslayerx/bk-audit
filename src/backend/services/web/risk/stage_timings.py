from collections import defaultdict
from datetime import datetime, time, timedelta
from datetime import timezone as dt_timezone
from itertools import chain
from typing import cast

from django.db.models import Exists, Max, OuterRef
from django.utils import timezone

from services.web.risk.constants import RiskStatus
from services.web.risk.models import RiskStageReport, RiskStageTiming, TicketNode


def mark_for_review(strategy_id, ended_at):
    if ended_at:
        tz = timezone.get_default_timezone()
        day = timezone.localdate(ended_at, tz)
        if day < timezone.localdate(timezone=tz):
            RiskStageReport.objects.update_or_create(strategy_id=strategy_id, day=day, defaults={"needs_review": True})
        else:
            RiskStageReport.objects.filter(strategy_id=strategy_id, day=day).update(needs_review=True)


def creation(risk):
    return RiskStageTiming(
        risk_id=risk.risk_id,
        strategy_id=risk.strategy_id,
        stage="creation",
        started_at=risk.event_time,
        ended_at=risk.created_at,
        state="finished",
        time_source="risk",
    )


def duration(start, end):
    if start and end and end >= start:
        return (end - start).total_seconds()
    return None


def record_creation(risk, queued_at, polled_at):
    rows = [creation(risk)]
    if queued_at or polled_at:
        for stage, start, end in (
            ("before_queue", risk.event_time, queued_at),
            ("queue", queued_at, polled_at),
            ("after_poll", polled_at, risk.created_at),
        ):
            rows.append(
                RiskStageTiming(
                    risk_id=risk.risk_id,
                    strategy_id=risk.strategy_id,
                    stage=stage,
                    started_at=start,
                    ended_at=end,
                    state="finished",
                    time_source="kafka",
                )
            )
    if risk.status == RiskStatus.PENDING_CONFIRM:
        rows.append(
            RiskStageTiming(
                risk_id=risk.risk_id,
                strategy_id=risk.strategy_id,
                stage="confirmation",
                started_at=risk.created_at,
            )
        )
    RiskStageTiming.objects.bulk_create(rows)
    for ended_at in {row.ended_at for row in rows if row.ended_at}:
        mark_for_review(risk.strategy_id, ended_at)


def begin(risk, stage, at, *, reopen=False):
    rows = RiskStageTiming.objects.filter(risk_id=risk.risk_id)
    round_no = rows.aggregate(last=Max("round_no"))["last"]
    if round_no is None:
        round_no = 1 + TicketNode.objects.filter(risk_id=risk.risk_id, action="ReOpen", is_test=False).count()
    elif reopen:
        round_no += 1
    occurrence = rows.filter(round_no=round_no, stage=stage).aggregate(last=Max("occurrence_no"))["last"] or 0
    return RiskStageTiming.objects.create(
        risk_id=risk.risk_id,
        strategy_id=risk.strategy_id,
        round_no=round_no,
        stage=stage,
        occurrence_no=occurrence + 1,
        started_at=at,
    )


def finish(row, at, result="", method=""):
    row.ended_at = at
    row.state = "finished"
    row.result = result
    row.sync_method = method
    row.save(update_fields=["ended_at", "state", "result", "sync_method"])
    mark_for_review(row.strategy_id, at)


def transition(risk, action, previous, at, requested_at, node=None):
    """风险单锁内处理真实动作。备注、转单及仅刷新状态的请求不切断阶段。"""
    active = RiskStageTiming.objects.select_for_update().filter(risk_id=risk.risk_id, state="running")
    if action in ("ConfirmRisk", "ConfirmAsMisReport"):
        confirmation = active.filter(stage="confirmation").first() or begin(risk, "confirmation", risk.created_at)
        finish(confirmation, at, "confirmed" if action == "ConfirmRisk" else "misreport")
        return
    if action == "ReOpen":
        begin(risk, "manual", at, reopen=True)
        return
    if action == "CloseRisk":
        if previous != RiskStatus.CLOSED:
            for row in active:
                if row.stage in ("redispatch", "execution", "retry"):
                    row.state = "finished"
                    row.result = "interrupted"
                    row.save(update_fields=["state", "result"])
                else:
                    finish(row, at, "interrupted" if row.stage in ("approval", "auto") else "closed")
        return
    if action == "NewRisk":
        confirmed = RiskStageTiming.objects.filter(risk_id=risk.risk_id, stage="confirmation").first()
        dispatch = begin(risk, "dispatch", confirmed.ended_at if confirmed else risk.created_at)
        finish(dispatch, at)
        if risk.status == RiskStatus.AWAIT_PROCESS:
            begin(risk, "manual", at)
        elif risk.status == RiskStatus.AUTO_PROCESS:
            begin(risk, "auto", at)
        return
    if action not in ("ForApprove", "AutoProcess"):
        return
    if node and not node.is_test:
        for row in active.filter(stage__in=("manual", "wait_close", "wait_failure")):
            finish(row, requested_at)
        stage = "approval" if action == "ForApprove" else "auto"
        current = active.filter(stage=stage, node_id="").first() or begin(risk, stage, requested_at)
        current.node_id = str(node.id)
        current.save(update_fields=["node_id"])
    if (
        action == "ForApprove"
        and risk.status == RiskStatus.AWAIT_PROCESS
        and not active.filter(stage="manual").exists()
    ):
        begin(risk, "manual", at)
    if action == "ForApprove" and risk.status == RiskStatus.AUTO_PROCESS and not active.filter(stage="auto").exists():
        begin(risk, "auto", at)


def historical_stages(risk, nodes=None):
    """仅使用有明确动作边界的历史。未知的首次确认时间和同步方式保持为空。"""
    number = 1
    manual_start = None
    occurrences = defaultdict(int)
    if nodes is None:
        nodes = TicketNode.objects.filter(risk_id=risk.risk_id, is_test=False).order_by("timestamp", "id")
    for node in nodes:
        at = datetime.fromtimestamp(node.timestamp, tz=dt_timezone.utc)
        if node.action == "ReOpen":
            number += 1
            manual_start = at
        stage = None
        start = None
        if node.action in ("ConfirmRisk", "ConfirmAsMisReport"):
            stage = "confirmation"
            start = risk.created_at
        elif node.action in ("CloseRisk", "ForApprove", "AutoProcess") and manual_start:
            stage = "manual"
            start = manual_start
            manual_start = None
        if stage:
            occurrences[number, stage] += 1
            yield RiskStageTiming(
                risk_id=risk.risk_id,
                strategy_id=risk.strategy_id,
                round_no=number,
                occurrence_no=occurrences[number, stage],
                stage=stage,
                started_at=start,
                ended_at=at,
                state="finished",
                time_source="history",
            )


def detail(risk):
    now = timezone.now()
    rows = list(RiskStageTiming.objects.filter(risk_id=risk.risk_id))
    if not any(row.stage == "creation" for row in rows):
        rows.append(creation(risk))
        existing = {(row.round_no, row.stage, row.occurrence_no) for row in rows}
        rows.extend(
            row for row in historical_stages(risk) if (row.round_no, row.stage, row.occurrence_no) not in existing
        )
    rows.sort(key=lambda row: (row.round_no, row.started_at or row.ended_at or now, row.id or 0))
    rounds = defaultdict(list)
    for row in rows:
        rounds[row.round_no].append(
            {
                "stage": row.stage,
                "occurrence_no": row.occurrence_no,
                "attempt_no": row.attempt_no,
                "started_at": row.started_at.isoformat() if row.started_at else None,
                "ended_at": row.ended_at.isoformat() if row.ended_at else None,
                "state": row.state,
                "duration_seconds": duration(row.started_at, row.ended_at),
                "elapsed_seconds": duration(row.started_at, now) if row.state == "running" else None,
                "result": row.result,
                "sync_method": row.sync_method,
                "time_source": row.time_source,
            }
        )
    return {
        "risk_id": risk.risk_id,
        "strategy_id": risk.strategy_id,
        "queried_at": now.isoformat(),
        "rounds": [{"round_no": number, "stages": items} for number, items in rounds.items()],
    }


def percentile(values, ratio):
    if not values:
        return None
    position = (len(values) - 1) * ratio
    index = int(position)
    return round(values[index] + (values[min(index + 1, len(values) - 1)] - values[index]) * (position - index), 6)


def statistics(groups):
    result = []
    for (stage, outcome, method), values in sorted(groups.items()):
        values.sort()
        result.append(
            {
                "stage": stage,
                "result": outcome,
                "sync_method": method,
                "count": len(values),
                "p50": percentile(values, 0.5),
                "p90": percentile(values, 0.9),
                "p95": percentile(values, 0.95),
            }
        )
    return result


def historical_samples(risks, start, stop, stage):
    """只读取目标日期内存在明确历史结束动作的旧单。"""
    actions = ("ConfirmRisk", "ConfirmAsMisReport", "CloseRisk", "ForApprove", "AutoProcess")
    candidates = TicketNode.objects.filter(
        is_test=False, action__in=actions, timestamp__gte=start.timestamp(), timestamp__lt=stop.timestamp()
    )
    legacy = risks.filter(risk_id__in=candidates.values("risk_id")).filter(
        ~Exists(RiskStageTiming.objects.filter(risk_id=OuterRef("risk_id"), stage="creation"))
    )
    pending = []
    for risk in legacy.only("risk_id", "strategy_id", "created_at").iterator():
        pending.append(risk)
        if len(pending) == 200:
            yield from historical_batch(pending, start, stop, stage)
            pending.clear()
    if pending:
        yield from historical_batch(pending, start, stop, stage)


def historical_batch(risks, start, stop, stage):
    ids = [risk.risk_id for risk in risks]
    recorded = set(
        RiskStageTiming.objects.filter(risk_id__in=ids).values_list("risk_id", "round_no", "stage", "occurrence_no")
    )
    nodes = defaultdict(list)
    for node in (
        TicketNode.objects.filter(risk_id__in=ids, is_test=False)
        .only("risk_id", "timestamp", "action")
        .order_by("timestamp", "id")
    ):
        nodes[node.risk_id].append(node)
    for risk in risks:
        for row in historical_stages(risk, nodes[risk.risk_id]):
            if (
                (not stage or stage == row.stage)
                and start <= row.ended_at < stop
                and (row.risk_id, row.round_no, row.stage, row.occurrence_no) not in recorded
            ):
                yield row


def summary(risks, strategy_id, start_date, end_date, stage="", result="", sync_method=""):
    tz = timezone.get_default_timezone()
    start = timezone.make_aware(datetime.combine(start_date, time.min), tz)
    stop = timezone.make_aware(datetime.combine(end_date + timedelta(days=1), time.min), tz)
    risks = risks.filter(strategy_id=strategy_id)
    recorded = RiskStageTiming.objects.filter(
        strategy_id=strategy_id,
        risk_id__in=risks.values("risk_id"),
        state="finished",
        ended_at__gte=start,
        ended_at__lt=stop,
    )
    for name, value in (("stage", stage), ("result", result), ("sync_method", sync_method)):
        if value:
            recorded = recorded.filter(**{name: value})
    legacy = ()
    if stage in ("", "creation") and not result and not sync_method:
        missing = risks.filter(created_at__gte=start, created_at__lt=stop).filter(
            ~Exists(RiskStageTiming.objects.filter(risk_id=OuterRef("risk_id"), stage="creation"))
        )
        legacy = map(creation, missing.only("risk_id", "event_time", "created_at", "strategy_id").iterator())
    if stage in ("", "manual", "confirmation") and not result and not sync_method:
        legacy = chain(legacy, historical_samples(risks, start, stop, stage))
    days = {start_date + timedelta(days=i): defaultdict(list) for i in range((end_date - start_date).days + 1)}
    total = defaultdict(list)
    for row in chain(recorded.iterator(), legacy):
        seconds = duration(row.started_at, row.ended_at)
        if seconds is None:
            continue
        key = (row.stage, row.result, row.sync_method)
        ended_at = cast(datetime, row.ended_at)
        days[ended_at.astimezone(tz).date()][key].append(seconds)
        total[key].append(seconds)
    if stage and not total:
        total[(stage, result, sync_method)] = []
    # 同时提供合并后的阶段统计，审批通过与驳回均计入。中断记录只在结果分组中展示。
    by_stage = defaultdict(list)
    for (name, outcome, _), values in total.items():
        if outcome != "interrupted" or result == "interrupted":
            by_stage[(name, "", "")].extend(values)
    for groups in days.values():
        for key in total:
            groups.setdefault(key, [])
    return {
        "strategy_id": strategy_id,
        "by_stage": statistics(by_stage),
        "total": statistics(total),
        "daily": [{"date": day.isoformat(), "stages": statistics(groups)} for day, groups in days.items()],
    }
