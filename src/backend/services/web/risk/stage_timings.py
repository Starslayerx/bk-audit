from collections import defaultdict
from datetime import datetime, time, timedelta
from itertools import chain
from typing import cast

from django.db.models import Exists, OuterRef
from django.utils import timezone

from services.web.risk.models import RiskStageReport, RiskStageTiming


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
    RiskStageTiming.objects.bulk_create(rows)
    for ended_at in {row.ended_at for row in rows if row.ended_at}:
        mark_for_review(risk.strategy_id, ended_at)


def detail(risk):
    now = timezone.now()
    rows = list(RiskStageTiming.objects.filter(risk_id=risk.risk_id))
    if not any(row.stage == "creation" for row in rows):
        rows.append(creation(risk))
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
