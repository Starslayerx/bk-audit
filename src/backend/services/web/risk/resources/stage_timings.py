from bk_resource import Resource
from django.shortcuts import get_object_or_404

from apps.permission.handlers.actions import ActionEnum
from services.web.risk.models import Risk, UserType
from services.web.risk.serializers import (
    RetrieveStageTimingsSerializer,
    StageTimingSummarySerializer,
)
from services.web.risk.stage_timings import detail, summary


class RetrieveStageTimings(Resource):
    name = "风险单阶段耗时"
    RequestSerializer = RetrieveStageTimingsSerializer

    def perform_request(self, validated_request_data):
        risks = Risk.load_authed_risks(
            ActionEnum.LIST_RISK, local_user_types=[UserType.NOTICE_USER, UserType.OPERATOR, UserType.CONFIRMER]
        )
        return detail(get_object_or_404(risks, risk_id=validated_request_data["risk_id"]))


class StageTimingSummary(Resource):
    name = "策略阶段耗时汇总"
    RequestSerializer = StageTimingSummarySerializer

    def perform_request(self, validated_request_data):
        risks = Risk.load_authed_risks(
            ActionEnum.LIST_RISK, local_user_types=[UserType.NOTICE_USER, UserType.OPERATOR, UserType.CONFIRMER]
        )
        return summary(risks, **validated_request_data)
