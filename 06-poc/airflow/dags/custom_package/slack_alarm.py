"""실패 알림 — 사내 레포 SlackAlarm의 Block Kit 페이로드를 재사용하되
Bot OAuth 대신 Incoming Webhook으로 보낸다(스펙 3-4-3).
"""

from __future__ import annotations

import logging
from typing import Any

import requests

logger = logging.getLogger(__name__)


class SlackAlarm:
    def __init__(self, webhook_url: str | None):
        self.webhook_url = webhook_url

    def fail_msg(self, context: dict[str, Any]) -> None:
        # 웹훅 미설정은 설정 오류가 아니라 정상 상태다 — 파이프라인이 알림 때문에
        # 실패하면 안 된다(스펙 3-4-3).
        if not self.webhook_url:
            logger.warning("SLACK_WEBHOOK_URL 미설정 — 알림 생략(no-op)")
            return

        ti = context["task_instance"]
        blocks = [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"❌ {ti.dag_id} 실패"},
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*DAG*\n{ti.dag_id}"},
                    {"type": "mrkdwn", "text": f"*Task*\n{ti.task_id}"},
                    {"type": "mrkdwn", "text": f"*실행 시각*\n{context.get('execution_date')}"},
                ],
            },
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "로그 보기"},
                        "url": ti.log_url,
                    }
                ],
            },
        ]
        requests.post(self.webhook_url, json={"blocks": blocks}, timeout=5)
