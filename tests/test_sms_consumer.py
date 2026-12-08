import asyncio

from sqlalchemy.orm import sessionmaker

from app.models import Notification
from app.models import ConsumerInbox
from app.providers.base import ProviderSendResult
from app.providers.base import TransientProviderError
from app.providers.base import PermanentProviderError
from scripts import consumer


class FakeMessage:
    def __init__(self, message_id="sms-test-event-001"):
        self.message_id = message_id
        self.headers = {}
        self.body = b"{}"
        self.content_type = "application/json"
        self.content_encoding = None
        self.delivery_mode = None
        self.priority = 0
        self.correlation_id = None
        self.acked = False
        self.nacked = False

    async def ack(self):
        self.acked = True

    async def nack(self, requeue=True):
        self.nacked = requeue


def bind_test_sessions(monkeypatch, db_session):
    factory = sessionmaker(
        bind=db_session.connection(),
        autoflush=False,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    )
    monkeypatch.setattr(consumer, "SessionLocal", factory)


def create_notification(db_session, status="queued"):
    notification = Notification(
        recipient="+919876543210",
        message="NotifyFlow SMS consumer test",
        priority="normal",
        status=status,
        provider_attempts=0,
    )
    db_session.add(notification)
    db_session.flush()
    return notification


def test_schedule_retry_publishes_incremented_retry_count(
    monkeypatch,
):
    calls = []

    async def fake_forward_and_ack(
        message,
        publisher_channel,
        destination,
        extra_headers,
    ):
        calls.append((destination, extra_headers))
        return True

    monkeypatch.setattr(
        consumer,
        "forward_and_ack",
        fake_forward_and_ack,
    )

    message = FakeMessage()

    asyncio.run(
        consumer.schedule_retry(
            message,
            object(),
            retry_count=0,
            reason="Temporary provider failure",
            notification_id=123,
        )
    )

    assert calls == [
        (
            consumer.RETRY_QUEUE,
            {"x-retry-count": 1},
        )
    ]


def test_retry_exhaustion_marks_failed_and_sends_to_dlq(
    monkeypatch,
    db_session,
):
    bind_test_sessions(monkeypatch, db_session)

    notification = create_notification(db_session)
    calls = []

    async def fake_send_to_dlq(message, channel, reason):
        calls.append((message, reason))

    monkeypatch.setattr(
        consumer,
        "send_to_dlq",
        fake_send_to_dlq,
    )

    message = FakeMessage()

    asyncio.run(
        consumer.schedule_retry(
            message,
            object(),
            retry_count=2,
            reason="Provider unavailable",
            notification_id=notification.id,
        )
    )

    db_session.refresh(notification)

    assert notification.status == "failed"
    assert notification.provider_status == "retry_exhausted"
    assert notification.failure_reason == "Provider unavailable"

    assert len(calls) == 1
    assert calls[0][0] is message
    assert "Maximum processing attempts reached: 3" in calls[0][1]


def test_forward_and_ack_requeues_original_on_publish_failure():
    message = FakeMessage()

    class BrokenExchange:
        async def publish(self, *args, **kwargs):
            raise RuntimeError("RabbitMQ publish failed")

    class FakeChannel:
        default_exchange = BrokenExchange()

    result = asyncio.run(
        consumer.forward_and_ack(
            message,
            FakeChannel(),
            consumer.RETRY_QUEUE,
            {"x-retry-count": 1},
        )
    )

    assert result is False
    assert message.acked is False
    assert message.nacked is True

def test_process_message_persists_provider_success_and_acks(
    monkeypatch, db_session
):
    bind_test_sessions(monkeypatch, db_session)

    notification = create_notification(db_session)

    message = FakeMessage(message_id="sms-success-event-001")
    message.body = (
        b'{"notification_id": '
        + str(notification.id).encode()
        + b', "recipient": "+919876543210", '
        b'"message": "NotifyFlow SMS consumer test", '
        b'"priority": "normal"}'
    )

    class SuccessfulProvider:
        def __init__(self):
            self.calls = []

        async def send(
            self, recipient, message, idempotency_key, attempt_number=1
        ):
            self.calls.append({
                "recipient": recipient,
                "idempotency_key": idempotency_key,
                "attempt_number": attempt_number,
            })

            return ProviderSendResult(
                "mock",
                "mock-sms-success-001",
                "accepted",
            )

    provider = SuccessfulProvider()

    asyncio.run(
        consumer.process_message(message, object(), provider)
    )

    db_session.refresh(notification)

    assert notification.status == "sent"
    assert notification.provider_name == "mock"
    assert notification.provider_message_id == "mock-sms-success-001"
    assert notification.provider_status == "accepted"
    assert notification.provider_attempts == 1

    inbox_record = db_session.get(
        ConsumerInbox, "sms-success-event-001"
    )

    assert inbox_record is not None
    assert inbox_record.notification_id == notification.id

    assert message.acked is True

    assert provider.calls == [{
        "recipient": "+919876543210",
        "idempotency_key": f"notifyflow-notification-{notification.id}",
        "attempt_number": 1,
    }]

def test_process_message_schedules_retry_on_transient_provider_failure(
    monkeypatch, db_session
):
    bind_test_sessions(monkeypatch, db_session)

    notification = create_notification(db_session)

    message = FakeMessage(message_id="sms-transient-event-001")
    message.body = (
        b'{"notification_id": '
        + str(notification.id).encode()
        + b', "recipient": "+919876543210", '
        b'"message": "NotifyFlow SMS consumer test", '
        b'"priority": "normal"}'
    )

    retry_calls = []

    async def fake_schedule_retry(
        original_message,
        publisher_channel,
        retry_count,
        reason,
        notification_id,
    ):
        retry_calls.append({
            "message": original_message,
            "retry_count": retry_count,
            "reason": reason,
            "notification_id": notification_id,
        })

    monkeypatch.setattr(
        consumer, "schedule_retry", fake_schedule_retry
    )

    class FailingProvider:
        async def send(
            self, recipient, message, idempotency_key, attempt_number=1
        ):
            raise TransientProviderError("Temporary provider outage")

    asyncio.run(
        consumer.process_message(
            message, object(), FailingProvider()
        )
    )

    db_session.refresh(notification)

    assert notification.provider_status == "retryable_error"
    assert notification.failure_reason == "Temporary provider outage"
    assert notification.provider_attempts == 1
    assert notification.status == "processing"

    assert len(retry_calls) == 1
    assert retry_calls[0]["message"] is message
    assert retry_calls[0]["retry_count"] == 0
    assert retry_calls[0]["notification_id"] == notification.id
    assert "Temporary provider outage" in retry_calls[0]["reason"]

    assert message.acked is False

def test_process_message_persists_permanent_provider_failure_and_acks(
    monkeypatch, db_session
):
    bind_test_sessions(monkeypatch, db_session)

    notification = create_notification(db_session)

    message = FakeMessage(message_id="sms-permanent-event-001")
    message.body = (
        b'{"notification_id": '
        + str(notification.id).encode()
        + b', "recipient": "+919876543210", '
        b'"message": "NotifyFlow SMS consumer test", '
        b'"priority": "normal"}'
    )

    async def unexpected_retry(*args, **kwargs):
        raise AssertionError(
            "Permanent provider failure must not schedule a retry"
        )

    monkeypatch.setattr(
        consumer, "schedule_retry", unexpected_retry
    )

    class PermanentFailingProvider:
        async def send(
            self, recipient, message, idempotency_key, attempt_number=1
        ):
            raise PermanentProviderError(
                "Invalid recipient number"
            )

    asyncio.run(
        consumer.process_message(
            message, object(), PermanentFailingProvider()
        )
    )

    db_session.refresh(notification)

    assert notification.status == "failed"
    assert notification.provider_status == "rejected"
    assert notification.provider_name == consumer.settings.SMS_PROVIDER
    assert notification.failure_reason == "Invalid recipient number"
    assert notification.failed_at is not None
    assert notification.provider_attempts == 1

    inbox_record = (
        db_session.query(ConsumerInbox)
        .filter_by(event_id="sms-permanent-event-001")
        .first()
    )

    assert inbox_record is not None
    assert inbox_record.notification_id == notification.id

    assert message.acked is True
    assert message.nacked is False

def test_permanent_provider_failure_schedules_retry_when_persistence_fails(
    monkeypatch, db_session
):
    bind_test_sessions(monkeypatch, db_session)

    notification = create_notification(db_session)

    message = FakeMessage(message_id="sms-permanent-db-failure-001")
    message.body = (
        b'{"notification_id": '
        + str(notification.id).encode()
        + b', "recipient": "+919876543210", '
        b'"message": "NotifyFlow SMS consumer test", '
        b'"priority": "normal"}'
    )

    real_session_local = consumer.SessionLocal

    class FailSecondTransaction:
        def __init__(self):
            self.calls = 0

        def begin(self):
            self.calls += 1

            if self.calls == 2:
                raise RuntimeError(
                    "Simulated database persistence failure"
                )

            return real_session_local.begin()

    failing_session_local = FailSecondTransaction()

    monkeypatch.setattr(
        consumer, "SessionLocal", failing_session_local
    )

    retry_calls = []

    async def fake_schedule_retry(
        original_message,
        publisher_channel,
        retry_count,
        reason,
        notification_id,
    ):
        retry_calls.append({
            "message": original_message,
            "retry_count": retry_count,
            "reason": reason,
            "notification_id": notification_id,
        })

    monkeypatch.setattr(
        consumer, "schedule_retry", fake_schedule_retry
    )

    class PermanentFailingProvider:
        async def send(
            self, recipient, message, idempotency_key, attempt_number=1
        ):
            raise PermanentProviderError("Invalid recipient number")

    asyncio.run(
        consumer.process_message(
            message, object(), PermanentFailingProvider()
        )
    )

    db_session.refresh(notification)

    # First transaction succeeded; permanent-failure transaction failed.
    assert failing_session_local.calls == 2
    assert notification.status == "processing"
    assert notification.provider_attempts == 1
    assert notification.provider_status != "rejected"

    # The consumer must schedule a retry.
    assert len(retry_calls) == 1
    assert retry_calls[0]["message"] is message
    assert retry_calls[0]["retry_count"] == 0
    assert retry_calls[0]["notification_id"] == notification.id
    assert "Simulated database persistence failure" in (
        retry_calls[0]["reason"]
    )

    # The original RabbitMQ message must not be acknowledged.
    assert message.acked is False


def test_process_message_sends_malformed_json_to_dlq(monkeypatch):
    message = FakeMessage(
        message_id="sms-malformed-json-test-001"
    )
    message.body = b"{"

    dlq_calls = []

    async def fake_send_to_dlq(
        original_message,
        publisher_channel,
        reason,
    ):
        dlq_calls.append({
            "message": original_message,
            "channel": publisher_channel,
            "reason": reason,
        })

    monkeypatch.setattr(
        consumer,
        "send_to_dlq",
        fake_send_to_dlq,
    )

    channel = object()

    asyncio.run(
        consumer.process_message(
            message,
            channel,
            provider=object(),
        )
    )

    assert len(dlq_calls) == 1
    assert dlq_calls[0]["message"] is message
    assert dlq_calls[0]["channel"] is channel
    assert "Expecting property name" in dlq_calls[0]["reason"]

    # process_message delegates acknowledgement to send_to_dlq.
    assert message.acked is False
    assert message.nacked is False


def test_connect_to_rabbitmq_retries_after_initial_failure(monkeypatch):
    calls = {"connect": 0}
    delays = []
    expected_connection = object()

    async def fake_connect_robust(**kwargs):
        calls["connect"] += 1

        if calls["connect"] < 4:
            raise OSError("Simulated RabbitMQ connection failure")

        return expected_connection

    async def fake_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(
        consumer.aio_pika,
        "connect_robust",
        fake_connect_robust,
    )
    monkeypatch.setattr(
        consumer.asyncio,
        "sleep",
        fake_sleep,
    )

    connection = asyncio.run(consumer.connect_to_rabbitmq())

    assert connection is expected_connection
    assert calls["connect"] == 4
    assert delays == [5, 5, 5]
