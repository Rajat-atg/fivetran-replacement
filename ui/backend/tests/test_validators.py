from __future__ import annotations

from app.services.validators import normalize_topic_name, validate_sqs_queue


def test_normalize_topic_name_when_short():
    assert (
        normalize_topic_name("proj-1", "topic-a")
        == "projects/proj-1/topics/topic-a"
    )


def test_validate_sqs_queue_uses_url(monkeypatch):
    class FakeSqsClient:
        def get_queue_attributes(self, QueueUrl, AttributeNames):
            assert QueueUrl == "https://sqs.us-east-1.amazonaws.com/123/q1"
            return {"Attributes": {"QueueArn": "arn:aws:sqs:...", "ApproximateNumberOfMessages": "3"}}

    monkeypatch.setattr(
        "app.services.validators.boto3.client",
        lambda *args, **kwargs: FakeSqsClient(),
    )

    result = validate_sqs_queue(
        aws_access_key_id="x",
        aws_secret_access_key="y",
        aws_region="us-east-1",
        sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123/q1",
    )
    assert result["approx_messages"] == "3"
