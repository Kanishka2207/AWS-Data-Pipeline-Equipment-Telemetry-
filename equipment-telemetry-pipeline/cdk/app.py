#!/usr/bin/env python3
import aws_cdk as cdk
from stacks.pipeline_stack import EquipmentTelemetryPipelineStack

app = cdk.App()

EquipmentTelemetryPipelineStack(
    app,
    "EquipmentTelemetryPipeline",
    env=cdk.Environment(
        account=app.node.try_get_context("account"),
        region=app.node.try_get_context("region") or "us-east-1",
    ),
    description="End-to-end serverless equipment telemetry pipeline: Kinesis → Lambda → DynamoDB/S3/SNS → SQS → RDS, with CloudWatch monitoring",
)

app.synth()
