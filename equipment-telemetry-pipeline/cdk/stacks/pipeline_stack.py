"""
Equipment Telemetry Pipeline - AWS CDK Stack
Provisions: Kinesis, Lambda, S3, DynamoDB, SNS, SQS, RDS, CloudWatch
"""

from aws_cdk import (
    Stack, Duration, RemovalPolicy, CfnOutput,
    aws_kinesis as kinesis,
    aws_s3 as s3,
    aws_dynamodb as dynamodb,
    aws_lambda as lambda_,
    aws_lambda_event_sources as event_sources,
    aws_sns as sns,
    aws_sns_subscriptions as subscriptions,
    aws_sqs as sqs,
    aws_rds as rds,
    aws_ec2 as ec2,
    aws_iam as iam,
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_logs as logs,
)
from constructs import Construct
import os


class EquipmentTelemetryPipelineStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ─────────────────────────────────────────────────────────────────
        # KINESIS DATA STREAM  (1 shard, free-tier-eligible first 12 months)
        # ─────────────────────────────────────────────────────────────────
        telemetry_stream = kinesis.Stream(
            self, "TelemetryStream",
            stream_name="equipment-telemetry-stream",
            shard_count=1,
            retention_period=Duration.hours(24),
        )

        # ─────────────────────────────────────────────────────────────────
        # S3 BUCKET  – raw telemetry archive (free tier: 5 GB)
        # ─────────────────────────────────────────────────────────────────
        raw_bucket = s3.Bucket(
            self, "TelemetryRawBucket",
            bucket_name=f"equipment-telemetry-raw-{self.account}-{self.region}",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
            versioned=False,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="expire-raw-after-30-days",
                    expiration=Duration.days(30),
                    enabled=True,
                )
            ],
        )

        # ─────────────────────────────────────────────────────────────────
        # DYNAMODB TABLE  – validated telemetry records (free tier: 25 GB)
        # ─────────────────────────────────────────────────────────────────
        telemetry_table = dynamodb.Table(
            self, "TelemetryTable",
            table_name="equipment_telemetry",
            partition_key=dynamodb.Attribute(
                name="equipment_id",
                type=dynamodb.AttributeType.STRING,
            ),
            sort_key=dynamodb.Attribute(
                name="timestamp",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.DESTROY,
            time_to_live_attribute="ttl",
        )

        # GSI: query by anomaly status
        telemetry_table.add_global_secondary_index(
            index_name="anomaly-index",
            partition_key=dynamodb.Attribute(
                name="is_anomaly",
                type=dynamodb.AttributeType.STRING,
            ),
            sort_key=dynamodb.Attribute(
                name="timestamp",
                type=dynamodb.AttributeType.STRING,
            ),
        )

        # ─────────────────────────────────────────────────────────────────
        # SNS TOPIC  – equipment alerts (free tier: 1M publishes/month)
        # ─────────────────────────────────────────────────────────────────
        alert_topic = sns.Topic(
            self, "AlertTopic",
            topic_name="equipment-alerts",
            display_name="Equipment Telemetry Alerts",
        )

        # ─────────────────────────────────────────────────────────────────
        # SQS QUEUES  – alert processing with DLQ (free tier: 1M req/month)
        # ─────────────────────────────────────────────────────────────────
        alert_dlq = sqs.Queue(
            self, "AlertDLQ",
            queue_name="equipment-alert-dlq",
            retention_period=Duration.days(14),
        )

        alert_queue = sqs.Queue(
            self, "AlertQueue",
            queue_name="equipment-alert-queue",
            visibility_timeout=Duration.seconds(300),
            retention_period=Duration.days(4),
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=3,
                queue=alert_dlq,
            ),
        )

        # Wire SNS → SQS subscription
        alert_topic.add_subscription(
            subscriptions.SqsSubscription(
                alert_queue,
                raw_message_delivery=False,
            )
        )

        # ─────────────────────────────────────────────────────────────────
        # VPC  – minimal, no NAT (public subnets only to avoid NAT cost)
        # ─────────────────────────────────────────────────────────────────
        vpc = ec2.Vpc(
            self, "TelemetryVpc",
            vpc_name="equipment-telemetry-vpc",
            max_azs=2,
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,
                )
            ],
        )

        # ─────────────────────────────────────────────────────────────────
        # RDS POSTGRESQL  – alert history store (free tier: db.t3.micro)
        # NOTE: publicly_accessible=True for demo so Lambda (outside VPC)
        #       can connect. In production, use VPC + RDS Proxy.
        # ─────────────────────────────────────────────────────────────────
        rds_sg = ec2.SecurityGroup(
            self, "RdsSecurityGroup",
            vpc=vpc,
            description="RDS PostgreSQL – DEMO: restrict in production",
            allow_all_outbound=True,
        )
        # Allow PostgreSQL from anywhere – DEMO ONLY
        rds_sg.add_ingress_rule(
            peer=ec2.Peer.any_ipv4(),
            connection=ec2.Port.tcp(5432),
            description="Allow PostgreSQL access – restrict in production",
        )

        db_credentials = rds.Credentials.from_generated_secret(
            "dbadmin",
            secret_name="equipment-telemetry/rds-credentials",
        )

        alerts_db = rds.DatabaseInstance(
            self, "AlertsDB",
            instance_identifier="equipment-alerts-db",
            engine=rds.DatabaseInstanceEngine.postgres(
                version=rds.PostgresEngineVersion.VER_15_4,
            ),
            instance_type=ec2.InstanceType.of(
                ec2.InstanceClass.T3, ec2.InstanceSize.MICRO,
            ),
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PUBLIC,
            ),
            security_groups=[rds_sg],
            credentials=db_credentials,
            database_name="telemetry_alerts",
            publicly_accessible=True,   # DEMO CONFIG
            deletion_protection=False,
            removal_policy=RemovalPolicy.DESTROY,
            backup_retention=Duration.days(0),
            delete_automated_backups=True,
            multi_az=False,
        )

        # ─────────────────────────────────────────────────────────────────
        # LAMBDA LAYER  – shared utilities (boto3 is built-in; pg8000 needed)
        # We bundle pg8000 into each Lambda package via build script.
        # ─────────────────────────────────────────────────────────────────

        # ─────────────────────────────────────────────────────────────────
        # LAMBDA #1 – KINESIS PROCESSOR
        # Reads from Kinesis, validates, writes DynamoDB + S3, alerts via SNS
        # ─────────────────────────────────────────────────────────────────
        kinesis_fn = lambda_.Function(
            self, "KinesisProcessor",
            function_name="equipment-kinesis-processor",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="handler.handler",
            code=lambda_.Code.from_asset(
                "../src/lambda/kinesis_processor"
            ),
            timeout=Duration.seconds(60),
            memory_size=256,
            environment={
                "DYNAMODB_TABLE":            telemetry_table.table_name,
                "S3_BUCKET":                 raw_bucket.bucket_name,
                "SNS_TOPIC_ARN":             alert_topic.topic_arn,
                "ANOMALY_THRESHOLD_TEMP":    "90",
                "ANOMALY_THRESHOLD_VIB":     "8.0",
                "ANOMALY_THRESHOLD_PRESS":   "300",
                "LOG_LEVEL":                 "INFO",
            },
            log_retention=logs.RetentionDays.ONE_WEEK,
        )

        # Permissions
        telemetry_stream.grant_read(kinesis_fn)
        telemetry_table.grant_write_data(kinesis_fn)
        raw_bucket.grant_write(kinesis_fn)
        alert_topic.grant_publish(kinesis_fn)

        # CloudWatch custom metrics
        kinesis_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
            )
        )

        # Kinesis event source
        kinesis_fn.add_event_source(
            event_sources.KinesisEventSource(
                telemetry_stream,
                starting_position=lambda_.StartingPosition.TRIM_HORIZON,
                batch_size=10,
                bisect_batch_on_error=True,
                retry_attempts=3,
                max_batching_window=Duration.seconds(5),
            )
        )

        # ─────────────────────────────────────────────────────────────────
        # LAMBDA #2 – SQS PROCESSOR
        # Reads alerts from SQS, persists to RDS PostgreSQL
        # ─────────────────────────────────────────────────────────────────
        sqs_fn = lambda_.Function(
            self, "SqsProcessor",
            function_name="equipment-sqs-processor",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="handler.handler",
            code=lambda_.Code.from_asset(
                "../src/lambda/sqs_processor"
            ),
            timeout=Duration.seconds(60),
            memory_size=256,
            environment={
                "DB_SECRET_ARN": alerts_db.secret.secret_arn,
                "DB_HOST":       alerts_db.db_instance_endpoint_address,
                "DB_PORT":       "5432",
                "DB_NAME":       "telemetry_alerts",
                "LOG_LEVEL":     "INFO",
            },
            log_retention=logs.RetentionDays.ONE_WEEK,
        )

        # Permissions
        alert_queue.grant_consume_messages(sqs_fn)
        alerts_db.secret.grant_read(sqs_fn)

        # SQS event source
        sqs_fn.add_event_source(
            event_sources.SqsEventSource(
                alert_queue,
                batch_size=5,
                report_batch_item_failures=True,
            )
        )

        # ─────────────────────────────────────────────────────────────────
        # LAMBDA #3 – RDS INIT  (invoked once after deploy to create tables)
        # ─────────────────────────────────────────────────────────────────
        rds_init_fn = lambda_.Function(
            self, "RdsInit",
            function_name="equipment-rds-init",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="handler.handler",
            code=lambda_.Code.from_asset(
                "../src/lambda/rds_init"
            ),
            timeout=Duration.minutes(5),
            memory_size=256,
            environment={
                "DB_SECRET_ARN": alerts_db.secret.secret_arn,
                "DB_HOST":       alerts_db.db_instance_endpoint_address,
                "DB_PORT":       "5432",
                "DB_NAME":       "telemetry_alerts",
            },
            log_retention=logs.RetentionDays.ONE_WEEK,
        )
        alerts_db.secret.grant_read(rds_init_fn)

        # ─────────────────────────────────────────────────────────────────
        # CLOUDWATCH  – Dashboard + Alarms
        # ─────────────────────────────────────────────────────────────────

        # Alarm: Kinesis processor errors spike
        kinesis_error_alarm = cloudwatch.Alarm(
            self, "KinesisErrorAlarm",
            alarm_name="equipment-kinesis-processor-errors",
            alarm_description="Kinesis processor Lambda error rate > threshold",
            metric=kinesis_fn.metric_errors(
                period=Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=5,
            evaluation_periods=2,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        kinesis_error_alarm.add_alarm_action(cw_actions.SnsAction(alert_topic))

        # Alarm: SQS queue depth growing
        queue_depth_alarm = cloudwatch.Alarm(
            self, "QueueDepthAlarm",
            alarm_name="equipment-alert-queue-depth",
            alarm_description="Alert queue has too many unprocessed messages",
            metric=alert_queue.metric_approximate_number_of_messages_visible(
                period=Duration.minutes(5),
            ),
            threshold=100,
            evaluation_periods=3,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )

        # Alarm: DLQ receiving messages
        dlq_alarm = cloudwatch.Alarm(
            self, "DLQAlarm",
            alarm_name="equipment-alert-dlq-messages",
            alarm_description="Messages appearing in DLQ – investigate SQS processor",
            metric=alert_dlq.metric_approximate_number_of_messages_visible(
                period=Duration.minutes(5),
            ),
            threshold=1,
            evaluation_periods=1,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        dlq_alarm.add_alarm_action(cw_actions.SnsAction(alert_topic))

        # Dashboard
        dashboard = cloudwatch.Dashboard(
            self, "TelemetryDashboard",
            dashboard_name="EquipmentTelemetryPipeline",
        )
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Lambda Invocations",
                width=12,
                left=[
                    kinesis_fn.metric_invocations(period=Duration.minutes(1)),
                    sqs_fn.metric_invocations(period=Duration.minutes(1)),
                ],
            ),
            cloudwatch.GraphWidget(
                title="Lambda Errors & Throttles",
                width=12,
                left=[
                    kinesis_fn.metric_errors(period=Duration.minutes(1)),
                    sqs_fn.metric_errors(period=Duration.minutes(1)),
                ],
                right=[
                    kinesis_fn.metric_throttles(period=Duration.minutes(1)),
                ],
            ),
        )
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Kinesis – Incoming Records",
                width=12,
                left=[
                    telemetry_stream.metric_incoming_records(period=Duration.minutes(1)),
                ],
            ),
            cloudwatch.GraphWidget(
                title="SQS – Queue Depth",
                width=12,
                left=[
                    alert_queue.metric_approximate_number_of_messages_visible(
                        period=Duration.minutes(1)
                    ),
                    alert_dlq.metric_approximate_number_of_messages_visible(
                        period=Duration.minutes(1)
                    ),
                ],
            ),
        )

        # ─────────────────────────────────────────────────────────────────
        # STACK OUTPUTS
        # ─────────────────────────────────────────────────────────────────
        CfnOutput(self, "KinesisStreamName",
                  value=telemetry_stream.stream_name,
                  description="Kinesis stream name – used by telemetry producer")
        CfnOutput(self, "S3BucketName",
                  value=raw_bucket.bucket_name,
                  description="S3 bucket for raw telemetry archives")
        CfnOutput(self, "DynamoDBTableName",
                  value=telemetry_table.table_name,
                  description="DynamoDB table for validated records")
        CfnOutput(self, "SNSTopicArn",
                  value=alert_topic.topic_arn,
                  description="SNS topic for equipment alerts")
        CfnOutput(self, "SQSQueueUrl",
                  value=alert_queue.queue_url,
                  description="SQS alert queue URL")
        CfnOutput(self, "SQSDLQUrl",
                  value=alert_dlq.queue_url,
                  description="SQS dead-letter queue URL")
        CfnOutput(self, "RDSEndpoint",
                  value=alerts_db.db_instance_endpoint_address,
                  description="RDS PostgreSQL endpoint")
        CfnOutput(self, "DBSecretArn",
                  value=alerts_db.secret.secret_arn,
                  description="Secrets Manager ARN for DB credentials")
        CfnOutput(self, "RDSInitFunctionName",
                  value=rds_init_fn.function_name,
                  description="Lambda to invoke once after deploy to create DB tables")
        CfnOutput(self, "CloudWatchDashboardUrl",
                  value=f"https://console.aws.amazon.com/cloudwatch/home?region={self.region}#dashboards:name=EquipmentTelemetryPipeline",
                  description="CloudWatch monitoring dashboard")
