#!/bin/sh
# LocalStack ready-hook. Creates the alert topic and a queue subscribed to it,
# so a developer can read what the app published without the mail server.
# Production creates the topic in Terraform and does not use this script.
# The queue policy lets SNS deliver. Without it the subscribe call succeeds
# and the messages never arrive.
set -eu
awslocal sns create-topic --name email-service-alerts
awslocal sqs create-queue --queue-name email-service-alerts
QUEUE_URL=$(awslocal sqs get-queue-url --queue-name email-service-alerts --output text --query QueueUrl)
cat > /tmp/alerts-queue-attrs.json << 'EOF'
{
  "Policy": "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"sqs:SendMessage\",\"Resource\":\"arn:aws:sqs:us-east-1:000000000000:email-service-alerts\"}]}"
}
EOF
awslocal sqs set-queue-attributes --queue-url "$QUEUE_URL" --attributes file:///tmp/alerts-queue-attrs.json
awslocal sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:000000000000:email-service-alerts \
  --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:000000000000:email-service-alerts
echo "alert topic email-service-alerts ready"
