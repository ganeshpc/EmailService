#!/bin/sh
# LocalStack ready-hook. Creates the one attachments bucket the service reads.
# Publishers upload under <sourceService>/. The 30-day lifecycle rule is applied
# by Terraform in AWS, not here and not by the application.
set -eu
awslocal s3 mb s3://email-attachments || true
echo "bucket email-attachments ready"
