"""Start a new ECS deployment after the database password changes.

RDS stores the master password in Secrets Manager and rotates it. ECS copies
that password into the container only when a task starts, so a running task
keeps the old value. This function runs when Secrets Manager moves the
AWSCURRENT label, which is the moment the new password is the one a new task
will read.
"""

import os

import boto3


def handler(event, context):
    # The event is only a signal. The new task reads the secret itself.
    print("database password AWSCURRENT moved; forcing a new ECS deployment")
    boto3.client("ecs").update_service(
        cluster=os.environ["ECS_CLUSTER"],
        service=os.environ["ECS_SERVICE"],
        forceNewDeployment=True,
    )
