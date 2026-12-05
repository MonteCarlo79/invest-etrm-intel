############################################
# Weekly market & opportunity brief (option engine, Stage 1)
#
# One-shot Fargate task on an EventBridge cron (Sunday 20:00 UTC = Monday
# 04:00 CST). Runs services/option_engine/run_weekly_brief.py: snapshot
# screen → signal cards → trading cards → investment sweep + IRR ranking →
# upsert reports.weekly_brief (Hermes sends the Feishu card from the row).
# Image is the deal-structurer repo's :latest, so app deploys carry the runner.
############################################

resource "aws_ecs_task_definition" "weekly_brief" {
  family                   = "${var.name}-weekly-brief"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  # batch.run_screen (Monte-Carlo DP per cell) is the heavy stage; sized as
  # the nodal writer.
  cpu    = "1024"
  memory = "4096"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name = "weekly-brief"
      # Always :latest — deal-structurer deploys bypass terraform, so a pinned
      # tag goes stale and the ECR keep-5 lifecycle deletes it (nodal writer
      # lesson).
      image   = replace(var.image_deal_structurer, "/:[^:/]+$/", ":latest")
      command = ["python", "-m", "services.option_engine.run_weekly_brief"]
      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        { name = "ANTHROPIC_API_KEY", value = var.anthropic_api_key },
        { name = "BEDROCK_REGION", value = "us-east-1" },
        { name = "AWS_REGION", value = var.region },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "weekly-brief"
        }
      }
    }
  ])
}

resource "aws_cloudwatch_event_rule" "weekly_brief" {
  name                = "${var.name}-weekly-brief"
  description         = "Weekly market & opportunity brief: scans, cards, IRR ranking -> reports.weekly_brief"
  schedule_expression = "cron(0 20 ? * SUN *)" # Monday 04:00 Asia/Shanghai
}

resource "aws_iam_role" "weekly_brief_scheduler" {
  name = "${var.name}-weekly-brief-scheduler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "weekly_brief_scheduler" {
  name = "${var.name}-weekly-brief-scheduler"
  role = aws_iam_role.weekly_brief_scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = "ecs:RunTask"
        # Any revision of the family (image deploys register revisions
        # outside terraform; pinning one revision denied runs — nodal writer
        # 2026-11-06..09).
        Resource = "${aws_ecs_task_definition.weekly_brief.arn_without_revision}:*"
      },
      {
        Effect   = "Allow"
        Action   = "iam:PassRole"
        Resource = [aws_iam_role.task_execution.arn, aws_iam_role.task_role.arn]
      }
    ]
  })
}

resource "aws_cloudwatch_event_target" "weekly_brief" {
  rule     = aws_cloudwatch_event_rule.weekly_brief.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.weekly_brief_scheduler.arn

  ecs_target {
    # Family ARN (no revision): resolves to the latest ACTIVE revision.
    task_definition_arn = aws_ecs_task_definition.weekly_brief.arn_without_revision
    launch_type         = "FARGATE"
    # Same as nodal_writer.tf: these subnets have no NAT route, so the task
    # needs a public IP to reach ECR.
    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = true
    }
  }
}
