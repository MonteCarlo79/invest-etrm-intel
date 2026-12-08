provider "aws" {
  region = var.region
}

data "aws_caller_identity" "current" {}

locals {
  tags = {
    Project = var.name
  }

  log_group = "/ecs/${var.name}"

  # Constructed DSN used by services that don't have an explicit pgurl override
  db_pgurl = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"

  # PnL attribution routing helpers
  pnl_attribution_base_path = trim(var.pnl_attribution_path, "/")
  pnl_attribution_route_patterns = [
    "/${trim(var.pnl_attribution_path, "/")}",
    "/${trim(var.pnl_attribution_path, "/")}/",
    "/${trim(var.pnl_attribution_path, "/")}/*",
  ]
}

# -------------------------
# CloudWatch Logs
# -------------------------
resource "aws_cloudwatch_log_group" "ecs" {
  name              = local.log_group
  retention_in_days = 7
  tags              = local.tags
}

# -------------------------
# S3 for uploads (Fargate-safe storage)
# -------------------------
resource "aws_s3_bucket" "uploads" {
  bucket = var.uploads_bucket_name
  tags   = local.tags
}

resource "aws_s3_bucket_public_access_block" "uploads" {
  bucket                  = aws_s3_bucket.uploads.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "uploads" {
  bucket = aws_s3_bucket.uploads.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "uploads" {
  bucket = aws_s3_bucket.uploads.id
  rule {
    id     = "expire-alb-logs"
    status = "Enabled"
    filter { prefix = "alb/" }
    expiration { days = 7 }
  }
}

# -------------------------
# Networking: Security Groups
# -------------------------
# ALB SG: allow inbound 80 from internet, outbound all
resource "aws_security_group" "alb" {
  name        = "${var.name}-alb-sg"
  description = "ALB SG"
  vpc_id      = var.vpc_id
  tags        = local.tags

  ingress {
     description = "HTTPS"
     from_port   = 443
     to_port     = 443
     protocol    = "tcp"
     cidr_blocks = ["0.0.0.0/0"]
   
    #    cidr_blocks = [ "138.113.14.246/32", "223.104.5.51/32", "39.144.40.138/32", "103.130.145.210/32"]
  }

  ingress {
     description = "HTTP"
     from_port   = 80
     to_port     = 80
     protocol    = "tcp"
     cidr_blocks = ["0.0.0.0/0"]
   }
  egress {
    description = "All outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ECS tasks SG: allow inbound from ALB only on both ports; outbound all
resource "aws_security_group" "ecs_tasks" {
  name        = "${var.name}-ecs-tasks-sg"
  description = "ECS tasks SG"
  vpc_id      = var.vpc_id
  tags        = local.tags

  ingress {
    description     = "Hermes FastAPI from ALB"
    from_port       = 8000
    to_port         = 8000
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  ingress {
    description     = "Streamlit services from ALB"
    from_port       = 8500
    to_port         = 8530
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  egress {
    description = "All outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# RDS SG: allow 5432 from ECS tasks SG only
resource "aws_security_group" "rds" {
  name        = "${var.name}-rds-sg"
  description = "RDS SG"
  vpc_id      = var.vpc_id
  tags        = local.tags

  ingress {
    description     = "Postgres from ECS tasks"
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.ecs_tasks.id]
  }

  egress {
    description = "All outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  # Laptop/developer CIDR rules are added manually in AWS and must not be
  # removed by Terraform. Add or remove them directly in the AWS console.
  lifecycle {
    ignore_changes = [ingress]
  }
}

# -------------------------
# RDS Postgres (private)
# -------------------------
resource "aws_db_subnet_group" "pg" {
  name       = "${var.name}-pg-subnets"
  subnet_ids = var.private_subnet_ids
  tags       = local.tags
}

resource "aws_db_instance" "pg" {
  identifier                   = "${var.name}-pg"
  engine                       = "postgres"
  engine_version               = "18.3"
  instance_class               = var.db_instance_class
  allocated_storage            = 400     # 2026-12-08: 281 -> 400 GB; gp3 >= 400 GB gives 12000 IOPS / 500 MB/s baseline (was 3000 / 125)
  storage_type                 = "gp3"   # was gp2; gp3 saves ~$1.90/month, same 3000 IOPS, in-place change
  iops                         = 12000   # gp3 >= 400 GB: included baseline (minimum allowed)
  storage_throughput           = 500     # MB/s, included baseline at >= 400 GB
  db_name                      = var.db_name
  username                     = var.db_username
  password                     = var.db_password
  port                         = 5432
  publicly_accessible          = true
  multi_az                     = false
  storage_encrypted            = true
  skip_final_snapshot          = true
  deletion_protection          = false
  db_subnet_group_name         = aws_db_subnet_group.pg.name
  vpc_security_group_ids       = [aws_security_group.rds.id]
  tags                         = local.tags
  backup_retention_period      = 7
  performance_insights_enabled = true
  max_allocated_storage        = 1000   # storage auto-scaling cap; set in AWS, reconciled here
  apply_immediately            = true   # 2026-08-07: instance changes apply now, not at the weekly window
}

# -------------------------
# ALB + Target Groups + Listener Rules
# -------------------------
resource "aws_lb" "app" {
  name               = "${var.name}-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = var.public_subnet_ids
  idle_timeout       = 300
  tags               = local.tags
  access_logs {
    bucket  = aws_s3_bucket.uploads.bucket
    prefix  = "alb"
    enabled = true
  }
}

resource "aws_lb_listener_rule" "signed_out_page" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 3

  action {
    type = "fixed-response"

    fixed_response {
      content_type = "text/html"
      status_code  = "200"
      message_body = <<EOF
<html>
  <head><title>Signed Out</title></head>
  <body style="font-family: Arial, sans-serif; padding: 40px;">
    <h2>You have been signed out.</h2>
    <p><a href="/portal/">Sign in again</a></p>
  </body>
</html>
EOF
    }
  }

  condition {
    path_pattern {
      values = ["/signed-out"]
    }
  }
}

resource "aws_lb_target_group" "bess_map" {
  name_prefix = "tgmap-"
  port        = 8503
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  lifecycle {
    create_before_destroy = true
  }
  health_check {
    path                = "/bess-map/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = local.tags
}

resource "aws_lb_target_group" "uploader" {
  count       = var.enable_uploader_service ? 1 : 0
  name_prefix = "tgupl-"
  port        = 8501
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  lifecycle {
    create_before_destroy = true
  }

  health_check {
    path                = "/uploader/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = local.tags
}


resource "aws_lb_target_group" "inner_mongolia" {
  name_prefix = "tgim-"
  port        = 8504
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/inner-mongolia/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  lifecycle {
    create_before_destroy = true
  }
  tags = local.tags
}


resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.app.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-Res-PQ-2025-09"
  certificate_arn   = var.acm_certificate_arn

  default_action {
    type = "authenticate-cognito"

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  default_action {
    type = "fixed-response"

    fixed_response {
      content_type = "text/plain"
      message_body = "Not Found"
      status_code  = "404"
    }
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.app.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "redirect"

    redirect {
      protocol    = "HTTPS"
      port        = "443"
      host        = "#{host}"
      path        = "/portal/"
      query       = "#{query}"
      status_code = "HTTP_302"
    }
  }
}

resource "aws_lb_listener_rule" "root_redirect_to_portal" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 2

  action {
    type = "redirect"

    redirect {
      protocol    = "HTTPS"
      port        = "443"
      host        = "#{host}"
      path        = "/portal/"
      query       = "#{query}"
      status_code = "HTTP_302"
    }
  }

  condition {
    path_pattern {
      values = ["/"]
    }
  }
}

resource "aws_lb_listener_rule" "portal_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 5

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.portal.arn
  }

  condition {
    path_pattern {
      values = ["/portal", "/portal/", "/portal/*"]
    }
  }
}

resource "aws_lb_listener_rule" "uploader_path" {
  count        = var.enable_uploader_service ? 1 : 0
  listener_arn = aws_lb_listener.https.arn
  priority     = 10

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.uploader[0].arn
  }

  condition {
    path_pattern {
      values = ["/uploader", "/uploader/", "/uploader/*"]
    }
  }
}
resource "aws_lb_listener_rule" "inner_mongolia" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 15

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.inner_mongolia.arn
  }

  condition {
    path_pattern {
      values = ["/inner-mongolia", "/inner-mongolia/", "/inner-mongolia/*"]
    }
  }
}

resource "aws_lb_listener_rule" "bess_map_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 20

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.bess_map.arn
  }

  condition {
    path_pattern {
      values = ["/bess-map", "/bess-map/", "/bess-map/*"]
    }
  }
}

resource "aws_lb_target_group" "portal" {
  name        = "${var.name}-tg-portal"
  port        = 8500
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/portal/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  lifecycle {
    create_before_destroy = true
  }
  tags = local.tags
}


# -------------------------
# ECS Cluster
# -------------------------
resource "aws_ecs_cluster" "this" {
  name = "${var.name}-cluster"
  setting {
    name  = "containerInsights"
    value = "disabled"
  }

  tags = local.tags

  # execute_command_configuration is managed manually (ECS Exec enabled for
  # debugging). Ignore it here so Terraform does not strip it on apply.
  lifecycle {
    ignore_changes = [configuration]
  }
}

# -------------------------
# IAM: Task Execution Role + Task Role
# -------------------------
data "aws_iam_policy_document" "ecs_task_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "task_execution" {
  name               = "${var.name}-task-exec"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_assume.json
  tags               = local.tags
}

resource "aws_iam_role_policy_attachment" "task_exec_policy" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}




# Task role for app permissions (S3 uploads)
resource "aws_iam_role" "task_role" {
  name               = "${var.name}-task-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_assume.json
  tags               = local.tags
}

data "aws_iam_policy_document" "task_s3" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.uploads.arn]
  }

  statement {
    actions   = ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.uploads.arn}/*"]
  }
}

resource "aws_iam_role_policy" "task_s3" {
  name   = "${var.name}-task-s3"
  role   = aws_iam_role.task_role.id
  policy = data.aws_iam_policy_document.task_s3.json
}

data "aws_iam_policy_document" "task_cognito_admin" {
  statement {
    actions = [
      "cognito-idp:ListUsers",
      "cognito-idp:AdminListGroupsForUser",
      "cognito-idp:AdminAddUserToGroup",
      "cognito-idp:AdminRemoveUserFromGroup"
    ]
    resources = [
      aws_cognito_user_pool.bess_users.arn
    ]
  }
}

resource "aws_iam_role_policy" "task_cognito_admin" {
  name   = "${var.name}-task-cognito-admin"
  role   = aws_iam_role.task_role.id
  policy = data.aws_iam_policy_document.task_cognito_admin.json
}

resource "aws_iam_policy" "ecs_run_task_policy" {
  name = "${var.name}-ecs-run-task"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [

      {
        Effect = "Allow"
        Action = [
          "ecs:RunTask",
          "ecs:DescribeTasks"
        ]
        Resource = "*"
      },

      {
        Effect = "Allow"
        Action = ["iam:PassRole"]
        Resource = [
          aws_iam_role.task_execution.arn,
          aws_iam_role.task_role.arn,
          "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/ecsTaskExecutionRole"
        ]
      }

    ]
  })
}

resource "aws_iam_role_policy_attachment" "attach_run_task" {
  role       = aws_iam_role.task_role.name
  policy_arn = aws_iam_policy.ecs_run_task_policy.arn
}

resource "aws_iam_role_policy" "task_bedrock" {
  name = "${var.name}-task-bedrock"
  role = aws_iam_role.task_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "bedrock:InvokeModel",
        "bedrock:InvokeModelWithResponseStream"
      ]
      Resource = "*"
    }]
  })
}


# -------------------------
# ECS Task Definitions
# -------------------------

############################################
# BESS MAP TASK
# 7-day metrics: avg mem 10.1%, peak 18.2% of 1024 MB = 186 MB peak.
# 256/512 gives 2.7x headroom over observed peak. Apply after confirming no
# memory spike pattern. Rolling deployment; roll back by reverting + apply.
############################################
resource "aws_ecs_task_definition" "bess_map" {
  family                   = "bess-platform-bess-map"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "1024"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
  {
    name      = "bess-map"
    image     = var.image_bess_map
    essential = true

    portMappings = [
      {
        containerPort = 8503
        protocol      = "tcp"
      }
    ]

    command = [
      "streamlit",
      "run",
      "apps/bess-map/app.py",
      "--server.port=8503",
      "--server.address=0.0.0.0",
      "--server.baseUrlPath=bess-map",
      "--server.enableCORS=false",
      "--server.enableXsrfProtection=false",
      "--server.fileWatcherType=none",
      "--server.headless=true"
    ]

    environment = [
      {
        name  = "PGURL"
        value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
      },
      {
        name  = "PGHOST"
        value = aws_db_instance.pg.address
      },
      {
        name  = "PGPORT"
        value = "5432"
      },
      {
        name  = "PGDATABASE"
        value = var.db_name
      },
      {
        name  = "PGUSER"
        value = var.db_username
      },
      {
        name  = "AWS_REGION"
        value = var.region
      },
      {
        name  = "COGNITO_USER_POOL_ID"
        value = aws_cognito_user_pool.bess_users.id
      },
      {
        name  = "PGPASSWORD"
        value = var.db_password
      },
      {
        name  = "ANTHROPIC_API_KEY"
        value = var.anthropic_api_key
      },
      {
        name  = "BEDROCK_REGION"
        value = "ap-southeast-1"
      },
      {
        name  = "S3_BUCKET"
        value = var.uploads_bucket_name
      },
      {
        name  = "HERMES_URL"
        value = "https://www.pjh-etrm.ai"
      },
      {
        name  = "DEEPSEEK_API_KEY"
        value = var.deepseek_api_key
      },
      {
        name  = "OPENAI_API_KEY"
        value = var.openai_api_key
      },
      {
        name  = "LINGFENG_USERNAME"
        value = var.lingfeng_username
      },
      {
        name  = "LINGFENG_PASSWORD"
        value = var.lingfeng_password
      }
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = local.log_group
        awslogs-region        = var.region
        awslogs-stream-prefix = "bess-map"
      }
    }
  }
])
}


############################################
# BESS UPLOADER TASK
# 7-day metrics: avg mem 5.9%, peak 7.4% of 1024 MB = 75.8 MB peak.
# 256/512 gives 6.7x headroom over observed peak. Apply after confirming no
# memory spike during large Excel uploads. Rolling deployment; roll back by reverting + apply.
############################################
resource "aws_ecs_task_definition" "uploader" {
  count                    = var.enable_uploader_service ? 1 : 0
  family                   = "${var.name}-uploader"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
  {
    name      = "bess-uploader"
    image     = var.image_uploader
    essential = true

    portMappings = [
      {
        containerPort = 8501
        protocol      = "tcp"
      }
    ]

    command = [
  	"streamlit",
  	"run",
  	"app.py",
  	"--server.port=8501",
  	"--server.address=0.0.0.0",
  	"--server.baseUrlPath=uploader",
  	"--server.enableCORS=false",
  	"--server.enableXsrfProtection=false"
     ]

    environment = [
      {
        name  = "PGURL"
        value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
      },
      {
        name  = "PGHOST"
        value = aws_db_instance.pg.address
      },
      {
        name  = "PGPORT"
        value = "5432"
      },
      {
        name  = "PGDATABASE"
        value = var.db_name
      },
      {
        name  = "PGUSER"
        value = var.db_username
      },
      {
        name  = "PGPASSWORD"
        value = var.db_password
      },
      {
        name  = "DB_SCHEMA"
        value = "marketdata"
      },
      {
        name  = "UPLOAD_DIR"
        value = "/tmp/uploads"
      },
      {
        name  = "LOG_DIR"
        value = "/tmp/logs"
      },

       {
         name  = "AWS_REGION"
         value = var.region
       },
       {
         name  = "COGNITO_USER_POOL_ID"
         value = aws_cognito_user_pool.bess_users.id
       },

      {
        name  = "S3_BUCKET"
        value = aws_s3_bucket.uploads.bucket
      }
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = local.log_group
        awslogs-region        = var.region
        awslogs-stream-prefix = "bess-uploader"
      }
    }
  }
])
}



resource "aws_ecs_task_definition" "portal" {
  family                   = "bess-platform-portal"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "portal"
      image     = var.image_portal
      essential = true

      portMappings = [
        {
          containerPort = 8500
          protocol      = "tcp"
        }
      ]

      environment = [
        {
          name  = "DB_DSN"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "INVESTOR_PASSWORD"
          value = var.investor_password
        },
        {
          name  = "INTERNAL_PASSWORD"
          value = var.internal_password
        },
        {
          name  = "ADMIN_PASSWORD"
          value = var.admin_password
        },
        {
          name  = "AI_ENABLED"
          value = var.ai_enabled
        },
        {
          name  = "ECS_CLUSTER"
          value = aws_ecs_cluster.this.name
        },
        {
          name  = "PRIVATE_SUBNETS"
          value = join(",", var.private_subnet_ids)
        },
        {
          name  = "TASK_SECURITY_GROUPS"
          value = aws_security_group.ecs_tasks.id
        },
        {
          name  = "AWS_REGION"
          value = var.region
        },
        {
          name  = "EMAIL_ROLE_MAP"
          value = "chen_dpeng@hotmail.com=Admin"
        },
         {
          name  = "COGNITO_DOMAIN"
          value = "https://${aws_cognito_user_pool_domain.main.domain}.auth.${var.region}.amazoncognito.com"
        },
        {
          name  = "COGNITO_CLIENT_ID"
          value = aws_cognito_user_pool_client.bess_client.id
        },
        {
          name  = "COGNITO_USER_POOL_ID"
          value = aws_cognito_user_pool.bess_users.id
        },
        {
          name  = "SHOW_AWS_DEBUG"
          value = tostring(var.show_aws_debug)
        },
        {
          name  = "LOGOUT_REDIRECT_URI"
          value = var.logout_redirect_uri
        },
        {
          name  = "ANTHROPIC_API_KEY"
          value = var.anthropic_api_key
        },
        {
          name  = "BEDROCK_REGION"
          value = "us-east-1"
        }

      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "portal"
        }
      }
    }
  ])

  tags = local.tags
}
# Live task def (v43) runs at 2048/8192 — manually scaled up at some point.
# 7-day metrics: avg CPU 0.01%, avg mem 1.78% (149 MB peak out of 8192 MB).
# Terraform target: 1024/2048 gives 6.8x headroom over observed peak — safe.
# Applying this will trigger a rolling ECS service deployment. Validate metrics
# are stable before applying; roll back with: terraform apply after reverting.
resource "aws_ecs_task_definition" "inner_mongolia" {
  family                   = "${var.name}-inner-mongolia"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024  # right-sized from 1024/2048 — 14d mem p100 2.1% (2026-08 audit)

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "inner-mongolia"
      image     = var.image_inner_mongolia
      essential = true

      portMappings = [
        {
          containerPort = 8504
          protocol      = "tcp"
        }
      ]

      command = [
  	"streamlit",
  	"run",
  	"app.py",
  	"--server.port=8504",
  	"--server.address=0.0.0.0",
  	"--server.baseUrlPath=inner-mongolia",
  	"--server.enableCORS=false",
  	"--server.enableXsrfProtection=false"
      ]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "AWS_REGION"
          value = var.region
        },
        {
          name  = "ECS_CLUSTER"
          value = aws_ecs_cluster.this.name
        },
        {
          name  = "PIPELINE_TASK_DEF"
          value = aws_ecs_task_definition.inner_pipeline.arn
        },
        {
          name  = "PRIVATE_SUBNETS"
          value = join(",", var.private_subnet_ids)
        },
        {
          name  = "TASK_SECURITY_GROUPS"
          value = aws_security_group.ecs_tasks.id
        },
          {
           name  = "COGNITO_USER_POOL_ID"
           value = aws_cognito_user_pool.bess_users.id
           },

        { name = "CONVERSION_FACTOR", value = var.conversion_factor },
        { name = "DURATION_H", value = var.duration_h },
        { name = "SUBSIDY_PER_MWH", value = var.subsidy_per_mwh },
        { name = "CAPEX_YUAN_PER_KWH", value = var.capex_yuan_per_kwh },
        { name = "DEGRADATION_RATE", value = var.degradation_rate },
        { name = "OM_COST_PER_MW_PER_YEAR", value = var.om_cost_per_mw_per_year },
        { name = "LIFE_YEARS", value = var.life_years }

      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "inner-mongolia"
        }
      }
    }
  ])
}

# Live task def (v35): 4096 vCPU / 16384 MB.
# Container Insights confirms this sizing is CORRECT — not legacy padding.
# Observed peak: 12,570 MB (Mar 28 backfill run, 76.7% of 16384 MB).
# Typical daily runs: 134–1,332 MB peak. DO NOT reduce memory — large runs will OOM.
# DO NOT apply any right-sizing change to this task definition.
resource "aws_ecs_task_definition" "inner_pipeline" {
  family                   = "${var.name}-inner-pipeline"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 4096
  memory                   = 16384

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "pipeline"
      image     = var.image_inner_pipeline
      essential = true

      command = ["python", "inner_pipeline.py"]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "DB_DSN"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "CONVERSION_FACTOR"
          value = var.conversion_factor
        },
        {
          name  = "DURATION_H"
          value = var.duration_h
        },
        {
          name  = "PYTHONPATH"
          value = "/app"
        },
        {
          name  = "SUBSIDY_PER_MWH"
          value = var.subsidy_per_mwh
        },
        {
          name  = "CAPEX_YUAN_PER_KWH"
          value = var.capex_yuan_per_kwh
        },
        {
          name  = "DEGRADATION_RATE"
          value = var.degradation_rate
        },
        {
          name  = "OM_COST_PER_MW_PER_YEAR"
          value = var.om_cost_per_mw_per_year
        },
        {
          name  = "LIFE_YEARS"
          value = var.life_years
        },

        # province_misc_to_db_v2.py runtime controls
        {
          name  = "MARKET_LIST"
          value = "Mengxi,Anhui,Shandong,Jiangsu"
        },
        {
          name  = "FULL_HISTORY"
          value = "false"
        },
        {
          name  = "DB_LOOKBACK_DAYS"
          value = "2"
        },
        {
          name  = "RUN_INHOUSE_WIND"
          value = "true"
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "inner-pipeline"
        }
      }
    }
  ])
}
resource "aws_ecs_task_definition" "inner_agent" {
  family                   = "${var.name}-inner-agent"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "inner-agent"
      image     = "${aws_ecr_repository.inner_pipeline.repository_url}:${var.pipeline_image_tag}"
      essential = true

      command = ["python", "run_agent.py"]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        { name = "DB_SCHEMA", value = "marketdata" },

        # gating & anomaly
        { name = "MIN_FILE_SIZE_MB", value = "7" },
        { name = "BACKFILL_DAYS", value = "7" }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "inner-agent"
        }
      }
    }
  ])
}


resource "aws_ecr_repository" "inner_mongolia" {
  name = "bess-inner-mongolia"

  image_scanning_configuration {
    scan_on_push = false
  }

  image_tag_mutability = "MUTABLE"
}

resource "aws_ecr_lifecycle_policy" "inner_mongolia" {
  repository = aws_ecr_repository.inner_mongolia.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

# ─────────────────────────────────────────────────────────────────────────────
# Mengxi P&L Attribution service — RECOVERED (was removed in commit 30e76fa)
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_ecr_repository" "pnl_attribution" {
  count                = var.enable_pnl_attribution_service ? 1 : 0
  name                 = "bess-pnl-attribution"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = false
  }

  tags = local.tags
}

resource "aws_lb_target_group" "pnl_attribution" {
  count       = var.enable_pnl_attribution_service ? 1 : 0
  name_prefix = "tgpnl-"
  port        = var.pnl_attribution_container_port
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/${local.pnl_attribution_base_path}/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  lifecycle {
    create_before_destroy = true
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "pnl_attribution_path" {
  count        = var.enable_pnl_attribution_service ? 1 : 0
  listener_arn = aws_lb_listener.https.arn
  priority     = 35  # was 25; 25 is now used by mengxi_dashboard

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.pnl_attribution[0].arn
  }

  condition {
    path_pattern {
      values = local.pnl_attribution_route_patterns
    }
  }
}

resource "aws_ecs_task_definition" "pnl_attribution" {
  count                    = var.enable_pnl_attribution_service ? 1 : 0
  family                   = "${var.name}-pnl-attribution"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = tostring(var.pnl_attribution_cpu)
  memory                   = tostring(var.pnl_attribution_memory)
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "pnl-attribution"
      image     = var.pnl_attribution_image
      essential = true

      portMappings = [
        {
          containerPort = var.pnl_attribution_container_port
          protocol      = "tcp"
        }
      ]

      command = [
        "streamlit",
        "run",
        "app.py",
        "--server.port=${var.pnl_attribution_container_port}",
        "--server.address=0.0.0.0",
        "--server.baseUrlPath=${local.pnl_attribution_base_path}",
        "--server.enableCORS=false",
        "--server.enableXsrfProtection=false"
      ]

      environment = [
        {
          name  = "PGURL"
          value = length(trimspace(var.pnl_attribution_pgurl)) > 0 ? var.pnl_attribution_pgurl : local.db_pgurl
        },
        {
          name  = "DB_DSN"
          value = length(trimspace(var.pnl_attribution_pgurl)) > 0 ? var.pnl_attribution_pgurl : local.db_pgurl
        },
        {
          name  = "AWS_REGION"
          value = var.region
        },
        {
          name  = "COGNITO_USER_POOL_ID"
          value = aws_cognito_user_pool.bess_users.id
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "pnl-attribution"
        }
      }
    }
  ])

  tags = local.tags
}

resource "aws_ecs_service" "pnl_attribution" {
  count           = var.enable_pnl_attribution_service ? 1 : 0
  name            = "${var.name}-pnl-attribution-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.pnl_attribution[0].arn
  desired_count   = var.pnl_attribution_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.pnl_attribution[0].arn
    container_name   = "pnl-attribution"
    container_port   = var.pnl_attribution_container_port
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# ─────────────────────────────────────────────────────────────────────────────
# China Spot Market Dashboard — RECOVERED (was removed in commit 30e76fa)
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_ecr_repository" "spot_markets" {
  name                 = "bess-spot-markets"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = false
  }
}

resource "aws_lb_target_group" "spot_markets" {
  name_prefix = "tgsm-"
  port        = 8505
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/spot-markets/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  lifecycle {
    create_before_destroy = true
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "spot_markets_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 40  # was 30; 30 is now used by model_catalogue

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.spot_markets.arn
  }

  condition {
    path_pattern {
      values = ["/spot-markets", "/spot-markets/", "/spot-markets/*"]
    }
  }
}

resource "aws_ecs_task_definition" "spot_markets" {
  family                   = "${var.name}-spot-markets"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "spot-markets"
      image     = var.image_spot_markets
      essential = true

      portMappings = [
        {
          containerPort = 8505
          protocol      = "tcp"
        }
      ]

      command = [
        "streamlit",
        "run",
        "apps/spot-market/app.py",
        "--server.port=8505",
        "--server.address=0.0.0.0",
        "--server.baseUrlPath=spot-markets",
        "--server.enableCORS=false",
        "--server.enableXsrfProtection=false",
        "--server.headless=true"
      ]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "DB_URL"
          value = var.db_dsn
        },
        {
          name  = "AWS_REGION"
          value = var.region
        },
        {
          name  = "ANTHROPIC_API_KEY"
          value = var.anthropic_api_key
        },
      {
        name  = "BEDROCK_REGION"
        value = "us-east-1"
      },
        {
          name  = "UPLOADS_BUCKET"
          value = var.uploads_bucket_name
        },
        {
          name  = "HERMES_URL"
          value = "https://www.pjh-etrm.ai"
        },
        {
          name  = "SMTP_HOST"
          value = var.smtp_host
        },
        {
          name  = "SMTP_PORT"
          value = var.smtp_port
        },
        {
          name  = "SMTP_USER"
          value = var.smtp_user
        },
        {
          name  = "SMTP_PASSWORD"
          value = var.smtp_password
        },
        {
          name  = "REPORT_FROM_EMAIL"
          value = var.smtp_user
        },
        {
          name  = "REPORT_TO_EMAIL"
          value = var.report_email_to
        },
        {
          name  = "WECOM_WEBHOOK_URL"
          value = var.spot_market_wecom_webhook_url
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "spot-markets"
        }
      }
    }
  ])

  tags = local.tags
}

resource "aws_ecs_service" "spot_markets" {
  name            = "${var.name}-spot-markets-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.spot_markets.arn
  desired_count   = var.desired_count_spot_markets
  launch_type     = "FARGATE"

  # task_definition may be hand-deployed (jq-swap / force-new-deployment);
  # guard against terraform applies reverting the live service (gb_market incident 2026-09-14).
  lifecycle { ignore_changes = [task_definition] }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.spot_markets.arn
    container_name   = "spot-markets"
    container_port   = 8505
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# GB Market Intelligence Dashboard
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_ecr_repository" "gb_market" {
  name                 = "bess-gb-market"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = false
  }
}

resource "aws_lb_target_group" "gb_market" {
  name_prefix = "tggb-"
  port        = 8508
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/gb-market/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  lifecycle {
    create_before_destroy = true
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "gb_market_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 45

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.gb_market.arn
  }

  condition {
    path_pattern {
      values = ["/gb-market", "/gb-market/", "/gb-market/*"]
    }
  }
}

resource "aws_ecs_task_definition" "gb_market" {
  family                   = "${var.name}-gb-market"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048  # right-sized from live 2048/8192 — 14d mem p100 16.8% (2026-08 audit)

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "gb-market"
      image     = var.image_gb_market
      essential = true

      portMappings = [
        {
          containerPort = 8508
          protocol      = "tcp"
        }
      ]

      # run.sh starts scheduler_service.py in the background then Streamlit in the foreground.
      # This ensures scheduled jobs run even if no user ever visits the page.
      command = ["/bin/bash", "apps/gb-market/run.sh"]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "ANTHROPIC_API_KEY"
          value = var.anthropic_api_key
        },
      {
        name  = "BEDROCK_REGION"
        value = "us-east-1"
      },
        {
          name  = "MODO_API_KEY"
          value = var.modo_api_key
        },
        {
          name  = "SMTP_HOST"
          value = var.smtp_host
        },
        {
          name  = "SMTP_PORT"
          value = var.smtp_port
        },
        {
          name  = "SMTP_USER"
          value = var.smtp_user
        },
        {
          name  = "SMTP_PASSWORD"
          value = var.smtp_password
        },
        {
          name  = "REPORT_FROM_EMAIL"
          value = var.smtp_user
        },
        {
          name  = "REPORT_TO_EMAIL"
          value = var.report_email_to
        },
        {
          name  = "MODO_EMAIL"
          value = var.modo_email
        },
        {
          name  = "MODO_PASSWORD"
          value = var.modo_password
        },
        {
          name  = "WECOM_WEBHOOK_URL"
          value = var.wecom_webhook_url
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "gb-market"
        }
      }
    }
  ])

  tags = local.tags
}

resource "aws_ecs_service" "gb_market" {
  name            = "${var.name}-gb-market-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.gb_market.arn
  desired_count   = var.desired_count_gb_market
  launch_type     = "FARGATE"

  # The live GB task-def family (bess-gb-market) is hand-managed via jq-swap
  # deploys — the gb_market task-definition resource above points at the DEAD
  # bess-platform-gb-market family. Without this guard, every apply reverted
  # the live service to the dead family (2026-09-14 incident: apply flipped
  # td:29/v106 -> bess-platform-gb-market:107/v72, resurrecting nightly Modo
  # magic-link emails and downgrading the app two months).
  lifecycle { ignore_changes = [task_definition] }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.gb_market.arn
    container_name   = "gb-market"
    container_port   = 8508
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# ---------------------------------------------------------------------------
# AU Market (port 8509)
# ---------------------------------------------------------------------------

resource "aws_ecr_repository" "au_market" {
  name                 = "bess-au-market"
  image_tag_mutability = "MUTABLE"
  tags                 = local.tags
}

resource "aws_lb_target_group" "au_market" {
  name        = "${var.name}-au-market"
  port        = 8509
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  health_check {
    path                = "/au-market/_stcore/health"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  tags = local.tags
}

resource "aws_lb_listener_rule" "au_market_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 46
  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.au_market.arn
  }
  condition {
    path_pattern { values = ["/au-market", "/au-market/", "/au-market/*"] }
  }
}

resource "aws_ecs_task_definition" "au_market" {
  family                   = "${var.name}-au-market"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn
  container_definitions = jsonencode([{
    name      = "au-market"
    image     = var.image_au_market
    essential = true
    portMappings = [{ containerPort = 8509, protocol = "tcp" }]
    command = ["/bin/bash", "apps/au-market/run.sh"]
    environment = [
      { name = "PGURL",             value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require" },
      { name = "ANTHROPIC_API_KEY", value = var.anthropic_api_key },
      { name = "BEDROCK_REGION",     value = "us-east-1" },
      { name = "MODO_API_KEY",      value = var.modo_api_key },
      { name = "SMTP_HOST",         value = var.smtp_host },
      { name = "SMTP_PORT",         value = var.smtp_port },
      { name = "SMTP_USER",         value = var.smtp_user },
      { name = "SMTP_PASSWORD",     value = var.smtp_password },
      { name = "REPORT_TO_EMAIL",   value = var.report_email_to },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = { awslogs-group = local.log_group, awslogs-region = var.region, awslogs-stream-prefix = "au-market" }
    }
  }])
  tags = local.tags
}

resource "aws_ecs_service" "au_market" {
  name            = "${var.name}-au-market-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.au_market.arn
  desired_count   = var.desired_count_au_market
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.au_market.arn
    container_name   = "au-market"
    container_port   = 8509
  }
  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# ---------------------------------------------------------------------------
# ERCOT Market (port 8510)
# ---------------------------------------------------------------------------

resource "aws_ecr_repository" "ercot_market" {
  name                 = "bess-ercot-market"
  image_tag_mutability = "MUTABLE"
  tags                 = local.tags
}

resource "aws_lb_target_group" "ercot_market" {
  name        = "${var.name}-ercot-market"
  port        = 8510
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  health_check {
    path                = "/ercot-market/_stcore/health"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  tags = local.tags
}

resource "aws_lb_listener_rule" "ercot_market_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 47
  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.ercot_market.arn
  }
  condition {
    path_pattern { values = ["/ercot-market", "/ercot-market/", "/ercot-market/*"] }
  }
}

resource "aws_ecs_task_definition" "ercot_market" {
  family                   = "${var.name}-ercot-market"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn
  container_definitions = jsonencode([{
    name      = "ercot-market"
    image     = var.image_ercot_market
    essential = true
    portMappings = [{ containerPort = 8510, protocol = "tcp" }]
    command = ["/bin/bash", "apps/ercot-market/run.sh"]
    environment = [
      { name = "PGURL",             value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require" },
      { name = "ANTHROPIC_API_KEY", value = var.anthropic_api_key },
      { name = "BEDROCK_REGION",     value = "us-east-1" },
      { name = "MODO_API_KEY",      value = var.modo_api_key },
      { name = "SMTP_HOST",         value = var.smtp_host },
      { name = "SMTP_PORT",         value = var.smtp_port },
      { name = "SMTP_USER",         value = var.smtp_user },
      { name = "SMTP_PASSWORD",     value = var.smtp_password },
      { name = "REPORT_TO_EMAIL",   value = var.report_email_to },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = { awslogs-group = local.log_group, awslogs-region = var.region, awslogs-stream-prefix = "ercot-market" }
    }
  }])
  tags = local.tags
}

resource "aws_ecs_service" "ercot_market" {
  name            = "${var.name}-ercot-market-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.ercot_market.arn
  desired_count   = var.desired_count_ercot_market
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.ercot_market.arn
    container_name   = "ercot-market"
    container_port   = 8510
  }
  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# ---------------------------------------------------------------------------
# PJM Market (port 8511)
# ---------------------------------------------------------------------------

resource "aws_ecr_repository" "pjm_market" {
  name                 = "bess-pjm-market"
  image_tag_mutability = "MUTABLE"
  tags                 = local.tags
}

resource "aws_lb_target_group" "pjm_market" {
  name        = "${var.name}-pjm-market"
  port        = 8511
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  health_check {
    path                = "/pjm-market/_stcore/health"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  tags = local.tags
}

resource "aws_lb_listener_rule" "pjm_market_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 48
  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.pjm_market.arn
  }
  condition {
    path_pattern { values = ["/pjm-market", "/pjm-market/", "/pjm-market/*"] }
  }
}

resource "aws_ecs_task_definition" "pjm_market" {
  family                   = "${var.name}-pjm-market"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn
  container_definitions = jsonencode([{
    name      = "pjm-market"
    image     = var.image_pjm_market
    essential = true
    portMappings = [{ containerPort = 8511, protocol = "tcp" }]
    command = ["/bin/bash", "apps/pjm-market/run.sh"]
    environment = [
      { name = "PGURL",             value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require" },
      { name = "ANTHROPIC_API_KEY", value = var.anthropic_api_key },
      { name = "BEDROCK_REGION",     value = "us-east-1" },
      { name = "MODO_API_KEY",      value = var.modo_api_key },
      { name = "SMTP_HOST",         value = var.smtp_host },
      { name = "SMTP_PORT",         value = var.smtp_port },
      { name = "SMTP_USER",         value = var.smtp_user },
      { name = "SMTP_PASSWORD",     value = var.smtp_password },
      { name = "REPORT_TO_EMAIL",   value = var.report_email_to },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = { awslogs-group = local.log_group, awslogs-region = var.region, awslogs-stream-prefix = "pjm-market" }
    }
  }])
  tags = local.tags
}

resource "aws_ecs_service" "pjm_market" {
  name            = "${var.name}-pjm-market-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.pjm_market.arn
  desired_count   = var.desired_count_pjm_market
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.pjm_market.arn
    container_name   = "pjm-market"
    container_port   = 8511
  }
  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# ---------------------------------------------------------------------------
# CAISO Market (port 8512)
# ---------------------------------------------------------------------------

resource "aws_ecr_repository" "caiso_market" {
  name                 = "bess-caiso-market"
  image_tag_mutability = "MUTABLE"
  tags                 = local.tags
}

resource "aws_lb_target_group" "caiso_market" {
  name        = "${var.name}-caiso-market"
  port        = 8512
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  health_check {
    path                = "/caiso-market/_stcore/health"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  tags = local.tags
}

resource "aws_lb_listener_rule" "caiso_market_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 49
  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.caiso_market.arn
  }
  condition {
    path_pattern { values = ["/caiso-market", "/caiso-market/", "/caiso-market/*"] }
  }
}

resource "aws_ecs_task_definition" "caiso_market" {
  family                   = "${var.name}-caiso-market"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn
  container_definitions = jsonencode([{
    name      = "caiso-market"
    image     = var.image_caiso_market
    essential = true
    portMappings = [{ containerPort = 8512, protocol = "tcp" }]
    command = ["/bin/bash", "apps/caiso-market/run.sh"]
    environment = [
      { name = "PGURL",             value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require" },
      { name = "ANTHROPIC_API_KEY", value = var.anthropic_api_key },
      { name = "BEDROCK_REGION",     value = "us-east-1" },
      { name = "MODO_API_KEY",      value = var.modo_api_key },
      { name = "SMTP_HOST",         value = var.smtp_host },
      { name = "SMTP_PORT",         value = var.smtp_port },
      { name = "SMTP_USER",         value = var.smtp_user },
      { name = "SMTP_PASSWORD",     value = var.smtp_password },
      { name = "REPORT_TO_EMAIL",   value = var.report_email_to },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = { awslogs-group = local.log_group, awslogs-region = var.region, awslogs-stream-prefix = "caiso-market" }
    }
  }])
  tags = local.tags
}

resource "aws_ecs_service" "caiso_market" {
  name            = "${var.name}-caiso-market-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.caiso_market.arn
  desired_count   = var.desired_count_caiso_market
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.caiso_market.arn
    container_name   = "caiso-market"
    container_port   = 8512
  }
  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

data "aws_iam_policy_document" "eventbridge_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }
  }
}

resource "aws_ecr_repository" "inner_pipeline" {
  name                 = "bess-inner-pipeline"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }

  tags = {
    Project = "bess-platform"
  }
}

resource "aws_ecr_lifecycle_policy" "inner_pipeline" {
  repository = aws_ecr_repository.inner_pipeline.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_iam_role" "eventbridge_ecs" {
  name = "bess-platform-eventbridge-ecs"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "events.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "eventbridge_ecs_run_task" {
  name = "${var.name}-eventbridge-ecs-run-task"
  role = aws_iam_role.eventbridge_ecs.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["ecs:RunTask"]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = ["iam:PassRole"]
        Resource = [
          aws_iam_role.task_execution.arn,
          aws_iam_role.task_role.arn
        ]
      }
    ]
  })
}



# ─────────────────────────────────────────────────────────────────────────────
# Mengxi trading-bess-mengxi scheduled jobs — RECOVERED (was removed in 30e76fa)
# Module manages: tt-province-loader, tt-asset-loader, mengxi-pnl-refresh,
# mengxi-excel-ingest task definitions + EventBridge rules/targets + log groups.
# ─────────────────────────────────────────────────────────────────────────────

module "trading_bess_mengxi_schedules" {
  count = var.enable_trading_bess_mengxi_schedules ? 1 : 0

  source = "./trading-bess-mengxi"

  region                     = var.region
  name                       = var.name
  ecs_cluster_arn            = aws_ecs_cluster.this.arn
  private_subnet_ids         = var.private_subnet_ids
  task_security_group_id     = aws_security_group.ecs_tasks.id
  ecs_execution_role_arn     = aws_iam_role.task_execution.arn
  ecs_task_role_arn          = aws_iam_role.task_role.arn
  events_invoke_ecs_role_arn = aws_iam_role.eventbridge_ecs.arn
  image_trading_jobs         = var.image_trading_jobs
  image_mengxi_ingest        = var.image_mengxi_ingest
  db_dsn                     = length(trimspace(var.trading_jobs_db_dsn)) > 0 ? var.trading_jobs_db_dsn : local.db_pgurl
  log_retention_days         = var.trading_jobs_log_retention_days
  tt_app_key                 = var.tt_app_key
  tt_app_secret              = var.tt_app_secret
  db_host                    = var.db_host
  db_password                = var.db_password
}

resource "aws_cloudwatch_event_rule" "inner_agent_daily" {
  name                = "${var.name}-inner-agent-daily"
  schedule_expression = "cron(0 21 * * ? *)"
}

resource "aws_cloudwatch_event_target" "inner_agent_target" {
  rule     = aws_cloudwatch_event_rule.inner_agent_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.inner_agent.arn

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = true
    }
  }
}

# Daily nodal PF batch: compute 100MW/2h/85% PF revenue for all 蒙西 nodes
# into reports.nodal_pf_node_daily (the Nodal Maps tab reads precomputed results).
resource "aws_cloudwatch_event_rule" "nodal_pf_daily" {
  name                = "${var.name}-nodal-pf-daily"
  schedule_expression = "cron(45 23 * * ? *)"
}

resource "aws_cloudwatch_event_target" "nodal_pf_daily_target" {
  rule     = aws_cloudwatch_event_rule.nodal_pf_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    # family ARN (no revision): pinned revisions deregister on image updates and
    # their images get reaped by ECR lifecycle — the task then fails at pull
    # with zero logs (19-day silent outage 2026-09-23 → 2026-10-10)
    task_definition_arn = aws_ecs_task_definition.mengxi_dashboard.arn_without_revision

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = true
    }
  }

  input = jsonencode({
    containerOverrides = [{
      name    = "mengxi-dashboard"
      command = ["/bin/sh", "-c", "python -m services.bess_map.nodal_pf_daily --start $(date -d '5 days ago' +%F) --end $(date -d 'yesterday' +%F) --province 蒙西"]
    }]
  })
}

# -------------------------
# ECS Services (attach to ALB target groups)
# -------------------------
resource "aws_ecs_service" "bess_map" {
  name            = "${var.name}-bess-map-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.bess_map.arn
  desired_count   = var.desired_count_bess_map
  launch_type     = "FARGATE"

  # task_definition may be hand-deployed (jq-swap / force-new-deployment);
  # guard against terraform applies reverting the live service (gb_market incident 2026-09-14).
  lifecycle { ignore_changes = [task_definition] }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.bess_map.arn
    container_name   = "bess-map"
    container_port   = 8503
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

resource "aws_ecs_service" "uploader" {
  count           = var.enable_uploader_service ? 1 : 0
  name            = "${var.name}-uploader-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.uploader[0].arn
  desired_count   = var.desired_count_uploader
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.uploader[0].arn
    container_name   = "bess-uploader"
    container_port   = 8501
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

resource "aws_ecs_service" "portal" {
  name            = "bess-platform-portal-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.portal.arn
  desired_count   = var.desired_count_portal
  launch_type     = "FARGATE"

  # task_definition may be hand-deployed (jq-swap / force-new-deployment);
  # guard against terraform applies reverting the live service (gb_market incident 2026-09-14).
  lifecycle { ignore_changes = [task_definition] }

  health_check_grace_period_seconds = 60

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.portal.arn
    container_name   = "portal"
    container_port   = 8500
  }

  depends_on = [
    aws_lb_listener.https
  ]

  tags = local.tags
}

resource "aws_ecs_service" "inner_mongolia" {
  name            = "${var.name}-inner-mongolia-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.inner_mongolia.arn
  desired_count   = var.desired_count_inner_mongolia
  launch_type     = "FARGATE"

  # task_definition may be hand-deployed (jq-swap / force-new-deployment);
  # guard against terraform applies reverting the live service (gb_market incident 2026-09-14).
  lifecycle { ignore_changes = [task_definition] }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.inner_mongolia.arn
    container_name   = "inner-mongolia"
    container_port   = 8504
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# -------------------------
# Mengxi Dashboard — ECR, ALB, ECS
# -------------------------

resource "aws_ecr_repository" "mengxi_dashboard" {
  name                 = "bess-mengxi-dashboard"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = local.tags
}

resource "aws_ecr_lifecycle_policy" "mengxi_dashboard" {
  repository = aws_ecr_repository.mengxi_dashboard.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_lb_target_group" "mengxi_dashboard" {
  name_prefix = "tgmxd-"
  port        = 8505
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  lifecycle {
    create_before_destroy = true
  }

  health_check {
    path                = "/mengxi-dashboard/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "mengxi_dashboard_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 25

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.mengxi_dashboard.arn
  }

  condition {
    path_pattern {
      values = ["/mengxi-dashboard", "/mengxi-dashboard/", "/mengxi-dashboard/*"]
    }
  }
}

resource "aws_ecs_task_definition" "mengxi_dashboard" {
  family                   = "${var.name}-mengxi-dashboard"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "2048"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "mengxi-dashboard"
      image     = var.image_mengxi_dashboard
      essential = true

      portMappings = [
        {
          containerPort = 8505
          protocol      = "tcp"
        }
      ]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "AWS_REGION"
          value = var.region
        },
        {
          name  = "ANTHROPIC_API_KEY"
          value = var.anthropic_api_key
        },
      {
        name  = "BEDROCK_REGION"
        value = "us-east-1"
      },
        {
          name  = "FENGXING_API_KEY"
          value = var.fengxing_api_key
        },
        {
          name  = "ECS_CLUSTER"
          value = aws_ecs_cluster.this.name
        },
        {
          name  = "PIPELINE_TASK_DEF"
          value = aws_ecs_task_definition.inner_pipeline.arn
        },
        {
          name  = "PRIVATE_SUBNETS"
          value = join(",", var.private_subnet_ids)
        },
        {
          name  = "TASK_SECURITY_GROUPS"
          value = aws_security_group.ecs_tasks.id
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "mengxi-dashboard"
        }
      }
    }
  ])

  tags = local.tags
}

resource "aws_ecs_service" "mengxi_dashboard" {
  name            = "${var.name}-mengxi-dashboard-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.mengxi_dashboard.arn
  desired_count   = var.desired_count_mengxi_dashboard
  launch_type     = "FARGATE"

  # task_definition may be hand-deployed (jq-swap / force-new-deployment);
  # guard against terraform applies reverting the live service (gb_market incident 2026-09-14).
  lifecycle { ignore_changes = [task_definition] }

  health_check_grace_period_seconds = 60

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.mengxi_dashboard.arn
    container_name   = "mengxi-dashboard"
    container_port   = 8505
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# -------------------------
# Model Catalogue — ECR, ALB, ECS
# -------------------------

resource "aws_ecr_repository" "model_catalogue" {
  name                 = "bess-model-catalogue"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = local.tags
}

resource "aws_ecr_lifecycle_policy" "model_catalogue" {
  repository = aws_ecr_repository.model_catalogue.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_lb_target_group" "model_catalogue" {
  name_prefix = "tgmdc-"
  port        = 8506
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  lifecycle {
    create_before_destroy = true
  }

  health_check {
    path                = "/model-catalogue/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "model_catalogue_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 30

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.model_catalogue.arn
  }

  condition {
    path_pattern {
      values = ["/model-catalogue", "/model-catalogue/", "/model-catalogue/*"]
    }
  }
}

resource "aws_ecs_task_definition" "model_catalogue" {
  family                   = "${var.name}-model-catalogue"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "model-catalogue"
      image     = var.image_model_catalogue
      essential = true

      portMappings = [
        {
          containerPort = 8506
          protocol      = "tcp"
        }
      ]

      environment = [
        {
          name  = "AWS_REGION"
          value = var.region
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "model-catalogue"
        }
      }
    }
  ])

  tags = local.tags
}

resource "aws_ecs_service" "model_catalogue" {
  name            = "${var.name}-model-catalogue-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.model_catalogue.arn
  desired_count   = var.desired_count_model_catalogue
  launch_type     = "FARGATE"

  health_check_grace_period_seconds = 60

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.model_catalogue.arn
    container_name   = "model-catalogue"
    container_port   = 8506
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

# ---------------------------------------------------------------------------
# Options Cockpit — Streamlit app (port 8507)
# ---------------------------------------------------------------------------

resource "aws_ecr_repository" "options_cockpit" {
  name                 = "bess-options-cockpit"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = local.tags
}

resource "aws_ecr_lifecycle_policy" "options_cockpit" {
  repository = aws_ecr_repository.options_cockpit.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_lb_target_group" "options_cockpit" {
  name_prefix = "tgopc-"
  port        = 8507
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  lifecycle {
    create_before_destroy = true
  }

  health_check {
    path                = "/options-cockpit/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "options_cockpit_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 29

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.options_cockpit.arn
  }

  condition {
    path_pattern {
      values = ["/options-cockpit", "/options-cockpit/", "/options-cockpit/*"]
    }
  }
}

resource "aws_ecs_task_definition" "options_cockpit" {
  family                   = "${var.name}-options-cockpit"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "options-cockpit"
      image     = var.image_options_cockpit
      essential = true

      portMappings = [
        {
          containerPort = 8507
          protocol      = "tcp"
        }
      ]

      command = [
        "streamlit",
        "run",
        "apps/options-cockpit/app.py",
        "--server.port=8507",
        "--server.address=0.0.0.0",
        "--server.baseUrlPath=options-cockpit",
        "--server.enableCORS=false",
        "--server.enableXsrfProtection=false",
        "--server.headless=true"
      ]

      environment = [
        {
          name  = "AWS_REGION"
          value = var.region
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "options-cockpit"
        }
      }
    }
  ])

  tags = local.tags
}

resource "aws_ecs_service" "options_cockpit" {
  name            = "${var.name}-options-cockpit-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.options_cockpit.arn
  desired_count   = var.desired_count_options_cockpit
  launch_type     = "FARGATE"

  health_check_grace_period_seconds = 60

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.options_cockpit.arn
    container_name   = "options-cockpit"
    container_port   = 8507
  }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

resource "aws_ecs_task_definition" "execution_report" {
  family                   = "${var.name}-execution-report"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "execution-report"
      image     = var.image_execution_agent
      essential = true

      command = ["python", "-m", "shared.agents.run_daily_report"]

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "SLACK_WEBHOOK_URL"
          value = var.slack_webhook_url
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "execution-report"
        }
      }
    }
  ])
}

resource "aws_cloudwatch_event_rule" "execution_report_daily" {
  name                = "${var.name}-execution-report-daily"
  schedule_expression = "cron(0 22 * * ? *)"
}

resource "aws_cloudwatch_event_target" "execution_report_target" {
  rule     = aws_cloudwatch_event_rule.execution_report_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.execution_report.arn

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = true
    }
  }
}

resource "aws_ecr_repository" "strategy_agent" {
  name = "bess-strategy-agent"
}
resource "aws_ecr_lifecycle_policy" "strategy_agent" {
  repository = aws_ecr_repository.strategy_agent.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}
resource "aws_ecr_repository" "portfolio_agent" {
  name = "bess-portfolio-agent"
}

resource "aws_ecr_lifecycle_policy" "portfolio_agent" {
  repository = aws_ecr_repository.portfolio_agent.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_ecr_repository" "execution_agent" {
  name = "bess-execution-agent"
}

resource "aws_ecr_lifecycle_policy" "execution_agent" {
  repository = aws_ecr_repository.execution_agent.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_ecr_repository" "it_dev_agent" {
  name = "bess-it-dev-agent"
}

resource "aws_ecr_lifecycle_policy" "it_dev_agent" {
  repository = aws_ecr_repository.it_dev_agent.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}


resource "aws_ecs_task_definition" "strategy_agent" {
  family                   = "${var.name}-strategy-agent"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "strategy-agent"
      image     = var.image_strategy_agent
      essential = true



      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "OPENAI_API_KEY"
          value = var.openai_api_key
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "strategy-agent"
        }
      }
    }
  ])
}


resource "aws_ecs_task_definition" "portfolio_agent" {
  family                   = "${var.name}-portfolio-agent"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "portfolio-agent"
      image     = var.image_portfolio_agent
      essential = true

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "OPENAI_API_KEY"
          value = var.openai_api_key
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "portfolio-agent"
        }
      }
    }
  ])
}


resource "aws_ecs_task_definition" "execution_agent" {
  family                   = "${var.name}-execution-agent"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "execution-agent"
      image     = var.image_execution_agent
      essential = true



      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "SLACK_WEBHOOK_URL"
          value = var.slack_webhook_url
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "execution-agent"
        }
      }
    }
  ])
}


resource "aws_ecs_task_definition" "dev_agent" {
  family                   = "${var.name}-dev-agent"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "dev-agent"
      image     = var.image_dev_agent
      essential = true


      environment = [
        {
          name  = "OPENAI_API_KEY"
          value = var.openai_api_key
        },
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "dev-agent"
        }
      }
    }
  ])
}


resource "aws_s3_bucket_policy" "alb_logs" {
  bucket = aws_s3_bucket.uploads.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [

      {
        Effect = "Allow"
        Principal = {
          Service = "logdelivery.elasticloadbalancing.amazonaws.com"
        }
        Action = "s3:PutObject"
        Resource = "${aws_s3_bucket.uploads.arn}/alb/AWSLogs/${data.aws_caller_identity.current.account_id}/*"
        Condition = {
          StringEquals = {
            "s3:x-amz-acl" = "bucket-owner-full-control"
          }
        }
      },

      {
        Effect = "Allow"
        Principal = {
          Service = "logdelivery.elasticloadbalancing.amazonaws.com"
        }
        Action = "s3:GetBucketAcl"
        Resource = aws_s3_bucket.uploads.arn
      }

    ]
  })
}

resource "aws_cloudwatch_event_rule" "strategy_agent_daily" {
  name                = "${var.name}-strategy-agent-daily"
  schedule_expression = "cron(0 21 * * ? *)"
}

resource "aws_cloudwatch_event_target" "strategy_agent_target" {
  rule = aws_cloudwatch_event_rule.strategy_agent_daily.name
  arn  = aws_ecs_cluster.this.arn

  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.strategy_agent.arn
    task_count          = 1

    network_configuration {
      subnets   =  var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = false
    }
  }
}

resource "aws_cloudwatch_event_rule" "portfolio_agent_daily" {
  name                = "${var.name}-portfolio-agent-daily"
  schedule_expression = "cron(30 21 * * ? *)"
}

resource "aws_cloudwatch_event_target" "portfolio_agent_target" {
  rule     = aws_cloudwatch_event_rule.portfolio_agent_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.portfolio_agent.arn

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = false
    }
  }
}

resource "aws_cloudwatch_event_rule" "execution_agent_daily" {
  name                = "${var.name}-execution-agent-daily"
  schedule_expression = "cron(0 22 * * ? *)"
}

resource "aws_cloudwatch_event_target" "execution_agent_target" {
  rule     = aws_cloudwatch_event_rule.execution_agent_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.execution_agent.arn

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = false
    }
  }
}

resource "aws_cloudwatch_event_rule" "dev_agent_daily" {
  name                = "${var.name}-dev-agent-daily"
  schedule_expression = "cron(30 22 * * ? *)"
}

resource "aws_cloudwatch_event_target" "dev_agent_target" {
  rule     = aws_cloudwatch_event_rule.dev_agent_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.dev_agent.arn

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = false
    }
  }
}


# ---------------------------------------------------------------------------
# Trading Performance Agent
# Runs daily after Inner Mongolia ops ingestion (23:00 UTC = 07:00 CST).
# Calls run_trading_agent.py --send-email via the container CMD.
# ---------------------------------------------------------------------------

resource "aws_ecr_repository" "trading_performance_agent" {
  name = "bess-trading-performance-agent"
}

resource "aws_ecr_lifecycle_policy" "trading_performance_agent" {
  repository = aws_ecr_repository.trading_performance_agent.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_ecs_task_definition" "trading_performance_agent" {
  family                   = "${var.name}-trading-performance-agent"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "1024"
  memory                   = "2048"

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "trading-performance-agent"
      image     = var.image_trading_performance_agent
      essential = true

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "DB_DSN"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "ANTHROPIC_API_KEY"
          value = var.anthropic_api_key
        },
      {
        name  = "BEDROCK_REGION"
        value = "us-east-1"
      },
        {
          name  = "SMTP_HOST"
          value = var.smtp_host
        },
        {
          name  = "SMTP_PORT"
          value = var.smtp_port
        },
        {
          name  = "SMTP_USER"
          value = var.smtp_user
        },
        {
          name  = "SMTP_PASSWORD"
          value = var.smtp_password
        },
        {
          name  = "SMTP_FROM"
          value = var.smtp_from
        },
        {
          name  = "REPORT_EMAIL_TO"
          value = var.report_email_to
        },
        {
          name  = "UPLOADS_BUCKET_NAME"
          value = aws_s3_bucket.uploads.bucket
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "trading-performance-agent"
        }
      }
    }
  ])
}

# ─────────────────────────────────────────────────────────────────────────────
# Crystal-Ball Fortune Teller
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_ecr_repository" "crystal_ball" {
  name                 = "crystal-ball-fortune"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = false
  }
}

resource "aws_lb_target_group" "crystal_ball" {
  name_prefix = "tgcb-"
  port        = 8520
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/crystal-ball/_stcore/health"
    protocol            = "HTTP"
    matcher             = "200-399"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  lifecycle {
    create_before_destroy = true
  }

  tags = local.tags
}

resource "aws_lb_listener_rule" "crystal_ball_path" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 50

  action {
    type  = "authenticate-cognito"
    order = 1

    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.bess_users.arn
      user_pool_client_id = aws_cognito_user_pool_client.bess_client.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
    }
  }

  action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.crystal_ball.arn
  }

  condition {
    path_pattern {
      values = ["/crystal-ball", "/crystal-ball/", "/crystal-ball/*"]
    }
  }
}

resource "aws_ecs_task_definition" "crystal_ball" {
  family                   = "${var.name}-crystal-ball"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024

  execution_role_arn = aws_iam_role.task_execution.arn
  task_role_arn      = aws_iam_role.task_role.arn

  container_definitions = jsonencode([
    {
      name      = "crystal-ball"
      image     = var.image_crystal_ball
      essential = true

      portMappings = [
        {
          containerPort = 8520
          protocol      = "tcp"
        }
      ]

      # No "command" override: the image's entrypoint.sh starts the standalone
      # report scheduler AND streamlit with these same flags. Overriding command
      # here (as before 2026-09-14) silently disabled the report scheduler.

      environment = [
        {
          name  = "PGURL"
          value = "postgresql://${var.db_username}:${var.db_password}@${aws_db_instance.pg.address}:5432/${var.db_name}?sslmode=require"
        },
        {
          name  = "AWS_REGION"
          value = var.region
        },
        {
          name  = "ANTHROPIC_API_KEY"
          value = var.anthropic_api_key
        },
      {
        name  = "BEDROCK_REGION"
        value = "ap-southeast-1" # must match deployed region — global inference profiles verified working here (task def :66); us-east-1 was stale
      },
        {
          name  = "SMTP_HOST"
          value = var.smtp_host
        },
        {
          name  = "SMTP_PORT"
          value = var.smtp_port
        },
        {
          name  = "SMTP_USER"
          value = var.smtp_user
        },
        {
          name  = "SMTP_PASSWORD"
          value = var.smtp_password
        },
        {
          name  = "REPORT_FROM_EMAIL"
          value = var.smtp_user
        },
        {
          name  = "REPORT_TO_EMAIL"
          value = var.report_email_to
        },
        {
          name  = "WECOM_WEBHOOK_URL"
          value = var.crystal_ball_wecom_webhook_url
        },
        {
          name  = "TIMEZONE"
          value = "Asia/Shanghai"
        },
        {
          name  = "REPORT_HOUR"
          value = "7"
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = local.log_group
          awslogs-region        = var.region
          awslogs-stream-prefix = "crystal-ball"
        }
      }
    }
  ])

  # Image version is managed via CLI deploys (see Crystal-Ball HANDOFF.md);
  # terraform must not re-register/revert the task definition on apply.
  lifecycle { ignore_changes = [container_definitions] }

  tags = local.tags
}

resource "aws_ecs_service" "crystal_ball" {
  name            = "${var.name}-crystal-ball-svc"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.crystal_ball.arn
  desired_count   = var.desired_count_crystal_ball
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.crystal_ball.arn
    container_name   = "crystal-ball"
    container_port   = 8520
  }

  # desired_count + task_definition are managed via CLI (see Crystal-Ball
  # HANDOFF.md). Applies on 08-19 / 09-06 / 09-11 reset desired_count to 0 and
  # reverted the task def, killing the report scheduler three times.
  lifecycle { ignore_changes = [task_definition, desired_count] }

  depends_on = [aws_lb_listener.https]
  tags       = local.tags
}

resource "aws_cloudwatch_event_rule" "trading_performance_agent_daily" {
  name                = "${var.name}-trading-performance-agent-daily"
  description         = "Daily BESS trading performance review — runs after IM ops ingestion"
  schedule_expression = "cron(0 23 * * ? *)"
}

resource "aws_cloudwatch_event_target" "trading_performance_agent_target" {
  rule     = aws_cloudwatch_event_rule.trading_performance_agent_daily.name
  arn      = aws_ecs_cluster.this.arn
  role_arn = aws_iam_role.eventbridge_ecs.arn

  ecs_target {
    launch_type         = "FARGATE"
    task_definition_arn = aws_ecs_task_definition.trading_performance_agent.arn
    task_count          = 1

    network_configuration {
      subnets          = var.private_subnet_ids
      security_groups  = [aws_security_group.ecs_tasks.id]
      assign_public_ip = false
    }
  }
}
