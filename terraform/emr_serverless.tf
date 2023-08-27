resource "aws_cloudwatch_log_group" "emr_serverless" {
  name              = "/aws/emr-serverless/${var.project}-${var.environment}"
  retention_in_days = 30
  tags              = local.tags
}

resource "aws_emrserverless_application" "spark" {
  name          = "${var.project}-${var.environment}-spark"
  release_label = "emr-7.0.0"
  type          = "SPARK"

  auto_start_configuration { enabled = true }

  auto_stop_configuration {
    enabled               = true
    idle_timeout_minutes  = 15
  }

  initial_capacity {
    worker_type = "Driver"
    worker_configuration {
      cpu    = "2 vCPU"
      memory = "4 GB"
      disk   = "50 GB"
    }
  }

  initial_capacity {
    worker_type = "Executor"
    worker_configuration {
      cpu    = "4 vCPU"
      memory = "16 GB"
      disk   = "50 GB"
    }
  }

  maximum_capacity {
    cpu    = "32 vCPU"
    memory = "128 GB"
    disk   = "2000 GB"
  }

  monitoring_configuration {
    cloud_watch_logging_configuration {
      enabled        = true
      log_group_name = aws_cloudwatch_log_group.emr_serverless.name
    }
  }

  tags = local.tags
}
