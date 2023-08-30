resource "aws_security_group" "msk" {
  name        = "${var.project}-${var.environment}-msk"
  description = "Security group for Amazon MSK brokers"
  vpc_id      = var.vpc_id
  tags        = local.tags
}

resource "aws_security_group_rule" "msk_ingress_sg" {
  for_each                = toset(var.msk_allowed_ingress_security_group_ids)
  type                    = "ingress"
  security_group_id       = aws_security_group.msk.id
  from_port               = 9094
  to_port                 = 9094
  protocol                = "tcp"
  source_security_group_id = each.value
  description             = "Allow MSK TLS traffic from allowed security groups"
}

resource "aws_security_group_rule" "msk_ingress_cidr" {
  for_each          = toset(var.msk_allowed_ingress_cidr_blocks)
  type              = "ingress"
  security_group_id = aws_security_group.msk.id
  from_port         = 9094
  to_port           = 9094
  protocol          = "tcp"
  cidr_blocks       = [each.value]
  description       = "Allow MSK TLS traffic from approved CIDR blocks"
}

resource "aws_security_group_rule" "msk_egress" {
  type              = "egress"
  security_group_id = aws_security_group.msk.id
  from_port         = 0
  to_port           = 0
  protocol          = "-1"
  cidr_blocks       = ["0.0.0.0/0"]
  ipv6_cidr_blocks  = ["::/0"]
  description       = "Allow outbound traffic"
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${var.project}-${var.environment}-msk"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.m5.large"
    client_subnets  = var.private_subnet_ids
    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = 1000
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }

    encryption_at_rest_kms_key_arn = var.msk_kms_key_arn
  }

  enhanced_monitoring = "PER_TOPIC_PER_PARTITION"

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  tags = local.tags
}

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/${var.project}-${var.environment}"
  retention_in_days = 30
  tags              = local.tags
}
