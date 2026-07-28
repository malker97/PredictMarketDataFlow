locals {
  common_tags = {
    Project     = "polymarket"
    Environment = "ireland-dev"
    ManagedBy   = "terraform"
    CostScope   = "low-cost-dev"
  }
}

resource "aws_instance" "polymarket" {
  ami                         = var.ami_id
  instance_type               = var.instance_type
  availability_zone           = var.availability_zone
  subnet_id                   = var.subnet_id
  private_ip                  = var.private_ip
  associate_public_ip_address = true
  vpc_security_group_ids      = [var.security_group_id]
  key_name                    = var.key_name
  iam_instance_profile        = var.iam_instance_profile

  ebs_optimized                        = false
  monitoring                           = false
  source_dest_check                    = true
  disable_api_termination              = false
  instance_initiated_shutdown_behavior = "stop"

  user_data = templatefile("${path.module}/cloud-init.sh", {
    maintenance_script         = file("${path.module}/polymarket-maintenance.sh")
    maintenance_status_script  = file("${path.module}/maintenance-status.sh")
    maintenance_status_service = file("${path.module}/../systemd/pm-maintenance-status.service")
    maintenance_status_timer   = file("${path.module}/../systemd/pm-maintenance-status.timer")
    needrestart_config         = file("${path.module}/host/polymarket-needrestart.conf")
    package_service_policy     = file("${path.module}/host/polymarket-policy-rc.d")
    unattended_upgrades_config = file("${path.module}/host/99-polymarket-unattended-upgrades")
  })
  user_data_replace_on_change = true

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
    instance_metadata_tags      = "disabled"
  }

  cpu_options {
    core_count       = 1
    threads_per_core = 2
  }

  credit_specification {
    cpu_credits = "standard"
  }

  root_block_device {
    delete_on_termination = true
    encrypted             = true
    kms_key_id            = var.ebs_kms_key_id
    volume_size           = 10
    volume_type           = "gp3"
    iops                  = 3000
    throughput            = 125

    tags = merge(local.common_tags, {
      Name = "polymarket-infra-ireland-dev-root"
    })
  }

  tags = merge(local.common_tags, {
    Name = "polymarket-infra-ireland-dev-dev"
    Role = "dev-instance"
  })
}

resource "aws_ebs_volume" "data" {
  availability_zone = var.availability_zone
  encrypted         = true
  kms_key_id        = var.ebs_kms_key_id
  size              = var.data_volume_size_gib
  type              = "gp3"
  iops              = 3000
  throughput        = 125

  tags = merge(local.common_tags, {
    Name = "polymarket-infra-ireland-dev-data"
    Role = "recordings-and-evidence"
  })

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_volume_attachment" "data" {
  device_name = "/dev/sdf"
  instance_id = aws_instance.polymarket.id
  volume_id   = aws_ebs_volume.data.id
}
