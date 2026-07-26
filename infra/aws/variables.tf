variable "aws_region" {
  description = "AWS region for the Ireland mirror."
  type        = string
  default     = "eu-west-1"
}

variable "availability_zone" {
  description = "Availability Zone shared by the instance and data volume."
  type        = string
  default     = "eu-west-1a"
}

variable "ami_id" {
  description = "Pinned Ubuntu 24.04 amd64 AMI used by the legacy instance."
  type        = string
  default     = "ami-07dcad2e028cc44c9"
}

variable "instance_type" {
  description = "Compute shape retained from the legacy instance."
  type        = string
  default     = "t3.small"
}

variable "subnet_id" {
  description = "Existing public subnet managed by the legacy infrastructure stack."
  type        = string
  default     = "subnet-0096da5936bae46f0"
}

variable "security_group_id" {
  description = "Existing SSH/dashboard security group."
  type        = string
  default     = "sg-0d538cc8925019b20"
}

variable "key_name" {
  description = "Existing EC2 key pair name."
  type        = string
  default     = "polymarket-infra-ireland-dev-ssh"
}

variable "iam_instance_profile" {
  description = "Existing SSM instance profile."
  type        = string
  default     = "polymarket-dev-ssm"
}

variable "private_ip" {
  description = "Private IPv4 address retained from the legacy instance."
  type        = string
  default     = "10.42.0.4"
}

variable "ebs_kms_key_id" {
  description = "KMS key already used by the legacy encrypted root volume."
  type        = string
  default     = "arn:aws:kms:eu-west-1:443678200068:key/accdb932-7aa0-4707-b5b1-7e9fb517162c"
}

variable "data_volume_size_gib" {
  description = "Dedicated recordings/evidence capacity."
  type        = number
  default     = 200

  validation {
    condition     = var.data_volume_size_gib >= 100
    error_message = "The data volume must be at least 100 GiB for the current evidence rate."
  }
}
