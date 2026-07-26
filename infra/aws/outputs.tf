output "instance_id" {
  value = aws_instance.polymarket.id
}

output "public_ip" {
  value = aws_instance.polymarket.public_ip
}

output "private_ip" {
  value = aws_instance.polymarket.private_ip
}

output "data_volume_id" {
  value = aws_ebs_volume.data.id
}
