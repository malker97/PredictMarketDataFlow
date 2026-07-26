#!/bin/bash
set -eu

install -d -m 700 -o ubuntu -g ubuntu /home/ubuntu/.ssh
grep -qF "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOZI/2cQ+wTLWLL2wEUukXo1UfW4W5WpFrDq5Cvhb+zd polymarket-dev-20260723" /home/ubuntu/.ssh/authorized_keys 2>/dev/null || echo "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOZI/2cQ+wTLWLL2wEUukXo1UfW4W5WpFrDq5Cvhb+zd polymarket-dev-20260723" >> /home/ubuntu/.ssh/authorized_keys
chown ubuntu:ubuntu /home/ubuntu/.ssh/authorized_keys
chmod 600 /home/ubuntu/.ssh/authorized_keys
