# The container host belongs to this stack: its launch template, the Auto Scaling group that runs the template at a pinned
# numeric version, and the network it needs. The project profile changes them only by planning and applying this stack as the
# project's administrator. Outside an apply it sets the group's desired capacity to 0 or 1 (the group's maximum size is 1),
# which turns the host off and on. The platform stack looks up the VPC, the subnets, the security groups and the group by tag
# and name.
locals {
  # Resizing the host is a change of this stack: edit these, then plan and apply it; the Auto Scaling group below
  # takes the new template version through an instance refresh. Graviton only: the images are arm64.
  host_instance_type = "r7g.xlarge"
  # The root volume holds every service and job image and cannot grow without a new instance, so it is sized for the images.
  host_root_volume_gb = 80
  platform_vpc_cidr   = "10.40.0.0/16"
  data_mount_path     = "/data"

  # Every platform resource carries the Project tag that the budget filters on.
  project_tags = { Project = local.platform_project_tag, Environment = var.environment }
  host_name    = format(local.platform_name, "host")
  instance_tags = merge(local.project_tags, {
    Name = local.host_name
  })

  # The boot script bounds every wait and joins the cluster only after the data volume is mounted. The data volume and
  # Elastic IP belong to the platform stack, which applies later, so the script finds each by its Name and Project tags.
  data_volume_name = format(local.platform_name, "host_data")
  # The scratch volume is a second volume of the platform stack, mounted under the data mount at the folder the job task volumes use.
  scratch_volume_name = format(local.platform_name, "host_scratch")
  scratch_mount_path  = "${local.data_mount_path}/job_scratch"
  # The host keeps one private address for its whole life: a network interface of this stack with its own Name, found by boot through the same tags.
  # The host's primary interface carries the host Name tag, so the interface needs a different one or boot would find two.
  interface_name = format(local.platform_name, "host_address")
  host_user_data = templatefile("${path.module}/host_boot.sh.tftpl", {
    region              = var.aws_region
    mount_path          = local.data_mount_path
    cluster_name        = local.cluster_name
    data_volume_name    = local.data_volume_name
    scratch_volume_name = local.scratch_volume_name
    scratch_path        = local.scratch_mount_path
    address_name        = local.host_name
    interface_name      = local.interface_name
    project_tag         = local.platform_project_tag
    job_firewall_rules  = file("${path.module}/host_job_firewall.nft")
  })
}

data "aws_ssm_parameter" "ecs_ami" {
  name = "/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id"
}

# Public subnets only, with no NAT gateway: the host and the run tasks reach AWS services and image registries through
# the internet gateway. Flow logs are left out to stay within the CloudWatch free allowance.
#trivy:ignore:AWS-0178
resource "aws_vpc" "platform" {
  #checkov:skip=CKV2_AWS_11:Flow logs are left out to stay within the CloudWatch free allowance (owner-accepted budget design).
  #checkov:skip=CKV2_AWS_12:Nothing uses the default security group; adopting it would need permission to change an untagged group.
  cidr_block           = local.platform_vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = merge(local.project_tags, {
    Name = format(local.platform_name, "vpc")
  })
}

resource "aws_security_group" "host" {
  name        = local.host_name
  description = "Container host: reachable only from the run tasks on the service ports and the owner addresses."
  vpc_id      = aws_vpc.platform.id

  tags = merge(local.project_tags, {
    Name = local.host_name
  })
}

# The private address that services, jobs and job launches use to reach the host. The address belongs to this interface, not to an
# instance, so a stopped and started host, a replaced instance and a new template version keep it. Boot attaches the interface
# as the second interface of the instance; the platform stack finds it by tag and exports its address. The interface sits in the
# subnet of the host group, because an interface attaches only inside its own availability zone, and carries the host group so the
# run tasks reach the service ports at this address. Replacing the interface (a new subnet or a deleted interface) gives the host a
# new address, which the services and jobs stacks take over at their next apply.
resource "aws_network_interface" "host_address" {
  description       = "Persistent private address of the container host"
  subnet_id         = aws_subnet.public[0].id
  security_groups   = [aws_security_group.host.id]
  source_dest_check = true

  tags = merge(local.project_tags, {
    Name = local.interface_name
  })
}

resource "aws_launch_template" "host" {
  #checkov:skip=CKV_AWS_88:With no NAT gateway the host needs a public IP to reach AWS endpoints; boot replaces it with the Elastic IP.
  name                   = local.host_name
  image_id               = data.aws_ssm_parameter.ecs_ami.insecure_value
  instance_type          = local.host_instance_type
  update_default_version = true
  # EC2 accepts 16,384 raw bytes of user data. The boot script is larger as text, so it is sent gzip compressed, which
  # cloud-init expands before it runs the script.
  user_data = base64gzip(local.host_user_data)

  iam_instance_profile {
    arn = aws_iam_instance_profile.ecs_host.arn
  }

  # The instance takes a temporary public IP until boot associates the Elastic IP; without it the host could not reach
  # the AWS endpoints it needs to do so.
  network_interfaces {
    device_index                = 0
    associate_public_ip_address = true
    delete_on_termination       = true
    security_groups             = [aws_security_group.host.id]
  }

  block_device_mappings {
    device_name = "/dev/xvda"

    ebs {
      volume_type           = "gp3"
      volume_size           = local.host_root_volume_gb
      encrypted             = true
      kms_key_id            = contains(var.data_key_services, "host_root") ? var.data_bucket_kms_key_arn : null
      delete_on_termination = true
    }
  }

  # Tokens and a hop limit of 1 keep bridge-network containers off the metadata service. Host-network containers share
  # the host's network, so the boot script's firewall drops their metadata traffic unless they run as root. IPv6
  # metadata stays off, so the IPv4 rule covers the only endpoint. Boot finds the data volume and the Elastic IP by tag
  # through the EC2 API, so the instance tags stay unreadable through the metadata service.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
    http_protocol_ipv6          = "disabled"
    instance_metadata_tags      = "disabled"
  }

  tag_specifications {
    resource_type = "instance"
    tags          = local.instance_tags
  }

  tag_specifications {
    resource_type = "volume"
    tags          = local.instance_tags
  }

  tag_specifications {
    resource_type = "network-interface"
    tags          = merge(local.project_tags, { Name = local.host_name })
  }

  tags = local.instance_tags

  lifecycle {
    precondition {
      condition     = !contains(var.data_key_services, "host_root") || var.data_bucket_kms_key_arn != null
      error_message = "Selecting host_root in data_key_services requires data_bucket_kms_key_arn."
    }
  }
}

# The host starts off. The data volume and the Elastic IP belong to the platform stack, which applies after this one, so a
# host started now could not find them. After the platform apply the project user turns the host on with
# autoscaling:SetDesiredCapacity, which the group's maximum size of 1 limits to one instance, and off again the same way.
# Terraform ignores the desired capacity afterwards. A new template version (instance type, image or boot script) is a new
# number in this block, applied by the project profile like the rest of this stack, and replaces a running host through an instance refresh.
resource "aws_autoscaling_group" "host" {
  name                  = local.host_name
  min_size              = 0
  max_size              = 1
  desired_capacity      = 0
  vpc_zone_identifier   = [aws_subnet.public[0].id]
  health_check_type     = "EC2"
  protect_from_scale_in = false

  launch_template {
    id      = aws_launch_template.host.id
    version = tostring(aws_launch_template.host.latest_version)
  }

  instance_refresh {
    strategy = "Rolling"

    preferences {
      min_healthy_percentage = 0
    }
  }

  dynamic "tag" {
    for_each = merge(local.project_tags, { Name = local.host_name })

    content {
      key                 = tag.key
      value               = tag.value
      propagate_at_launch = false
    }
  }

  # ECS adds this tag when it creates the capacity provider; declaring it as ECS sets it keeps the IAM plan free of drift.
  tag {
    key                 = "AmazonECSManaged"
    value               = ""
    propagate_at_launch = true
  }

  lifecycle {
    ignore_changes = [desired_capacity]
  }
}
