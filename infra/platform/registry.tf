locals {
  registry_keyed = contains(var.data_key_services, "registry")
}

resource "aws_ecr_repository" "image" {
  for_each = local.ecr_repositories

  name                 = format(local.name, each.key)
  image_tag_mutability = "IMMUTABLE"
  force_delete         = var.allow_destructive_teardown

  image_scanning_configuration {
    scan_on_push = true
  }

  dynamic "encryption_configuration" {
    for_each = local.registry_keyed ? [1] : []
    content {
      encryption_type = "KMS"
      kms_key         = var.data_key_arn
    }
  }

  # The group of every image is checked on every plan, so a typo in the group of an image that a switch would leave out cannot keep or drop its repository unseen.
  # scripts/infrastructure/push_images.py checks the same list before an image is pushed.
  lifecycle {
    precondition {
      condition     = alltrue([for name, group in local.image_groups : contains(local.repository_groups, group)])
      error_message = "Every image of infra/services/images.json needs a repository_group of always, monitoring or serving. Fix: ${join(", ", [for name, group in local.image_groups : name if !contains(local.repository_groups, group)])}."
    }

    precondition {
      condition     = !local.registry_keyed || var.data_key_arn != null
      error_message = "Selecting registry in data_key_services requires data_key_arn."
    }
  }
}

resource "aws_ecr_lifecycle_policy" "image" {
  for_each = aws_ecr_repository.image

  repository = each.value.name
  policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Expire untagged images after one day"
        selection = {
          tagStatus   = "untagged"
          countType   = "sinceImagePushed"
          countUnit   = "days"
          countNumber = 1
        }
        action = { type = "expire" }
      },
      {
        rulePriority = 2
        description  = "Keep the most recent images"
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = var.ecr_keep_images
        }
        action = { type = "expire" }
      }
    ]
  })

  # Replacing a repository deletes its lifecycle policy in AWS, while repository = each.value.name stays the same string.
  # The ARN is unknown only while the repository is replaced. The whole repository would also trigger on a change of its tags.
  lifecycle {
    replace_triggered_by = [aws_ecr_repository.image[each.key].arn]
  }
}
