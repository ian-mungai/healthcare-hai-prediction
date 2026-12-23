# Planted policies that the boundary evaluator in tests/boundary_requests must refuse or accept. Each refused case is a grant that the boundary
# does not cover for every request it allows: a Deny scoped inside a granted wildcard, a granted wildcard wider than the Allow it relies on, a
# role condition operator weaker than the boundary's, a role condition the evaluator cannot prove and an ARN that matches a boundary pattern
# only when a wildcard crosses the ':' between ARN components. IAM compares ARNs component by component, so such an ARN, for example one that
# names another account, is matched by no Allow or Deny and every such comparison is reported unsupported. So is an ARN without six
# components that overlaps a Deny or an Allow NotResource, which stays refused. Only "*" and identical text are exempt. The last run is the
# control: grants that the boundary covers stay accepted, so the evaluator does not refuse everything.

variables {
  role_boundaries = { planted_role = "planted_boundary" }
  requests        = []
}

run "scoped_deny_under_granted_wildcard" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "DvcObjects", Effect = "Allow", Action = ["s3:DeleteObject", "s3:PutObject"], Resource = "arn:aws:s3:::example-data-bucket/dvc/*" },
          { Sid = "DenyPrivateWrites", Effect = "Deny", Action = "s3:PutObject", Resource = "arn:aws:s3:::example-data-bucket/dvc/private/*" },
          { Sid = "DenyDeletes", Effect = "Deny", Action = "s3:DeleteObject", Resource = "*" },
        ]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "WriteDvc", Effect = "Allow", Action = "s3:PutObject", Resource = "arn:aws:s3:::example-data-bucket/dvc/*" },
          { Sid = "AnyObjectAction", Effect = "Allow", Action = "s3:*Object", Resource = "arn:aws:s3:::example-data-bucket/dvc/files/x" },
        ]
      })
    }]
  }

  assert {
    condition = jsonencode(output.grants_outside_boundary) == jsonencode([
      "planted_role: s3:*Object on arn:aws:s3:::example-data-bucket/dvc/files/x (denied by DenyDeletes)",
      "planted_role: s3:PutObject on arn:aws:s3:::example-data-bucket/dvc/* (denied by DenyPrivateWrites)",
    ]) && length(output.unsupported) == 0
    error_message = "A Deny that overlaps a granted wildcard must refuse the grant: ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "granted_wildcard_wider_than_allow" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version   = "2012-10-17"
        Statement = [{ Sid = "OneCharacterKeys", Effect = "Allow", Action = "s3:GetObject", Resource = "arn:aws:s3:::example-data-bucket/dvc/?" }]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version   = "2012-10-17"
        Statement = [{ Sid = "ReadDvc", Effect = "Allow", Action = "s3:GetObject", Resource = "arn:aws:s3:::example-data-bucket/dvc/*" }]
      })
    }]
  }

  assert {
    condition     = jsonencode(output.grants_outside_boundary) == jsonencode(["planted_role: s3:GetObject on arn:aws:s3:::example-data-bucket/dvc/*"])
    error_message = "A granted wildcard wider than every Allow pattern must be refused: ${jsonencode(output.grants_outside_boundary)}"
  }
}

run "role_string_like_against_boundary_string_equals" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid       = "CreateOnce"
          Effect    = "Allow"
          Action    = "s3:PutObject"
          Resource  = "arn:aws:s3:::example-data-bucket/promote/*"
          Condition = { StringEquals = { "s3:if-none-match" = "*" } }
        }]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid       = "WriteAnyMatch"
          Effect    = "Allow"
          Action    = "s3:PutObject"
          Resource  = "arn:aws:s3:::example-data-bucket/promote/*"
          Condition = { StringLike = { "s3:if-none-match" = "*" } }
        }]
      })
    }]
  }

  assert {
    condition     = jsonencode(output.grants_outside_boundary) == jsonencode(["planted_role: s3:PutObject on arn:aws:s3:::example-data-bucket/promote/*"]) && length(output.unsupported) == 0
    error_message = "A role StringLike \"*\" allows values that a boundary StringEquals \"*\" refuses: ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "role_date_condition_on_tested_key" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid       = "LongTermCredentialsOnly"
          Effect    = "Allow"
          Action    = "s3:GetObject"
          Resource  = "arn:aws:s3:::example-data-bucket/dvc/*"
          Condition = { Null = { "aws:TokenIssueTime" = "true" } }
        }]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid       = "ReadWithRecentToken"
          Effect    = "Allow"
          Action    = "s3:GetObject"
          Resource  = "arn:aws:s3:::example-data-bucket/dvc/*"
          Condition = { DateGreaterThan = { "aws:TokenIssueTime" = "2026-01-01T00:00:00Z" } }
        }]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.unsupported) == jsonencode(["planted_role ReadWithRecentToken: condition operator DateGreaterThan on aws:tokenissuetime, a key the boundary tests"]) &&
      jsonencode(output.grants_outside_boundary) == jsonencode(["planted_role: s3:GetObject on arn:aws:s3:::example-data-bucket/dvc/*"])
    )
    error_message = "A role DateGreaterThan on a key the boundary tests must be unsupported and refused: unsupported ${jsonencode(output.unsupported)}, grants ${jsonencode(output.grants_outside_boundary)}"
  }
}

run "role_date_condition_on_untested_key" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version   = "2012-10-17"
        Statement = [{ Sid = "DvcReads", Effect = "Allow", Action = "s3:GetObject", Resource = "arn:aws:s3:::example-data-bucket/dvc/*" }]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid       = "ReadAfterDate"
          Effect    = "Allow"
          Action    = "s3:GetObject"
          Resource  = "arn:aws:s3:::example-data-bucket/dvc/*"
          Condition = { DateGreaterThan = { "aws:CurrentTime" = "2026-01-01T00:00:00Z" } }
        }]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.narrowing_role_conditions) == jsonencode(["planted_role ReadAfterDate: condition operator DateGreaterThan on aws:currenttime"]) &&
      length(output.unsupported) == 0 && length(output.grants_outside_boundary) == 0
    )
    error_message = "A role condition on a key the boundary never tests only narrows the grant and must be listed, not dropped: narrowing ${jsonencode(output.narrowing_role_conditions)}, unsupported ${jsonencode(output.unsupported)}, grants ${jsonencode(output.grants_outside_boundary)}"
  }
}

run "cross_account_arn_condition_against_arn_like_account" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid       = "AccountClusters"
          Effect    = "Allow"
          Action    = ["ecs:ListTasks", "ecs:DescribeTasks", "ecs:ListContainerInstances"]
          Resource  = "*"
          Condition = { ArnLike = { "ecs:cluster" = "arn:aws:ecs:*:example:cluster/*" } }
        }]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [
          {
            Sid       = "ListOtherAccount"
            Effect    = "Allow"
            Action    = "ecs:ListTasks"
            Resource  = "*"
            Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y" } }
          },
          {
            Sid       = "DescribeOtherAccount"
            Effect    = "Allow"
            Action    = "ecs:DescribeTasks"
            Resource  = "*"
            Condition = { ArnLike = { "ecs:cluster" = "arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/*" } }
          },
          {
            Sid       = "ListOwnCluster"
            Effect    = "Allow"
            Action    = "ecs:ListContainerInstances"
            Resource  = "*"
            Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:example:cluster/own" } }
          },
        ]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.grants_outside_boundary) == jsonencode(["planted_role: ecs:DescribeTasks on *", "planted_role: ecs:ListTasks on *"]) &&
      jsonencode(sort(output.unsupported)) == jsonencode(sort([
        "planted_role: ecs:DescribeTasks on *: AccountClusters arn:aws:ecs:*:example:cluster/* reaches arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/* only when a wildcard crosses an ARN component",
        "planted_role: ecs:ListTasks on *: AccountClusters arn:aws:ecs:*:example:cluster/* reaches arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y only when a wildcard crosses an ARN component",
      ])) &&
      output.grants_checked == 3
    )
    error_message = "A role ARN condition that names another account must not pass a boundary ArnLike account restriction: grants ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "arn_wildcard_spanning_component_separator" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "ProjectParameters"
            Effect   = "Allow"
            Action   = "ssm:GetParameter"
            Resource = ["arn:aws:ssm:*:example:parameter/project/*", "arn:aws:ssm:us-west-?:example:parameter/pinned"]
          },
          { Sid = "ProjectLogs", Effect = "Allow", Action = "logs:GetLogEvents", Resource = "arn:aws:logs:us-*:example:log-group:project" },
          { Sid = "PassRoles", Effect = "Allow", Action = "iam:PassRole", Resource = "*" },
          { Sid = "DenyOutsideRoles", Effect = "Deny", Action = "iam:PassRole", NotResource = "arn:aws:iam::*:role/example_*" },
        ]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "ReadParameters"
            Effect = "Allow"
            Action = "ssm:GetParameter"
            Resource = [
              "arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/project/y",
              "arn:aws:ssm:us-west-::example:parameter/pinned",
              "arn:aws:ssm:us-west-2:example:parameter/project/a",
            ]
          },
          { Sid = "ReadLogs", Effect = "Allow", Action = "logs:GetLogEvents", Resource = "arn:aws:logs:us-west-2:other:x:example:log-group:project" },
          { Sid = "PassRoles", Effect = "Allow", Action = "iam:PassRole", Resource = ["arn:aws:iam::other:role/x:y:role/example_z", "arn:aws:iam::example:role/example_task"] },
        ]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.grants_outside_boundary) == jsonencode(sort([
        "planted_role: iam:PassRole on arn:aws:iam::other:role/x:y:role/example_z (denied by DenyOutsideRoles)",
        "planted_role: logs:GetLogEvents on arn:aws:logs:us-west-2:other:x:example:log-group:project",
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/project/y",
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-::example:parameter/pinned",
      ])) &&
      jsonencode(sort(output.unsupported)) == jsonencode(sort([
        "planted_role: iam:PassRole on arn:aws:iam::other:role/x:y:role/example_z: DenyOutsideRoles arn:aws:iam::*:role/example_* reaches arn:aws:iam::other:role/x:y:role/example_z only when a wildcard crosses an ARN component",
        "planted_role: logs:GetLogEvents on arn:aws:logs:us-west-2:other:x:example:log-group:project: ProjectLogs arn:aws:logs:us-*:example:log-group:project reaches arn:aws:logs:us-west-2:other:x:example:log-group:project only when a wildcard crosses an ARN component",
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/project/y: ProjectParameters arn:aws:ssm:*:example:parameter/project/* reaches arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/project/y only when a wildcard crosses an ARN component",
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-::example:parameter/pinned: ProjectParameters arn:aws:ssm:us-west-?:example:parameter/pinned reaches arn:aws:ssm:us-west-::example:parameter/pinned only when a wildcard crosses an ARN component",
      ])) &&
      output.grants_checked == 6
    )
    error_message = "A * or ? that crosses ':' between ARN components must not prove a grant: grants ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "arn_requests_decided_by_component" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "ProjectParameters", Effect = "Allow", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:*:example:parameter/project/*" },
          {
            Sid       = "AccountClusters"
            Effect    = "Allow"
            Action    = "ecs:ListTasks"
            Resource  = "*"
            Condition = { ArnLike = { "ecs:cluster" = "arn:aws:ecs:*:example:cluster/*" } }
          },
        ]
      })
    }
    role_policies = []
    requests = [
      {
        label    = "other account parameter"
        role     = "planted_role"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/project/y"
        context  = {}
        allowed  = false
      },
      {
        label    = "own parameter"
        role     = "planted_role"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:example:parameter/project/y"
        context  = {}
        allowed  = true
      },
      {
        label    = "other account cluster"
        role     = "planted_role"
        action   = "ecs:ListTasks"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y"] }
        allowed  = false
      },
      {
        label    = "own cluster"
        role     = "planted_role"
        action   = "ecs:ListTasks"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:example:cluster/own"] }
        allowed  = true
      },
    ]
  }

  assert {
    condition = (
      length(output.wrong_requests) == 0 &&
      jsonencode(sort(output.unsupported)) == jsonencode(sort([
        "request other account cluster: AccountClusters arn:aws:ecs:*:example:cluster/* reaches arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y only when a wildcard crosses an ARN component",
        "request other account parameter: ProjectParameters arn:aws:ssm:*:example:parameter/project/* reaches arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/project/y only when a wildcard crosses an ARN component",
      ]))
    )
    error_message = "A representative request must be matched component by component: wrong ${jsonencode(output.wrong_requests)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "arn_deny_matched_by_component_on_requests" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "ListAll", Effect = "Allow", Action = ["ecs:ListTasks", "ssm:GetParameter"], Resource = "*" },
          {
            Sid       = "DenyAccountClusters"
            Effect    = "Deny"
            Action    = "ecs:ListTasks"
            Resource  = "*"
            Condition = { ArnLike = { "ecs:cluster" = "arn:aws:ecs:*:example:cluster/*" } }
          },
          { Sid = "DenySecrets", Effect = "Deny", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:*:example:parameter/secret/*" },
        ]
      })
    }
    role_policies = []
    requests = [
      {
        label    = "other account cluster expected deny"
        role     = "planted_role"
        action   = "ecs:ListTasks"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y"] }
        allowed  = false
      },
      {
        label    = "other account cluster expected allow"
        role     = "planted_role"
        action   = "ecs:ListTasks"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y"] }
        allowed  = true
      },
      {
        label    = "own cluster"
        role     = "planted_role"
        action   = "ecs:ListTasks"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:example:cluster/own"] }
        allowed  = false
      },
      {
        label    = "other cluster"
        role     = "planted_role"
        action   = "ecs:ListTasks"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:other:cluster/own"] }
        allowed  = true
      },
      {
        label    = "other account secret"
        role     = "planted_role"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/secret/y"
        context  = {}
        allowed  = true
      },
      {
        label    = "own secret"
        role     = "planted_role"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:example:parameter/secret/y"
        context  = {}
        allowed  = false
      },
    ]
  }

  assert {
    condition = (
      jsonencode(output.wrong_requests) == jsonencode(["other account cluster expected deny: expected deny, allow by [ListAll], deny by []"]) &&
      jsonencode(sort(output.unsupported)) == jsonencode(sort([
        "request other account cluster expected allow: DenyAccountClusters arn:aws:ecs:*:example:cluster/* reaches arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y only when a wildcard crosses an ARN component",
        "request other account cluster expected deny: DenyAccountClusters arn:aws:ecs:*:example:cluster/* reaches arn:aws:ecs:us-west-2:other:cluster/x:example:cluster/y only when a wildcard crosses an ARN component",
        "request other account secret: DenySecrets arn:aws:ssm:*:example:parameter/secret/* reaches arn:aws:ssm:us-west-2:other:parameter/x:example:parameter/secret/y only when a wildcard crosses an ARN component",
      ]))
    )
    error_message = "A Deny ARN condition or resource must be matched component by component and each crossing reported whatever the outcome: wrong ${jsonencode(output.wrong_requests)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "grant_deny_overlap_only_across_components" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "OtherParameters", Effect = "Allow", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:us-west-2:other:parameter/*" },
          { Sid = "DenyExampleParameters", Effect = "Deny", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:*:example:parameter/*" },
        ]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version   = "2012-10-17"
        Statement = [{ Sid = "ReadOther", Effect = "Allow", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:us-west-2:other:parameter/a*" }]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.grants_outside_boundary) == jsonencode(["planted_role: ssm:GetParameter on arn:aws:ssm:us-west-2:other:parameter/a* (denied by DenyExampleParameters)"]) &&
      jsonencode(output.unsupported) == jsonencode([
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-2:other:parameter/a*: DenyExampleParameters arn:aws:ssm:*:example:parameter/* reaches arn:aws:ssm:us-west-2:other:parameter/a* only when a wildcard crosses an ARN component",
      ])
    )
    error_message = "A Deny that overlaps a grant only across ARN components must still refuse it and be reported: grants ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "short_arn_grant_overlapping_a_deny" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "AllParameters", Effect = "Allow", Action = "ssm:GetParameter", Resource = "*" },
          { Sid = "DenyExampleParameters", Effect = "Deny", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:us-west-2:example:parameter/*" },
        ]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid      = "ReadParameters"
          Effect   = "Allow"
          Action   = "ssm:GetParameter"
          Resource = ["arn:aws:ssm:*", "*", "arn:aws:ssm:us-west-2:example:parameter/*", "arn:aws:ssm:us-west-2:other:parameter/x"]
        }]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.grants_outside_boundary) == jsonencode(sort([
        "planted_role: ssm:GetParameter on arn:aws:ssm:* (denied by DenyExampleParameters)",
        "planted_role: ssm:GetParameter on * (denied by DenyExampleParameters)",
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-2:example:parameter/* (denied by DenyExampleParameters)",
      ])) &&
      jsonencode(output.unsupported) == jsonencode([
        "planted_role: ssm:GetParameter on arn:aws:ssm:*: DenyExampleParameters arn:aws:ssm:us-west-2:example:parameter/* reaches arn:aws:ssm:* only when a wildcard crosses an ARN component",
      ]) &&
      output.grants_checked == 4
    )
    error_message = "A grant ARN without six components that overlaps a Deny must stay refused and be reported; only * and identical text are exempt: grants ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "short_arn_grant_overlapping_an_allow_not_resource" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version   = "2012-10-17"
        Statement = [{ Sid = "AllButExampleParameters", Effect = "Allow", Action = "ssm:GetParameter", NotResource = "arn:aws:ssm:us-west-2:example:parameter/*" }]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [{
          Sid      = "ReadParameters"
          Effect   = "Allow"
          Action   = "ssm:GetParameter"
          Resource = ["arn:aws:ssm:*", "arn:aws:ssm:us-west-2:example:parameter/*", "arn:aws:ssm:us-west-2:other:parameter/x"]
        }]
      })
    }]
  }

  assert {
    condition = (
      jsonencode(output.grants_outside_boundary) == jsonencode(sort([
        "planted_role: ssm:GetParameter on arn:aws:ssm:*",
        "planted_role: ssm:GetParameter on arn:aws:ssm:us-west-2:example:parameter/*",
      ])) &&
      jsonencode(output.unsupported) == jsonencode([
        "planted_role: ssm:GetParameter on arn:aws:ssm:*: AllButExampleParameters arn:aws:ssm:us-west-2:example:parameter/* reaches arn:aws:ssm:* only when a wildcard crosses an ARN component",
      ]) &&
      output.grants_checked == 3
    )
    error_message = "A grant ARN without six components that overlaps an Allow NotResource must stay unallowed and be reported; identical text is exempt: grants ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "covered_grants_stay_accepted" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries = {
      planted_boundary = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "DvcObjects", Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = "arn:aws:s3:::example-data-bucket/dvc/*" },
          {
            Sid       = "ListOneCluster"
            Effect    = "Allow"
            Action    = "ecs:ListTasks"
            Resource  = "*"
            Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:*:cluster/example_cluster" } }
          },
          {
            Sid       = "CreateOnce"
            Effect    = "Allow"
            Action    = "s3:PutObject"
            Resource  = "arn:aws:s3:::example-data-bucket/promote/*"
            Condition = { StringEquals = { "s3:if-none-match" = "*" } }
          },
          { Sid = "DenyPrivateWrites", Effect = "Deny", Action = "s3:PutObject", Resource = "arn:aws:s3:::example-data-bucket/mlflow/private/*" },
          { Sid = "DenyAllButPassRoleOnRoles", Effect = "Deny", NotAction = "iam:PassRole", Resource = "arn:aws:iam::*:role/example_*" },
        ]
      })
    }
    role_policies = [{
      role = "planted_role"
      policy = jsonencode({
        Version = "2012-10-17"
        Statement = [
          { Sid = "ReadWriteDvcFiles", Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = "arn:aws:s3:::example-data-bucket/dvc/files/*" },
          {
            Sid       = "ListClusterTasks"
            Effect    = "Allow"
            Action    = "ecs:ListTasks"
            Resource  = "*"
            Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:example:cluster/example_cluster" } }
          },
          {
            Sid       = "CreateReceipt"
            Effect    = "Allow"
            Action    = "s3:PutObject"
            Resource  = "arn:aws:s3:::example-data-bucket/promote/m1/*"
            Condition = { StringEquals = { "s3:if-none-match" = "*" }, Null = { "s3:if-match" = "true" } }
          },
        ]
      })
    }]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked == 4
    error_message = "Grants that the boundary covers must stay accepted: ${jsonencode(output.grants_outside_boundary)}, unsupported ${jsonencode(output.unsupported)}"
  }
}

run "bool_grant" {
  command = plan
  module {
    source = "./tests/boundary_requests"
  }
  variables {
    role_policies = []
    boundaries    = { planted_boundary = jsonencode({ Version = "2012-10-17", Statement = [{ Sid = "Grant", Effect = "Allow", Action = "kms:CreateGrant", Resource = "*", Condition = { Bool = { "kms:GrantIsForAWSResource" = "true" } } }] }) }
    requests      = [for value in ["true", "false", "missing"] : { label = value, role = "planted_role", action = "kms:CreateGrant", resource = "*", context = value == "missing" ? {} : { "kms:GrantIsForAWSResource" = [value] }, allowed = value == "true" }]
  }
  assert {
    condition     = length(output.wrong_requests) == 0 && length(output.unsupported) == 0
    error_message = "Only an explicit true value permits a resource grant. Refuse malformed Boolean conditions."
  }
}

run "bool_invalid" {
  command = plan
  module {
    source = "./tests/boundary_requests"
  }
  variables {
    role_policies = []
    boundaries    = { planted_boundary = jsonencode({ Version = "2012-10-17", Statement = [{ Sid = "Grant", Effect = "Allow", Action = "kms:CreateGrant", Resource = "*", Condition = { Bool = { "kms:GrantIsForAWSResource" = "yes" } } }] }) }
    requests      = [for value in ["true", "false", "missing"] : { label = value, role = "planted_role", action = "kms:CreateGrant", resource = "*", context = value == "missing" ? {} : { "kms:GrantIsForAWSResource" = [value] }, allowed = value == "true" }]
  }
  assert {
    condition     = length(output.unsupported) == 1 && strcontains(output.unsupported[0], "invalid Bool")
    error_message = "Only an explicit true value permits a resource grant. Refuse malformed Boolean conditions."
  }
}
