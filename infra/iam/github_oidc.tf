# GitHub Actions delivery roles. The whole file is on by default (var.github_oidc_enabled): with the flag off every resource
# below has no instance, so the stack plans their removal. The project profile applies the roles like every other role of this
# stack, each inside its permissions boundary. A create or change of the OpenID Connect provider is the owner's, with --admin-profile.
#
# Five roles, one per purpose. Each trusts exact web identity subjects of the one repository in the ID form of its immutable subject (var.github_oidc_subject_prefix), with no pattern in the subject:
#   ci_image         environment ci-image-checks      reads the Docker read token for the image build of CI, and only from the reusable workflow image_checks.yml that ci.yml calls (job_workflow_ref, any branch)
#   image_push       environment image-push           pushes images to the project repositories
#   deploy           environment model-api-deploy     registers the next serving task definition revision and updates the named serving services
#   terraform_plan   environment terraform-plan   read-only, plans without a lock
#   code_staging     environment code-staging              creates the code files of a run once and puts the parameter that names the current code run
# No role applies Terraform (owner decision D18): GitHub plans with the read-only plan role and the owner applies the saved plan. Each role
# holds one inline policy and no attached policy, so the coverage checks (scripts/infrastructure/run_policy_e2e.py) see all it can do.
# Every role trusts environment subjects only, never a branch or a pull request subject. The environments carry the owner's approval and the main-only branch rule
# on the GitHub side, except ci-image-checks: CI runs on every pushed branch without an approval, so its role is limited by the workflow file instead and holds one read.
#
# The permissions stay inside the project profile's approved list (policies/*.json): every action of the roles is checked against the
# actions of the same files.
locals {
  github_issuer       = "token.actions.githubusercontent.com"
  github_subject_base = var.github_oidc_subject_prefix
  # Every delivery role carries a permissions boundary that the administrator creates at bootstrap from infra/iam/boundary/. The boundary policies must
  # exist before the owner applies this file with the flag on. The delivery boundary holds exactly the grants of the image push and plan roles. The deploy
  # role has a boundary of its own (owner decision D18): registering the serving families and passing the serving roles do not fit beside the push and plan
  # grants in the 6,144 characters IAM allows for one managed policy, and the project role boundary has no room for them either.
  github_boundaries = {
    delivery = { file = "healthcare_hai_prediction_delivery_boundary_policy.json", name = "delivery_boundary" }
    deploy   = { file = "healthcare_hai_prediction_deploy_boundary_policy.json", name = "deploy_boundary" }
    # The code staging role has a boundary of its own: it writes to the data bucket and the parameter store, which the push and plan boundary does not allow.
    code_staging = { file = "healthcare_hai_prediction_code_staging_boundary_policy.json", name = "code_staging_boundary" }
  }
  github_role_boundary = { image_push = "delivery", terraform_plan = "delivery", ci_image = "delivery", deploy = "deploy", code_staging = "code_staging" }
  github_boundary_arn  = { for key, boundary in local.github_boundaries : key => "arn:aws:iam::${var.expected_account_id}:policy/${var.project_name}_${boundary.name}" }

  # IAM counts at most 6,144 characters, white space left out, in a managed policy, and the boundary holds the names many times. The size is measured for
  # the real names and for the longest names the variable validations accept: a 37 character project name, a 63 character bucket, a 14 character region
  # code, a 12 digit account and the environment "prod". The test run "the_delivery_boundary_fits_the_policy_limit_at_the_name_bounds" sets exactly those.
  github_boundary_limit = 6144
  # The data key the two delivery boundaries name (data_key.tf). Before the storage stack has made it, a key ARN of the same length stands in for the size and
  # coverage checks; the administrator renders the boundaries with the real ARN.
  github_boundary_data_key = coalesce(var.data_bucket_kms_key_arn, "arn:aws:kms:${var.aws_region}:${var.expected_account_id}:key/00000000-0000-0000-0000-000000000000")
  github_boundary_names = {
    actual = {
      AWS_REGION            = var.aws_region
      AWS_ACCOUNT_ID        = var.expected_account_id
      PROJECT_NAME          = var.project_name
      ENVIRONMENT           = var.environment
      DATA_BUCKET_NAME      = var.data_bucket_name
      DATA_KEY_ARN          = local.github_boundary_data_key
      DHI_TOKEN_SECRET_NAME = var.dhi_token_secret_name
    }
    at_bounds = {
      AWS_REGION            = join("", [for position in range(14) : "r"])
      AWS_ACCOUNT_ID        = join("", [for position in range(12) : "9"])
      PROJECT_NAME          = join("", [for position in range(37) : "p"])
      ENVIRONMENT           = "prod"
      DATA_BUCKET_NAME      = join("", [for position in range(63) : "b"])
      DATA_KEY_ARN          = "arn:aws:kms:${join("", [for position in range(14) : "r"])}:${join("", [for position in range(12) : "9"])}:key/${join("", [for position in range(36) : "k"])}"
      DHI_TOKEN_SECRET_NAME = var.dhi_token_secret_name
    }
  }
  # Each boundary as the administrator renders it for each set of names. A shared secret name repeats its resource once per name.
  github_boundary_rendered = {
    for case, names in local.github_boundary_names : case => {
      for key, boundary in local.github_boundaries : key => jsondecode(templatefile("${path.module}/boundary/${boundary.file}", merge(names, {
        API_KEY_SECRET_NAME = "%API_KEY_SECRET_NAME%"
      })))
    }
  }
  github_boundary_expanded = {
    for case, documents in local.github_boundary_rendered : case => {
      for key, document in documents : key => {
        Version = document.Version
        Statement = concat(
          [
            for statement in document.Statement : merge(statement, {
              Resource = flatten([
                for resource in flatten([statement.Resource]) :
                strcontains(resource, "%API_KEY_SECRET_NAME%") ? [for name in local.github_policy_shared_secrets : replace(resource, "%API_KEY_SECRET_NAME%", name)] : [resource]
              ])
            }) if can(statement.Resource)
          ],
          [for statement in document.Statement : statement if !can(statement.Resource)]
        )
      }
    }
  }
  github_boundary_size = { for case, documents in local.github_boundary_expanded : case => { for key, document in documents : key => length(jsonencode(document)) } }
  github_provider_arn  = var.github_oidc_provider_arn != "" ? var.github_oidc_provider_arn : try(aws_iam_openid_connect_provider.github[0].arn, "")

  # The stacks that continuous delivery may plan. The IAM stack and the storage stack stay with the owner.
  github_state_stacks = ["platform", "services", "jobs"]
  github_state_prefix = "terraform_state"
  github_state_keys   = [for stack in local.github_state_stacks : "${local.github_state_prefix}/${stack}/terraform.tfstate"]
  github_state_bucket = "arn:aws:s3:::${var.data_bucket_name}"
  # D18 model releases: the families the deploy role registers, and the roles it passes. The names follow the services stack (<project>_<service>_<environment>)
  # and this stack (the serving task roles in model_api.tf and the serving execution role in serving_execution.tf).
  github_serving_services = [for service in ["model_api", "streamlit"] : "${var.project_name}_${service}_${var.environment}"]
  github_serving_families = [for service in local.github_serving_services : "arn:aws:ecs:${var.aws_region}:${var.expected_account_id}:task-definition/${service}:*"]
  # The services the deploy role may update: the two serving services unless the switch is off, then the extra names, each once.
  github_deploy_services = distinct(concat(var.github_oidc_deploy_serving_enabled ? local.github_serving_services : [], var.github_oidc_deploy_services))
  github_serving_roles   = [for name in ["model_api_task", "streamlit_task", "serving_execution"] : "arn:aws:iam::${var.expected_account_id}:role/${format(local.platform_name, name)}"]
  # D18 saved plans: CI saves each plan and its digest here. The plan role may put objects under this prefix and do nothing else with it.
  github_plans_objects = "${local.github_state_bucket}/terraform_plans/*"

  # job_workflow_refs limits a role to jobs of the named reusable workflow files; an empty list adds no condition. GitHub documents the token's job_workflow_ref claim as the
  # path of the reusable workflow that runs the job, so name the called file, not its caller. The subject still names the caller's repository and the environment of the job.
  github_roles = var.github_oidc_enabled ? {
    ci_image = {
      subjects          = ["${local.github_subject_base}:environment:ci-image-checks"]
      job_workflow_refs = ["${var.github_repository}/.github/workflows/image_checks.yml@refs/heads/*"]
      description       = "GitHub Actions CI image checks: reads the Docker read token for the Airflow image build of image_checks.yml, from the ci-image-checks environment."
    }
    image_push = {
      subjects          = ["${local.github_subject_base}:environment:image-push"]
      job_workflow_refs = []
      description       = "GitHub Actions image push: pushes images to the project repositories from the image-push environment."
    }
    deploy = {
      subjects          = ["${local.github_subject_base}:environment:model-api-deploy"]
      job_workflow_refs = []
      description       = "GitHub Actions deploy: updates the named model API service from the model-api-deploy environment."
    }
    code_staging = {
      subjects          = ["${local.github_subject_base}:environment:code-staging"]
      job_workflow_refs = []
      description       = "GitHub Actions code staging: stages the code archive of each commit on main as a code run and names it in one parameter. The code-staging environment has no approval step and runs from main only."
    }
    terraform_plan = {
      subjects          = ["${local.github_subject_base}:environment:terraform-plan"]
      job_workflow_refs = []
      description       = "GitHub Actions Terraform plan: read-only, from the terraform-plan environment of this repository. The owner applies the saved plan."
    }
  } : {}

  # The plan role waits for its own switch: it reads Terraform state from the project bucket, which the remote state protection and the state move come first.
  github_active_roles = { for key, role in local.github_roles : key => role if key != "terraform_plan" || var.github_oidc_plan_role_enabled }

  github_trust = {
    for key, role in local.github_active_roles : key => jsonencode({
      Version = "2012-10-17"
      Statement = [{
        Effect    = "Allow"
        Principal = { Federated = local.github_provider_arn }
        Action    = "sts:AssumeRoleWithWebIdentity"
        Condition = merge(
          {
            StringEquals = {
              "${local.github_issuer}:aud" = "sts.amazonaws.com"
              "${local.github_issuer}:sub" = role.subjects
            }
          },
          { for operator in(length(role.job_workflow_refs) > 0 ? ["StringLike"] : []) : operator => { "${local.github_issuer}:job_workflow_ref" = role.job_workflow_refs } },
        )
      }]
    })
  }

  # What the project profile's approved policies allow, read from the same files the policy scripts render.
  approved_policy_files = fileset("${path.module}/policies", "*.json")
  approved_actions = toset(flatten([
    for file in local.approved_policy_files : [
      for statement in jsondecode(file("${path.module}/policies/${file}")).Statement :
      [for action in flatten([statement.Action]) : action if statement.Effect == "Allow"]
    ]
  ]))

  # The plan role reads: describe, list and get actions of the approved list, less every action that returns a secret value, log
  # content, an image layer or a listing of the data bucket's versions and uploads. Object reads are excluded by prefix (s3:GetObject*).
  # Each read keeps the resources and the conditions of the approved statement that allows it, so a list or describe action reaches
  # only the project's own repositories, buckets, cluster and the like, and a statement that the project policies limit by tag keeps
  # its tag condition. Only the region condition is added. State is read by key below. A refresh of the storage stack reads bucket
  # configuration and heads the bucket (s3:ListBucket), and the stack has no object resource, so no object read needs an exception.
  # ssm:DescribeParameters and ssm:ListTagsForResource are not in the delivery boundary, so the plan role does not mirror them (owner A, Nov 10 2026:
  # delivery plan role; the project user's ssm policy listed them for the host job cap parameter until Nov 11 2026).
  # sns:GetSubscriptionAttributes returns the alert address of a subscription. The project user may read the subscriptions of the project alert topics, and
  # the plan role never does (owner, Nov 11 2026: the alert subscription stays away from CI). kms:ListAliases stays away too: the data key's alias is read by the
  # owner's apply path, and a CI plan of the storage stack needs a delivery boundary that names the key first (see the key grants of the plan role in data_key.tf).
  github_plan_unreadable = ["secretsmanager:GetSecretValue", "ssm:GetParameter", "ssm:GetParameters", "ssm:DescribeParameters", "ssm:ListTagsForResource", "logs:GetLogEvents", "logs:FilterLogEvents", "ecr:GetAuthorizationToken", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer", "ec2:GetConsoleOutput", "ec2:GetConsoleScreenshot", "ec2:GetPasswordData", "logs:GetLogRecord", "logs:GetQueryResults", "s3:ListBucketVersions", "s3:ListBucketMultipartUploads", "s3:ListMultipartUploadParts", "sns:GetSubscriptionAttributes", "autoscaling:DescribeInstanceRefreshes", "autoscaling:DescribeLifecycleHooks", "autoscaling:DescribeNotificationConfigurations", "autoscaling:DescribePolicies", "autoscaling:DescribeScheduledActions", "autoscaling:DescribeTags", "autoscaling:DescribeTrafficSources", "autoscaling:DescribeWarmPool", "ssm:DescribeDocument", "ssm:DescribeDocumentPermission", "ssm:GetDocument", "iam:GetRole", "iam:GetRolePolicy", "iam:ListRolePolicies", "iam:ListAttachedRolePolicies", "iam:ListRoleTags", "iam:ListInstanceProfilesForRole", "iam:GetPolicy", "iam:GetPolicyVersion", "iam:ListPolicyVersions", "iam:ListPolicyTags", "iam:GetInstanceProfile", "iam:ListInstanceProfileTags", "iam:GetOpenIDConnectProvider", "iam:ListOpenIDConnectProviderTags", "ec2:DescribeInstanceTypeOfferings", "ec2:DescribeLaunchTemplates", "ec2:DescribeLaunchTemplateVersions", "ec2:DescribeNetworkAcls", "ec2:DescribeNetworkInterfaceAttribute", "ec2:DescribePrefixLists", "ec2:DescribeVpcEndpointServices", "ec2:DescribeVpcEndpoints", "kms:ListAliases"]
  # The four API key secrets that the plan role and the delivery boundary describe, as before the Docker read token: the plan role never describes or reads the token, and
  # the boundary names the token on its own (ReadDhiToken) for the one read of the image push role.
  github_policy_shared_secrets = [var.census_secret_name, var.bls_secret_name, var.hud_secret_name, var.jev_secret_name]
  # The Docker read token as IAM names it: Secrets Manager appends six random characters to a secret name as part of its ARN, so the ARN ends in "-??????".
  dhi_token_arn = "arn:aws:secretsmanager:${var.aws_region}:${var.expected_account_id}:secret:${var.dhi_token_secret_name}-??????"
  # The policies of the project profile as the project's administrator (budgets, athena, glue) are not mirrored: the plan role plans the
  # platform, services and jobs stacks, never the IAM root, and the delivery boundary refuses their reads. The reads that the auto scaling and forward document
  # policies gained for that root are not mirrored either.
  github_plan_excluded_policies = ["budgets", "athena", "glue"]
  github_plan_read_statements = flatten([
    for file in sort(tolist(local.approved_policy_files)) : [
      for statement in jsondecode(
        replace(
          replace(
            replace(
              replace(
                replace(file("${path.module}/policies/${file}"), "$${AWS_REGION}", var.aws_region),
                "$${AWS_ACCOUNT_ID}", var.expected_account_id
              ),
              "$${PROJECT_NAME}", var.project_name
            ),
            "$${ENVIRONMENT}", var.environment
          ),
          "$${DATA_BUCKET_NAME}", var.data_bucket_name
        )
        ).Statement : {
        Sid    = "Read${regex("_([a-z0-9]+)_policy\\.json$", file)[0]}${statement.Sid}"
        Effect = "Allow"
        Action = sort([
          for action in distinct(flatten([statement.Action])) : action
          if can(regex("^[a-z0-9]+:(Describe|List|Get|BatchGet)", action)) && !contains(local.github_plan_unreadable, action) && !startswith(action, "s3:GetObject")
        ])
        Resource = flatten([
          for resource in flatten([statement.Resource]) :
          strcontains(resource, "$${SHARED_SECRET_NAME}") ? [for name in local.github_policy_shared_secrets : replace(resource, "$${SHARED_SECRET_NAME}", name)] : [resource]
        ])
        Condition = merge(try(statement.Condition, {}), {
          StringEquals = merge(try(statement.Condition.StringEquals, {}), { "aws:RequestedRegion" = var.aws_region })
        })
      }
      if statement.Effect == "Allow" && !can(statement.NotResource) && length([
        for action in distinct(flatten([statement.Action])) : action
        if can(regex("^[a-z0-9]+:(Describe|List|Get|BatchGet)", action)) && !contains(local.github_plan_unreadable, action) && !startswith(action, "s3:GetObject")
      ]) > 0
    ] if !anytrue([for excluded in local.github_plan_excluded_policies : endswith(file, "_${excluded}_policy.json")])
  ])
  github_plan_actions = sort(distinct(flatten([for statement in local.github_plan_read_statements : statement.Action])))

  # Actions that the project policies allow on every resource. The plan role may read an action on every resource only if it is one of these.
  approved_wildcard_actions = toset(flatten([
    for file in local.approved_policy_files : [
      for statement in jsondecode(file("${path.module}/policies/${file}")).Statement :
      flatten([statement.Action]) if statement.Effect == "Allow" && contains(flatten([try(statement.Resource, [])]), "*")
    ]
  ]))

  github_state_read = [
    {
      Sid      = "ReadStateObjects"
      Effect   = "Allow"
      Action   = ["s3:GetObject"]
      Resource = [for key in local.github_state_keys : "${local.github_state_bucket}/${key}"]
    },
    {
      Sid       = "ListStateKeys"
      Effect    = "Allow"
      Action    = ["s3:ListBucket"]
      Resource  = [local.github_state_bucket]
      Condition = { StringLike = { "s3:prefix" = ["${local.github_state_prefix}/*"] } }
    }
  ]

  github_statements = {
    # The required image job of CI (image_checks.yml) builds on a hardened base from dhi.io, so it signs in like the push workflow (project rule 45). This read is the role's whole policy.
    ci_image = [
      {
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = [local.dhi_token_arn]
      }
    ]

    image_push = [
      {
        Sid      = "GetRegistryToken"
        Effect   = "Allow"
        Action   = ["ecr:GetAuthorizationToken"]
        Resource = ["*"]
      },
      {
        Sid    = "PushProjectImages"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability", "ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload",
          "ecr:PutImage", "ecr:BatchGetImage", "ecr:DescribeImages", "ecr:DescribeRepositories"
        ]
        Resource = ["arn:aws:ecr:${var.aws_region}:${var.expected_account_id}:repository/${var.project_name}_*_${var.environment}"]
      },
      # The hardened base images (dhi.io) refuse an anonymous pull. The push workflow signs in with the owner's read-only Docker token, the shared Secrets Manager
      # secret that the owner creates by hand (project rule 35, amended Dec 15 2026). The role reads exactly that one secret, by the name that var.dhi_token_secret_name
      # sets, and holds no other Secrets Manager action. The plan role stays unable to read any secret value.
      {
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = [local.dhi_token_arn]
      }
    ]

    # The deploy role releases a serving image (owner decision D18: a model release needs no owner step). The workflow registers the next task
    # definition revision of the model API or the dashboard from the running one, and rolls the service to it. The shared task execution role reads the
    # PostgreSQL and Polaris root secrets for the tasks that name them, so a role that registers any definition and passes any role could pull them into a
    # crafted task. This role registers only the two serving families, with the Project tag, and passes only the two serving task roles and the dedicated
    # serving execution role, to ECS tasks. .github/scripts/serving_release.sh also refuses a definition that names any other role, secret or image
    # repository. It updates the two serving services (var.github_oidc_deploy_serving_enabled) and the extra names of var.github_oidc_deploy_services.
    deploy = concat(
      [
        {
          Sid      = "ReadCluster"
          Effect   = "Allow"
          Action   = ["ecs:DescribeClusters", "ecs:DescribeServices", "ecs:DescribeTasks", "ecs:ListTasks"]
          Resource = ["*"]
        },
        {
          Sid      = "DescribeTaskDefinitions"
          Effect   = "Allow"
          Action   = ["ecs:DescribeTaskDefinition"]
          Resource = ["*"]
        },
        {
          Sid       = "RegisterServingTaskDefinitions"
          Effect    = "Allow"
          Action    = ["ecs:RegisterTaskDefinition"]
          Resource  = local.github_serving_families
          Condition = { StringEquals = { "aws:RequestTag/Project" = var.project_name }, "ForAnyValue:StringEquals" = { "aws:TagKeys" = ["Project"] } }
        },
        {
          Sid       = "TagRegisteredTaskDefinitions"
          Effect    = "Allow"
          Action    = ["ecs:TagResource"]
          Resource  = local.github_serving_families
          Condition = { StringEquals = { "ecs:CreateAction" = "RegisterTaskDefinition" } }
        },
        {
          Sid       = "PassServingRoles"
          Effect    = "Allow"
          Action    = ["iam:PassRole"]
          Resource  = local.github_serving_roles
          Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
        }
      ],
      length(local.github_deploy_services) == 0 ? [] : [
        {
          Sid      = "UpdateNamedServices"
          Effect   = "Allow"
          Action   = ["ecs:UpdateService"]
          Resource = [for name in local.github_deploy_services : "arn:aws:ecs:${var.aws_region}:${var.expected_account_id}:service/${local.cluster_name}/${name}"]
        }
      ]
    )

    # Owner decision "Ingestion code and inputs staged on AWS, never locally": each push to main stages the commit's code archive as a code run. The role
    # creates code.tar.gz and code.sha256 of a run once (a second put of the same key is refused) and puts the one parameter that names the current code run.
    # The pattern code.* does not reach code_run.json, the binding record, so a code run never binds another run. The role reads, lists and deletes nothing.
    code_staging = [
      {
        Sid       = "StageCodeFilesOnce"
        Effect    = "Allow"
        Action    = ["s3:PutObject"]
        Resource  = [local.github_code_files]
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid      = "NameCurrentCodeRun"
        Effect   = "Allow"
        Action   = ["ssm:PutParameter"]
        Resource = [local.github_code_run_parameter]
      }
    ]

    # Any job that reaches the terraform-plan environment can use the plan role, and the data bucket holds Confidential tables. The explicit Deny
    # covers every object read except the three exact state keys the plan reads, and holds even if an allow above is widened later.
    # The role saves each plan with its digest under terraform_plans/ (owner decision D18) and writes nothing else: the second Deny keeps every
    # write and delete under that prefix. It reads, lists and deletes no saved plan, so one job cannot read another job's plan.
    terraform_plan = concat(
      [
        {
          Sid         = "NeverReadObjectsExceptStateKeys"
          Effect      = "Deny"
          Action      = ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging"]
          NotResource = [for key in local.github_state_keys : "${local.github_state_bucket}/${key}"]
        },
        {
          Sid         = "NeverWriteObjectsExceptSavedPlans"
          Effect      = "Deny"
          Action      = ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"]
          NotResource = [local.github_plans_objects]
        },
        {
          Sid       = "SaveTerraformPlans"
          Effect    = "Allow"
          Action    = ["s3:PutObject"]
          Resource  = [local.github_plans_objects]
          Condition = { StringEquals = { "aws:RequestedRegion" = var.aws_region } }
        }
      ],
      local.github_plan_read_statements,
      local.github_state_read
    )
  }

  github_code_run_parameter = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter/${var.project_name}/current_code_run"
  github_code_files         = "${local.github_state_bucket}/lakehouse/run_stage/*/inputs/code.*"

  github_policies = {
    for key, statements in local.github_statements : key => jsonencode({ Version = "2012-10-17", Statement = statements })
    if var.github_oidc_enabled
  }

  # What a refresh of the storage stack calls on its bucket: the configuration reads of the project S3 policy (the Get and List actions of the one statement
  # that reads and manages the bucket configuration). None may fall outside the plan role's allowed actions or under its object read deny.
  github_storage_refresh_actions = toset(flatten([
    for statement in jsondecode(file("${path.module}/policies/${one([for file in local.approved_policy_files : file if endswith(file, "_s3_policy.json")])}")).Statement : [
      for action in flatten([statement.Action]) : action if can(regex("^s3:(Get|List)", action))
    ] if try(statement.Sid, "") == "ReadAndManageApprovedBucketConfiguration"
  ]))
  github_plan_denied_actions = toset(flatten([
    for statement in local.github_statements.terraform_plan : flatten([statement.Action]) if statement.Effect == "Deny"
  ]))

  github_custom_actions = toset(flatten([
    for key, statements in local.github_statements : [
      for statement in statements : statement.Action if statement.Effect == "Allow"
    ]
    if var.github_oidc_enabled
  ]))

  # The boundaries as the administrator renders them: the same files, the same values. A shared secret name repeats its resource once per name.
  github_boundary_documents = {
    for key, boundary in local.github_boundaries : key => jsondecode(templatefile("${path.module}/boundary/${boundary.file}", merge(local.owner_policy_values, {
      DATA_BUCKET_NAME      = var.data_bucket_name
      DATA_KEY_ARN          = local.github_boundary_data_key
      API_KEY_SECRET_NAME   = "%API_KEY_SECRET_NAME%"
      DHI_TOKEN_SECRET_NAME = var.dhi_token_secret_name
    })))
  }
  github_boundary_allows = {
    for key, document in local.github_boundary_documents : key => [
      for statement in document.Statement : {
        actions = flatten([statement.Action])
        resources = flatten([
          for resource in flatten([statement.Resource]) :
          strcontains(resource, "%API_KEY_SECRET_NAME%") ? [for name in local.github_policy_shared_secrets : replace(resource, "%API_KEY_SECRET_NAME%", name)] : [resource]
        ])
      } if statement.Effect == "Allow"
    ]
  }
  github_boundary_actions = { for key, allows in local.github_boundary_allows : key => toset(flatten([for allow in allows : allow.actions])) }

  # An action of a delivery role that no statement of its own boundary allows is dead: the boundary refuses it whatever the role policy says.
  github_actions_outside_boundary = var.github_oidc_enabled ? toset(flatten([
    for role, statements in local.github_statements : [
      for statement in statements : [
        for action in flatten([statement.Action]) : action
        if statement.Effect == "Allow" && !anytrue([for pattern in local.github_boundary_actions[local.github_role_boundary[role]] : can(regex("^${replace(pattern, "*", ".*")}$", action))])
      ]
    ]
  ])) : toset([])
  # A named resource of a delivery role that no statement of its own boundary allows for the same action. A resource of "*" is skipped: the
  # boundary names the resources AWS authorizes such an action on, and the evaluator cases check those requests.
  github_grants_outside_boundary = var.github_oidc_enabled ? toset(flatten([
    for key, statements in local.github_statements : [
      for statement in statements : [
        for pair in setproduct(flatten([statement.Action]), flatten([statement.Resource])) : "${key}: ${pair[0]} on ${pair[1]}"
        if pair[1] != "*" && !anytrue([
          for allow in local.github_boundary_allows[local.github_role_boundary[key]] :
          anytrue([for action in allow.actions : can(regex("^${replace(action, "*", ".*")}$", pair[0]))]) && anytrue([for pattern in allow.resources : can(regex("^${replace(replace(replace(replace(pattern, ".", "\\."), "+", "\\+"), "?", "."), "*", ".*")}$", pair[1]))])
        ])
      ] if statement.Effect == "Allow"
    ]
  ])) : toset([])
}

resource "aws_iam_openid_connect_provider" "github" {
  count = var.github_oidc_enabled && var.github_oidc_provider_arn == "" ? 1 : 0

  url            = "https://${local.github_issuer}"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "github" {
  for_each = local.github_active_roles

  name                 = format(local.platform_name, "gh_${each.key}")
  description          = each.value.description
  max_session_duration = 3600
  permissions_boundary = local.github_boundary_arn[local.github_role_boundary[each.key]]
  assume_role_policy   = local.github_trust[each.key]
}

resource "aws_iam_role_policy" "github" {
  for_each = local.github_active_roles

  name   = "${format(local.platform_name, "gh_${each.key}")}_access"
  role   = aws_iam_role.github[each.key].name
  policy = local.github_policies[each.key]

  lifecycle {
    precondition {
      condition     = length(setsubtract(local.github_custom_actions, local.approved_actions)) == 0
      error_message = "A delivery role allows an action that no project policy in infra/iam/policies allows. Keep the roles inside the approved list."
    }

    precondition {
      condition     = length(local.github_actions_outside_boundary) == 0 && length(local.github_grants_outside_boundary) == 0
      error_message = "A delivery role grants an action or a resource that the delivery boundary in infra/iam/boundary does not allow. The boundary would refuse it."
    }
  }
}

output "github_oidc_contract" {
  description = "What the GitHub delivery roles are, for the workflow settings. Names only."
  value = {
    enabled     = var.github_oidc_enabled
    repository  = var.github_repository
    roles       = { for key, role in aws_iam_role.github : key => role.name }
    subjects    = { for key, role in local.github_active_roles : key => role.subjects }
    state_stack = local.github_state_stacks
  }
}

output "github_oidc_actions_outside_approved_list" {
  description = "Actions that the push, deploy and plan roles allow beyond the approved project policies. Must be empty."
  value       = sort(tolist(setsubtract(local.github_custom_actions, local.approved_actions)))
}

output "github_oidc_storage_refresh_gaps" {
  description = "Bucket configuration reads of a storage stack refresh that the plan role cannot make. Must be empty."
  value = sort(tolist(setunion(
    setsubtract(local.github_storage_refresh_actions, toset(local.github_plan_actions)),
    setintersection(local.github_storage_refresh_actions, local.github_plan_denied_actions)
  )))
}

output "github_oidc_plan_wildcard_actions_outside_approved" {
  description = "Actions that the plan role may read on every resource but no project policy allows on every resource. Must be empty."
  value = sort(tolist(setsubtract(
    toset(flatten([for statement in local.github_plan_read_statements : statement.Action if contains(statement.Resource, "*")])),
    local.approved_wildcard_actions
  )))
}

output "github_oidc_actions_outside_boundary" {
  description = "Actions that a delivery role allows and the delivery boundary does not. Must be empty."
  value       = sort(tolist(local.github_actions_outside_boundary))
}

output "github_oidc_grants_outside_boundary" {
  description = "Named resources of a delivery role that the delivery boundary does not allow for the same action. Must be empty."
  value       = sort(tolist(local.github_grants_outside_boundary))
}

output "github_oidc_boundary_allowed_actions" {
  description = "Every action the delivery boundaries allow, to check that nothing outside the delivery work is in them."
  value       = sort(tolist(setunion(values(local.github_boundary_actions)...)))
}

output "github_oidc_boundary_actions" {
  description = "The actions each delivery boundary allows: the delivery boundary of the image push and plan roles, and the deploy boundary."
  value       = { for key, actions in local.github_boundary_actions : key => sort(tolist(actions)) }
}

output "github_oidc_boundary_resources" {
  description = "The resources each delivery boundary allows, shared secret names expanded."
  value = {
    for key, document in local.github_boundary_expanded.actual : key => sort(distinct(flatten([
      for statement in document.Statement : statement.Resource if statement.Effect == "Allow"
    ])))
  }
}

output "github_oidc_boundary_size" {
  description = "Characters of each delivery boundary, white space left out, for the real names and for the longest names the validations accept, against the 6,144 that IAM allows."
  value = merge(
    {
      for key in keys(local.github_boundaries) : key => {
        actual    = local.github_boundary_size.actual[key]
        at_bounds = local.github_boundary_size.at_bounds[key]
      }
    },
    { limit = local.github_boundary_limit }
  )

  precondition {
    condition = alltrue(flatten([
      for key in keys(local.github_boundaries) : [local.github_boundary_size.actual[key] <= local.github_boundary_limit, local.github_boundary_size.at_bounds[key] <= local.github_boundary_limit]
    ]))
    error_message = "A delivery boundary is over the 6,144 characters of a managed policy, for the real names or for the longest names the variables accept. Shorten the files in infra/iam/boundary/."
  }
}

output "github_oidc_boundary_write_resources" {
  description = "Every resource on which a delivery boundary allows an object write. Must be the saved plans prefix only."
  value = sort(distinct(flatten([
    for key, document in local.github_boundary_expanded.actual : [
      for statement in document.Statement : statement.Resource
      if statement.Effect == "Allow" && anytrue([for action in flatten([statement.Action]) : startswith(action, "s3:Put") || startswith(action, "s3:Delete")])
    ]
  ])))
}

output "github_oidc_boundary_allowed_resources" {
  description = "Every resource the delivery boundaries allow, shared secret names expanded, to check that no pattern reaches a neighbour."
  value = sort(distinct(flatten([
    for key, document in local.github_boundary_expanded.actual : [for statement in document.Statement : statement.Resource if statement.Effect == "Allow"]
  ])))
}
