mock_provider "aws" {
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-west-2a", "us-west-2b", "us-west-2c"]
    }
  }

  mock_resource "aws_sns_topic" {
    defaults = {
      arn = "arn:aws:sns:us-west-2:111111111111:example_project_budget_alerts_dev"
    }
  }

  mock_resource "aws_autoscaling_group" {
    defaults = {
      arn = "arn:aws:autoscaling:us-west-2:111111111111:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/example_project_host_dev"
    }
  }
}

override_resource {
  target          = aws_launch_template.host
  override_during = plan
  values = {
    id             = "lt-0123456789abcdef0"
    latest_version = 1
  }
}

override_resource {
  target          = aws_iam_instance_profile.ecs_host
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:instance-profile/example_project_ecs_host_dev"
  }
}

variables {
  aws_region                 = "us-west-2"
  admin_profile              = "example_admin"
  aws_profile                = "example_project_dev"
  expected_account_id        = "111111111111"
  github_oidc_subject_prefix = "repo:example-owner@111/example-repository@222"
  project_name               = "example_project"
  environment                = "dev"
  data_bucket_name           = "example-data-bucket"
}

run "bronze_writer_starts_unprepared" {
  command = plan

  assert {
    condition     = length(aws_iam_role.bronze_writer) == 0 && output.bronze_writer_contract.production_layer == "off"
    error_message = "The candidate must not prepare a role or activate bronze by default."
  }
}

run "bronze_preparation_needs_live_locations" {
  command = plan

  variables {
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
  }

  expect_failures = [aws_iam_role.bronze_writer]
}

run "bronze_prepared_role_and_pair" {
  command = plan

  variables {
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = aws_iam_role.bronze_writer[0].name == "example_project_job_write_bronze_task_dev"
    error_message = "The role must be the separate bronze task identity."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.bronze_writer[0].policy).Statement[0].Resource == [
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_dictionary/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/smoke_check/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/duckdb_view_check/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_dictionary_e2e/*"
      ] &&
      output.bronze_writer_contract.principal == "bronze_writer" &&
      length(output.bronze_execution_delta.Statement[0].Resource) == 2 &&
      output.bronze_project_delta.Statement[0].Action == ["iam:PassRole"] &&
      output.bronze_writer_contract.production_layer == "off"
    )
    error_message = "Preparation must preserve exact storage scope, the separate pair and the inactive layer."
  }
}

run "bronze_qualification_cannot_read_an_unmapped_collection" {
  command = plan

  variables {
    bronze_writer_prepared          = true
    bronze_qualification_collection = "example/not_mapped"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  expect_failures = [aws_iam_role.bronze_writer]
}


run "bronze_rendered_storage_scope" {
  command = plan

  variables {
    job_writer_e2e_prepared         = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_role_policy.bronze_writer[0].policy).Statement[0].Action) == toset([
        "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"
      ]) &&
      length(jsondecode(aws_iam_role_policy.bronze_writer[0].policy).Statement) == 2
    )
    error_message = "The inline writer policy must hold only the table statements: no table version reads, bucket-location access, source reads or key read."
  }

  assert {
    condition = (
      jsondecode(aws_iam_policy.bronze_writer["pseudonym_key"].policy).Statement == [
        {
          Sid      = "ReadPseudonymKeyAtLoad"
          Effect   = "Allow"
          Action   = ["ssm:GetParameters"]
          Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
        },
        {
          Sid      = "CreatePseudonymKeyOnce"
          Effect   = "Allow"
          Action   = ["ssm:PutParameter"]
          Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
          Condition = {
            StringEquals = { "ssm:Overwrite" = "false" }
          }
        },
        {
          Sid      = "TagPseudonymKeyAtCreate"
          Effect   = "Allow"
          Action   = ["ssm:AddTagsToResource"]
          Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
          Condition = {
            StringEquals                = { "aws:RequestTag/Project" = "example_project" }
            "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project"] }
          }
        },
        {
          Sid       = "DenyPseudonymKeyOverwrite"
          Effect    = "Deny"
          Action    = ["ssm:PutParameter"]
          Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
          Condition = { StringEqualsIgnoreCase = { "ssm:Overwrite" = "true" } }
        },
      ] &&
      aws_iam_role_policy_attachment.bronze_writer["pseudonym_key"].role == aws_iam_role.bronze_writer[0].name
    )
    error_message = "The bronze task role must read exactly the pseudonym key parameter, by name, create it once without overwrite, tag it with the Project tag at creation and never overwrite it, through its own managed policy, and nothing else in Parameter Store."
  }

  assert {
    condition = (
      toset(keys(aws_iam_policy.bronze_writer)) == toset(["pseudonym_key", "source_objects_root", "source_lists", "run_record_writes"]) &&
      toset(keys(aws_iam_role_policy_attachment.bronze_writer)) == toset(["pseudonym_key", "source_objects_root", "source_lists", "run_record_writes"]) &&
      alltrue([for attachment in aws_iam_role_policy_attachment.bronze_writer : attachment.role == aws_iam_role.bronze_writer[0].name])
    )
    error_message = "Without the raw root switch, the bronze role carries exactly four managed policies (the record writes are one), each attached to it."
  }

  assert {
    condition = toset(jsondecode(aws_iam_role_policy.bronze_writer[0].policy).Statement[1].Condition.StringLike["s3:prefix"]) == toset([
      "lakehouse/bronze/*", "lakehouse/bronze_dictionary/*", "lakehouse/smoke_check/*", "lakehouse/duckdb_view_check/*",
      "lakehouse/bronze_e2e/*", "lakehouse/bronze_dictionary_e2e/*"
    ])
    error_message = "The rendered table list must contain the four canonical prefixes and the two bronze test twins, and no other test namespace."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_policy.bronze_writer["source_objects_root"].policy).Statement[0].Resource) == toset(concat([
        for collection in distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]) :
        "arn:aws:s3:::example-data-bucket/${collection}/*"
        ], ["arn:aws:s3:::example-data-bucket/bronze_objects/sha256/*"], [
        for collection in ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"] : "arn:aws:s3:::example-data-bucket/${collection}/manifests/*"
      ])) &&
      jsondecode(aws_iam_policy.bronze_writer["source_objects_root"].policy).Statement[0].Action == ["s3:GetObjectVersion"]
    )
    error_message = "The rendered source objects must match every mapped collection, the content-addressed payload prefix of the single-copy collector and the manifests alone of the collections that left the table map, and permit only version reads."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_policy.bronze_writer["source_lists"].policy).Statement[0].Condition.StringLike["s3:prefix"]) == toset(concat([
        for collection in concat(distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]), ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"]) : "${collection}/*"
      ], ["bronze_objects/sha256/*"])) &&
      jsondecode(aws_iam_policy.bronze_writer["source_lists"].policy).Statement[0].Action == ["s3:ListBucketVersions"] &&
      jsondecode(aws_iam_policy.bronze_writer["source_lists"].policy).Statement[0].Resource == "arn:aws:s3:::example-data-bucket"
    )
    error_message = "The rendered source list must match every mapped collection, each collection that left the table map and the content-addressed payloads, which the source_objects inventory lists, with its trailing wildcard."
  }

  # The load's Glue hook lists only the roots its task holds (HAI_READ_RAW_ROOT is set with the raw switch), so with the switch off no raw/ prefix may be listed.
  assert {
    condition = (
      jsondecode(aws_iam_policy.bronze_writer["source_lists"].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "ListSourceVersionsOnly"
            Effect   = "Allow"
            Action   = ["s3:ListBucketVersions"]
            Resource = "arn:aws:s3:::example-data-bucket"
            Condition = {
              StringLike = {
                "s3:prefix" = [
                  "bls/local_area_unemployment/*",
                  "california_hcai/hospital_finance/*",
                  "california_hcai/hospital_utilization/*",
                  "cdc/places/*",
                  "cdc/social_vulnerability/*",
                  "cdc/wonder_mortality/*",
                  "census/acs/*",
                  "census/county_adjacency/*",
                  "census/sahie/*",
                  "census/saipe/*",
                  "cms/geographic_variation/*",
                  "cms/hospital_cost_reports/*",
                  "cms/hospital_ownership/*",
                  "cms/hospital_service_area/*",
                  "cms/hospitals/*",
                  "cms/ipps/*",
                  "cms/mapping_medicare_disparities/*",
                  "cms/medicare_inpatient/*",
                  "cms/occupational_mix/*",
                  "cms/provider_of_services/*",
                  "hhs/hospital_capacity/*",
                  "hrsa/shortage_areas/*",
                  "hud/usps_crosswalk/*",
                  "onc/promoting_interoperability/*",
                  "usda/rural_urban_commuting/*",
                  "usda/rural_urban_continuum/*",
                  "ahrq/patient_safety_indicators/*",
                  "california_cdph/infection_prevention/*",
                  "cms/chronic_conditions/*",
                  "hrsa/nursing_workforce/*",
                  "illinois/hospital_report_card/*",
                  "iroquois_healthcare/workforce/*",
                  "maryland/nurse_support/*",
                  "massachusetts_chia/healthcare_workforce/*",
                  "mississippi_hospitals/workforce/*",
                  "new_york_health/hospital_infections/*",
                  "nsi/retention_and_staffing/*",
                  "patientcarelink/nursing_workforce/*",
                  "texas_dshs/hospital_nurse_staffing/*",
                  "vermont_health/hospital_reports/*",
                  "bronze_objects/sha256/*",
                ]
              }
            }
          },
        ]
      }
    )
    error_message = "The source list policy is exactly this document, statement by statement: with the raw root switch off, the list grant holds the mapped collections at the bucket root and nothing under raw/."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[0].Resource) == toset([
        "arn:aws:s3:::example-data-bucket/lakehouse/silver_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/gold_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/features_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/silver_dictionary_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/gold_dictionary_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_dictionary_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/smoke_check_e2e/*",
        "arn:aws:s3:::example-data-bucket/lakehouse/duckdb_view_check_e2e/*"
      ]) &&
      toset(jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[1].Condition.StringLike["s3:prefix"]) == toset([
        "lakehouse/silver_e2e/*", "lakehouse/gold_e2e/*", "lakehouse/features_e2e/*", "lakehouse/silver_dictionary_e2e/*", "lakehouse/gold_dictionary_e2e/*",
        "lakehouse/bronze_e2e/*", "lakehouse/bronze_dictionary_e2e/*", "lakehouse/smoke_check_e2e/*", "lakehouse/duckdb_view_check_e2e/*"
      ]) &&
      jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[2].Resource == ["arn:aws:s3:::example-data-bucket/cms/hospitals/*"] &&
      jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[3].Condition.StringLike["s3:prefix"] == ["cms/hospitals/*"]
    )
    error_message = "The attached qualification policy must contain seven twins and one source collection."
  }
}

# The IAM quotas count characters without whitespace: 10,240 for all inline policies of one role together and 6,144 for each managed policy.
# The largest valid input is a 63 character bucket name with the raw root switch on. Each bound below keeps a tenth of its quota free.
run "bronze_largest_valid_configuration_keeps_inline_policies_under_the_role_quota" {
  command = plan

  variables {
    data_bucket_name                = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    source_raw_root_enabled         = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/lakehouse/bronze/"
      bronze_dictionary = "s3://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = length(var.data_bucket_name) == 63
    error_message = "The size case must use the longest valid bucket name."
  }

  assert {
    condition = (
      length(jsonencode(jsondecode(aws_iam_role_policy.bronze_writer[0].policy))) +
      length(jsonencode(jsondecode(aws_iam_role_policy.job_writer_stage["bronze"].policy))) <= 9216
    )
    error_message = "All inline policies of the bronze role together must stay under 9,216 characters, a tenth below the 10,240 role quota."
  }

  assert {
    condition     = alltrue([for name, policy in aws_iam_policy.bronze_writer : length(jsonencode(jsondecode(policy.policy))) <= 5529])
    error_message = "Every managed bronze policy must stay under 5,529 characters, a tenth below the 6,144 quota."
  }

  assert {
    condition = toset(keys(aws_iam_policy.bronze_writer)) == toset(
      ["pseudonym_key", "source_objects_root", "source_objects_raw", "source_lists", "run_records_read", "run_record_writes"]
    )
    error_message = "With the raw root switch on, the source object reads split by root so that each managed policy keeps its own margin."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_policy.bronze_writer["source_objects_raw"].policy).Statement[0].Resource) == toset(concat([
        for collection in distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]) :
        "arn:aws:s3:::${var.data_bucket_name}/raw/${collection}/${contains(jsondecode(file("../../config/lakehouse/raw_read_collections.json")), collection) ? "*" : "manifests/*"}"
        ], [
        "arn:aws:s3:::${var.data_bucket_name}/raw/bronze_objects/sha256/*",
        "arn:aws:s3:::${var.data_bucket_name}/raw/ingestion_units/*", "arn:aws:s3:::${var.data_bucket_name}/raw/ingestion_stale/*"
        ], [
        for collection in ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"] : "arn:aws:s3:::${var.data_bucket_name}/raw/${collection}/manifests/*"
      ])) &&
      jsondecode(aws_iam_policy.bronze_writer["source_objects_root"].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "SourceObjectVersionsOnly"
            Effect = "Allow"
            Action = ["s3:GetObjectVersion"]
            Resource = [
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/bls/local_area_unemployment/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/california_hcai/hospital_finance/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/california_hcai/hospital_utilization/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cdc/places/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cdc/social_vulnerability/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cdc/wonder_mortality/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/census/acs/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/census/county_adjacency/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/census/sahie/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/census/saipe/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/geographic_variation/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/hospital_cost_reports/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/hospital_ownership/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/hospital_service_area/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/hospitals/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/ipps/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/mapping_medicare_disparities/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/medicare_inpatient/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/occupational_mix/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/provider_of_services/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/hhs/hospital_capacity/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/hrsa/shortage_areas/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/hud/usps_crosswalk/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/onc/promoting_interoperability/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/usda/rural_urban_commuting/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/usda/rural_urban_continuum/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/bronze_objects/sha256/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/ahrq/patient_safety_indicators/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/california_cdph/infection_prevention/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/cms/chronic_conditions/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/hrsa/nursing_workforce/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/illinois/hospital_report_card/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/iroquois_healthcare/workforce/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/maryland/nurse_support/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/massachusetts_chia/healthcare_workforce/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/mississippi_hospitals/workforce/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/new_york_health/hospital_infections/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/nsi/retention_and_staffing/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/patientcarelink/nursing_workforce/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/texas_dshs/hospital_nurse_staffing/manifests/*",
              "arn:aws:s3:::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/vermont_health/hospital_reports/manifests/*",
            ]
          },
        ]
      } &&
      toset(jsondecode(aws_iam_policy.bronze_writer["source_lists"].policy).Statement[0].Condition.StringLike["s3:prefix"]) == toset(concat(flatten([
        for collection in concat(distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]), ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"]) :
        ["${collection}/*", "raw/${collection}/*"]
      ]), ["raw/ingestion_units/*", "raw/ingestion_stale/*", "bronze_objects/sha256/*", "raw/bronze_objects/sha256/*"]))
    )
    error_message = "The raw policy must hold every collection that follows the ingestion records under raw and only the manifests of every other one, the root policy is exactly this document and holds none of them, and the list policy both roots."
  }
}

run "bronze_run_records_are_read_by_version_written_create_only_and_noticed_on_one_topic" {
  command = plan

  variables {
    source_raw_root_enabled         = true
    bronze_writer_prepared          = true
    alerts_topic_arn                = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      jsondecode(aws_iam_policy.bronze_writer["run_records_read"].policy).Statement[0].Action == ["s3:GetObjectVersion"] &&
      jsondecode(aws_iam_policy.bronze_writer["run_records_read"].policy).Statement[0].Resource == ["arn:aws:s3:::example-data-bucket/raw/ingestion_runs/*/run.json"] &&
      jsondecode(aws_iam_policy.bronze_writer["run_records_read"].policy).Statement[1].Action == ["s3:ListBucketVersions"] &&
      jsondecode(aws_iam_policy.bronze_writer["run_records_read"].policy).Statement[1].Condition.StringLike["s3:prefix"] == ["raw/ingestion_runs/*"]
    )
    error_message = "The bronze role must read the ingestion run records by exact version and list only their prefix."
  }

  assert {
    condition = (
      jsondecode(aws_iam_policy.bronze_writer["run_record_writes"].policy).Statement[0].Action == ["s3:PutObject"] &&
      toset(jsondecode(aws_iam_policy.bronze_writer["run_record_writes"].policy).Statement[0].Resource) == toset([
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/check.json",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/carried_over.json",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/carried_over_notice.json",
        "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/mirror_*.json",
        "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/bronze_*/inputs/bronze_request.json",
        "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/bronze_*/inputs/bronze_inventory.json",
        "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/bronze_*/inputs/bronze_stage_report.json",
      ])
    )
    error_message = "The bronze role must write exactly the run record, the carried-over record and its notice outcome, the Glue mirror attempt records of a run and the staged request, inventory and stage report of a bronze run, and no other key."
  }

  assert {
    condition = (
      jsondecode(aws_iam_policy.bronze_writer["run_record_writes"].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "CreateTheBronzeRunRecordsAndStagedInputsOnce"
            Effect = "Allow"
            Action = ["s3:PutObject"]
            Resource = [
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/check.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/carried_over.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/carried_over_notice.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/mirror_*.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/bronze_*/inputs/bronze_request.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/bronze_*/inputs/bronze_inventory.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/bronze_*/inputs/bronze_stage_report.json",
            ]
            Condition = { StringEquals = { "s3:if-none-match" = "*" } }
          },
          {
            Sid    = "ReadTheCarriedOverRecordsItCreated"
            Effect = "Allow"
            Action = ["s3:GetObject"]
            Resource = [
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/carried_over.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/carried_over_notice.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/mirror_*.json",
            ]
          },
        ]
      }
    )
    error_message = "The run record policy is exactly this document, statement by statement: every write of a run record or staged input must carry the condition s3:if-none-match equal to *, so the role can create a record once and never replace it, and the only reads are the two carried-over records and the mirror attempt records the check phase numbers its next attempt from."
  }

  assert {
    condition = (
      jsondecode(aws_iam_policy.bronze_writer["owner_notice"].policy).Statement[0].Action == "sns:Publish" &&
      jsondecode(aws_iam_policy.bronze_writer["owner_notice"].policy).Statement[0].Resource == "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    )
    error_message = "The bronze role must publish to the one alerts topic and nowhere else."
  }
}

# The description of an IAM managed policy is ForceNew in the AWS provider (6.66.0): a changed description replaces the policy (destroy, then create, with its role
# attachment following the new ARN), so the bronze writer would lose its grants for a while. The descriptions below are the ones applied live. A permission
# detail belongs in the policy document, which updates in place, and a new description needs its own reviewed replacement plan, never a side effect of a grant.
run "bronze_managed_policy_descriptions_are_the_applied_ones_so_a_grant_change_updates_in_place" {
  command = plan

  variables {
    source_raw_root_enabled         = true
    bronze_writer_prepared          = true
    alerts_topic_arn                = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      aws_iam_policy.bronze_writer["run_record_writes"].description == "Create, once and only with if-none-match, the run record, the carried-over record and its notice outcome of a bronze run and the staged request, source inventory and stage report of a bronze run, and read the two carried-over records back. No other key." &&
      aws_iam_policy.bronze_writer["run_records_read"].description == "Read the run records of the ingestion runs under the capture root, by exact version, and list their versions." &&
      aws_iam_policy.bronze_writer["owner_notice"].description == "Publish the owner notice of the carried-over files to the one alerts topic." &&
      aws_iam_policy.bronze_writer["pseudonym_key"].description == "Read the one pseudonym key parameter of the reviewed key version, at load. No other parameter and no write." &&
      aws_iam_policy.bronze_writer["source_lists"].description == "List source versions of each mapped collection at every enabled source root." &&
      aws_iam_policy.bronze_writer["source_objects_root"].description == "Read source object versions of each mapped collection and the content-addressed payloads, at the bucket root." &&
      aws_iam_policy.bronze_writer["source_objects_raw"].description == "Read source object versions of each mapped collection and the content-addressed payloads, under raw."
    )
    error_message = "A managed bronze policy description differs from the applied one. The description forces a replacement of the policy: keep it and change the policy document."
  }
}

run "bronze_without_the_alerts_topic_has_no_notice_policy" {
  command = plan

  variables {
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = toset(keys(aws_iam_policy.bronze_writer)) == toset(["pseudonym_key", "run_record_writes", "source_lists", "source_objects_root"])
    error_message = "The bronze writer policies are exactly these: without the alerts topic and the raw root switch the bronze role has neither the notice nor the ingestion run record read."
  }
}
