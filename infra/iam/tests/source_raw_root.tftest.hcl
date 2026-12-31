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
  want_job_publisher = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "CreateRawObjectsOnce"
        Effect    = "Allow"
        Action    = ["s3:PutObject"]
        Resource  = "arn:aws:s3:::example-data-bucket/raw/*"
        Condition = { Null = { "s3:if-none-match" = "false" } }
      },
      {
        Sid       = "CreateTestObjectsOnce"
        Effect    = "Allow"
        Action    = ["s3:PutObject"]
        Resource  = "arn:aws:s3:::example-data-bucket/ingestion_test/*"
        Condition = { Null = { "s3:if-none-match" = "false" } }
      },
      {
        Sid      = "ReadRawObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "arn:aws:s3:::example-data-bucket/raw/*"
      },
      {
        Sid      = "ReadTestObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "arn:aws:s3:::example-data-bucket/ingestion_test/*"
      },
      {
        Sid    = "ReadStoredPayloadVersions"
        Effect = "Allow"
        Action = ["s3:GetObjectVersion"]
        Resource = [
          "arn:aws:s3:::example-data-bucket/*/*/datasets/*",
          "arn:aws:s3:::example-data-bucket/*/*/references/*",
          "arn:aws:s3:::example-data-bucket/bronze_objects/sha256/*",
          "arn:aws:s3:::example-data-bucket/bronze_evidence/sha256/*",
        ]
      },
      {
        Sid    = "ReadStagedRunInputs"
        Effect = "Allow"
        Action = ["s3:GetObject"]
        Resource = [
          "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.tar.gz",
          "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/publisher_inputs.tar.gz",
        ]
      },
      {
        Sid       = "ListRawVersions"
        Effect    = "Allow"
        Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
        Resource  = "arn:aws:s3:::example-data-bucket"
        Condition = { StringLike = { "s3:prefix" = ["raw/*", "ingestion_test/*"] } }
      },
      {
        Sid       = "ListManualCollectionManifestVersions"
        Effect    = "Allow"
        Action    = ["s3:ListBucketVersions"]
        Resource  = "arn:aws:s3:::example-data-bucket"
        Condition = { StringLike = { "s3:prefix" = ["hud/usps_crosswalk/manifests/*", "cdc/wonder_mortality/manifests/*", "hhs/hospital_capacity/manifests/*"] } }
      },
      {
        Sid    = "ReadManualCollectionManifestVersions"
        Effect = "Allow"
        Action = ["s3:GetObjectVersion"]
        Resource = [
          "arn:aws:s3:::example-data-bucket/hud/usps_crosswalk/manifests/*",
          "arn:aws:s3:::example-data-bucket/cdc/wonder_mortality/manifests/*",
        ]
      },
    ]
  }
  want_job_execution = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "ImageAuthentication"
        Effect    = "Allow"
        Action    = "ecr:GetAuthorizationToken"
        Resource  = "*"
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "PullJobImages"
        Effect = "Allow"
        Action = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"]
        Resource = [
          "arn:aws:ecr:us-west-2:111111111111:repository/example_project_analytics_dev",
          "arn:aws:ecr:us-west-2:111111111111:repository/example_project_quality_dev",
          "arn:aws:ecr:us-west-2:111111111111:repository/example_project_spark_dev",
        ]
      },
      {
        Sid      = "WriteJobLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:us-west-2:111111111111:log-group:example_project_jobs_dev:log-stream:*"
      },
      {
        Sid    = "InjectReaderPair"
        Effect = "Allow"
        Action = "ssm:GetParameters"
        Resource = [
          "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/aws_polaris_reader_client_id",
          "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/aws_polaris_reader_client_secret",
        ]
      },
    ]
  }
}


run "source_roots_default_to_the_bucket_root_only" {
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
      { for name, policy in aws_iam_policy.bronze_writer : name => jsondecode(policy.policy) } == {
        pseudonym_key = {
          Version = "2012-10-17"
          Statement = [
            {
              Sid      = "ReadPseudonymKeyAtLoad"
              Effect   = "Allow"
              Action   = ["ssm:GetParameters"]
              Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
            },
            {
              Sid       = "CreatePseudonymKeyOnce"
              Effect    = "Allow"
              Action    = ["ssm:PutParameter"]
              Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
              Condition = { StringEquals = { "ssm:Overwrite" = "false" } }
            },
            {
              Sid      = "TagPseudonymKeyAtCreate"
              Effect   = "Allow"
              Action   = ["ssm:AddTagsToResource"]
              Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
              Condition = {
                "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project"] }
                StringEquals                = { "aws:RequestTag/Project" = "example_project" }
              }
            },
            {
              Sid       = "DenyPseudonymKeyOverwrite"
              Effect    = "Deny"
              Action    = ["ssm:PutParameter"]
              Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
              Condition = { StringEqualsIgnoreCase = { "ssm:Overwrite" = "true" } }
            },
          ]
        }
        run_record_writes = {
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
        source_lists = {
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
        source_objects_root = {
          Version = "2012-10-17"
          Statement = [
            {
              Sid    = "SourceObjectVersionsOnly"
              Effect = "Allow"
              Action = ["s3:GetObjectVersion"]
              Resource = [
                "arn:aws:s3:::example-data-bucket/bls/local_area_unemployment/*",
                "arn:aws:s3:::example-data-bucket/california_hcai/hospital_finance/*",
                "arn:aws:s3:::example-data-bucket/california_hcai/hospital_utilization/*",
                "arn:aws:s3:::example-data-bucket/cdc/places/*",
                "arn:aws:s3:::example-data-bucket/cdc/social_vulnerability/*",
                "arn:aws:s3:::example-data-bucket/cdc/wonder_mortality/*",
                "arn:aws:s3:::example-data-bucket/census/acs/*",
                "arn:aws:s3:::example-data-bucket/census/county_adjacency/*",
                "arn:aws:s3:::example-data-bucket/census/sahie/*",
                "arn:aws:s3:::example-data-bucket/census/saipe/*",
                "arn:aws:s3:::example-data-bucket/cms/geographic_variation/*",
                "arn:aws:s3:::example-data-bucket/cms/hospital_cost_reports/*",
                "arn:aws:s3:::example-data-bucket/cms/hospital_ownership/*",
                "arn:aws:s3:::example-data-bucket/cms/hospital_service_area/*",
                "arn:aws:s3:::example-data-bucket/cms/hospitals/*",
                "arn:aws:s3:::example-data-bucket/cms/ipps/*",
                "arn:aws:s3:::example-data-bucket/cms/mapping_medicare_disparities/*",
                "arn:aws:s3:::example-data-bucket/cms/medicare_inpatient/*",
                "arn:aws:s3:::example-data-bucket/cms/occupational_mix/*",
                "arn:aws:s3:::example-data-bucket/cms/provider_of_services/*",
                "arn:aws:s3:::example-data-bucket/hhs/hospital_capacity/*",
                "arn:aws:s3:::example-data-bucket/hrsa/shortage_areas/*",
                "arn:aws:s3:::example-data-bucket/hud/usps_crosswalk/*",
                "arn:aws:s3:::example-data-bucket/onc/promoting_interoperability/*",
                "arn:aws:s3:::example-data-bucket/usda/rural_urban_commuting/*",
                "arn:aws:s3:::example-data-bucket/usda/rural_urban_continuum/*",
                "arn:aws:s3:::example-data-bucket/bronze_objects/sha256/*",
                "arn:aws:s3:::example-data-bucket/ahrq/patient_safety_indicators/manifests/*",
                "arn:aws:s3:::example-data-bucket/california_cdph/infection_prevention/manifests/*",
                "arn:aws:s3:::example-data-bucket/cms/chronic_conditions/manifests/*",
                "arn:aws:s3:::example-data-bucket/hrsa/nursing_workforce/manifests/*",
                "arn:aws:s3:::example-data-bucket/illinois/hospital_report_card/manifests/*",
                "arn:aws:s3:::example-data-bucket/iroquois_healthcare/workforce/manifests/*",
                "arn:aws:s3:::example-data-bucket/maryland/nurse_support/manifests/*",
                "arn:aws:s3:::example-data-bucket/massachusetts_chia/healthcare_workforce/manifests/*",
                "arn:aws:s3:::example-data-bucket/mississippi_hospitals/workforce/manifests/*",
                "arn:aws:s3:::example-data-bucket/new_york_health/hospital_infections/manifests/*",
                "arn:aws:s3:::example-data-bucket/nsi/retention_and_staffing/manifests/*",
                "arn:aws:s3:::example-data-bucket/patientcarelink/nursing_workforce/manifests/*",
                "arn:aws:s3:::example-data-bucket/texas_dshs/hospital_nurse_staffing/manifests/*",
                "arn:aws:s3:::example-data-bucket/vermont_health/hospital_reports/manifests/*",
              ]
            },
          ]
        }
      } &&
      jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "TestTableObjects"
            Effect = "Allow"
            Action = [
              "s3:GetObject",
              "s3:PutObject",
              "s3:DeleteObject",
              "s3:AbortMultipartUpload",
              "s3:ListMultipartUploadParts",
            ]
            Resource = [
              "arn:aws:s3:::example-data-bucket/lakehouse/silver_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/gold_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/features_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/silver_dictionary_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/gold_dictionary_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/bronze_dictionary_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/smoke_check_e2e/*",
              "arn:aws:s3:::example-data-bucket/lakehouse/duckdb_view_check_e2e/*",
            ]
          },
          {
            Sid      = "ListTestTablePrefixes"
            Effect   = "Allow"
            Action   = ["s3:ListBucket"]
            Resource = "arn:aws:s3:::example-data-bucket"
            Condition = {
              StringLike = {
                "s3:prefix" = [
                  "lakehouse/silver_e2e/*",
                  "lakehouse/gold_e2e/*",
                  "lakehouse/features_e2e/*",
                  "lakehouse/silver_dictionary_e2e/*",
                  "lakehouse/gold_dictionary_e2e/*",
                  "lakehouse/bronze_e2e/*",
                  "lakehouse/bronze_dictionary_e2e/*",
                  "lakehouse/smoke_check_e2e/*",
                  "lakehouse/duckdb_view_check_e2e/*",
                ]
              }
            }
          },
          {
            Sid      = "SourceObjectVersionsOnly"
            Effect   = "Allow"
            Action   = ["s3:GetObjectVersion"]
            Resource = ["arn:aws:s3:::example-data-bucket/cms/hospitals/*"]
          },
          {
            Sid       = "ListSourceVersionsOnly"
            Effect    = "Allow"
            Action    = ["s3:ListBucketVersions"]
            Resource  = "arn:aws:s3:::example-data-bucket"
            Condition = { StringLike = { "s3:prefix" = ["cms/hospitals/*"] } }
          },
        ]
      }
    )
    error_message = "The bronze writer policies and the e2e storage policy are exactly these documents, statement by statement: without the raw root switch, source reads stay at the bucket root."
  }
}

run "source_roots_add_raw_for_the_bronze_writer_and_qualification_roles" {
  command = plan

  variables {
    source_raw_root_enabled         = true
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
      toset(concat(
        jsondecode(aws_iam_policy.bronze_writer["source_objects_root"].policy).Statement[0].Resource,
        jsondecode(aws_iam_policy.bronze_writer["source_objects_raw"].policy).Statement[0].Resource
        )) == toset(concat([
          for collection in distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]) : "arn:aws:s3:::example-data-bucket/${collection}/*"
          ], [
          for collection in jsondecode(file("../../config/lakehouse/raw_read_collections.json")) : "arn:aws:s3:::example-data-bucket/raw/${collection}/*"
          ], [
          for collection in distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]) : "arn:aws:s3:::example-data-bucket/raw/${collection}/manifests/*" if !contains(jsondecode(file("../../config/lakehouse/raw_read_collections.json")), collection)
          ], [
          "arn:aws:s3:::example-data-bucket/bronze_objects/sha256/*", "arn:aws:s3:::example-data-bucket/raw/bronze_objects/sha256/*",
          "arn:aws:s3:::example-data-bucket/raw/ingestion_units/*", "arn:aws:s3:::example-data-bucket/raw/ingestion_stale/*"
          ], flatten([
            for collection in ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"] :
            ["arn:aws:s3:::example-data-bucket/${collection}/manifests/*", "arn:aws:s3:::example-data-bucket/raw/${collection}/manifests/*"]
      ]))) &&
      toset(jsondecode(aws_iam_policy.bronze_writer["source_lists"].policy).Statement[0].Condition.StringLike["s3:prefix"]) == toset(concat(flatten([
        for collection in concat(distinct([for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : table.collection]), ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"]) :
        ["${collection}/*", "raw/${collection}/*"]
      ]), ["raw/ingestion_units/*", "raw/ingestion_stale/*", "bronze_objects/sha256/*", "raw/bronze_objects/sha256/*"])) &&
      jsondecode(aws_iam_policy.bronze_writer["source_objects_raw"].policy).Statement[0].Action == ["s3:GetObjectVersion"]
    )
    error_message = "The bronze writer must read each mapped collection at the root, under raw each collection that follows the ingestion records and only the manifests of every other one, the two ingestion record folders under raw and only the manifests of the collections that left the table map, with version reads only, and list what the source_objects inventory lists."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[2].Resource == ["arn:aws:s3:::example-data-bucket/cms/hospitals/*"] &&
      jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[3].Condition.StringLike["s3:prefix"] == ["cms/hospitals/*"]
    )
    error_message = "A qualification collection that does not follow the ingestion records is read at the root only."
  }
}

run "qualification_reads_raw_for_a_collection_that_follows_the_ingestion_records" {
  command = plan

  variables {
    source_raw_root_enabled         = true
    job_writer_e2e_prepared         = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "census/sahie"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[2].Resource) == toset([
        "arn:aws:s3:::example-data-bucket/census/sahie/*", "arn:aws:s3:::example-data-bucket/raw/census/sahie/*",
        "arn:aws:s3:::example-data-bucket/raw/ingestion_units/*", "arn:aws:s3:::example-data-bucket/raw/ingestion_stale/*"
      ]) &&
      toset(jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[3].Condition.StringLike["s3:prefix"]) == toset([
        "census/sahie/*", "raw/census/sahie/*", "raw/ingestion_units/*", "raw/ingestion_stale/*"
      ])
    )
    error_message = "The qualification role must read a collection that follows the ingestion records at the root and under raw, with the two record folders."
  }
}

# A new bucket has no history under its root. There the bronze roles read every mapped collection under raw, and the contract tells the job to use that.
run "without_root_history_bronze_reads_every_mapped_collection_under_raw" {
  command = plan

  variables {
    source_raw_root_enabled         = true
    raw_without_history_enabled     = true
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
      toset(jsondecode(aws_iam_policy.bronze_writer["source_objects_raw"].policy).Statement[0].Resource) == toset(concat([
        for table in jsondecode(file("../../config/lakehouse/bronze_tables.json")).tables : "arn:aws:s3:::example-data-bucket/raw/${table.collection}/*"
        ], [
        for collection in ["ahrq/patient_safety_indicators", "california_cdph/infection_prevention", "cms/chronic_conditions", "hrsa/nursing_workforce", "illinois/hospital_report_card", "iroquois_healthcare/workforce", "maryland/nurse_support", "massachusetts_chia/healthcare_workforce", "mississippi_hospitals/workforce", "new_york_health/hospital_infections", "nsi/retention_and_staffing", "patientcarelink/nursing_workforce", "texas_dshs/hospital_nurse_staffing", "vermont_health/hospital_reports"] : "arn:aws:s3:::example-data-bucket/raw/${collection}/manifests/*"
        ], [
        "arn:aws:s3:::example-data-bucket/raw/bronze_objects/sha256/*", "arn:aws:s3:::example-data-bucket/raw/ingestion_units/*", "arn:aws:s3:::example-data-bucket/raw/ingestion_stale/*"
      ])) &&
      length(jsondecode(aws_iam_policy.bronze_writer["source_objects_raw"].policy).Statement) == 1 &&
      jsondecode(aws_iam_policy.bronze_writer["source_objects_raw"].policy).Statement[0].Action == ["s3:GetObjectVersion"]
    )
    error_message = "The bronze writer reads the files of every mapped collection under raw, only the manifests of the collections that left the table map, the payloads and the two record folders, with version reads only."
  }

  assert {
    condition     = alltrue([for name in ["source_objects_raw", "source_objects_root", "source_lists"] : length(replace(aws_iam_policy.bronze_writer[name].policy, "/\\s/", "")) <= 6144])
    error_message = "Each source policy stays inside the 6,144 character limit of a managed policy."
  }

  assert {
    condition     = toset(jsondecode(aws_iam_role_policy.job_writer_e2e_storage[0].policy).Statement[2].Resource) == toset(["arn:aws:s3:::example-data-bucket/cms/hospitals/*", "arn:aws:s3:::example-data-bucket/raw/cms/hospitals/*", "arn:aws:s3:::example-data-bucket/raw/ingestion_units/*", "arn:aws:s3:::example-data-bucket/raw/ingestion_stale/*"])
    error_message = "The qualification role reads its one collection under raw too, whether or not that collection is listed."
  }

  assert {
    condition     = jsonencode(output.bronze_writer_contract.read_environment) == jsonencode({ HAI_RAW_WITHOUT_HISTORY = "true", HAI_READ_RAW_ROOT = "true" })
    error_message = "The contract tells dispatch to set both variables together with the grant."
  }
}

run "reading_raw_without_root_history_needs_the_raw_root" {
  command = plan

  variables {
    raw_without_history_enabled = true
  }

  expect_failures = [var.raw_without_history_enabled]
}

run "publisher_job_class_is_off_by_default" {
  command = plan

  assert {
    condition     = length(aws_iam_role.job_publisher) == 0 && output.publisher_job_contract == null
    error_message = "The run 3 publisher class must create nothing by default."
  }
}

run "publisher_job_class_writes_raw_once_and_never_deletes" {
  command = plan

  variables {
    publisher_job_enabled = true
  }

  assert {
    condition     = aws_iam_role.job_publisher[0].name == "example_project_job_publisher_task_dev"
    error_message = "The publisher class must have its own task role."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.job_publisher[0].policy) == var.want_job_publisher
    error_message = "The publisher policy is exactly var.want_job_publisher, statement by statement: outside the stored payload read, the staged input read, the manual collection manifest read and the test folder statements the publisher role must reach only raw, create objects once and hold no delete action. A write outside raw/ and ingestion_test/ is refused: every PutObject grant is on one of those two roots."
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStagedRunInputs"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStagedRunInputs"][0].Effect == "Allow" &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStagedRunInputs"][0].Action == ["s3:GetObject"] &&
      toset([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStagedRunInputs"][0].Resource) == toset([
        "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.tar.gz",
        "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/publisher_inputs.tar.gz",
      ]) &&
      !can([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStagedRunInputs"][0].Condition)
    )
    error_message = "The publisher task must read exactly its two staged inputs, the code archive its fetch container downloads and the publisher inputs archive its run container reads, by plain GetObject and nothing else under lakehouse."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "CreateTestObjectsOnce"][0].Effect == "Allow" &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "CreateTestObjectsOnce"][0].Action == ["s3:PutObject"] &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "CreateTestObjectsOnce"][0].Resource == "arn:aws:s3:::example-data-bucket/ingestion_test/*" &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "CreateTestObjectsOnce"][0].Condition == { Null = { "s3:if-none-match" = "false" } }
    )
    error_message = "A write under ingestion_test/ is allowed only create-once, with the same condition as raw/."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadTestObjects"][0].Effect == "Allow" &&
      toset([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadTestObjects"][0].Action) == toset(["s3:GetObject", "s3:GetObjectVersion"]) &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadTestObjects"][0].Resource == "arn:aws:s3:::example-data-bucket/ingestion_test/*"
    )
    error_message = "The test folder is read with GetObject and GetObjectVersion on ingestion_test/ only."
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadManualCollectionManifestVersions"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadManualCollectionManifestVersions"][0].Effect == "Allow" &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadManualCollectionManifestVersions"][0].Action == ["s3:GetObjectVersion"] &&
      toset([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadManualCollectionManifestVersions"][0].Resource) == toset([
        "arn:aws:s3:::example-data-bucket/hud/usps_crosswalk/manifests/*",
        "arn:aws:s3:::example-data-bucket/cdc/wonder_mortality/manifests/*",
      ]) &&
      !can([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadManualCollectionManifestVersions"][0].Condition) &&
      length([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ListManualCollectionManifestVersions"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ListManualCollectionManifestVersions"][0].Effect == "Allow" &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ListManualCollectionManifestVersions"][0].Action == ["s3:ListBucketVersions"] &&
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ListManualCollectionManifestVersions"][0].Resource == "arn:aws:s3:::example-data-bucket" &&
      toset([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ListManualCollectionManifestVersions"][0].Condition.StringLike["s3:prefix"]) == toset([
        "hud/usps_crosswalk/manifests/*",
        "cdc/wonder_mortality/manifests/*",
        "hhs/hospital_capacity/manifests/*",
      ])
    )
    error_message = "The two manual collection manifest prefixes are read with GetObjectVersion on their objects. The bucket lists them and the manifests of the hospital capacity file with ListBucketVersions, and no other manifest prefix."
  }

  assert {
    condition = (
      toset([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ListRawVersions"][0].Condition.StringLike["s3:prefix"]) == toset(["raw/*", "ingestion_test/*"])
    )
    error_message = "The version listing reaches raw/ and ingestion_test/ and nothing else."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStoredPayloadVersions"][0].Action == ["s3:GetObjectVersion"] &&
      toset([for statement in jsondecode(aws_iam_role_policy.job_publisher[0].policy).Statement : statement if statement.Sid == "ReadStoredPayloadVersions"][0].Resource) == toset([
        "arn:aws:s3:::example-data-bucket/*/*/datasets/*",
        "arn:aws:s3:::example-data-bucket/*/*/references/*",
        "arn:aws:s3:::example-data-bucket/bronze_objects/sha256/*",
        "arn:aws:s3:::example-data-bucket/bronze_evidence/sha256/*",
      ])
    )
    error_message = "The stored payload read is version reads only, on the payload, reference and single-copy prefixes."
  }

  assert {
    condition = (
      output.publisher_job_contract.egress == "host_job_firewall_tcp_443" && !contains(keys(output.publisher_job_contract), "security_group") &&
      output.publisher_job_contract.host_limit == "application_queue_hosts"
    )
    error_message = "The publisher runs on the host bridge network: it has no security group of its own, its egress is the host job firewall's TCP 443 and the queue gate limits its hosts."
  }
}

run "publisher_exports_are_absent_by_default" {
  command = plan

  assert {
    condition = (
      !contains(keys(output.job_roles), "publisher_task") && output.publisher_role == null &&
      toset(keys(output.job_network)) == toset(["subnet_id", "endpoints_enabled"])
    )
    error_message = "By default no publisher role or network is exported and the private job network is unchanged."
  }
}

run "publisher_exports_leave_the_target_role_set_untouched" {
  command = plan

  variables {
    publisher_job_enabled = true
  }

  assert {
    condition = (
      !contains(keys(output.job_roles), "publisher_task") &&
      toset(keys(output.job_roles)) == toset(["execution", "try_writer"]) &&
      toset(keys(output.job_network)) == toset(["subnet_id", "endpoints_enabled"])
    )
    error_message = "Enabling the publisher must not add a key to job_roles or job_network, which the closed target schema reads."
  }

  assert {
    condition = (
      output.publisher_role.name == "example_project_job_publisher_task_dev" && output.publisher_job_contract.network == "host_bridge"
    )
    error_message = "The publisher role comes out of its own output for the jobs root, and the publisher runs on the host bridge network: no subnet, security group or public IP of its own."
  }
}

run "publisher_logs_and_image_pull_come_from_the_execution_role" {
  command = plan

  variables {
    publisher_job_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.job_execution.policy) == var.want_job_execution && jsondecode(aws_iam_role_policy.job_publisher[0].policy) == var.want_job_publisher
    error_message = "The execution and publisher policies are exactly their var.want_ values: logs and image pull belong to the shared execution role. The publisher task role must hold none of them."
  }
}

run "bronze_contract_states_the_read_roots_that_match_the_grants" {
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
    condition = toset(keys(output.bronze_writer_contract)) == toset([
      "principal", "task_role_key", "task_role_name", "task_role_arn", "parameter_names", "source_collections", "qualification_collection",
      "namespaces", "test_namespaces", "production_layer", "credentials_owner", "catalog_grant_contract"
    ])
    error_message = "With the raw grant off the bronze contract must keep exactly its earlier keys."
  }
}

run "bronze_contract_sets_the_raw_read_environment_with_the_grant" {
  command = plan

  variables {
    source_raw_root_enabled         = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = jsonencode(output.bronze_writer_contract.read_roots) == jsonencode(["", "raw/"]) && jsonencode(output.bronze_writer_contract.read_environment) == jsonencode({ HAI_READ_RAW_ROOT = "true" })
    error_message = "With the raw grant on the contract must state both roots and tell dispatch to set the raw read variable."
  }
}

run "publisher_keys_are_off_by_default" {
  command = plan

  variables {
    publisher_job_enabled = true
  }

  assert {
    condition     = length(aws_iam_role_policy.job_publisher_keys) == 0 && jsondecode(aws_iam_role_policy.job_publisher[0].policy) == var.want_job_publisher && length(output.publisher_job_contract.secrets) == 0
    error_message = "The publisher policy is exactly var.want_job_publisher: the publisher task role reads no secret until the owner switches the keys on."
  }
}

run "publisher_keys_read_only_the_three_secrets_by_name" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.job_publisher_keys[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "ReadThreeApiKeys"
            Effect = "Allow"
            Action = ["secretsmanager:GetSecretValue"]
            Resource = [
              "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????",
              "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????",
              "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????",
            ]
          },
        ]
      } &&
      join(",", output.publisher_job_contract.secrets) == "bls_api_key,census_api_key,hud_api_key"
    )
    error_message = "The key policy is exactly this one statement: the publisher task role may read exactly the three key secrets by name, with the six-character wildcard for the suffix AWS appends, and nothing else."
  }
}

# The collectors name their keys by logical key (bls_api_key, census_api_key, hud_api_key). The secret that each one reads is the one the owner named in .env
# (bls_secret_name, census_secret_name, hud_secret_name): the grant and the contract follow that name, and an ARN of the old default is refused.
run "publisher_keys_follow_the_configured_secret_names" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    bls_secret_name        = "team/bls_key"
    census_secret_name     = "team/census_key"
    hud_secret_name        = "team.hud+key"
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/census_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/bls_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:team.hud+key-??????"
    }
  }

  assert {
    condition = toset(jsondecode(aws_iam_role_policy.job_publisher_keys[0].policy).Statement[0].Resource) == toset([
      "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/census_key-??????",
      "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/bls_key-??????",
      "arn:aws:secretsmanager:us-west-2:111111111111:secret:team.hud+key-??????",
    ])
    error_message = "The publisher grant names the configured secrets."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.job_publisher_keys[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "ReadThreeApiKeys"
            Effect = "Allow"
            Action = ["secretsmanager:GetSecretValue"]
            Resource = [
              "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/bls_key-??????",
              "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/census_key-??????",
              "arn:aws:secretsmanager:us-west-2:111111111111:secret:team.hud+key-??????",
            ]
          },
        ]
      }
    )
    error_message = "The key policy is exactly this one statement: the publisher grant holds no default key name."
  }

  assert {
    condition     = output.publisher_job_contract.secret_names.bls_api_key == "team/bls_key" && output.publisher_job_contract.secret_names.census_api_key == "team/census_key" && output.publisher_job_contract.secret_names.hud_api_key == "team.hud+key"
    error_message = "The contract carries the configured secret names for BLS, Census and HUD."
  }

  assert {
    condition = (
      toset(local.project_boundary_names.BOUNDARY_PUBLISHER_SECRET_ARN) == toset([
        "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/census_key-??????",
        "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/bls_key-??????",
        "arn:aws:secretsmanager:us-west-2:111111111111:secret:team.hud+key-??????",
      ])
    )
    error_message = "The ingest boundary of the publisher names the configured secrets."
  }
}

run "publisher_keys_refuse_the_default_arn_when_another_name_is_configured" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    bls_secret_name        = "team/bls_key"
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_star_suffix" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-*"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_fixed_suffix" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-AbCdEf"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_short_wildcard" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-?????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_long_wildcard" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-???????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_star_in_the_name" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:*-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_another_accounts_shape" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:11111111111:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_wildcard_account" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:*:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_another_service" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:ssm:us-west-2:111111111111:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_fourth_or_a_missing_secret" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      other_secret   = "arn:aws:secretsmanager:us-west-2:111111111111:secret:other_secret-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_refuse_a_secret_under_another_name" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "publisher_keys_need_the_class" {
  command = plan

  variables {
    publisher_keys_enabled = true
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  assert {
    condition     = length(aws_iam_role_policy.job_publisher_keys) == 0
    error_message = "With the class off there is no role to grant anything to."
  }
}
