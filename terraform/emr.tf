# Bootstrap script
resource "aws_s3_object" "bootstrap_script" {
  bucket  = aws_s3_bucket.scripts.id
  key     = "bootstrap/install_packages.sh"
  content = <<-SCRIPT
    #!/bin/bash
    set -ex
    sudo pip3 install --upgrade pip
    sudo pip3 install boto3 pandas pyarrow
    echo "Bootstrap completed"
  SCRIPT
}

# EMR Cluster
resource "aws_emr_cluster" "main" {
  name          = "${local.name_prefix}-cluster"
  release_label = "emr-6.15.0"
  applications  = ["Spark", "Hive"]

  termination_protection            = false
  keep_job_flow_alive_when_no_steps = true

  log_uri = "s3://${aws_s3_bucket.logs.bucket}/emr-logs/"

  ec2_attributes {
    subnet_id                         = aws_subnet.public[0].id
    emr_managed_master_security_group = aws_security_group.emr_master.id
    emr_managed_slave_security_group  = aws_security_group.emr_core.id
    instance_profile                  = aws_iam_instance_profile.emr_ec2_profile.arn
  }

  master_instance_group {
    instance_type  = var.emr_master_instance_type
    instance_count = 1
    name           = "Master"

    ebs_config {
      size                 = 64
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  core_instance_group {
    instance_type  = var.emr_core_instance_type
    instance_count = var.emr_core_instance_count
    name           = "Core"

    ebs_config {
      size                 = 64
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  service_role = aws_iam_role.emr_service_role.arn

  configurations_json = jsonencode([
    {
      Classification = "spark-defaults"
      Properties = {
        "spark.dynamicAllocation.enabled" = "true"
        "spark.sql.adaptive.enabled"      = "true"
      }
    },
    {
      Classification = "spark-hive-site"
      Properties = {
        "hive.metastore.client.factory.class" = "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
      }
    }
  ])

  bootstrap_action {
    name = "Install Python packages"
    path = "s3://${aws_s3_bucket.scripts.bucket}/bootstrap/install_packages.sh"
  }

  tags = {
    Name = "${local.name_prefix}-cluster"
  }

  depends_on = [aws_s3_object.bootstrap_script]
}
