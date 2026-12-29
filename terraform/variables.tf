variable "region"        { default = "eu-west-2" }
variable "name_prefix"   { default = "ctrt" }
variable "owner"         { default = "student" }
variable "run_id"        { description = "Tag used by AWS Cost Explorer to attribute cost per run", default = "pilot" }
variable "shard_count"   { default = 2 }
variable "core_nodes"    { description = "2, 4 or 8 in the planned experiment", default = 2 }
variable "instance_type" { default = "m5.xlarge" }
variable "emr_release"   { default = "emr-7.5.0" }
variable "subnet_id"     { description = "Private subnet in an isolated VPC" }
