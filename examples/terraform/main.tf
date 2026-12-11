# Table and least-privilege IAM policy for dynamodb-level.
# One table can serve several sites or environments; each runtime role is limited to its
# namespace (the partition key) with dynamodb:LeadingKeys.

variable "table_name" {
  type    = string
  default = "cms-index"
}

variable "namespaces" {
  description = "Namespace (partition key value) allowed for each runtime role, keyed by role name."
  type        = map(string)
  default     = { "cms-backend-staging" = "acme-site:staging" }
}

resource "aws_dynamodb_table" "index" {
  name         = var.table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "B"
  }

  server_side_encryption {
    enabled = true
  }

  # Optional: the index can be rebuilt from git, so PITR is a convenience, not a requirement.
  point_in_time_recovery {
    enabled = false
  }
}

data "aws_iam_policy_document" "namespace" {
  for_each = var.namespaces

  statement {
    actions   = ["dynamodb:DescribeTable"]
    resources = [aws_dynamodb_table.index.arn]
  }

  statement {
    actions = [
      "dynamodb:GetItem",
      "dynamodb:BatchGetItem",
      "dynamodb:Query",
      "dynamodb:PutItem",
      "dynamodb:DeleteItem",
      "dynamodb:BatchWriteItem",
    ]
    resources = [aws_dynamodb_table.index.arn]

    condition {
      test     = "ForAllValues:StringEquals"
      variable = "dynamodb:LeadingKeys"
      values   = [each.value]
    }
  }
}

resource "aws_iam_role_policy" "namespace" {
  for_each = var.namespaces

  name   = "dynamodb-level-${replace(each.value, ":", "-")}"
  role   = each.key
  policy = data.aws_iam_policy_document.namespace[each.key].json
}
