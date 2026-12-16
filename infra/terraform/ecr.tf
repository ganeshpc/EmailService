# Private registry for the service image. ECS pulls from here with the execution
# role. There is no public image and no access key on the build machine beyond
# the short-lived login the pipeline gets from this account.

resource "aws_ecr_repository" "service" {
  name = "${local.name}-service"
  # Mutable so an early pipeline can reuse a tag. Move to IMMUTABLE, and push a
  # new git sha every release, once that pipeline exists. IMMUTABLE rejects a
  # tag that already points at a different image.
  image_tag_mutability = "MUTABLE"

  # Each push is scanned for known vulnerabilities. The scan does not block a
  # deploy; a pipeline step has to read the findings and decide. This only turns
  # the scan on.
  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

# Drop old images so the repository does not grow without a limit. The count is
# "any tag status", so untagged leftovers from a replaced tag are included.
resource "aws_ecr_lifecycle_policy" "service" {
  repository = aws_ecr_repository.service.name

  policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Keep only the most recent images."
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = var.ecr_keep_image_count
        }
        action = {
          type = "expire"
        }
      }
    ]
  })
}
