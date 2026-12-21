# Phase 3a plan: Terraform foundation on AWS, no compute

On hold until there is an AWS account. Nothing here is built yet.

## Scope
- Remote state in S3, with locking
- An AWS budget alert at $5 a month, by email
- An S3 bucket for a future Iceberg warehouse
- An IAM role for GitHub Actions, assumed through OIDC (no stored keys)
- `terraform plan`, `apply` and `destroy` documented in the README

## Layout
Two small stacks in `infra/terraform/`, because the state bucket cannot hold its own state before it exists.

- `bootstrap/`: the state bucket, with versioning, encryption and public access blocked. Its own state stays local
  and git-ignored. Applied once, destroyed last.
- `foundation/`: its state lives in that bucket. Locking uses Terraform's native S3 lock file (Terraform 1.10 or
  newer), so no DynamoDB table is needed.

## Resources in `foundation/`
- **Budget:** $5 a month, emailing at 80% of actual spend and at 100% of forecast spend. The first two budgets of
  an account are free.
- **Warehouse bucket:** encrypted and private, without versioning (Iceberg keeps its own snapshots). Incomplete
  uploads are removed after 7 days. `force_destroy` is set, so `terraform destroy` really removes everything, as
  CLAUDE.md requires.
- **GitHub Actions role:** the GitHub OIDC provider, and one IAM role that only `driysf/ENTSO-E` can assume. At
  first it can only run `terraform plan`: read-only access plus the state bucket. Apply from CI comes later.

## Running it
- Terraform runs from its official Docker image, so nothing needs installing.
- Makefile: `make tf-plan`, `make tf-apply`, `make tf-destroy`, and `make tf-check` (fmt and validate).
- README: setup, plan, apply and destroy, the order to destroy in, and the expected cost (a few cents a month
  for empty buckets).
- Account details and the budget email go only in `.env` or a git-ignored tfvars file: the repo is public.
- Every `apply` is confirmed first, because it creates real resources.

## Needed before starting
1. **An AWS account:** the root user secured with MFA, and one admin identity for Terraform. IAM Identity Center
   with `aws configure sso` is better; an IAM user also works. Its profile name goes in `.env` as `AWS_PROFILE`;
   no keys go in the repo.
2. **Billing access:** if that identity is not the root user, turn on IAM access to billing in the account
   settings. Budgets need it.
3. **Region:** `eu-central-1` (Frankfurt) or `eu-west-1` (Ireland), which are cheap and on by default.
   `eu-south-1` (Milan) is closest to the data, but has to be enabled first and costs a little more.
4. **Budget email:** the address for the budget alerts, kept in `.env`.
5. **CI role scope:** plan-only to start with; and whether only `main` may assume the role, or pull requests too,
   so that they get a plan.
