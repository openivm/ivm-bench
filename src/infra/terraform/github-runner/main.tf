module "github_runner" {
  source = "git::https://github.com/KangarooKube/terraform-infrastructure-modules.git//modules/github-runner/azure-vmss?ref=cb621254bc49de4eff218e46d718c11c0d74268c"

  resource_group_name      = var.resource_group_name
  location                 = var.location
  name_prefix              = "ivm-bench"
  github_repo              = var.github_repo
  github_runner_token      = var.github_runner_token
  ssh_public_key           = var.ssh_public_key
  runner_version           = var.runner_version
  runner_labels            = ["ivm-bench-azure"]
  instance_sku             = var.instance_sku
  instance_count           = var.instance_count
  upgrade_mode             = "Manual"
  health_extension_enabled = true
  job_cleanup_enabled      = false
  os_servicing = {
    enabled          = true
    start_time       = "03:00"
    max_wait_minutes = 240
  }
  tags = {
    project = "ivm-bench"
    purpose = "github-actions-runner"
    managed = "terraform"
  }
}
