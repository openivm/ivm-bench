# GitHub self-hosted runner on Azure

Thin wrapper around [`KangarooKube/terraform-infrastructure-modules//modules/github-runner/azure-vmss`](https://github.com/KangarooKube/terraform-infrastructure-modules/tree/main/modules/github-runner/azure-vmss).

```bash
src/.scripts/deploy-gh-runner.sh apply     # ~15 min end-to-end
src/.scripts/deploy-gh-runner.sh destroy
src/.scripts/deploy-gh-runner.sh plan
```

Plan and apply use the authenticated `gh` CLI to resolve the current Linux x64 runner
release for the target repository. That version is embedded in cloud-init for new
and reimaged instances; apply also mints a fresh registration token.
Use the canonical `GH_REPO=https://github.com/openivm/ivm-bench` in `.env`. The GitHub API redirects the old repository name, but runner registration does not.

The scale set uses **Manual** upgrades, and its AzureRM provider explicitly sets
`roll_instances_when_required = false` and `reimage_on_manual_upgrade = false`.
Manual mode alone is insufficient: AzureRM otherwise rolls model changes such
as `custom_data` to existing guests and can reimage them. With both provider
switches disabled, `apply` updates the model without reimaging existing runners
or interrupting their jobs. The former
`terraform_data.reimage_runners` trigger is removed; its state-only deletion
does not delete an Azure resource. Roll out guest changes only after draining
each instance, then verify its servicing configuration and runner health before
moving to the next one. Updating the model alone is not a completed guest rollout.

Before planning against an existing pool, reconcile `.env` with its state and
live configuration, including region, SKU, capacity and SSH public key. Do not
apply stale bootstrap defaults that resize the pool or replace its access key.

For an existing `Automatic` or `Rolling` pool, AzureRM treats switching to
`Manual` and removing `rolling_upgrade_policy` as replacement. First change
only the scale set's upgrade mode in place through Azure, then refresh and
review the Terraform plan. Azure retains the inactive rolling policy after this
change; the module override preserves it rather than recreating the pool to
remove it. Never apply a replacement plan to migrate this setting. The wrapper
saves its apply plan and refuses Azure resource deletions or replacements before
applying it; removing the obsolete `terraform_data` trigger is safe and is not
an Azure resource deletion.

The wrapper installs a Terraform override into the pinned module after downloading
it. This keeps the Bastion public IP's `FirstPartyUsage=/NonProd` tag and leaves
existing subnet NSG attachment and NSG rules under Azure network management.
It also preserves the inline extension set (including Azure monitoring/security
agents), Azure security identity and policy-owned VMSS tags. Cloud-init remains
Terraform-managed; Linux servicing does not use a VMSS extension.
Run plans through the wrapper so they use the same network configuration as apply.

## In-place OS servicing

The pinned shared module enables daily security servicing at **03:00 UTC**,
waiting up to **240 minutes** for an idle runner before deferring. It installs
security updates, reboots only when required, and checks runner recovery at
boot and hourly. Runner registration and custom labels remain unchanged.
The module's unrelated job-cleanup hooks stay disabled so the benchmark
workspace/cache lifecycle does not change.

New instances receive servicing through cloud-init. Existing instances need
the secret-free `os_servicing_installer` output, run as root through Azure
`RunShellScript` one instance at a time; a model apply alone does not install it.
The installer is hidden from normal Terraform output to keep it concise;
retrieve it with `terraform output -raw os_servicing_installer` from this
directory. Follow the shared module's
[existing-instance installation and recovery guide](https://github.com/KangarooKube/terraform-infrastructure-modules/tree/cb621254bc49de4eff218e46d718c11c0d74268c/modules/github-runner/os-servicing).

Before moving to the next instance, run
`/opt/gh-runner/gh-runner-servicing.sh status` and compare
`installed_script_sha256` with `os_servicing_script_sha256`. Verify both
`gh-runner-servicing.timer` and `gh-runner-servicing-verify.timer`, a successful
servicing/recovery result with no pending reboot, the original GitHub labels,
and a successful representative Actions build/test job. Do not treat an online
registration or a `deferred` servicing run as completed patching.

## Reimage runners without Terraform

`tools/runner-reimage.ts` reimages the instances of one scale set one at a time,
without touching the scale set model, so nothing else rolls out. For each instance it:

1. Replaces the runner's custom labels with `runner-reimage-quarantine`, so no new
   job is routed to it, and waits until it has held no job for a full minute.
2. Stops the runner application through a managed Run Command
   (`tools/runner-reimage-offline.sh`), because jobs that only ask for the built-in
   `self-hosted`, `Linux` or `X64` labels can still reach a quarantined runner. The
   script freezes the listener, refuses while a job runs, then kills and stops every
   runner unit, including ones with a queued start, and checks that none is left. It
   runs even for an instance with no registered runner.
3. Reimages that instance only and waits until Azure reports it running and, with an
   Application Health extension, healthy.
4. Waits for first boot to finish and runs the same stop again, because first boot
   registers the runner when the token in the scale set model has not expired.
5. Runs `tools/runner-reimage-vm.sh` twice as a managed Run Command. The first run
   pulls `ubuntu:22.04`, runs the host-network Docker smoke, installs the runner
   release the repository currently offers (checksum-verified) and repeats the smoke
   on the host and default networks. Only then is a one-hour registration token minted
   for the canonical repository and passed as a protected parameter to the second run,
   which re-registers the runner with `--replace` and removes the token from disk
   (failing if any copy is left). The runner therefore comes online only after every
   Docker check has passed.
6. Checks that GitHub lists the same runner name online on that release and that
   Azure still reports the instance healthy, then restores its labels and reads them
   back. In between, a job that asks only for built-in labels can already start on
   the runner.

A reimage otherwise reinstalls the runner version pinned at the last `apply`. GitHub
stops queuing jobs to runners that miss a release by 30 days, and auto-update only
runs once a job arrives, so such a runner shows online and idle but never gets work.

Without `--execute` it only prints the verified plan:

```bash
cd tools
npm run runner:reimage -- --vmss ivm-bench-vmss-runner             # preview
npm run runner:reimage -- --vmss ivm-bench-vmss-runner --execute   # waits for busy runners
npm run runner:reimage -- --vmss ivm-bench-vmss-runner --instance-ids 2 --execute
```

The subscription comes from `--subscription`, `AZURE_SUBSCRIPTION_ID`,
`TF_SUBSCRIPTION_ID` in `.env` or the `az` default, and the repository from `--repo`,
`GH_REPO` or the checkout's `origin`. The tool stops at the first instance that fails.
On a failure or a single Ctrl+C it finishes any Run Command or reimage Azure has
already accepted, then restores that runner's labels; a node it tried to take offline or
reimaged is stopped again first and stays offline until it is fixed and rerun with
`--instance-ids <id>` (one not yet reimaged that is still running a job is left running). A node that cannot be verified offline keeps only
`runner-reimage-quarantine`, as does a forced exit (a second Ctrl+C, or killing the
process); rerun with `--instance-ids <id> --labels <labels>`. A Run Command the tool
could not delete is printed with its `az vmss run-command delete` command, and the exit
code is non-zero.

Run one rollout per scale set at a time. There is no lock: each instance's recovery
only refuses to start while another runner carries `runner-reimage-quarantine` or
another rollout's Run Command exists in the scale set. Evidence, without credentials, goes to
`.logs/runner-reimage/<vmss>-<time>.jsonl`. It runs unattended once these credentials
exist on the operator machine; they never reach the runners:

- Azure: `az login`, a service principal or a managed identity with read access to
  the scale set and the `virtualMachineScaleSets/virtualMachines/reimage/action` and
  `virtualMachineScaleSets/virtualMachines/runCommands/*` actions, for example
  Virtual Machine Contributor on the resource group.
- GitHub: `gh auth login`, or `GH_TOKEN` / `GITHUB_TOKEN`, as a repository admin. A
  fine-grained token needs Administration read and write plus Actions read; a classic
  token needs `repo`.
- Node.js 22.18 or later. The tool has no dependencies, so `npm ci` is not needed.

## Override VMSS sizing

Set in `.env`:

```bash
TF_VAR_location=eastus2
TF_VAR_instance_sku=Standard_E16as_v4
TF_VAR_instance_count=4
```

## SSH

```bash
RG=$(grep ^TF_RESOURCE_GROUP .env | cut -d= -f2)
INSTANCE_ID=$(az vmss list-instances -g "$RG" -n ivm-bench-vmss-runner --query '[0].id' -o tsv)
az network bastion ssh -g "$RG" -n ivm-bench-bas \
  --target-resource-id "$INSTANCE_ID" \
  --auth-type ssh-key --username azureuser --ssh-key ~/.ssh/id_ed25519
```

Or read `ssh_via_bastion_hint` / `tunnel_via_bastion_hint` from `terraform apply` output.

## Bump pinned module

Edit `?ref=<SHA>` in `main.tf`, then `deploy-gh-runner.sh plan`.
