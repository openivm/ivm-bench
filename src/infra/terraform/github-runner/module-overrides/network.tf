resource "azurerm_public_ip" "bastion" {
  ip_tags = { FirstPartyUsage = "/NonProd" }
  tags    = var.tags
}

# Azure network management owns the effective rule set and subnet attachment.
# Keep the module's defaults for first creation, but never revert those owners.
resource "azurerm_network_security_group" "runners" {
  lifecycle {
    ignore_changes = [security_rule]
  }
}

resource "azurerm_subnet_network_security_group_association" "runners" {
  lifecycle {
    ignore_changes = [network_security_group_id]
  }
}

resource "azurerm_linux_virtual_machine_scale_set" "this" {
  lifecycle {
    # Azure retains this inactive policy after an in-place switch to Manual.
    # Azure policy owns the extension set, identity and these tags.
    ignore_changes = [
      rolling_upgrade_policy,
      extension,
      identity,
      tags["azsecpack"],
      tags["platformsettings.host_environment.service.platform_optedin_for_rootcerts"],
    ]
  }
}
