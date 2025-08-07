# terraform/active-passive/main.tf
# Azure Databricks Active-Passive DR for EXISTING Workspaces
# References existing primary workspace and creates secondary DR workspace

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}

provider "azurerm" {
  features {}
  skip_provider_registration = true
}

# Reference existing primary Databricks Workspace (DO NOT MODIFY)
data "azurerm_databricks_workspace" "primary" {
  name                = var.existing_workspace_name
  resource_group_name = var.existing_resource_group_name
}

# Reference existing primary resource group (DO NOT MODIFY)
data "azurerm_resource_group" "primary" {
  name = var.existing_resource_group_name
}

# Create Secondary Region Resource Group for DR
resource "azurerm_resource_group" "secondary" {
  name     = "${var.project_name}-secondary-rg"
  location = var.secondary_region

  tags = merge(var.common_tags, {
    Purpose = "Secondary-DR"
    Region  = var.secondary_region
  })
}

# Create Secondary Databricks Workspace for DR
resource "azurerm_databricks_workspace" "secondary" {
  name                = "${var.project_name}-databricks-secondary"
  resource_group_name = azurerm_resource_group.secondary.name
  location           = azurerm_resource_group.secondary.location
  sku                = var.databricks_sku

  tags = merge(var.common_tags, {
    Purpose = "Secondary-DR"
    Region  = var.secondary_region
  })
}

# Create Secondary Storage Account for DR
resource "azurerm_storage_account" "secondary" {
  name                     = substr("${replace(var.project_name, "-", "")}secsa", 0, 24)
  resource_group_name      = azurerm_resource_group.secondary.name
  location                = azurerm_resource_group.secondary.location
  account_tier             = "Standard"
  account_replication_type = "LRS"  # Will sync manually via Delta Deep Clone
  account_kind            = "StorageV2"
  
  # Enable hierarchical namespace for ADLS Gen2
  is_hns_enabled = true

  tags = merge(var.common_tags, {
    Purpose = "Secondary-DR-Storage"
  })
}

# Create container for DR data
resource "azurerm_storage_container" "dr_container" {
  name                  = "databricks-dr"
  storage_account_name  = azurerm_storage_account.secondary.name
  container_access_type = "private"
}

# Azure Monitor for DR Monitoring
resource "azurerm_log_analytics_workspace" "dr_monitoring" {
  name                = "${var.project_name}-dr-logs"
  location           = azurerm_resource_group.secondary.location
  resource_group_name = azurerm_resource_group.secondary.name
  sku                = "PerGB2018"
  retention_in_days   = 30

  tags = merge(var.common_tags, {
    Purpose = "DR-Monitoring"
  })
}

# Action Group for DR Alerts
resource "azurerm_monitor_action_group" "dr_alerts" {
  name                = "${var.project_name}-dr-alerts"
  resource_group_name = azurerm_resource_group.secondary.name
  short_name          = "DRAlerts"

  email_receiver {
    name          = "DR Team"
    email_address = var.dr_notification_email
  }

  tags = var.common_tags
}

# Resource Lock to Prevent Accidental Deletion of Secondary Workspace
resource "azurerm_management_lock" "secondary_workspace_lock" {
  lock_level = "CanNotDelete"
  name       = "${var.project_name}-secondary-workspace-lock"
  scope      = azurerm_databricks_workspace.secondary.id
  notes      = "Prevent accidental deletion of secondary Databricks workspace"
}

# Optional: Resource Lock for Existing Primary Workspace (only if you want protection)
resource "azurerm_management_lock" "primary_workspace_lock" {
  count      = var.protect_existing_workspace ? 1 : 0
  lock_level = "CanNotDelete"
  name       = "${var.project_name}-primary-workspace-lock"
  scope      = data.azurerm_databricks_workspace.primary.id
  notes      = "Prevent accidental deletion of existing primary Databricks workspace"
}