# terraform/active-passive/variables.tf
# Variables for Azure Databricks Active-Passive DR with EXISTING workspace

# Existing Workspace Information
variable "existing_workspace_name" {
  description = "Name of your existing Databricks workspace"
  type        = string
}

variable "existing_resource_group_name" {
  description = "Resource group name of your existing Databricks workspace"
  type        = string
}

# New DR Infrastructure
variable "project_name" {
  description = "Name for new DR resources (will be used for secondary workspace)"
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.project_name))
    error_message = "Project name must contain only lowercase letters, numbers, and hyphens."
  }
}

variable "secondary_region" {
  description = "Azure region for secondary (DR) Databricks workspace"
  type        = string
  default     = "West US"
  
  validation {
    condition = contains([
      "East US", "East US 2", "West US", "West US 2", "West US 3",
      "Central US", "South Central US", "North Central US",
      "Canada Central", "Canada East",
      "North Europe", "West Europe", "UK South", "UK West",
      "France Central", "Germany West Central", "Switzerland North",
      "Australia East", "Australia Southeast", "Japan East", "Japan West",
      "Korea Central", "Southeast Asia", "East Asia"
    ], var.secondary_region)
    error_message = "Secondary region must be a valid Azure region with Databricks support."
  }
}

variable "databricks_sku" {
  description = "Azure Databricks workspace SKU for secondary workspace"
  type        = string
  default     = "premium"
  
  validation {
    condition     = contains(["standard", "premium"], var.databricks_sku)
    error_message = "Databricks SKU must be either 'standard' or 'premium'. Premium recommended for DR features."
  }
}

variable "dr_notification_email" {
  description = "Email address for disaster recovery notifications"
  type        = string
  
  validation {
    condition     = can(regex("^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$", var.dr_notification_email))
    error_message = "Must be a valid email address."
  }
}

variable "protect_existing_workspace" {
  description = "Add deletion protection lock to existing primary workspace"
  type        = bool
  default     = false
}

variable "common_tags" {
  description = "Common tags to apply to all NEW resources (existing resources unchanged)"
  type        = map(string)
  default = {
    Environment = "Production"
    Purpose     = "Databricks-DR"
    ManagedBy   = "Terraform"
  }
}

