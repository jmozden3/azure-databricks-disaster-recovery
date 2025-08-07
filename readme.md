# Azure Databricks Disaster Recovery

A collection of templates and guidance for implementing disaster recovery solutions for Azure Databricks environments. Based on Microsoft's official documentation and industry best practices. 

## Overview

This repository provides infrastructure-as-code and automation scripts to implement disaster recovery for Azure Databricks workspaces. The solution creates a backup workspace in a secondary region, continuously syncs critical data, and enables rapid failover when disasters occur.

Here is an example walkthrough of disaster recovery scenarios and how you might use this repo:
1. **Set up active/passive infrastructure:**  
   Use the Terraform templates to deploy a secondary Databricks workspace and storage account in a different Azure region. A secondary workspace ensures your data and analytics workloads can quickly recover and continue running in a different region if your primary Databricks workspace becomes unavailable.
2. **Automate data synchronization:**  
   Schedule a Databricks notebook to regularly run Delta Deep Clone, copying critical tables (which you define) from your primary workspace to the DR storage. An example Databricks notebook can be found here: notebooks/data-sync/delta-sync-notebook.py. 
    - _NOTE: this file is meant to be copied into a Databricks notebook, not run locally_
    - _REQUIRES: Unity Catalog with Azure Managed Identity authentication (see setup guide)_
3. **Disaster scenario occurs:**  
   If your primary workspace becomes unavailable (e.g., regional outage, data corruption), trigger the Python failover script to switch workloads and connections to the secondary workspace.
4. **Resume operations:**  
   Continue business operations in the passive workspace until the primary is restored.

All of this ensures that, even if disaster strikes, your operations are up and running quickly and seamlessly. 

## What's Included

This repository provides practical implementations of Azure Databricks disaster recovery strategies:

```
azure-databricks-disaster-recovery/
├── readme.md                               # Project documentation
├── requirements.txt                        # Python dependencies
├── docs/
│   └── network-redundancy-guide.md         # Network redundancy concepts
├── terraform/
│   ├── active-passive/                     # Active-Passive DR templates
│   │   ├── main.tf                         # Infrastructure deployment
│   │   ├── variables.tf                    # Configuration variables
│   │   └── terraform.tfvars.example        # Example configuration
├── scripts/
│   └── failover/
│       ├── active-passive-failover.py      # Failover automation
│       └── config-example.json             # Failover configuration
└── notebooks/
    └── data-sync/
        ├── delta-sync-notebook.py          # Data synchronization script - copy into Databricks notebook
        └── README.md                       # Data sync setup guide (Unity Catalog required)
```

## Getting Started

### Prerequisites
- Azure subscription with Databricks workspace permissions
- **Unity Catalog enabled** in your Databricks workspace
- Azure CLI installed and configured (`az login`)
- Terraform >= 1.5.0 installed
- Python 3.8+ (for automation scripts)

## Quick Start Guide

### Prerequisites
- Azure subscription with Databricks enabled
- **Unity Catalog enabled** in primary workspace
- Terraform installed locally
- Primary Databricks workspace already running
- Azure CLI configured with appropriate permissions

### Step 1: Create Backup Infrastructure

1. **Configure Terraform variables:**
```bash
cd terraform/active-passive/
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars.example with your values
```

2. **Deploy infrastructure:**
```bash
terraform init
terraform plan
terraform apply
```

3. **Note the outputs** (backup workspace URL, storage account details)

### Step 2: Set Up Data Synchronization

1. **Set up Unity Catalog authentication:**
   - Find existing Access Connector in Azure Portal
   - Grant Storage Blob Data Contributor permissions
   - Create storage credential and external location in Databricks
   - **See detailed setup guide:** `notebooks/data-sync/README.md`

2. **Import notebook to primary workspace:**
   - Upload `notebooks/data-sync/delta-sync-notebook.py` to your primary Databricks workspace

3. **Configure the notebook:**
   - Update backup storage account name (from Terraform output)
   - List your critical tables to sync
   - **No storage keys required** (Unity Catalog handles authentication)

4. **Schedule the sync job:**
   - Create Databricks job pointing to the notebook
   - Use **Serverless** or **Unity Catalog-enabled cluster**
   - Set schedule: `0 */6 * * *` (every 6 hours)

5. **Test the sync:**
   - Run notebook manually first
   - Verify backup tables are created
   - Expected result: `Notebook exited: SUCCESS`

### Step 3: Configure Failover Script

1. **Set up configuration:**
```bash
cd scripts/failover/
cp config.json.example config.json
# Edit config-example.json with workspace URLs and tokens
```

2. **Test failover**
```bash
python active-passive-failover.py --config config.json --dry-run
```

---


## Disaster Scenarios Addressed

| Scenario | Solution Provided |
|----------|------------------|
| **Regional Azure Outage** | Secondary workspace in different region |
| **Workspace Deletion** | Infrastructure as Code for rapid recreation |
| **Data Corruption** | Delta Lake Deep Clone with time travel |
| **Service-Specific Outages** | Cross-region workspace deployment |
| **Network Failures** | See network redundancy guide |


## Important Disclaimers

**Cost Considerations:**
- Deploying DR infrastructure will incur additional Azure costs
- Review Azure pricing before deployment
- Test in non-production environments first

**Testing Requirements:**
- Always test failover procedures in non-production environments
- Validate data consistency after synchronization
- Regular testing is essential for DR readiness

**Unity Catalog Requirements:**
- Data sync requires Unity Catalog enabled in primary workspace
- Uses Azure Managed Identity for secure, keyless authentication
- Legacy workspace authentication not supported on Serverless compute

**Data Protection:**
- Microsoft recommends Delta Lake Deep Clone over Azure Storage GRS for Databricks data replication
- Store production data in Azure Data Lake Storage Gen2, not DBFS Root
- Implement proper access controls and resource locks

**No Warranties:**
- This code is provided as-is for educational and reference purposes
- Test thoroughly in your specific environment
- Adapt configurations to meet your requirements
- Review all code before production deployment

## Additional Resources

**Microsoft Documentation:**
- [Azure Databricks Disaster Recovery](https://learn.microsoft.com/en-us/azure/databricks/admin/disaster-recovery)
- [Unity Catalog Storage Credentials](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/storage-credentials)
- [Azure Well-Architected Framework - Reliability](https://docs.microsoft.com/en-us/azure/architecture/framework/resiliency/)
- [Databricks Terraform Provider](https://registry.terraform.io/providers/databricks/databricks/latest/docs)

**Cost Planning:**
- [Azure Pricing Calculator](https://azure.microsoft.com/en-us/pricing/calculator/)
- [Databricks Pricing](https://azure.microsoft.com/en-us/pricing/details/databricks/)

## Contributing

Contributions are welcome! Please:
1. Fork the repository
2. Create a feature branch
3. Test your changes
4. Submit a pull request

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Disclaimer

This repository provides sample templates and guidance for educational purposes. I make no warranties about the completeness, reliability, or suitability of this code for any particular purpose. Users are responsible for testing and validating all code in their specific environments before production use.

---

**Repository Purpose:** Educational and reference implementation of Azure Databricks disaster recovery concepts based on Microsoft's official guidance.