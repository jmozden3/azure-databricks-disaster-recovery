# Delta Lake Data Sync Notebook Setup

This guide walks you through setting up automated data synchronization for your Databricks disaster recovery solution using Unity Catalog and Azure Managed Identity.

## Overview

The data sync notebook runs **inside your primary Databricks workspace** and uses Delta Lake's native CLONE functionality to copy critical tables to backup storage.

## Prerequisites

Before setting up the notebook, ensure you have:

1. **Primary Databricks workspace** with Unity Catalog enabled
2. **Backup storage account** (created by the Terraform active-passive setup)
3. **Admin access** to Azure Portal and Databricks workspace
4. **List of critical tables** that need to be backed up

## Step 1: Set Up Authentication (Unity Catalog)

### 1.1 Find Your Access Connector

1. **Go to Azure Portal** → Search for **"access connector"**
2. **Look for existing Access Connectors** in your subscription
3. **Find one named** `unity-catalog-access-connector` or similar
4. **Click on it** and copy the **Resource ID** from the Overview page
5. **Resource ID format**: `/subscriptions/{subscription-id}/resourceGroups/{resource-group}/providers/Microsoft.Databricks/accessConnectors/{connector-name}`

### 1.2 Grant Storage Permissions to Access Connector

1. **Go to your backup storage account** (from Terraform output)
2. **Access Control (IAM)** → **Add role assignment**
3. **Role**: Select **"Storage Blob Data Contributor"**
4. **Click Next**
5. **Assign access to**: "Managed Identity"
6. **Managed Identity**: Select "Access Connector" 
7. **Select**: Your `unity-catalog-access-connector`
8. **Review + assign**

### 1.3 Create Storage Credential in Databricks

1. **In your Databricks workspace**, go to **Catalog** → **External Data** → **Credentials**
2. **Create credential** → **Storage credential**
3. **Credential Type**: "Azure Managed Identity" ✅
4. **Fill in the form**:
   - **Credential name**: `azure_storage_credential`
   - **Access connector ID**: Paste the Resource ID from Step 1.1
   - **User assigned managed identity ID**: Leave blank
   - **Comment**: `Storage credential for DR backup`
5. **Click Create**

### 1.4 Create External Location

1. **Still in External Data**, go to **External Locations** tab
2. **Create location**
3. **Fill in the form**:
   - **Location name**: `databricks_dr_backup`
   - **URL**: `abfss://databricks-dr@[YOUR-BACKUP-STORAGE-ACCOUNT].dfs.core.windows.net/`
   - **Storage credential**: Select `azure_storage_credential`
   - **Check**: Read files, Write files, List files
   - **Comment**: `External location for DR backup storage`
4. **Click Create**

> **Note**: Replace `[YOUR-BACKUP-STORAGE-ACCOUNT]` with your actual backup storage account name from Terraform output.

## Step 2: Set Up the Notebook

### 2.1 Import Notebook to Databricks

1. **Open your PRIMARY Databricks workspace**
2. **Workspace** → **Users** → **[Your Username]**
3. **Right-click** → **Import**
4. **Import the notebook file** or copy the notebook code
5. **Rename** to something like `DR-Data-Sync`

### 2.2 Configure the Notebook

Update the configuration in the notebook:

```python
# DR Configuration - UPDATE THESE VALUES
BACKUP_STORAGE_ACCOUNT = "your-backup-storage-account-name"  # From Terraform output
BACKUP_CONTAINER = "databricks-dr"                          # Default container name  

# Tables to sync - add your critical tables here
CRITICAL_TABLES = [
    "sales_data",
    "customer_data", 
    "inventory_data",
    "financial_transactions"
    # Add your actual table names here
]

# Notification settings (optional)
NOTIFICATION_EMAIL = "data-team@yourcompany.com"
TEAMS_WEBHOOK_URL = None  # Optional: add your Teams webhook URL
```

### 2.3 Find Your Configuration Values

#### **Backup Storage Account Name**
- **From Terraform**: Look for `secondary_storage_account_name` in outputs
- **From Azure Portal**: Storage account in your backup resource group

#### **Critical Tables List**
List the tables that contain your most important business data:
- Customer data tables
- Financial transaction tables
- Sales/revenue data tables
- Inventory/product catalogs
- User accounts and preferences

> **Important**: Table names must be exact matches including schema/catalog prefixes if applicable.

## Step 3: Test the Setup

### 3.1 Test Authentication

Run the first few cells of the notebook to verify:
```
✅ Using Unity Catalog for storage access - no manual configuration needed!
✅ Successfully connected to storage container: 0 items found
```

If you see ✅ success messages, your authentication is working correctly.

### 3.2 Manual Test Run

1. **Attach notebook** to a **Serverless** or **Unity Catalog-enabled cluster**
2. **Run all cells** to execute a full sync
3. **Expected output**:
   ```
   ✅ sales_data: 10,000 rows synced
   ✅ customer_data: 1,000 rows synced
   📈 Sync Summary: 4/4 tables successful (100.0%)
   🎉 All tables synced successfully!
   
   Notebook exited: SUCCESS
   ```

### 3.3 Verify Backup Creation

After running, verify the backup:

```sql
-- Check if backup tables were created
SHOW TABLES LIKE '*_backup';

-- Verify row counts match
SELECT COUNT(*) FROM sales_data;        -- Source table
SELECT COUNT(*) FROM sales_data_backup; -- Backup table

-- Check monitoring table
SELECT * FROM dr_sync_monitoring ORDER BY timestamp DESC;
```

## Step 4: Schedule Automated Runs

### 4.1 Create Databricks Job

1. **Workflows** → **Create Job**
2. **Job configuration**:
   - **Job name**: `DR-Data-Sync-Job`
   - **Task type**: Notebook
   - **Notebook path**: Path to your DR-Data-Sync notebook
   - **Compute**: Use **Serverless** or **Unity Catalog-enabled cluster**

### 4.2 Set Schedule

**Recommended**: Every 4-6 hours, but is dependent on business needs
```
0 */6 * * *          # Every 6 hours
0 2,8,14,20 * * *    # At 2am, 8am, 2pm, 8pm daily
```

### 4.3 Configure Notifications

1. **Job settings** → **Notifications**
2. **On failure**: Add your team email
3. **On success**: Optional for monitoring

## Step 5: Monitor and Maintain

### 5.1 Check Job Status

Monitor via:
- **Workflows** → **Job Runs** (check for failures)
- **Monitoring table**: `SELECT * FROM dr_sync_monitoring`
- **Azure Storage**: Verify files are being created

### 5.2 Troubleshooting

#### **Authentication Errors**
```
❌ Connection test failed: [CONFIG_NOT_AVAILABLE]
```
**Solution**: Verify Unity Catalog setup (Steps 1.5-1.6)

#### **Table Not Found**
```
❌ Source table sales_data not found
```
**Solution**: Check table names in `CRITICAL_TABLES`, verify schema/catalog prefixes

#### **Permission Denied**
```
❌ Access denied to storage location
```
**Solution**: Verify Service Principal has "Storage Blob Data Contributor" role

### 5.3 Regular Maintenance

**Weekly**: Check job run history, verify backup data
**Monthly**: Review table list, test disaster recovery procedures
**Quarterly**: Rotate Service Principal secrets (security best practice)

## Security Best Practices

1. **Access Connector Security**:
   - Access Connectors use managed identities (no secrets to manage)
   - Automatically rotated credentials
   - Enhanced security with Azure AD integration

2. **Access Control**:
   - Limit notebook access to data engineering team
   - Use principle of least privilege for managed identity permissions

3. **Network Security**:
   - Consider private endpoints for storage account access
   - Use VNet integration where applicable

## Troubleshooting Common Issues

### Unity Catalog Not Available
**Error**: `CREATE STORAGE CREDENTIAL command not recognized`
**Solution**: Ensure you're using a SQL Warehouse or Unity Catalog-enabled cluster

### Storage Account Access
**Error**: `Cannot create table. Location is not empty`
**Solution**: The notebook handles cleanup automatically - this usually resolves on the next run

### Access Connector Issues
**Error**: `Access connector not found`
**Solution**: Search for "access connector" in Azure Portal, ensure it exists in your subscription

### Managed Identity Permissions
**Error**: `Access denied to storage location`
**Solution**: Verify Access Connector's managed identity has "Storage Blob Data Contributor" role

## Next Steps

Once data sync is working:

1. **Test disaster recovery**: Verify you can query backup tables from secondary workspace
2. **Document procedures**: Create runbooks for disaster scenarios  
3. **Set up monitoring**: Create dashboards for sync success/failure rates
4. **Schedule DR drills**: Regular testing of the complete failover process

## Cost Optimization Tips

- **Use Serverless compute** for sync jobs (most cost-effective)
- **Schedule during off-peak hours** to reduce compute costs
- **Monitor backup storage growth** and implement retention policies
- **Right-size job clusters** if using dedicated clusters

---

## Alternative Setup: Service Principal (Legacy)

If Azure Managed Identity is not available, you can use Service Principal authentication:

1. **Create Service Principal** in Azure Active Directory
2. **Generate client secret** and note Application ID, Tenant ID
3. **Grant storage permissions** to the Service Principal
4. **Create storage credential** using "Azure Service Principal" option
5. **Enter credentials**: Application ID, Tenant ID, and Client Secret

However, Azure Managed Identity is the recommended approach for enhanced security and simplified management.