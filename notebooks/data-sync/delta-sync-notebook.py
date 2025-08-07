## COPY THIS NOTEBOOK TO YOUR PRIMARY WORKSPACE

# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake Data Sync for Disaster Recovery
# MAGIC 
# MAGIC This notebook syncs critical tables from the primary workspace to backup storage for disaster recovery.
# MAGIC 
# MAGIC **Setup Requirements:**
# MAGIC 1. Run this notebook in your PRIMARY workspace
# MAGIC 2. Unity Catalog storage credentials must be configured (azure_storage_credential)
# MAGIC 3. Schedule this notebook to run every 4-6 hours or at a time of your choosing
# MAGIC 
# MAGIC **Configuration:** Update the variables in Cmd 3 with your actual values

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# DR Configuration - UPDATE THESE VALUES
BACKUP_STORAGE_ACCOUNT = "drtestsecsa"  # Your backup storage account name
BACKUP_CONTAINER = "databricks-dr"            # Your backup container name

# Tables to sync - add your critical tables here
CRITICAL_TABLES = [
    "sales_data",
    "customer_data", 
    "inventory_data",
    "financial_transactions"
]

# Notification settings (optional)
NOTIFICATION_EMAIL = "t-joemozden@microsoft.com"
TEAMS_WEBHOOK_URL = None  # Optional: add your Teams webhook URL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Storage Access

# COMMAND ----------

# Unity Catalog handles authentication automatically - no manual configuration needed!
print("✅ Using Unity Catalog for storage access - no manual configuration needed!")

# Test the connection
try:
    test_path = f"abfss://{BACKUP_CONTAINER}@{BACKUP_STORAGE_ACCOUNT}.dfs.core.windows.net/"
    files = dbutils.fs.ls(test_path)
    print(f"✅ Successfully connected to storage container: {len(files)} items found")
except Exception as e:
    print(f"❌ Connection test failed: {e}")
    print("Please verify Unity Catalog storage credentials are configured")
    print(f"Attempting to connect to: {test_path}")
    raise Exception("Storage connection failed - cannot proceed with sync")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Utility Functions

# COMMAND ----------

import datetime
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

def log_message(message, level="INFO"):
    """Log message with timestamp"""
    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {level}: {message}")

def get_table_row_count(table_name):
    """Get row count for a table"""
    try:
        return spark.table(table_name).count()
    except Exception as e:
        log_message(f"Could not get row count for {table_name}: {e}", "WARNING")
        return 0

def send_notification(message, is_error=False):
    """Send notification via email or Teams"""
    level = "ERROR" if is_error else "INFO"
    log_message(f"NOTIFICATION ({level}): {message}")
    
    # Add your notification logic here (email, Teams, etc.)
    # For now, just log the message

def get_backup_location(table_name):
    """Generate backup location path for a table"""
    return f"abfss://{BACKUP_CONTAINER}@{BACKUP_STORAGE_ACCOUNT}.dfs.core.windows.net/tables/{table_name}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Sync Function

# COMMAND ----------

def sync_table_to_backup(table_name):
    """
    Sync a single table to backup storage using Delta CLONE
    Returns: (success: bool, row_count: int, error_message: str)
    """
    try:
        log_message(f"Starting sync for table: {table_name}")
        
        # Check if source table exists
        try:
            source_count = get_table_row_count(table_name)
            log_message(f"Source table {table_name} has {source_count:,} rows")
        except Exception as e:
            error_msg = f"Source table {table_name} not found or not accessible: {e}"
            log_message(error_msg, "ERROR")
            return False, 0, error_msg
        
        # Generate backup location
        backup_location = get_backup_location(table_name)
        backup_table_name = f"{table_name}_backup"
        
        # Clean up existing backup table and location
        try:
            spark.sql(f"DROP TABLE IF EXISTS {backup_table_name}")
            log_message(f"Dropped existing backup table: {backup_table_name}")
        except Exception as e:
            log_message(f"Note: Could not drop existing backup table (may not exist): {e}", "WARNING")
        
        # Clean up the backup location if it exists
        try:
            dbutils.fs.rm(backup_location, True)  # True = recursive delete
            log_message(f"Cleaned up backup location: {backup_location}")
        except Exception as e:
            log_message(f"Note: Could not clean backup location (may not exist): {e}", "WARNING")
        
        # Create deep clone to backup location
        clone_sql = f"""
        CREATE TABLE {backup_table_name}
        DEEP CLONE {table_name}
        LOCATION '{backup_location}'
        """
        
        log_message(f"Creating deep clone: {table_name} -> {backup_table_name}")
        log_message(f"Backup location: {backup_location}")
        
        spark.sql(clone_sql)
        
        # Verify backup was created successfully
        try:
            backup_count = get_table_row_count(backup_table_name)
            log_message(f"Backup table {backup_table_name} has {backup_count:,} rows")
        except Exception as verify_error:
            log_message(f"Error verifying backup table {backup_table_name}: {verify_error}", "ERROR")
            raise verify_error
        
        # Validate row count matches (within tolerance)
        if source_count > 0:
            import builtins
            row_diff_pct = builtins.abs(source_count - backup_count) / source_count * 100
            if row_diff_pct > 5:  # More than 5% difference
                warning_msg = f"Row count mismatch: source={source_count:,}, backup={backup_count:,} ({row_diff_pct:.1f}% difference)"
                log_message(warning_msg, "WARNING")
                send_notification(f"Data sync warning for {table_name}: {warning_msg}", is_error=True)
            else:
                log_message(f"✅ Row count validation passed for {table_name}")
        
        log_message(f"✅ Successfully synced {table_name} to backup storage")
        return True, backup_count, None
        
    except Exception as e:
        import traceback
        error_msg = f"Failed to sync {table_name}: {str(e)}"
        full_traceback = traceback.format_exc()
        log_message(error_msg, "ERROR")
        log_message(f"Full error traceback for {table_name}:", "ERROR")
        log_message(full_traceback, "ERROR")
        return False, 0, error_msg

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Data Sync

# COMMAND ----------

def run_data_sync():
    """Execute the complete data sync process"""
    log_message("🚀 Starting Delta Lake Data Sync for Disaster Recovery")
    
    sync_results = []
    total_tables = len(CRITICAL_TABLES)
    successful_syncs = 0
    
    # Sync each critical table
    for i, table_name in enumerate(CRITICAL_TABLES, 1):
        log_message(f"📊 Processing table {i}/{total_tables}: {table_name}")
        
        success, row_count, error = sync_table_to_backup(table_name)
        
        sync_results.append({
            "table": table_name,
            "success": success,
            "row_count": row_count,
            "error": error,
            "timestamp": datetime.datetime.now().isoformat()
        })
        
        if success:
            successful_syncs += 1
            log_message(f"✅ {table_name}: {row_count:,} rows synced")
        else:
            log_message(f"❌ {table_name}: FAILED - {error}")
    
    # Generate summary
    success_rate = (successful_syncs / total_tables) * 100
    log_message(f"📈 Sync Summary: {successful_syncs}/{total_tables} tables successful ({success_rate:.1f}%)")
    
    # Send notification based on results
    if successful_syncs == total_tables:
        message = f"✅ Data sync completed successfully: {successful_syncs}/{total_tables} tables synced"
        send_notification(message)
        log_message("🎉 All tables synced successfully!")
    else:
        failed_tables = [r["table"] for r in sync_results if not r["success"]]
        message = f"⚠️ Data sync completed with errors: {successful_syncs}/{total_tables} tables synced. Failed: {', '.join(failed_tables)}"
        send_notification(message, is_error=True)
        log_message(f"⚠️ Sync completed with {total_tables - successful_syncs} failures")
    
    # Return results for downstream processing
    return sync_results

# Execute the sync
sync_results = run_data_sync()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sync Results and Monitoring

# COMMAND ----------

# Display detailed results
log_message("📋 Detailed Sync Results:")
print("\n" + "="*80)
print(f"{'Table Name':<25} {'Status':<10} {'Row Count':<15} {'Error':<30}")
print("="*80)

for result in sync_results:
    status = "✅ SUCCESS" if result["success"] else "❌ FAILED"
    row_count = f"{result['row_count']:,}" if result["success"] else "N/A"
    error = result["error"][:27] + "..." if result["error"] and len(result["error"]) > 30 else (result["error"] or "")
    
    print(f"{result['table']:<25} {status:<10} {row_count:<15} {error:<30}")

print("="*80)

# Store results in a monitoring table (optional)
try:
    from pyspark.sql.types import StructType, StructField, StringType, BooleanType, LongType
    
    # Define explicit schema for monitoring table using LongType for row_count
    monitoring_schema = StructType([
        StructField("table", StringType(), True),
        StructField("success", BooleanType(), True),
        StructField("row_count", LongType(), True),  # Changed to LongType
        StructField("error", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])
    
    results_df = spark.createDataFrame(sync_results, monitoring_schema)
    
    # Use overwrite mode to avoid schema conflicts
    results_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dr_sync_monitoring")
    log_message("✅ Sync results saved to monitoring table")
except Exception as e:
    log_message(f"Could not save to monitoring table: {e}", "WARNING")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup and Final Status

# COMMAND ----------

log_message("🧹 Performing cleanup...")

# Clean up any temporary resources if needed
# (Currently no cleanup needed for this approach)

# Ensure to use the built-in sum function
import builtins

# Final status
successful_count = builtins.sum(1 for r in sync_results if r["success"])
total_count = len(sync_results)

if successful_count == total_count:
    log_message("🎉 Data sync completed successfully! All critical tables are backed up.")
    dbutils.notebook.exit("SUCCESS")
else:
    error_msg = f"Data sync completed with errors: {successful_count}/{total_count} tables synced"
    log_message(error_msg, "ERROR")
    dbutils.notebook.exit(error_msg)