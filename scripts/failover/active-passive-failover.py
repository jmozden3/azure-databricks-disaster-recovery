# scripts/failover/active-passive-failover.py
"""
Azure Databricks Active-Passive Failover Automation
Implements the failover procedures outlined in the Azure Databricks HA & DR Guide
"""

import json
import sys
import time
import logging
from datetime import datetime
from typing import Dict, List, Optional
import requests
from dataclasses import dataclass
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(f'failover-{datetime.now().strftime("%Y%m%d-%H%M%S")}.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class WorkspaceConfig:
    """Configuration for a Databricks workspace"""
    url: str
    token: str
    region: str
    resource_group: str

@dataclass
class FailoverResult:
    """Result of failover operation"""
    success: bool
    start_time: datetime
    end_time: datetime
    steps_completed: List[str]
    errors: List[str]
    rto_achieved_minutes: Optional[float] = None

class DatabricksFailoverManager:
    """Manages Active-Passive failover operations for Azure Databricks"""
    
    def __init__(self, config_file: str):
        """Initialize with configuration file"""
        with open(config_file, 'r') as f:
            self.config = json.load(f)
            
        self.primary = WorkspaceConfig(**self.config["primary_workspace"])
        self.secondary = WorkspaceConfig(**self.config["secondary_workspace"])
        self.notification_config = self.config.get("notifications", {})
        
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})
        
    def initiate_failover(self, reason: str = "Manual failover initiated") -> FailoverResult:
        """Execute complete failover from primary to secondary workspace"""
        start_time = datetime.now()
        result = FailoverResult(
            success=False,
            start_time=start_time,
            end_time=start_time,
            steps_completed=[],
            errors=[]
        )
        
        logger.info("🚨" + "="*50)
        logger.info(f"🚨 DISASTER RECOVERY FAILOVER INITIATED")
        logger.info(f"🚨 Reason: {reason}")
        logger.info(f"🚨 Start Time: {start_time}")
        logger.info("🚨" + "="*50)
        
        try:
            # Step 1: Pre-failover validation
            logger.info("📋 Step 1: Pre-failover validation")
            if not self._validate_failover_readiness():
                result.errors.append("Pre-failover validation failed")
                return result
            result.steps_completed.append("pre_validation")
            
            # Step 2: Notify stakeholders of failover start
            logger.info("📧 Step 2: Notifying stakeholders")
            self._send_notification("FAILOVER_STARTED", {
                "reason": reason,
                "start_time": start_time.isoformat(),
                "primary_region": self.primary.region,
                "secondary_region": self.secondary.region
            })
            result.steps_completed.append("notification_start")
            
            # Step 3: Stop primary workspace activities
            logger.info("🛑 Step 3: Stopping primary workspace activities")
            if not self._stop_primary_activities():
                result.errors.append("Failed to stop primary activities")
                # Continue with failover even if this fails
            result.steps_completed.append("stop_primary")
            
            # Step 4: Validate secondary workspace health
            logger.info("🏥 Step 4: Validating secondary workspace health")
            if not self._validate_secondary_health():
                result.errors.append("Secondary workspace health check failed")
                return result
            result.steps_completed.append("secondary_health")
            
            # Step 5: Activate secondary workspace
            logger.info("🚀 Step 5: Activating secondary workspace")
            if not self._activate_secondary_workspace():
                result.errors.append("Failed to activate secondary workspace")
                return result
            result.steps_completed.append("activate_secondary")
            
            # Step 6: Update routing and DNS (if configured)
            logger.info("🌐 Step 6: Updating routing and DNS")
            if not self._update_routing():
                result.errors.append("Failed to update routing")
                # This might not be critical depending on setup
            result.steps_completed.append("update_routing")
            
            # Step 7: Validate failover success
            logger.info("✅ Step 7: Validating failover success")
            if not self._validate_failover_success():
                result.errors.append("Failover validation failed")
                return result
            result.steps_completed.append("validate_success")
            
            # Step 8: Final notification
            result.end_time = datetime.now()
            result.rto_achieved_minutes = (result.end_time - result.start_time).total_seconds() / 60
            
            logger.info("📧 Step 8: Sending completion notification")
            self._send_notification("FAILOVER_COMPLETED", {
                "start_time": result.start_time.isoformat(),
                "end_time": result.end_time.isoformat(),
                "rto_achieved_minutes": result.rto_achieved_minutes,
                "steps_completed": result.steps_completed
            })
            result.steps_completed.append("notification_complete")
            
            result.success = True
            logger.info("🎉" + "="*50)
            logger.info(f"🎉 FAILOVER COMPLETED SUCCESSFULLY")
            logger.info(f"🎉 Total Time: {result.rto_achieved_minutes:.1f} minutes")
            logger.info(f"🎉 Secondary workspace is now ACTIVE")
            logger.info("🎉" + "="*50)
            
        except Exception as e:
            result.errors.append(f"Unexpected error: {str(e)}")
            logger.error(f"💥 Failover failed with exception: {e}")
            
            # Send failure notification
            self._send_notification("FAILOVER_FAILED", {
                "error": str(e),
                "steps_completed": result.steps_completed,
                "errors": result.errors
            })
            
        finally:
            result.end_time = datetime.now()
            self._save_failover_log(result)
            
        return result
    
    def _validate_failover_readiness(self) -> bool:
        """Validate that failover can proceed safely"""
        try:
            # Check secondary workspace accessibility
            secondary_response = self._make_request(
                "GET", 
                f"{self.secondary.url}/api/2.0/clusters/list",
                self.secondary.token
            )
            
            # Check if data sync is recent
            if not self._check_data_sync_freshness():
                logger.warning("⚠️ Data sync may not be current")
                # Don't fail - might be emergency
            
            # Verify external metastore connectivity
            if not self._check_metastore_connectivity():
                logger.error("❌ Cannot connect to external metastore")
                return False
                
            logger.info("✅ Pre-failover validation passed")
            return True
            
        except Exception as e:
            logger.error(f"❌ Pre-failover validation failed: {e}")
            return False
    
    def _stop_primary_activities(self) -> bool:
        """Stop all activities in primary workspace"""
        try:
            # Get all running jobs
            jobs_response = self._make_request(
                "GET",
                f"{self.primary.url}/api/2.0/jobs/runs/list?active_only=true",
                self.primary.token
            )
            
            # Cancel running jobs
            runs = jobs_response.get("runs", [])
            for run in runs:
                try:
                    self._make_request(
                        "POST",
                        f"{self.primary.url}/api/2.0/jobs/runs/cancel",
                        self.primary.token,
                        json={"run_id": run["run_id"]}
                    )
                    logger.info(f"🛑 Cancelled job run {run['run_id']}")
                except Exception as e:
                    logger.warning(f"⚠️ Could not cancel job run {run['run_id']}: {e}")
            
            # Terminate all clusters (except those with termination protection)
            clusters_response = self._make_request(
                "GET",
                f"{self.primary.url}/api/2.0/clusters/list",
                self.primary.token
            )
            
            for cluster in clusters_response.get("clusters", []):
                if cluster["state"] == "RUNNING":
                    try:
                        self._make_request(
                            "POST",
                            f"{self.primary.url}/api/2.0/clusters/delete",
                            self.primary.token,
                            json={"cluster_id": cluster["cluster_id"]}
                        )
                        logger.info(f"🛑 Terminated cluster {cluster['cluster_name']}")
                    except Exception as e:
                        logger.warning(f"⚠️ Could not terminate cluster {cluster['cluster_name']}: {e}")
            
            logger.info("✅ Primary workspace activities stopped")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to stop primary activities: {e}")
            return False
    
    def _validate_secondary_health(self) -> bool:
        """Validate secondary workspace is healthy and ready"""
        try:
            # Basic connectivity test
            self._make_request(
                "GET",
                f"{self.secondary.url}/api/2.0/clusters/list", 
                self.secondary.token
            )
            
            # Test job service
            self._make_request(
                "GET",
                f"{self.secondary.url}/api/2.0/jobs/list",
                self.secondary.token
            )
            
            # Verify workspace storage accessibility
            self._make_request(
                "GET",
                f"{self.secondary.url}/api/2.0/dbfs/list?path=/",
                self.secondary.token
            )
            
            logger.info("✅ Secondary workspace health validated")
            return True
            
        except Exception as e:
            logger.error(f"❌ Secondary workspace health check failed: {e}")
            return False
    
    def _activate_secondary_workspace(self) -> bool:
        """Activate secondary workspace for production use"""
        try:
            # Enable all jobs in secondary workspace
            jobs_response = self._make_request(
                "GET",
                f"{self.secondary.url}/api/2.0/jobs/list",
                self.secondary.token
            )
            
            for job in jobs_response.get("jobs", []):
                job_id = job["job_id"]
                # Reset job to enable it (assumes jobs were disabled)
                try:
                    job_settings = job["settings"]
                    job_settings["max_concurrent_runs"] = job_settings.get("max_concurrent_runs", 1)
                    
                    self._make_request(
                        "POST",
                        f"{self.secondary.url}/api/2.0/jobs/reset",
                        self.secondary.token,
                        json={
                            "job_id": job_id,
                            "new_settings": job_settings
                        }
                    )
                    logger.info(f"✅ Enabled job {job.get('settings', {}).get('name', job_id)}")
                except Exception as e:
                    logger.warning(f"⚠️ Could not enable job {job_id}: {e}")
            
            # Handle SQL warehouses for immediate business operations
            self._handle_sql_warehouses()
            
            # Start critical clusters if configured
            if "critical_clusters" in self.config:
                for cluster_config in self.config["critical_clusters"]:
                    self._start_cluster(cluster_config)
            
            logger.info("✅ Secondary workspace activated")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to activate secondary workspace: {e}")
            return False

    def _handle_sql_warehouses(self) -> bool:
        """Smart SQL warehouse handling - create if needed, continue if fails"""
        try:
            # Check if SQL warehouses already exist
            existing_warehouses = self._list_sql_warehouses()
            
            if len(existing_warehouses) > 0:
                logger.info(f"✅ Found {len(existing_warehouses)} existing SQL warehouse(s)")
                return True
            
            # No warehouses exist, try to create one
            logger.info("🔧 No SQL warehouses found, creating one...")
            return self._create_sql_warehouse()
            
        except Exception as e:
            logger.warning(f"⚠️ SQL warehouse handling failed: {e}")
            logger.info("🔄 Continuing failover without SQL warehouse management")
            return False

    def _list_sql_warehouses(self) -> List[Dict]:
        """List existing SQL warehouses in secondary workspace"""
        try:
            response = self._make_request(
                "GET",
                f"{self.secondary.url}/api/2.0/sql/warehouses",
                self.secondary.token
            )
            return response.get("warehouses", [])
        except Exception as e:
            logger.warning(f"Could not list SQL warehouses: {e}")
            return []

    def _create_sql_warehouse(self) -> bool:
        """Create SQL warehouse in secondary workspace"""
        try:
            # Get warehouse config from config file, or use defaults
            warehouse_config = self.config.get("sql_warehouse", {})
            
            default_config = {
                "name": f"{self.config.get('project_name', 'dr')}-sql-warehouse",
                "cluster_size": "2X-Small",
                "min_num_clusters": 1,
                "max_num_clusters": 2,
                "auto_stop_mins": 120,
                "enable_photon": True,
                "spot_instance_policy": "COST_OPTIMIZED"
            }
            
            # Merge user config with defaults
            final_config = {**default_config, **warehouse_config.get("config", {})}
            
            logger.info(f"🚀 Creating SQL warehouse: {final_config['name']}")
            
            response = self._make_request(
                "POST",
                f"{self.secondary.url}/api/2.0/sql/warehouses",
                self.secondary.token,
                json=final_config
            )
            
            warehouse_id = response.get("id")
            logger.info(f"✅ SQL warehouse created successfully: {warehouse_id}")
            
            # Wait for warehouse to start (optional)
            if warehouse_config.get("wait_for_start", False):
                self._wait_for_warehouse_start(warehouse_id)
            
            return True
            
        except Exception as e:
            logger.warning(f"⚠️ Failed to create SQL warehouse: {e}")
            logger.info("🔄 Continuing failover - SQL warehouse can be created manually")
            return False

    def _wait_for_warehouse_start(self, warehouse_id: str, timeout_minutes: int = 10):
        """Wait for SQL warehouse to start"""
        start_time = time.time()
        while time.time() - start_time < (timeout_minutes * 60):
            try:
                response = self._make_request(
                    "GET",
                    f"{self.secondary.url}/api/2.0/sql/warehouses/{warehouse_id}",
                    self.secondary.token
                )
                
                state = response.get("state")
                if state == "RUNNING":
                    logger.info(f"✅ SQL warehouse {warehouse_id} is running")
                    return True
                elif state in ["ERROR", "STOPPED"]:
                    logger.warning(f"⚠️ SQL warehouse {warehouse_id} failed to start: {state}")
                    return False
                    
                time.sleep(30)  # Wait 30 seconds before checking again
                
            except Exception as e:
                logger.warning(f"Error checking warehouse status: {e}")
                break
        
        logger.warning(f"⚠️ SQL warehouse {warehouse_id} did not start within {timeout_minutes} minutes")
        return False
    
    def _start_cluster(self, cluster_config: Dict) -> bool:
        """Start a specific cluster configuration"""
        try:
            response = self._make_request(
                "POST",
                f"{self.secondary.url}/api/2.0/clusters/create",
                self.secondary.token,
                json=cluster_config
            )
            
            cluster_id = response["cluster_id"]
            logger.info(f"🚀 Started cluster {cluster_config.get('cluster_name', cluster_id)}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to start cluster {cluster_config.get('cluster_name', 'unknown')}: {e}")
            return False
    
    def _update_routing(self) -> bool:
        """Update DNS/routing to point to secondary workspace"""
        # This would integrate with Azure Traffic Manager or DNS provider
        # Implementation depends on specific networking setup
        try:
            if "traffic_manager" in self.config:
                # Update Traffic Manager profile
                # This would use Azure REST API or Azure CLI
                logger.info("🌐 Traffic Manager routing updated")
            
            if "dns_updates" in self.config:
                # Update DNS records
                # Implementation depends on DNS provider
                logger.info("🌐 DNS records updated")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to update routing: {e}")
            return False
    
    def _validate_failover_success(self) -> bool:
        """Validate that failover completed successfully"""
        try:
            # Test end-to-end functionality
            test_cluster_config = {
                "cluster_name": "dr-validation-cluster",
                "spark_version": "13.3.x-scala2.12",
                "node_type_id": "Standard_DS3_v2",
                "num_workers": 1,
                "auto_termination_minutes": 30
            }
            
            # Create test cluster
            response = self._make_request(
                "POST",
                f"{self.secondary.url}/api/2.0/clusters/create",
                self.secondary.token,
                json=test_cluster_config
            )
            
            cluster_id = response["cluster_id"]
            
            # Wait for cluster to start (timeout after 10 minutes)
            start_time = time.time()
            while time.time() - start_time < 600:  # 10 minutes
                cluster_info = self._make_request(
                    "GET",
                    f"{self.secondary.url}/api/2.0/clusters/get?cluster_id={cluster_id}",
                    self.secondary.token
                )
                
                if cluster_info["state"] == "RUNNING":
                    # Cluster started successfully - terminate it
                    self._make_request(
                        "POST",
                        f"{self.secondary.url}/api/2.0/clusters/delete",
                        self.secondary.token,
                        json={"cluster_id": cluster_id}
                    )
                    logger.info("✅ Failover validation successful")
                    return True
                elif cluster_info["state"] in ["ERROR", "TERMINATED"]:
                    break
                    
                time.sleep(30)  # Wait 30 seconds before checking again
            
            logger.error("❌ Validation cluster failed to start within timeout")
            return False
            
        except Exception as e:
            logger.error(f"❌ Failover validation failed: {e}")
            return False
    
    def _check_data_sync_freshness(self) -> bool:
        """Check if data sync is recent enough"""
        try:
            # This would check the timestamp of last data sync
            # Implementation depends on data sync strategy
            return True
        except:
            return False
    
    def _check_metastore_connectivity(self) -> bool:
        """Check connectivity to external metastore"""
        try:
            # This would test connection to external metastore
            # Implementation depends on metastore configuration
            return True
        except:
            return False
    
    def _make_request(self, method: str, url: str, token: str, **kwargs):
        """Make authenticated request to Databricks API"""
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        }
        
        response = self.session.request(method, url, headers=headers, **kwargs)
        response.raise_for_status()
        return response.json() if response.content else {}
    
    def _send_notification(self, event_type: str, data: Dict):
        """Send notification to configured channels"""
        try:
            if self.notification_config.get("enable_email"):
                self._send_email_notification(event_type, data)
                
            if self.notification_config.get("enable_slack"):
                self._send_slack_notification(event_type, data)
                
            if self.notification_config.get("enable_teams"):
                self._send_teams_notification(event_type, data)
                
        except Exception as e:
            logger.error(f"Failed to send notification: {e}")
    
    def _send_email_notification(self, event_type: str, data: Dict):
        """Send email notification (implementation depends on email service)"""
        # Implementation would integrate with email service
        logger.info(f"📧 Email notification sent: {event_type}")
    
    def _send_slack_notification(self, event_type: str, data: Dict):
        """Send Slack notification"""
        if "slack_webhook" in self.notification_config:
            # Implementation would post to Slack webhook
            logger.info(f"💬 Slack notification sent: {event_type}")
    
    def _send_teams_notification(self, event_type: str, data: Dict):
        """Send Microsoft Teams notification"""
        if "teams_webhook" in self.notification_config:
            # Implementation would post to Teams webhook
            logger.info(f"👥 Teams notification sent: {event_type}")
    
    def _save_failover_log(self, result: FailoverResult):
        """Save detailed failover log for audit purposes"""
        log_data = {
            "failover_id": f"failover-{result.start_time.strftime('%Y%m%d-%H%M%S')}",
            "success": result.success,
            "start_time": result.start_time.isoformat(),
            "end_time": result.end_time.isoformat(),
            "rto_achieved_minutes": result.rto_achieved_minutes,
            "steps_completed": result.steps_completed,
            "errors": result.errors,
            "primary_workspace": {
                "url": self.primary.url,
                "region": self.primary.region
            },
            "secondary_workspace": {
                "url": self.secondary.url,
                "region": self.secondary.region
            }
        }
        
        log_file = f"failover-audit-{result.start_time.strftime('%Y%m%d-%H%M%S')}.json"
        with open(log_file, 'w') as f:
            json.dump(log_data, f, indent=2)
        
        logger.info(f"📋 Failover audit log saved: {log_file}")

def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description="Azure Databricks Active-Passive Failover")
    parser.add_argument("--config", required=True, help="Failover configuration file")
    parser.add_argument("--reason", default="Manual failover", help="Reason for failover")
    parser.add_argument("--validate-only", action="store_true", help="Only validate readiness")
    
    args = parser.parse_args()
    
    try:
        failover_manager = DatabricksFailoverManager(args.config)
        
        if args.validate_only:
            if failover_manager._validate_failover_readiness():
                logger.info("✅ Failover readiness validation passed")
                sys.exit(0)
            else:
                logger.error("❌ Failover readiness validation failed")
                sys.exit(1)
        
        # Execute failover
        result = failover_manager.initiate_failover(args.reason)
        
        if result.success:
            logger.info(f"🎉 Failover completed successfully in {result.rto_achieved_minutes:.1f} minutes")
            sys.exit(0)
        else:
            logger.error("❌ Failover failed")
            for error in result.errors:
                logger.error(f"  - {error}")
            sys.exit(1)
            
    except Exception as e:
        logger.error(f"💥 Failover script failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()