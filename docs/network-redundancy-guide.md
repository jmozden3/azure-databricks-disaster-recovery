# Network Redundancy Guide for Azure Databricks DR

## Overview

Network connectivity failures can isolate Azure Databricks workspaces from data sources and users, even when the Databricks service itself is healthy. This guide outlines the network redundancy concepts referenced in our **Azure Databricks HA & DR Guide**.

## Network Failure Impact

When network connectivity fails, Azure Databricks experiences:
- Users cannot access workspace web interface
- Clusters cannot reach external data sources  
- API calls and automation scripts fail
- Cross-region data synchronization disrupted

## Primary Redundancy Strategies

### 1. Multiple Connectivity Paths

**Recommended Setup:**
```
Primary:     ExpressRoute → Azure Databricks
Secondary:   Site-to-Site VPN → Azure Databricks  
Backup:      Public Internet → Azure Databricks
```

### 2. ExpressRoute Redundancy

**Best Practice:** Deploy dual ExpressRoute circuits from different providers in different peering locations with BGP routing for automatic failover.

**Key Components:**
- Primary ExpressRoute circuit
- Secondary ExpressRoute circuit (different provider)
- BGP route preferences for automatic failover

### 3. VPN Gateway Backup

**Configuration:** Active-active VPN gateways providing backup connectivity when ExpressRoute circuits fail.

```bash
# Example: Create redundant VPN gateway
az network vnet-gateway create \
  --name databricks-vpn-gateway \
  --resource-group databricks-network-rg \
  --vnet databricks-vnet \
  --gateway-type Vpn \
  --sku VpnGw2 \
  --enable-active-active
```

### 4. Cross-Region Connectivity

**For Active-Active DR:** Use VNet peering or ExpressRoute Global Reach to connect regions for data synchronization.

**For Active-Passive DR:** Ensure secondary region has independent connectivity paths to primary region resources.

## Integration with Databricks DR

### How Network Redundancy Supports DR

**Normal Operations:**
- Reliable access to primary Databricks workspace
- Consistent data synchronization between regions

**During Failures:**
- Automatic failover to backup connectivity
- Maintains access during network-specific outages
- Supports cross-region failover procedures

## Monitoring Network Health

### Key Metrics
- ExpressRoute BGP session status
- VPN tunnel connectivity
- Network latency to Databricks endpoints
- Cross-region connectivity health

### Sample Alert Configuration
```json
{
  "ExpressRoute_Down": {
    "metric": "BgpAvailability",
    "threshold": "< 100%",
    "severity": "Critical"
  },
  "VPN_Tunnel_Down": {
    "metric": "TunnelAverageBandwidth", 
    "threshold": "= 0",
    "severity": "High"
  }
}
```

## Enterprise Considerations

**Network Team Coordination:**
Network redundancy implementation should be coordinated with your organization's enterprise networking team, as it often involves:
- Existing hub-and-spoke network topology
- Enterprise ExpressRoute circuits
- Corporate firewall and security policies
- Network management and monitoring systems

## Microsoft Resources

- [ExpressRoute redundancy and failover](https://docs.microsoft.com/en-us/azure/expressroute/designing-for-disaster-recovery-with-expressroute-privatepeering)
- [VPN Gateway high availability](https://docs.microsoft.com/en-us/azure/vpn-gateway/vpn-gateway-highlyavailable)
- [Azure networking best practices](https://docs.microsoft.com/en-us/azure/architecture/framework/network/)

---

**Note:** Specific network redundancy implementation varies based on existing infrastructure and should be planned with your enterprise networking team.