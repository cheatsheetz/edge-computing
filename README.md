# Edge Computing Cheat Sheet

Comprehensive guide for edge computing, covering edge locations, latency optimization, geo-distribution, and production-ready patterns for distributed computing at the edge.

---

## Table of Contents
- [Basic Concepts](#basic-concepts)
- [Edge Architecture Patterns](#edge-architecture-patterns)
- [Latency Optimization](#latency-optimization)
- [Geo-Distributed Computing](#geo-distributed-computing)
- [Edge Data Management](#edge-data-management)
- [Service Mesh at Edge](#service-mesh-at-edge)
- [Performance Monitoring](#performance-monitoring)
- [Security at Edge](#security-at-edge)
- [Cost Optimization](#cost-optimization)
- [Production Patterns](#production-patterns)

---

## Basic Concepts

| Concept | Description | Example |
|---------|-------------|---------|
| Edge Location | Computing resource close to users | CDN POP, mobile base station |
| Latency | Time for data to travel round-trip | <50ms for real-time apps |
| Bandwidth | Data transfer capacity | Limited at edge locations |
| Edge Caching | Store data close to users | Static assets, API responses |
| Geo-Distribution | Distribute services globally | Multi-region deployment |
| Edge Function | Code executing at edge | Request processing, filtering |

## Edge Architecture Patterns

### Multi-Tier Edge Architecture
```javascript
// Edge tier hierarchy
class EdgeTierManager {
  constructor() {
    this.tiers = {
      // Tier 1: User devices and IoT
      device: {
        capabilities: ['local_storage', 'basic_compute'],
        latency: '0ms',
        examples: ['smartphones', 'IoT_sensors', 'smart_cars']
      },
      
      // Tier 2: Local edge (cell towers, local data centers)
      local: {
        capabilities: ['edge_cache', 'basic_processing', 'data_aggregation'],
        latency: '<10ms',
        examples: ['5G_base_stations', 'micro_data_centers']
      },
      
      // Tier 3: Regional edge (metro areas)
      regional: {
        capabilities: ['advanced_compute', 'ml_inference', 'data_analytics'],
        latency: '<50ms',
        examples: ['CDN_POPs', 'regional_data_centers']
      },
      
      // Tier 4: Cloud edge (cloud provider edge locations)
      cloud_edge: {
        capabilities: ['full_compute', 'storage', 'orchestration'],
        latency: '<100ms',
        examples: ['AWS_CloudFront', 'Azure_Edge', 'GCP_Edge']
      },
      
      // Tier 5: Central cloud
      central: {
        capabilities: ['unlimited_compute', 'big_data', 'training'],
        latency: '>100ms',
        examples: ['AWS_regions', 'Azure_regions', 'GCP_regions']
      }
    };
  }
  
  selectOptimalTier(requirements) {
    const { latency, compute, storage, cost } = requirements;
    
    for (const [tierName, tier] of Object.entries(this.tiers)) {
      if (this.meetsRequirements(tier, requirements)) {
        return {
          tier: tierName,
          capabilities: tier.capabilities,
          estimatedLatency: tier.latency
        };
      }
    }
    
    return this.tiers.central; // Fallback to central cloud
  }
  
  meetsRequirements(tier, requirements) {
    // Simplified requirement matching logic
    const latencyNum = parseInt(tier.latency.replace(/[<>ms]/g, '')) || 200;
    const requiredLatency = parseInt(requirements.latency.replace(/[<>ms]/g, ''));
    
    return latencyNum <= requiredLatency;
  }
  
  designDistribution(workload) {
    const distribution = {};
    
    for (const component of workload.components) {
      const optimalTier = this.selectOptimalTier(component.requirements);
      
      if (!distribution[optimalTier.tier]) {
        distribution[optimalTier.tier] = [];
      }
      
      distribution[optimalTier.tier].push({
        component: component.name,
        reason: `Latency: ${component.requirements.latency}, Compute: ${component.requirements.compute}`
      });
    }
    
    return distribution;
  }
}

// Usage example
const edgeManager = new EdgeTierManager();

const workload = {
  components: [
    {
      name: 'user_authentication',
      requirements: { latency: '<50ms', compute: 'low', storage: 'cache' }
    },
    {
      name: 'real_time_analytics',
      requirements: { latency: '<10ms', compute: 'medium', storage: 'stream' }
    },
    {
      name: 'ml_model_training',
      requirements: { latency: '1000ms', compute: 'high', storage: 'persistent' }
    }
  ]
};

const distribution = edgeManager.designDistribution(workload);
console.log('Optimal distribution:', distribution);
```

### Edge Service Discovery
```javascript
// Dynamic edge service discovery
class EdgeServiceDiscovery {
  constructor() {
    this.services = new Map();
    this.healthChecks = new Map();
    this.loadBalancers = new Map();
  }
  
  registerService(serviceName, instances) {
    this.services.set(serviceName, instances);
    this.startHealthChecks(serviceName, instances);
  }
  
  async startHealthChecks(serviceName, instances) {
    const healthCheck = setInterval(async () => {
      const healthyInstances = [];
      
      for (const instance of instances) {
        try {
          const isHealthy = await this.checkInstanceHealth(instance);
          if (isHealthy) {
            healthyInstances.push({
              ...instance,
              lastHealthCheck: Date.now(),
              status: 'healthy'
            });
          }
        } catch (error) {
          console.warn(`Health check failed for ${instance.id}:`, error.message);
        }
      }
      
      // Update healthy instances
      this.services.set(serviceName, healthyInstances);
      
      // Update load balancer
      this.updateLoadBalancer(serviceName, healthyInstances);
      
    }, 30000); // Check every 30 seconds
    
    this.healthChecks.set(serviceName, healthCheck);
  }
  
  async checkInstanceHealth(instance) {
    const response = await fetch(`${instance.endpoint}/health`, {
      timeout: 5000
    });
    
    if (!response.ok) {
      throw new Error(`Health check returned ${response.status}`);
    }
    
    const health = await response.json();
    return health.status === 'healthy';
  }
  
  async discoverService(serviceName, userLocation) {
    const instances = this.services.get(serviceName) || [];
    
    if (instances.length === 0) {
      throw new Error(`No healthy instances found for service: ${serviceName}`);
    }
    
    // Find nearest instance based on location
    const nearestInstance = await this.findNearestInstance(instances, userLocation);
    
    return {
      instance: nearestInstance,
      discoveryTime: Date.now(),
      totalInstances: instances.length
    };
  }
  
  async findNearestInstance(instances, userLocation) {
    const instancesWithDistance = await Promise.all(
      instances.map(async (instance) => {
        const distance = await this.calculateDistance(userLocation, instance.location);
        const latency = await this.measureLatency(instance.endpoint);
        
        return {
          ...instance,
          distance,
          latency,
          score: this.calculateScore(distance, latency, instance.load)
        };
      })
    );
    
    // Sort by score (lower is better)
    instancesWithDistance.sort((a, b) => a.score - b.score);
    
    return instancesWithDistance[0];
  }
  
  calculateDistance(loc1, loc2) {
    // Haversine formula for geographic distance
    const R = 6371; // Earth's radius in km
    const dLat = this.toRadians(loc2.lat - loc1.lat);
    const dLon = this.toRadians(loc2.lon - loc1.lon);
    
    const a = Math.sin(dLat/2) * Math.sin(dLat/2) +
              Math.cos(this.toRadians(loc1.lat)) * Math.cos(this.toRadians(loc2.lat)) *
              Math.sin(dLon/2) * Math.sin(dLon/2);
    
    const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
    return R * c;
  }
  
  toRadians(degrees) {
    return degrees * (Math.PI / 180);
  }
  
  async measureLatency(endpoint) {
    const start = Date.now();
    
    try {
      await fetch(`${endpoint}/ping`, { 
        method: 'HEAD',
        timeout: 5000 
      });
      return Date.now() - start;
    } catch (error) {
      return 9999; // High penalty for unreachable instances
    }
  }
  
  calculateScore(distance, latency, load) {
    // Weighted scoring: latency (50%), distance (30%), load (20%)
    return (latency * 0.5) + (distance * 0.3) + (load * 100 * 0.2);
  }
  
  updateLoadBalancer(serviceName, instances) {
    const loadBalancer = {
      serviceName,
      instances,
      algorithm: 'weighted_round_robin',
      weights: instances.map(instance => ({
        id: instance.id,
        weight: Math.max(1, 100 - instance.load) // Higher weight for lower load
      })),
      updatedAt: Date.now()
    };
    
    this.loadBalancers.set(serviceName, loadBalancer);
  }
  
  getLoadBalancer(serviceName) {
    return this.loadBalancers.get(serviceName);
  }
}
```

## Latency Optimization

### Adaptive Caching Strategy
```javascript
// Intelligent edge caching with latency optimization
class AdaptiveEdgeCache {
  constructor(options = {}) {
    this.cache = new Map();
    this.accessPatterns = new Map();
    this.performanceMetrics = new Map();
    this.maxCacheSize = options.maxSize || 1000;
    this.defaultTTL = options.defaultTTL || 300000; // 5 minutes
  }
  
  async get(key, fetchFunction, options = {}) {
    const startTime = Date.now();
    
    // Check cache first
    const cached = this.cache.get(key);
    if (cached && !this.isExpired(cached)) {
      this.recordAccess(key, 'hit', Date.now() - startTime);
      return cached.data;
    }
    
    // Cache miss - fetch data
    const data = await fetchFunction();
    const fetchTime = Date.now() - startTime;
    
    // Intelligent TTL calculation based on access patterns
    const ttl = this.calculateOptimalTTL(key, fetchTime);
    
    // Store in cache with eviction if needed
    this.set(key, data, ttl);
    
    this.recordAccess(key, 'miss', fetchTime);
    return data;
  }
  
  set(key, data, ttl) {
    // Evict items if cache is full
    if (this.cache.size >= this.maxCacheSize) {
      this.evictLeastValuable();
    }
    
    this.cache.set(key, {
      data,
      timestamp: Date.now(),
      ttl,
      accessCount: 0,
      lastAccessed: Date.now()
    });
  }
  
  calculateOptimalTTL(key, fetchTime) {
    const pattern = this.accessPatterns.get(key);
    
    if (!pattern) {
      return this.defaultTTL;
    }
    
    // Factors for TTL calculation
    const accessFrequency = pattern.accessCount / (Date.now() - pattern.firstAccess);
    const avgFetchTime = pattern.totalFetchTime / pattern.misses;
    const lastAccessTime = Date.now() - pattern.lastAccess;
    
    // Higher frequency and longer fetch time = longer TTL
    const frequencyMultiplier = Math.min(3, Math.max(0.5, accessFrequency * 1000));
    const fetchTimeMultiplier = Math.min(2, Math.max(0.5, avgFetchTime / 100));
    const recencyMultiplier = lastAccessTime > 3600000 ? 0.5 : 1; // Reduce TTL for old data
    
    const optimizedTTL = this.defaultTTL * frequencyMultiplier * fetchTimeMultiplier * recencyMultiplier;
    
    return Math.max(60000, Math.min(3600000, optimizedTTL)); // Between 1 minute and 1 hour
  }
  
  recordAccess(key, type, responseTime) {
    let pattern = this.accessPatterns.get(key);
    
    if (!pattern) {
      pattern = {
        key,
        accessCount: 0,
        hits: 0,
        misses: 0,
        totalFetchTime: 0,
        avgResponseTime: 0,
        firstAccess: Date.now(),
        lastAccess: Date.now()
      };
      this.accessPatterns.set(key, pattern);
    }
    
    pattern.accessCount++;
    pattern.lastAccess = Date.now();
    pattern.avgResponseTime = ((pattern.avgResponseTime * (pattern.accessCount - 1)) + responseTime) / pattern.accessCount;
    
    if (type === 'hit') {
      pattern.hits++;
    } else {
      pattern.misses++;
      pattern.totalFetchTime += responseTime;
    }
    
    // Update cache value access metrics
    const cached = this.cache.get(key);
    if (cached) {
      cached.accessCount++;
      cached.lastAccessed = Date.now();
    }
  }
  
  evictLeastValuable() {
    let leastValuable = null;
    let lowestScore = Infinity;
    
    for (const [key, value] of this.cache.entries()) {
      const score = this.calculateValueScore(key, value);
      
      if (score < lowestScore) {
        lowestScore = score;
        leastValuable = key;
      }
    }
    
    if (leastValuable) {
      this.cache.delete(leastValuable);
      console.log(`Evicted cache entry: ${leastValuable} (score: ${lowestScore})`);
    }
  }
  
  calculateValueScore(key, value) {
    const now = Date.now();
    const age = now - value.timestamp;
    const timeSinceLastAccess = now - value.lastAccessed;
    const pattern = this.accessPatterns.get(key);
    
    // Score factors (higher score = more valuable)
    const accessScore = value.accessCount * 10;
    const recencyScore = Math.max(0, 1000 - timeSinceLastAccess / 1000);
    const freshnessScore = Math.max(0, 500 - age / 1000);
    const patternScore = pattern ? (pattern.hits / pattern.accessCount) * 100 : 0;
    
    return accessScore + recencyScore + freshnessScore + patternScore;
  }
  
  isExpired(cached) {
    return Date.now() - cached.timestamp > cached.ttl;
  }
  
  getStats() {
    const totalAccess = Array.from(this.accessPatterns.values())
      .reduce((sum, pattern) => sum + pattern.accessCount, 0);
    
    const totalHits = Array.from(this.accessPatterns.values())
      .reduce((sum, pattern) => sum + pattern.hits, 0);
    
    return {
      cacheSize: this.cache.size,
      totalAccess,
      hitRatio: totalAccess > 0 ? (totalHits / totalAccess * 100).toFixed(2) + '%' : '0%',
      avgResponseTime: this.calculateAverageResponseTime(),
      topKeys: this.getTopAccessedKeys(5)
    };
  }
  
  calculateAverageResponseTime() {
    const patterns = Array.from(this.accessPatterns.values());
    if (patterns.length === 0) return 0;
    
    const totalTime = patterns.reduce((sum, pattern) => sum + pattern.avgResponseTime, 0);
    return (totalTime / patterns.length).toFixed(2);
  }
  
  getTopAccessedKeys(limit = 5) {
    return Array.from(this.accessPatterns.entries())
      .sort(([,a], [,b]) => b.accessCount - a.accessCount)
      .slice(0, limit)
      .map(([key, pattern]) => ({
        key,
        accessCount: pattern.accessCount,
        hitRatio: ((pattern.hits / pattern.accessCount) * 100).toFixed(2) + '%'
      }));
  }
}

// Usage
const edgeCache = new AdaptiveEdgeCache({
  maxSize: 1000,
  defaultTTL: 300000
});

// Example usage in API handler
const handleApiRequest = async (req, res) => {
  const cacheKey = `api:${req.path}:${JSON.stringify(req.query)}`;
  
  try {
    const data = await edgeCache.get(cacheKey, async () => {
      // Fetch from origin server
      const response = await fetch(`${process.env.ORIGIN_API}${req.path}`, {
        method: req.method,
        headers: req.headers,
        body: req.body
      });
      
      return await response.json();
    });
    
    res.json(data);
  } catch (error) {
    res.status(500).json({ error: 'Internal server error' });
  }
};
```

### Request Routing Optimization
```javascript
// Intelligent request routing based on real-time metrics
class EdgeRequestRouter {
  constructor() {
    this.edgeNodes = new Map();
    this.routingMetrics = new Map();
    this.healthStatus = new Map();
  }
  
  registerEdgeNode(nodeId, config) {
    this.edgeNodes.set(nodeId, {
      id: nodeId,
      endpoint: config.endpoint,
      location: config.location,
      capacity: config.capacity,
      capabilities: config.capabilities || [],
      currentLoad: 0,
      avgLatency: 0,
      errorRate: 0,
      registeredAt: Date.now()
    });
    
    // Start monitoring this node
    this.startNodeMonitoring(nodeId);
  }
  
  async routeRequest(request, userLocation) {
    const startTime = Date.now();
    
    // Analyze request requirements
    const requirements = this.analyzeRequestRequirements(request);
    
    // Find optimal edge nodes
    const candidates = await this.findCandidateNodes(requirements, userLocation);
    
    if (candidates.length === 0) {
      throw new Error('No suitable edge nodes available');
    }
    
    // Select best node using multi-criteria optimization
    const selectedNode = this.selectOptimalNode(candidates, requirements);
    
    // Route the request
    const result = await this.forwardRequest(request, selectedNode);
    
    // Record routing metrics
    this.recordRoutingMetrics(request, selectedNode, Date.now() - startTime, result.success);
    
    return {
      nodeId: selectedNode.id,
      location: selectedNode.location,
      response: result.response,
      routingTime: Date.now() - startTime
    };
  }
  
  analyzeRequestRequirements(request) {
    const path = new URL(request.url).pathname;
    
    // Analyze request characteristics
    const requirements = {
      latencySensitive: this.isLatencySensitive(path),
      computeIntensive: this.isComputeIntensive(path),
      bandwidth: this.estimateBandwidth(request),
      cacheable: this.isCacheable(request),
      requiredCapabilities: this.getRequiredCapabilities(path)
    };
    
    return requirements;
  }
  
  isLatencySensitive(path) {
    const latencySensitivePaths = ['/api/realtime', '/api/gaming', '/api/video'];
    return latencySensitivePaths.some(sensitive => path.startsWith(sensitive));
  }
  
  isComputeIntensive(path) {
    const computeIntensivePaths = ['/api/ml', '/api/image', '/api/analytics'];
    return computeIntensivePaths.some(intensive => path.startsWith(intensive));
  }
  
  estimateBandwidth(request) {
    const contentLength = parseInt(request.headers.get('content-length') || '0');
    
    if (contentLength > 1024 * 1024) return 'high'; // > 1MB
    if (contentLength > 1024 * 10) return 'medium'; // > 10KB
    return 'low';
  }
  
  isCacheable(request) {
    return request.method === 'GET' && 
           !request.url.includes('/api/user/') &&
           !request.url.includes('/api/auth/');
  }
  
  getRequiredCapabilities(path) {
    const capabilityMap = {
      '/api/ml': ['gpu', 'ml_framework'],
      '/api/image': ['image_processing'],
      '/api/video': ['video_transcoding'],
      '/api/db': ['database_access']
    };
    
    for (const [pathPrefix, capabilities] of Object.entries(capabilityMap)) {
      if (path.startsWith(pathPrefix)) {
        return capabilities;
      }
    }
    
    return [];
  }
  
  async findCandidateNodes(requirements, userLocation) {
    const candidates = [];
    
    for (const [nodeId, node] of this.edgeNodes.entries()) {
      // Check if node is healthy
      if (!this.isNodeHealthy(nodeId)) {
        continue;
      }
      
      // Check capability requirements
      if (!this.hasRequiredCapabilities(node, requirements.requiredCapabilities)) {
        continue;
      }
      
      // Check capacity
      if (node.currentLoad >= node.capacity * 0.9) {
        continue;
      }
      
      // Calculate distance and estimated latency
      const distance = this.calculateDistance(userLocation, node.location);
      const estimatedLatency = await this.estimateLatency(nodeId, userLocation);
      
      candidates.push({
        ...node,
        distance,
        estimatedLatency,
        loadFactor: node.currentLoad / node.capacity,
        suitabilityScore: this.calculateSuitabilityScore(node, requirements, distance, estimatedLatency)
      });
    }
    
    // Sort by suitability score
    return candidates.sort((a, b) => b.suitabilityScore - a.suitabilityScore);
  }
  
  calculateSuitabilityScore(node, requirements, distance, latency) {
    let score = 100; // Base score
    
    // Latency penalty
    if (requirements.latencySensitive) {
      score -= Math.min(50, latency / 2); // Penalty up to 50 points
    } else {
      score -= Math.min(20, latency / 5);
    }
    
    // Distance penalty
    score -= Math.min(30, distance / 100); // Penalty up to 30 points
    
    // Load penalty
    score -= node.loadFactor * 40; // Penalty up to 40 points
    
    // Error rate penalty
    score -= node.errorRate * 100; // Penalty up to 100 points
    
    // Capability bonus
    if (requirements.requiredCapabilities.length > 0) {
      const hasAllCapabilities = requirements.requiredCapabilities
        .every(cap => node.capabilities.includes(cap));
      if (hasAllCapabilities) score += 20;
    }
    
    return Math.max(0, score);
  }
  
  selectOptimalNode(candidates, requirements) {
    // Use weighted random selection for load balancing
    // Higher score = higher probability of selection
    
    const totalScore = candidates.reduce((sum, node) => sum + node.suitabilityScore, 0);
    const random = Math.random() * totalScore;
    
    let cumulativeScore = 0;
    for (const candidate of candidates) {
      cumulativeScore += candidate.suitabilityScore;
      if (random <= cumulativeScore) {
        return candidate;
      }
    }
    
    // Fallback to highest scoring node
    return candidates[0];
  }
  
  async forwardRequest(request, node) {
    try {
      const response = await fetch(node.endpoint + new URL(request.url).pathname, {
        method: request.method,
        headers: request.headers,
        body: request.body,
        timeout: 30000
      });
      
      return {
        success: response.ok,
        response: response
      };
    } catch (error) {
      console.error(`Request forwarding failed to node ${node.id}:`, error);
      
      return {
        success: false,
        error: error.message
      };
    }
  }
  
  recordRoutingMetrics(request, node, routingTime, success) {
    const key = `${node.id}:${new URL(request.url).pathname}`;
    let metrics = this.routingMetrics.get(key);
    
    if (!metrics) {
      metrics = {
        nodeId: node.id,
        path: new URL(request.url).pathname,
        totalRequests: 0,
        successfulRequests: 0,
        totalLatency: 0,
        avgLatency: 0,
        errorRate: 0
      };
      this.routingMetrics.set(key, metrics);
    }
    
    metrics.totalRequests++;
    if (success) {
      metrics.successfulRequests++;
    }
    
    metrics.totalLatency += routingTime;
    metrics.avgLatency = metrics.totalLatency / metrics.totalRequests;
    metrics.errorRate = 1 - (metrics.successfulRequests / metrics.totalRequests);
    
    // Update node metrics
    const nodeData = this.edgeNodes.get(node.id);
    if (nodeData) {
      nodeData.avgLatency = metrics.avgLatency;
      nodeData.errorRate = metrics.errorRate;
    }
  }
  
  calculateDistance(loc1, loc2) {
    const R = 6371; // Earth's radius in km
    const dLat = (loc2.lat - loc1.lat) * Math.PI / 180;
    const dLon = (loc2.lon - loc1.lon) * Math.PI / 180;
    
    const a = Math.sin(dLat/2) * Math.sin(dLat/2) +
              Math.cos(loc1.lat * Math.PI / 180) * Math.cos(loc2.lat * Math.PI / 180) *
              Math.sin(dLon/2) * Math.sin(dLon/2);
    
    const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
    return R * c;
  }
  
  async estimateLatency(nodeId, userLocation) {
    const node = this.edgeNodes.get(nodeId);
    if (!node) return 999;
    
    // Use historical data if available
    if (node.avgLatency > 0) {
      return node.avgLatency;
    }
    
    // Estimate based on distance (rough approximation)
    const distance = this.calculateDistance(userLocation, node.location);
    return Math.max(10, distance * 0.1); // ~0.1ms per km minimum 10ms
  }
  
  isNodeHealthy(nodeId) {
    const health = this.healthStatus.get(nodeId);
    return health ? health.status === 'healthy' : true;
  }
  
  hasRequiredCapabilities(node, requiredCapabilities) {
    if (requiredCapabilities.length === 0) return true;
    
    return requiredCapabilities.every(capability => 
      node.capabilities.includes(capability)
    );
  }
  
  startNodeMonitoring(nodeId) {
    const monitor = setInterval(async () => {
      await this.checkNodeHealth(nodeId);
    }, 30000); // Check every 30 seconds
    
    // Store monitor reference for cleanup
    this.monitors = this.monitors || new Map();
    this.monitors.set(nodeId, monitor);
  }
  
  async checkNodeHealth(nodeId) {
    const node = this.edgeNodes.get(nodeId);
    if (!node) return;
    
    try {
      const start = Date.now();
      const response = await fetch(`${node.endpoint}/health`, {
        timeout: 5000
      });
      
      const latency = Date.now() - start;
      const isHealthy = response.ok;
      
      this.healthStatus.set(nodeId, {
        status: isHealthy ? 'healthy' : 'unhealthy',
        latency: latency,
        lastCheck: Date.now(),
        consecutiveFailures: isHealthy ? 0 : (this.healthStatus.get(nodeId)?.consecutiveFailures || 0) + 1
      });
      
      // Update node metrics
      if (isHealthy) {
        node.avgLatency = (node.avgLatency + latency) / 2;
      }
      
    } catch (error) {
      const current = this.healthStatus.get(nodeId) || { consecutiveFailures: 0 };
      this.healthStatus.set(nodeId, {
        status: 'unhealthy',
        lastCheck: Date.now(),
        error: error.message,
        consecutiveFailures: current.consecutiveFailures + 1
      });
    }
  }
  
  getRoutingStats() {
    const stats = {
      totalNodes: this.edgeNodes.size,
      healthyNodes: Array.from(this.healthStatus.values())
        .filter(status => status.status === 'healthy').length,
      totalRequests: Array.from(this.routingMetrics.values())
        .reduce((sum, metrics) => sum + metrics.totalRequests, 0),
      avgLatency: this.calculateOverallAvgLatency(),
      topNodes: this.getTopPerformingNodes(5)
    };
    
    return stats;
  }
  
  calculateOverallAvgLatency() {
    const allMetrics = Array.from(this.routingMetrics.values());
    if (allMetrics.length === 0) return 0;
    
    const totalLatency = allMetrics.reduce((sum, metrics) => sum + metrics.totalLatency, 0);
    const totalRequests = allMetrics.reduce((sum, metrics) => sum + metrics.totalRequests, 0);
    
    return totalRequests > 0 ? (totalLatency / totalRequests).toFixed(2) : 0;
  }
  
  getTopPerformingNodes(limit = 5) {
    const nodePerformance = new Map();
    
    for (const metrics of this.routingMetrics.values()) {
      if (!nodePerformance.has(metrics.nodeId)) {
        nodePerformance.set(metrics.nodeId, {
          nodeId: metrics.nodeId,
          totalRequests: 0,
          avgLatency: 0,
          errorRate: 0
        });
      }
      
      const perf = nodePerformance.get(metrics.nodeId);
      perf.totalRequests += metrics.totalRequests;
      perf.avgLatency = (perf.avgLatency + metrics.avgLatency) / 2;
      perf.errorRate = (perf.errorRate + metrics.errorRate) / 2;
    }
    
    return Array.from(nodePerformance.values())
      .sort((a, b) => {
        // Sort by low latency and low error rate
        const scoreA = a.avgLatency + (a.errorRate * 1000);
        const scoreB = b.avgLatency + (b.errorRate * 1000);
        return scoreA - scoreB;
      })
      .slice(0, limit);
  }
}
```

## Geo-Distributed Computing

### Distributed State Management
```javascript
// Consistent distributed state across edge locations
class EdgeStateManager {
  constructor(nodeId, peers = []) {
    this.nodeId = nodeId;
    this.peers = new Set(peers);
    this.state = new Map();
    this.vectorClock = new Map(); // For conflict resolution
    this.replicationFactor = Math.min(3, peers.length + 1);
    this.consistencyLevel = 'eventual'; // 'strong', 'eventual', 'weak'
  }
  
  async set(key, value, options = {}) {
    const timestamp = Date.now();
    const operation = {
      type: 'SET',
      key,
      value,
      nodeId: this.nodeId,
      timestamp,
      vectorClock: this.incrementVectorClock(),
      ttl: options.ttl
    };
    
    // Apply locally
    await this.applyOperation(operation);
    
    // Replicate to peers based on consistency level
    if (this.consistencyLevel === 'strong') {
      await this.replicateSync(operation);
    } else {
      this.replicateAsync(operation);
    }
    
    return {
      success: true,
      timestamp,
      replicatedTo: this.replicationFactor
    };
  }
  
  async get(key, options = {}) {
    const localValue = this.state.get(key);
    
    if (options.consistency === 'strong' || this.consistencyLevel === 'strong') {
      return await this.getWithStrongConsistency(key);
    }
    
    if (localValue && !this.isExpired(localValue)) {
      return localValue.value;
    }
    
    // Try to get from peers if not available locally
    return await this.getFromPeers(key);
  }
  
  async getWithStrongConsistency(key) {
    const readRequests = [this.getLocalValue(key)];
    
    // Read from majority of replicas
    const majorityCount = Math.floor(this.replicationFactor / 2) + 1;
    const selectedPeers = Array.from(this.peers).slice(0, majorityCount - 1);
    
    for (const peer of selectedPeers) {
      readRequests.push(this.readFromPeer(peer, key));
    }
    
    const results = await Promise.allSettled(readRequests);
    const successfulReads = results
      .filter(result => result.status === 'fulfilled')
      .map(result => result.value)
      .filter(value => value !== null);
    
    if (successfulReads.length < majorityCount) {
      throw new Error('Unable to achieve strong consistency - insufficient replicas');
    }
    
    // Return the value with the highest vector clock (most recent)
    return this.resolveConflicts(successfulReads);
  }
  
  async applyOperation(operation) {
    const existing = this.state.get(operation.key);
    
    // Check if this operation is newer (conflict resolution)
    if (existing && !this.isOperationNewer(operation, existing.operation)) {
      return; // Ignore older operations
    }
    
    const stateEntry = {
      value: operation.value,
      timestamp: operation.timestamp,
      ttl: operation.ttl,
      operation: operation,
      nodeId: operation.nodeId
    };
    
    this.state.set(operation.key, stateEntry);
    
    // Update vector clock
    this.mergeVectorClock(operation.vectorClock);
  }
  
  async replicateSync(operation) {
    const replicationPromises = [];
    const requiredReplicas = Math.min(this.replicationFactor - 1, this.peers.size);
    
    let replicatedCount = 0;
    for (const peer of this.peers) {
      if (replicatedCount >= requiredReplicas) break;
      
      replicationPromises.push(this.sendOperationToPeer(peer, operation));
      replicatedCount++;
    }
    
    const results = await Promise.allSettled(replicationPromises);
    const successCount = results.filter(r => r.status === 'fulfilled').length;
    
    if (successCount < Math.floor(requiredReplicas / 2) + 1) {
      throw new Error('Failed to replicate to majority of nodes');
    }
  }
  
  replicateAsync(operation) {
    // Fire-and-forget replication for eventual consistency
    const requiredReplicas = Math.min(this.replicationFactor - 1, this.peers.size);
    
    let replicatedCount = 0;
    for (const peer of this.peers) {
      if (replicatedCount >= requiredReplicas) break;
      
      this.sendOperationToPeer(peer, operation).catch(error => {
        console.warn(`Failed to replicate to peer ${peer}:`, error);
        // Add to retry queue
        this.addToRetryQueue(peer, operation);
      });
      
      replicatedCount++;
    }
  }
  
  async sendOperationToPeer(peer, operation) {
    const response = await fetch(`${peer}/state/replicate`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(operation),
      timeout: 5000
    });
    
    if (!response.ok) {
      throw new Error(`Replication failed: ${response.status}`);
    }
    
    return await response.json();
  }
  
  incrementVectorClock() {
    if (!this.vectorClock.has(this.nodeId)) {
      this.vectorClock.set(this.nodeId, 0);
    }
    
    this.vectorClock.set(this.nodeId, this.vectorClock.get(this.nodeId) + 1);
    return new Map(this.vectorClock);
  }
  
  mergeVectorClock(otherClock) {
    for (const [nodeId, timestamp] of otherClock.entries()) {
      const currentTimestamp = this.vectorClock.get(nodeId) || 0;
      this.vectorClock.set(nodeId, Math.max(currentTimestamp, timestamp));
    }
  }
  
  isOperationNewer(newOp, existingOp) {
    // Compare vector clocks
    return this.compareVectorClocks(newOp.vectorClock, existingOp.vectorClock) > 0;
  }
  
  compareVectorClocks(clock1, clock2) {
    let clock1Greater = false;
    let clock2Greater = false;
    
    const allNodes = new Set([...clock1.keys(), ...clock2.keys()]);
    
    for (const nodeId of allNodes) {
      const time1 = clock1.get(nodeId) || 0;
      const time2 = clock2.get(nodeId) || 0;
      
      if (time1 > time2) clock1Greater = true;
      if (time2 > time1) clock2Greater = true;
    }
    
    if (clock1Greater && !clock2Greater) return 1; // clock1 is newer
    if (clock2Greater && !clock1Greater) return -1; // clock2 is newer
    return 0; // Concurrent or equal
  }
  
  resolveConflicts(values) {
    if (values.length === 1) return values[0];
    
    // Use Last-Writer-Wins with vector clock comparison
    return values.reduce((winner, current) => {
      if (!winner) return current;
      
      const comparison = this.compareVectorClocks(
        current.operation.vectorClock,
        winner.operation.vectorClock
      );
      
      return comparison > 0 ? current : winner;
    });
  }
  
  isExpired(stateEntry) {
    if (!stateEntry.ttl) return false;
    return Date.now() - stateEntry.timestamp > stateEntry.ttl;
  }
  
  getLocalValue(key) {
    const value = this.state.get(key);
    return value && !this.isExpired(value) ? value : null;
  }
  
  async readFromPeer(peer, key) {
    const response = await fetch(`${peer}/state/${encodeURIComponent(key)}`, {
      timeout: 3000
    });
    
    if (!response.ok) return null;
    
    return await response.json();
  }
  
  async getFromPeers(key) {
    for (const peer of this.peers) {
      try {
        const value = await this.readFromPeer(peer, key);
        if (value) {
          // Cache locally
          await this.applyOperation({
            type: 'CACHE',
            key,
            value: value.value,
            nodeId: value.nodeId,
            timestamp: value.timestamp,
            vectorClock: value.operation.vectorClock
          });
          
          return value.value;
        }
      } catch (error) {
        console.warn(`Failed to read from peer ${peer}:`, error);
      }
    }
    
    return null;
  }
  
  addToRetryQueue(peer, operation) {
    // Implement retry logic with exponential backoff
    const retryDelay = Math.min(30000, 1000 * Math.pow(2, operation.retryCount || 0));
    
    setTimeout(() => {
      this.sendOperationToPeer(peer, {
        ...operation,
        retryCount: (operation.retryCount || 0) + 1
      }).catch(() => {
        if ((operation.retryCount || 0) < 5) {
          this.addToRetryQueue(peer, operation);
        }
      });
    }, retryDelay);
  }
  
  // Cleanup expired entries
  cleanup() {
    const now = Date.now();
    const expiredKeys = [];
    
    for (const [key, entry] of this.state.entries()) {
      if (this.isExpired(entry)) {
        expiredKeys.push(key);
      }
    }
    
    for (const key of expiredKeys) {
      this.state.delete(key);
    }
    
    console.log(`Cleaned up ${expiredKeys.length} expired entries`);
  }
  
  getStats() {
    return {
      nodeId: this.nodeId,
      stateSize: this.state.size,
      peers: this.peers.size,
      vectorClock: Object.fromEntries(this.vectorClock),
      replicationFactor: this.replicationFactor,
      consistencyLevel: this.consistencyLevel
    };
  }
}

// Usage
const stateManager = new EdgeStateManager('edge-node-1', [
  'https://edge-node-2.example.com',
  'https://edge-node-3.example.com'
]);

// Set value with replication
await stateManager.set('user:123:session', {
  userId: '123',
  loginTime: Date.now(),
  preferences: { theme: 'dark' }
}, { ttl: 3600000 }); // 1 hour TTL

// Get value with consistency options
const session = await stateManager.get('user:123:session', {
  consistency: 'eventual'
});
```

## Edge Data Management

### Distributed Edge Database
```javascript
// Lightweight distributed database for edge computing
class EdgeDB {
  constructor(nodeId, options = {}) {
    this.nodeId = nodeId;
    this.collections = new Map();
    this.indexes = new Map();
    this.syncQueue = [];
    this.peers = new Set(options.peers || []);
    this.conflictResolver = new ConflictResolver();
  }
  
  createCollection(name, schema = {}) {
    if (this.collections.has(name)) {
      throw new Error(`Collection ${name} already exists`);
    }
    
    const collection = new EdgeCollection(name, schema, this.nodeId);
    this.collections.set(name, collection);
    
    // Create indexes
    if (schema.indexes) {
      this.createIndexes(name, schema.indexes);
    }
    
    return collection;
  }
  
  getCollection(name) {
    const collection = this.collections.get(name);
    if (!collection) {
      throw new Error(`Collection ${name} not found`);
    }
    return collection;
  }
  
  async insert(collectionName, document) {
    const collection = this.getCollection(collectionName);
    const result = await collection.insert(document);
    
    // Add to sync queue for replication
    this.addToSyncQueue({
      type: 'INSERT',
      collection: collectionName,
      document: result.document,
      timestamp: result.timestamp,
      nodeId: this.nodeId
    });
    
    return result;
  }
  
  async update(collectionName, query, update) {
    const collection = this.getCollection(collectionName);
    const result = await collection.update(query, update);
    
    if (result.modifiedCount > 0) {
      this.addToSyncQueue({
        type: 'UPDATE',
        collection: collectionName,
        query,
        update,
        timestamp: Date.now(),
        nodeId: this.nodeId
      });
    }
    
    return result;
  }
  
  async delete(collectionName, query) {
    const collection = this.getCollection(collectionName);
    const result = await collection.delete(query);
    
    if (result.deletedCount > 0) {
      this.addToSyncQueue({
        type: 'DELETE',
        collection: collectionName,
        query,
        timestamp: Date.now(),
        nodeId: this.nodeId
      });
    }
    
    return result;
  }
  
  async find(collectionName, query = {}, options = {}) {
    const collection = this.getCollection(collectionName);
    
    // Use indexes if available
    if (this.canUseIndex(collectionName, query)) {
      return await this.findWithIndex(collectionName, query, options);
    }
    
    return await collection.find(query, options);
  }
  
  createIndexes(collectionName, indexSpecs) {
    const indexKey = `${collectionName}_indexes`;
    if (!this.indexes.has(indexKey)) {
      this.indexes.set(indexKey, new Map());
    }
    
    const collectionIndexes = this.indexes.get(indexKey);
    
    for (const spec of indexSpecs) {
      const index = new EdgeIndex(spec.fields, spec.options);
      collectionIndexes.set(spec.name, index);
      
      // Build index from existing data
      const collection = this.getCollection(collectionName);
      this.buildIndex(collection, index);
    }
  }
  
  buildIndex(collection, index) {
    for (const document of collection.documents.values()) {
      index.addDocument(document);
    }
  }
  
  canUseIndex(collectionName, query) {
    const indexKey = `${collectionName}_indexes`;
    const collectionIndexes = this.indexes.get(indexKey);
    
    if (!collectionIndexes) return false;
    
    const queryFields = Object.keys(query);
    
    for (const [indexName, index] of collectionIndexes.entries()) {
      if (index.canSatisfyQuery(queryFields)) {
        return indexName;
      }
    }
    
    return false;
  }
  
  async findWithIndex(collectionName, query, options) {
    const indexName = this.canUseIndex(collectionName, query);
    const indexKey = `${collectionName}_indexes`;
    const index = this.indexes.get(indexKey).get(indexName);
    
    const documentIds = index.query(query);
    const collection = this.getCollection(collectionName);
    
    const results = documentIds
      .map(id => collection.documents.get(id))
      .filter(doc => doc !== undefined);
    
    // Apply additional filtering, sorting, and limiting
    return this.applyQueryOptions(results, query, options);
  }
  
  applyQueryOptions(results, query, options) {
    // Apply additional filters not covered by index
    let filteredResults = results.filter(doc => this.matchesQuery(doc, query));
    
    // Sort
    if (options.sort) {
      filteredResults.sort(this.createSorter(options.sort));
    }
    
    // Skip and limit
    if (options.skip) {
      filteredResults = filteredResults.slice(options.skip);
    }
    
    if (options.limit) {
      filteredResults = filteredResults.slice(0, options.limit);
    }
    
    return filteredResults;
  }
  
  matchesQuery(document, query) {
    for (const [field, value] of Object.entries(query)) {
      if (document[field] !== value) {
        return false;
      }
    }
    return true;
  }
  
  createSorter(sortSpec) {
    return (a, b) => {
      for (const [field, direction] of Object.entries(sortSpec)) {
        const aValue = a[field];
        const bValue = b[field];
        
        if (aValue < bValue) return direction === 1 ? -1 : 1;
        if (aValue > bValue) return direction === 1 ? 1 : -1;
      }
      return 0;
    };
  }
  
  addToSyncQueue(operation) {
    this.syncQueue.push({
      ...operation,
      id: this.generateOperationId(),
      timestamp: Date.now()
    });
    
    // Trigger async sync if queue is getting full
    if (this.syncQueue.length >= 100) {
      this.syncToPeers();
    }
  }
  
  async syncToPeers() {
    if (this.syncQueue.length === 0) return;
    
    const operations = [...this.syncQueue];
    this.syncQueue = [];
    
    const syncPromises = Array.from(this.peers).map(peer =>
      this.sendOperationsToPeer(peer, operations)
    );
    
    await Promise.allSettled(syncPromises);
  }
  
  async sendOperationsToPeer(peer, operations) {
    try {
      const response = await fetch(`${peer}/sync`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          operations,
          sourceNode: this.nodeId
        }),
        timeout: 10000
      });
      
      if (!response.ok) {
        throw new Error(`Sync failed: ${response.status}`);
      }
      
    } catch (error) {
      console.error(`Failed to sync to peer ${peer}:`, error);
      // Add back to queue for retry
      this.syncQueue.unshift(...operations);
    }
  }
  
  async receiveOperations(operations, sourceNode) {
    for (const operation of operations) {
      try {
        await this.applyRemoteOperation(operation, sourceNode);
      } catch (error) {
        console.error('Failed to apply remote operation:', error);
      }
    }
  }
  
  async applyRemoteOperation(operation, sourceNode) {
    const collection = this.getCollection(operation.collection);
    
    switch (operation.type) {
      case 'INSERT':
        await this.handleRemoteInsert(collection, operation);
        break;
      case 'UPDATE':
        await this.handleRemoteUpdate(collection, operation);
        break;
      case 'DELETE':
        await this.handleRemoteDelete(collection, operation);
        break;
    }
  }
  
  async handleRemoteInsert(collection, operation) {
    // Check for conflicts
    const existing = collection.documents.get(operation.document._id);
    
    if (existing) {
      // Resolve conflict
      const resolved = await this.conflictResolver.resolve(existing, operation.document);
      collection.documents.set(operation.document._id, resolved);
    } else {
      collection.documents.set(operation.document._id, operation.document);
    }
  }
  
  generateOperationId() {
    return `${this.nodeId}-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
  }
  
  getStats() {
    const stats = {
      nodeId: this.nodeId,
      collections: this.collections.size,
      totalDocuments: 0,
      indexes: 0,
      syncQueueSize: this.syncQueue.length,
      peers: this.peers.size
    };
    
    for (const collection of this.collections.values()) {
      stats.totalDocuments += collection.documents.size;
    }
    
    for (const indexMap of this.indexes.values()) {
      stats.indexes += indexMap.size;
    }
    
    return stats;
  }
}

class EdgeCollection {
  constructor(name, schema, nodeId) {
    this.name = name;
    this.schema = schema;
    this.nodeId = nodeId;
    this.documents = new Map();
    this.nextId = 1;
  }
  
  async insert(document) {
    const id = document._id || this.generateId();
    const timestamp = Date.now();
    
    const fullDocument = {
      ...document,
      _id: id,
      _createdAt: timestamp,
      _updatedAt: timestamp,
      _nodeId: this.nodeId
    };
    
    this.documents.set(id, fullDocument);
    
    return {
      insertedId: id,
      document: fullDocument,
      timestamp
    };
  }
  
  async find(query = {}, options = {}) {
    const results = [];
    
    for (const document of this.documents.values()) {
      if (this.matchesQuery(document, query)) {
        results.push(document);
      }
    }
    
    return this.applyOptions(results, options);
  }
  
  async update(query, update) {
    let modifiedCount = 0;
    
    for (const [id, document] of this.documents.entries()) {
      if (this.matchesQuery(document, query)) {
        const updatedDocument = {
          ...document,
          ...update,
          _updatedAt: Date.now()
        };
        
        this.documents.set(id, updatedDocument);
        modifiedCount++;
      }
    }
    
    return { modifiedCount };
  }
  
  async delete(query) {
    let deletedCount = 0;
    const toDelete = [];
    
    for (const [id, document] of this.documents.entries()) {
      if (this.matchesQuery(document, query)) {
        toDelete.push(id);
      }
    }
    
    for (const id of toDelete) {
      this.documents.delete(id);
      deletedCount++;
    }
    
    return { deletedCount };
  }
  
  generateId() {
    return `${this.nodeId}-${Date.now()}-${this.nextId++}`;
  }
  
  matchesQuery(document, query) {
    for (const [field, value] of Object.entries(query)) {
      if (document[field] !== value) {
        return false;
      }
    }
    return true;
  }
  
  applyOptions(results, options) {
    if (options.sort) {
      results.sort(this.createSorter(options.sort));
    }
    
    if (options.skip) {
      results = results.slice(options.skip);
    }
    
    if (options.limit) {
      results = results.slice(0, options.limit);
    }
    
    return results;
  }
}

class EdgeIndex {
  constructor(fields, options = {}) {
    this.fields = Array.isArray(fields) ? fields : [fields];
    this.options = options;
    this.index = new Map(); // field_value -> Set of document IDs
  }
  
  addDocument(document) {
    const indexKey = this.createIndexKey(document);
    
    if (!this.index.has(indexKey)) {
      this.index.set(indexKey, new Set());
    }
    
    this.index.get(indexKey).add(document._id);
  }
  
  removeDocument(document) {
    const indexKey = this.createIndexKey(document);
    const documentIds = this.index.get(indexKey);
    
    if (documentIds) {
      documentIds.delete(document._id);
      if (documentIds.size === 0) {
        this.index.delete(indexKey);
      }
    }
  }
  
  query(query) {
    const indexKey = this.createIndexKey(query);
    const documentIds = this.index.get(indexKey);
    
    return documentIds ? Array.from(documentIds) : [];
  }
  
  canSatisfyQuery(queryFields) {
    return this.fields.every(field => queryFields.includes(field));
  }
  
  createIndexKey(document) {
    return this.fields.map(field => document[field]).join('|');
  }
}

class ConflictResolver {
  async resolve(existing, incoming) {
    // Last-writer-wins based on timestamp
    if (incoming._updatedAt > existing._updatedAt) {
      return incoming;
    }
    
    return existing;
  }
}

// Usage
const edgeDB = new EdgeDB('edge-node-1', {
  peers: ['https://edge-node-2.example.com', 'https://edge-node-3.example.com']
});

// Create collection with schema and indexes
edgeDB.createCollection('users', {
  indexes: [
    { name: 'email_index', fields: ['email'] },
    { name: 'status_index', fields: ['status'] }
  ]
});

// Insert document
const user = await edgeDB.insert('users', {
  email: 'user@example.com',
  name: 'John Doe',
  status: 'active',
  createdAt: Date.now()
});

// Query with index
const activeUsers = await edgeDB.find('users', { status: 'active' });

// Update documents
await edgeDB.update('users', { email: 'user@example.com' }, { 
  lastLogin: Date.now() 
});
```

---

## Resources
- [Edge Computing Architecture Guide](https://www.ibm.com/cloud/what-is-edge-computing)
- [AWS Edge Locations](https://aws.amazon.com/cloudfront/features/)
- [Cloudflare Edge Network](https://developers.cloudflare.com/fundamentals/get-started/concepts/how-cloudflare-works/)
- [Edge Computing Patterns](https://docs.microsoft.com/en-us/azure/architecture/patterns/)

---
*Originally compiled from various sources. Contributions welcome!*