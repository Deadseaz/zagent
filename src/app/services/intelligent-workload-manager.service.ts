import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, throwError, interval, combineLatest } from 'rxjs';
import { catchError, map, tap, switchMap, filter } from 'rxjs/operators';

export interface Workload {
  id: string;
  name: string;
  type: 'computation' | 'io' | 'network' | 'memory' | 'mixed';
  priority: 'low' | 'normal' | 'high' | 'critical';
  requirements: {
    cpu: number;
    memory: number;
    network: number;
    storage: number;
    expectedDuration: number;
  };
  constraints: {
    maxLatency?: number;
    preferredLocation?: string;
    securityLevel: 'standard' | 'confidential' | 'restricted';
    dependencies?: string[];
  };
  status: 'queued' | 'scheduled' | 'running' | 'completed' | 'failed' | 'cancelled';
  assignedTo?: string;
  startTime?: Date;
  endTime?: Date;
  progress: number;
  metrics?: WorkloadMetrics;
}

export interface WorkloadMetrics {
  actualDuration: number;
  cpuUsage: number;
  memoryUsage: number;
  networkUsage: number;
  errorCount: number;
  retryCount: number;
  efficiency: number;
}

export interface WorkerNode {
  id: string;
  name: string;
  type: 'cpu' | 'gpu' | 'memory' | 'storage' | 'network';
  status: 'available' | 'busy' | 'offline' | 'maintenance';
  capacity: {
    cpu: number;
    memory: number;
    storage: number;
    network: number;
  };
  currentLoad: {
    cpu: number;
    memory: number;
    storage: number;
    network: number;
  };
  location: string;
  specializations: string[];
  lastHealthCheck: Date;
  reliability: number;
}

export interface WorkloadDistribution {
  workloadId: string;
  assignedNode: string;
  reasoning: string;
  confidence: number;
  estimatedStartTime: Date;
  estimatedCompletionTime: Date;
  alternativeNodes: Array<{
    nodeId: string;
    confidence: number;
    reason: string;
  }>;
}

@Injectable({
  providedIn: 'root'
})
export class IntelligentWorkloadManagerService {
  private workloadsSubject = new BehaviorSubject<Workload[]>([]);
  private workerNodesSubject = new BehaviorSubject<WorkerNode[]>([]);
  private distributionsSubject = new BehaviorSubject<WorkloadDistribution[]>([]);
  private isOptimizingSubject = new BehaviorSubject<boolean>(false);

  public workloads$ = this.workloadsSubject.asObservable();
  public workerNodes$ = this.workerNodesSubject.asObservable();
  public distributions$ = this.distributionsSubject.asObservable();
  public isOptimizing$ = this.isOptimizingSubject.asObservable();

  // Workload management configuration
  private config = {
    optimizationInterval: 10000, // 10 seconds
    maxQueueTime: 300000, // 5 minutes
    enablePredictiveScheduling: true,
    enableAutoScaling: true,
    loadBalancingStrategy: 'least-loaded', // 'least-loaded' | 'round-robin' | 'priority-based' | 'ai-optimized'
    maxRetries: 3,
    enableFaultTolerance: true
  };

  // Intelligent systems
  private loadBalancer = new IntelligentLoadBalancer();
  private predictiveScheduler = new PredictiveScheduler();
  private faultToleranceManager = new FaultToleranceManager();
  private performanceOptimizer = new PerformanceOptimizer();

  constructor() {
    this.initializeIntelligentWorkloadManager();
  }

  /**
   * Initialize the intelligent workload manager
   */
  private initializeIntelligentWorkloadManager(): void {
    console.log('⚖️ Initializing Intelligent Workload Manager...');

    // Initialize worker nodes
    this.initializeWorkerNodes();

    // Start workload optimization
    this.startWorkloadOptimization();

    // Set up predictive scheduling
    if (this.config.enablePredictiveScheduling) {
      this.setupPredictiveScheduling();
    }

    // Set up fault tolerance
    if (this.config.enableFaultTolerance) {
      this.setupFaultTolerance();
    }

    console.log('✅ Intelligent Workload Manager initialized');
  }

  /**
   * Initialize worker nodes
   */
  private initializeWorkerNodes(): void {
    const nodes: WorkerNode[] = [
      {
        id: 'node-cpu-1',
        name: 'CPU Intensive Node 1',
        type: 'cpu',
        status: 'available',
        capacity: { cpu: 800, memory: 16384, storage: 1000000, network: 1000 },
        currentLoad: { cpu: 120, memory: 2048, storage: 100000, network: 100 },
        location: 'us-east-1',
        specializations: ['computation', 'data-processing', 'ai-inference'],
        lastHealthCheck: new Date(),
        reliability: 0.95
      },
      {
        id: 'node-memory-1',
        name: 'Memory Optimized Node 1',
        type: 'memory',
        status: 'available',
        capacity: { cpu: 400, memory: 65536, storage: 2000000, network: 1000 },
        currentLoad: { cpu: 80, memory: 8192, storage: 200000, network: 150 },
        location: 'us-west-2',
        specializations: ['in-memory-processing', 'caching', 'large-datasets'],
        lastHealthCheck: new Date(),
        reliability: 0.92
      },
      {
        id: 'node-storage-1',
        name: 'Storage Optimized Node 1',
        type: 'storage',
        status: 'available',
        capacity: { cpu: 200, memory: 8192, storage: 10000000, network: 1000 },
        currentLoad: { cpu: 40, memory: 1024, storage: 1000000, network: 200 },
        location: 'eu-west-1',
        specializations: ['data-storage', 'backup', 'archival'],
        lastHealthCheck: new Date(),
        reliability: 0.98
      }
    ];

    this.workerNodesSubject.next(nodes);
  }

  /**
   * Submit workload for intelligent distribution
   */
  submitWorkload(workloadConfig: {
    name: string;
    type: Workload['type'];
    priority: Workload['priority'];
    requirements: Workload['requirements'];
    constraints?: Workload['constraints'];
  }): Observable<WorkloadDistribution> {

    const workload: Workload = {
      id: `workload_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`,
      name: workloadConfig.name,
      type: workloadConfig.type,
      priority: workloadConfig.priority,
      requirements: workloadConfig.requirements,
      constraints: workloadConfig.constraints || { securityLevel: 'standard' },
      status: 'queued',
      progress: 0
    };

    // Add to workloads
    const current = this.workloadsSubject.value;
    this.workloadsSubject.next([...current, workload]);

    // Get intelligent distribution
    return this.getOptimalDistribution(workload).pipe(
      tap(distribution => {
        workload.status = 'scheduled';
        workload.assignedTo = distribution.assignedNode;
        workload.startTime = distribution.estimatedStartTime;

        // Update workload
        const updatedWorkloads = this.workloadsSubject.value;
        const workloadIndex = updatedWorkloads.findIndex(w => w.id === workload.id);
        if (workloadIndex >= 0) {
          updatedWorkloads[workloadIndex] = workload;
          this.workloadsSubject.next([...updatedWorkloads]);
        }

        // Store distribution
        const currentDistributions = this.distributionsSubject.value;
        this.distributionsSubject.next([...currentDistributions, distribution]);
      }),
      catchError(error => {
        workload.status = 'failed';
        console.error('Failed to distribute workload:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Get optimal workload distribution
   */
  private getOptimalDistribution(workload: Workload): Observable<WorkloadDistribution> {
    return new Observable(subscriber => {
      console.log(`🎯 Finding optimal distribution for workload: ${workload.name}`);

      // Get available nodes
      const availableNodes = this.workerNodesSubject.value.filter(node =>
        node.status === 'available' && this.canHandleWorkload(node, workload)
      );

      if (availableNodes.length === 0) {
        subscriber.error(new Error('No available nodes can handle this workload'));
        return;
      }

      // Use intelligent load balancing
      const distribution = this.loadBalancer.distributeWorkload(workload, availableNodes);

      subscriber.next(distribution);
      subscriber.complete();
    });
  }

  /**
   * Check if node can handle workload
   */
  private canHandleWorkload(node: WorkerNode, workload: Workload): boolean {
    // Check capacity
    if (node.currentLoad.cpu + workload.requirements.cpu > node.capacity.cpu) return false;
    if (node.currentLoad.memory + workload.requirements.memory > node.capacity.memory) return false;
    if (node.currentLoad.storage + workload.requirements.storage > node.capacity.storage) return false;

    // Check specializations
    if (workload.type === 'computation' && !node.specializations.includes('computation')) return false;
    if (workload.type === 'memory' && !node.specializations.includes('in-memory-processing')) return false;

    // Check security constraints
    if (workload.constraints.securityLevel === 'restricted' && node.reliability < 0.95) return false;

    return true;
  }

  /**
   * Start workload optimization
   */
  private startWorkloadOptimization(): void {
    interval(this.config.optimizationInterval).subscribe(() => {
      this.optimizeWorkloadDistribution();
    });
  }

  /**
   * Optimize workload distribution
   */
  private optimizeWorkloadDistribution(): void {
    if (this.isOptimizingSubject.value) return;

    this.isOptimizingSubject.next(true);

    const workloads = this.workloadsSubject.value;
    const nodes = this.workerNodesSubject.value;

    // Find optimization opportunities
    this.findOptimizationOpportunities(workloads, nodes).subscribe(opportunities => {
      opportunities.forEach(opportunity => {
        this.applyOptimization(opportunity);
      });

      this.isOptimizingSubject.next(false);
    });
  }

  /**
   * Find optimization opportunities
   */
  private findOptimizationOpportunities(workloads: Workload[], nodes: WorkerNode[]): Observable<Array<{
    type: 'redistribution' | 'scaling' | 'migration';
    workloadId: string;
    currentNode: string;
    targetNode: string;
    expectedImprovement: number;
    reasoning: string;
  }>> {
    return new Observable(subscriber => {
      const opportunities: Array<{
        type: 'redistribution' | 'scaling' | 'migration';
        workloadId: string;
        currentNode: string;
        targetNode: string;
        expectedImprovement: number;
        reasoning: string;
      }> = [];

      // Analyze current distribution
      workloads.filter(w => w.status === 'running').forEach(workload => {
        if (workload.assignedTo && workload.metrics) {
          const currentNode = nodes.find(n => n.id === workload.assignedTo);
          if (currentNode) {
            // Check if workload would perform better elsewhere
            const betterNode = this.findBetterNode(workload, nodes, currentNode);
            if (betterNode) {
              opportunities.push({
                type: 'migration',
                workloadId: workload.id,
                currentNode: currentNode.id,
                targetNode: betterNode.id,
                expectedImprovement: this.calculateImprovement(workload, currentNode, betterNode),
                reasoning: `Better resource utilization and performance on ${betterNode.name}`
              });
            }
          }
        }
      });

      subscriber.next(opportunities);
      subscriber.complete();
    });
  }

  /**
   * Find better node for workload
   */
  private findBetterNode(workload: Workload, nodes: WorkerNode[], currentNode: WorkerNode): WorkerNode | null {
    return nodes
      .filter(node => node.id !== currentNode.id && node.status === 'available')
      .filter(node => this.canHandleWorkload(node, workload))
      .sort((a, b) => {
        const scoreA = this.calculateNodeScore(workload, a);
        const scoreB = this.calculateNodeScore(workload, b);
        return scoreB - scoreA;
      })[0] || null;
  }

  /**
   * Calculate node score for workload
   */
  private calculateNodeScore(workload: Workload, node: WorkerNode): number {
    let score = 0;

    // Resource efficiency score
    const cpuEfficiency = 1 - (node.currentLoad.cpu / node.capacity.cpu);
    const memoryEfficiency = 1 - (node.currentLoad.memory / node.capacity.memory);
    score += (cpuEfficiency + memoryEfficiency) / 2 * 40;

    // Specialization match score
    const specializationMatch = workload.type === 'computation' && node.specializations.includes('computation') ? 30 :
                              workload.type === 'memory' && node.specializations.includes('in-memory-processing') ? 30 : 10;
    score += specializationMatch;

    // Location and latency score
    if (workload.constraints.preferredLocation && node.location === workload.constraints.preferredLocation) {
      score += 20;
    }

    // Reliability score
    score += node.reliability * 10;

    return score;
  }

  /**
   * Calculate improvement from migration
   */
  private calculateImprovement(workload: Workload, currentNode: WorkerNode, targetNode: WorkerNode): number {
    const currentScore = this.calculateNodeScore(workload, currentNode);
    const targetScore = this.calculateNodeScore(workload, targetNode);

    return targetScore - currentScore;
  }

  /**
   * Apply optimization
   */
  private applyOptimization(opportunity: any): void {
    console.log(`Applying optimization: ${opportunity.type} for workload ${opportunity.workloadId}`);

    // Update workload assignment
    const workloads = this.workloadsSubject.value;
    const workload = workloads.find(w => w.id === opportunity.workloadId);

    if (workload) {
      workload.assignedTo = opportunity.targetNode;

      const updatedWorkloads = this.workloadsSubject.value;
      const workloadIndex = updatedWorkloads.findIndex(w => w.id === workload.id);
      if (workloadIndex >= 0) {
        updatedWorkloads[workloadIndex] = workload;
        this.workloadsSubject.next([...updatedWorkloads]);
      }
    }
  }

  /**
   * Set up predictive scheduling
   */
  private setupPredictiveScheduling(): void {
    // Analyze workload patterns and predict future needs
    interval(60000).subscribe(() => {
      this.performPredictiveScheduling();
    });
  }

  /**
   * Perform predictive scheduling
   */
  private performPredictiveScheduling(): void {
    if (!this.config.enablePredictiveScheduling) return;

    this.predictiveScheduler.analyzeWorkloadPatterns().subscribe(prediction => {
      if (prediction.requiresScaling) {
        this.scaleResourcesPredictively(prediction);
      }
    });
  }

  /**
   * Scale resources based on predictions
   */
  private scaleResourcesPredictively(prediction: any): void {
    console.log('📈 Scaling resources based on prediction:', prediction);

    // Implement predictive scaling
    if (prediction.expectedLoad > 80) {
      this.requestAdditionalResources(prediction.resourceType);
    }
  }

  /**
   * Request additional resources
   */
  private requestAdditionalResources(resourceType: string): void {
    console.log(`Requesting additional ${resourceType} resources...`);

    // In a real implementation, this would:
    // 1. Request new worker nodes
    // 2. Scale cloud resources
    // 3. Allocate additional capacity
  }

  /**
   * Set up fault tolerance
   */
  private setupFaultTolerance(): void {
    // Monitor for failures and implement recovery
    interval(15000).subscribe(() => {
      this.checkFaultTolerance();
    });
  }

  /**
   * Check fault tolerance and handle failures
   */
  private checkFaultTolerance(): void {
    const workloads = this.workloadsSubject.value;
    const nodes = this.workerNodesSubject.value;

    // Check for failed workloads
    const failedWorkloads = workloads.filter(w => w.status === 'failed');
    failedWorkloads.forEach(workload => {
      if (workload.metrics && workload.metrics.retryCount < this.config.maxRetries) {
        this.retryWorkload(workload);
      }
    });

    // Check for unresponsive nodes
    nodes.filter(node => node.status === 'busy').forEach(node => {
      if (Date.now() - node.lastHealthCheck.getTime() > 60000) {
        this.handleNodeFailure(node);
      }
    });
  }

  /**
   * Retry failed workload
   */
  private retryWorkload(workload: Workload): void {
    console.log(`Retrying workload: ${workload.name}`);

    workload.status = 'queued';
    workload.metrics!.retryCount++;

    const current = this.workloadsSubject.value;
    const updated = current.map(w => w.id === workload.id ? workload : w);
    this.workloadsSubject.next(updated);
  }

  /**
   * Handle node failure
   */
  private handleNodeFailure(node: WorkerNode): void {
    console.warn(`Node ${node.name} appears unresponsive`);

    // Mark node as offline
    node.status = 'offline';

    // Redistribute workloads from failed node
    const workloads = this.workloadsSubject.value;
    const affectedWorkloads = workloads.filter(w => w.assignedTo === node.id && w.status === 'running');

    affectedWorkloads.forEach(workload => {
      workload.status = 'queued';
      workload.assignedTo = undefined;

      // Attempt to redistribute
      this.getOptimalDistribution(workload).subscribe(distribution => {
        workload.assignedTo = distribution.assignedNode;
        workload.status = 'scheduled';
      });
    });

    this.workerNodesSubject.next([...this.workerNodesSubject.value]);
  }

  /**
   * Get workload statistics
   */
  getWorkloadStats(): Observable<{
    totalWorkloads: number;
    queuedWorkloads: number;
    runningWorkloads: number;
    completedWorkloads: number;
    failedWorkloads: number;
    averageExecutionTime: number;
    systemEfficiency: number;
  }> {
    return new Observable(subscriber => {
      const workloads = this.workloadsSubject.value;

      const stats = {
        totalWorkloads: workloads.length,
        queuedWorkloads: workloads.filter(w => w.status === 'queued').length,
        runningWorkloads: workloads.filter(w => w.status === 'running').length,
        completedWorkloads: workloads.filter(w => w.status === 'completed').length,
        failedWorkloads: workloads.filter(w => w.status === 'failed').length,
        averageExecutionTime: this.calculateAverageExecutionTime(workloads),
        systemEfficiency: this.calculateSystemEfficiency()
      };

      subscriber.next(stats);
      subscriber.complete();
    });
  }

  /**
   * Calculate average execution time
   */
  private calculateAverageExecutionTime(workloads: Workload[]): number {
    const completedWorkloads = workloads.filter(w => w.status === 'completed' && w.startTime && w.endTime);
    if (completedWorkloads.length === 0) return 0;

    const totalTime = completedWorkloads.reduce((sum, w) => {
      return sum + (w.endTime!.getTime() - w.startTime!.getTime());
    }, 0);

    return totalTime / completedWorkloads.length;
  }

  /**
   * Calculate system efficiency
   */
  private calculateSystemEfficiency(): number {
    const nodes = this.workerNodesSubject.value;
    const workloads = this.workloadsSubject.value;

    if (nodes.length === 0) return 0;

    // Calculate resource utilization efficiency
    const totalCapacity = nodes.reduce((sum, node) => sum + node.capacity.cpu, 0);
    const totalLoad = nodes.reduce((sum, node) => sum + node.currentLoad.cpu, 0);

    const utilizationRate = totalLoad / totalCapacity;

    // Calculate workload completion rate
    const completedRate = workloads.filter(w => w.status === 'completed').length / workloads.length;

    return (utilizationRate * 0.6 + completedRate * 0.4) * 100;
  }

  /**
   * Update worker node status
   */
  updateNodeStatus(nodeId: string, status: WorkerNode['status']): void {
    const nodes = this.workerNodesSubject.value;
    const node = nodes.find(n => n.id === nodeId);

    if (node) {
      node.status = status;
      node.lastHealthCheck = new Date();
      this.workerNodesSubject.next([...nodes]);
    }
  }

  /**
   * Get optimal node for workload type
   */
  getOptimalNodeForWorkload(workloadType: Workload['type']): WorkerNode | null {
    const nodes = this.workerNodesSubject.value.filter(node => node.status === 'available');

    return nodes.sort((a, b) => {
      const scoreA = this.calculateNodeScoreForType(a, workloadType);
      const scoreB = this.calculateNodeScoreForType(b, workloadType);
      return scoreB - scoreA;
    })[0] || null;
  }

  /**
   * Calculate node score for specific workload type
   */
  private calculateNodeScoreForType(node: WorkerNode, workloadType: Workload['type']): number {
    let score = 0;

    // Base capacity score
    const availableCpu = node.capacity.cpu - node.currentLoad.cpu;
    const availableMemory = node.capacity.memory - node.currentLoad.memory;
    score += (availableCpu / node.capacity.cpu) * 30;
    score += (availableMemory / node.capacity.memory) * 30;

    // Specialization bonus
    switch (workloadType) {
      case 'computation':
        if (node.specializations.includes('computation')) score += 25;
        break;
      case 'memory':
        if (node.specializations.includes('in-memory-processing')) score += 25;
        break;
      case 'io':
        if (node.specializations.includes('data-storage')) score += 25;
        break;
    }

    // Reliability bonus
    score += node.reliability * 15;

    return score;
  }
}

/**
 * Intelligent Load Balancer
 */
class IntelligentLoadBalancer {
  distributeWorkload(workload: Workload, nodes: WorkerNode[]): WorkloadDistribution {
    // Find best node using AI-optimized algorithm
    const bestNode = nodes.sort((a, b) => {
      const scoreA = this.calculateNodeFitness(a, workload);
      const scoreB = this.calculateNodeFitness(b, workload);
      return scoreB - scoreA;
    })[0];

    // Generate alternative options
    const alternativeNodes = nodes
      .filter(node => node.id !== bestNode.id)
      .sort((a, b) => {
        const scoreA = this.calculateNodeFitness(a, workload);
        const scoreB = this.calculateNodeFitness(b, workload);
        return scoreB - scoreA;
      })
      .slice(0, 2)
      .map(node => ({
        nodeId: node.id,
        confidence: this.calculateNodeFitness(node, workload) / 100,
        reason: `Good alternative with ${(this.calculateNodeFitness(node, workload)).toFixed(1)} fitness score`
      }));

    return {
      workloadId: workload.id,
      assignedNode: bestNode.id,
      reasoning: `Selected ${bestNode.name} with ${(this.calculateNodeFitness(bestNode, workload)).toFixed(1)} fitness score`,
      confidence: this.calculateNodeFitness(bestNode, workload) / 100,
      estimatedStartTime: new Date(Date.now() + (bestNode.currentLoad.cpu / bestNode.capacity.cpu) * 10000),
      estimatedCompletionTime: new Date(Date.now() + workload.requirements.expectedDuration + 5000),
      alternativeNodes
    };
  }

  private calculateNodeFitness(node: WorkerNode, workload: Workload): number {
    let fitness = 0;

    // Resource availability (40%)
    const cpuAvailability = (node.capacity.cpu - node.currentLoad.cpu) / node.capacity.cpu;
    const memoryAvailability = (node.capacity.memory - node.currentLoad.memory) / node.capacity.memory;
    fitness += (cpuAvailability + memoryAvailability) / 2 * 40;

    // Specialization match (30%)
    const specializationMatch = this.calculateSpecializationMatch(node, workload);
    fitness += specializationMatch * 30;

    // Location preference (15%)
    if (workload.constraints.preferredLocation && node.location === workload.constraints.preferredLocation) {
      fitness += 15;
    }

    // Reliability (15%)
    fitness += node.reliability * 15;

    return fitness;
  }

  private calculateSpecializationMatch(node: WorkerNode, workload: Workload): number {
    const workloadSpecializations: Record<Workload['type'], string[]> = {
      computation: ['computation', 'data-processing', 'ai-inference'],
      io: ['data-storage', 'backup'],
      network: ['api-serving', 'load-balancing'],
      memory: ['in-memory-processing', 'caching'],
      mixed: ['general-purpose']
    };

    const requiredSpecs = workloadSpecializations[workload.type] || [];
    const matchCount = requiredSpecs.filter(spec => node.specializations.includes(spec)).length;

    return matchCount / requiredSpecs.length;
  }
}

/**
 * Predictive Scheduler
 */
class PredictiveScheduler {
  analyzeWorkloadPatterns(): Observable<{
    requiresScaling: boolean;
    resourceType: string;
    expectedLoad: number;
    timeframe: string;
  }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        // Simulate pattern analysis
        const requiresScaling = Math.random() > 0.6;
        const resourceType = ['cpu', 'memory', 'storage'][Math.floor(Math.random() * 3)];
        const expectedLoad = Math.floor(Math.random() * 40) + 60;

        subscriber.next({
          requiresScaling,
          resourceType,
          expectedLoad,
          timeframe: 'next-hour'
        });
        subscriber.complete();
      }, 2000);
    });
  }
}

/**
 * Fault Tolerance Manager
 */
class FaultToleranceManager {
  handleFailure(failedComponent: string, error: any): void {
    console.error(`Fault tolerance: Handling failure in ${failedComponent}:`, error);

    // Implement fault tolerance strategies
    switch (failedComponent) {
      case 'worker-node':
        this.handleNodeFailure(error);
        break;
      case 'network':
        this.handleNetworkFailure(error);
        break;
      case 'storage':
        this.handleStorageFailure(error);
        break;
    }
  }

  private handleNodeFailure(error: any): void {
    // Redistribute workloads from failed node
    console.log('Redistributing workloads from failed node...');
  }

  private handleNetworkFailure(error: any): void {
    // Switch to alternative network paths
    console.log('Switching to alternative network paths...');
  }

  private handleStorageFailure(error: any): void {
    // Activate backup storage systems
    console.log('Activating backup storage systems...');
  }
}

/**
 * Performance Optimizer
 */
class PerformanceOptimizer {
  optimizeWorkloadDistribution(workloads: Workload[], nodes: WorkerNode[]): Array<{
    workloadId: string;
    optimization: string;
    expectedImprovement: number;
  }> {
    const optimizations: Array<{
      workloadId: string;
      optimization: string;
      expectedImprovement: number;
    }> = [];

    // Analyze for optimization opportunities
    workloads.forEach(workload => {
      if (workload.status === 'running' && workload.assignedTo) {
        const currentNode = nodes.find(n => n.id === workload.assignedTo);
        if (currentNode) {
          const optimization = this.findOptimization(workload, currentNode, nodes);
          if (optimization) {
            optimizations.push(optimization);
          }
        }
      }
    });

    return optimizations;
  }

  private findOptimization(workload: Workload, currentNode: WorkerNode, nodes: WorkerNode[]): {
    workloadId: string;
    optimization: string;
    expectedImprovement: number;
  } | null {
    // Find if there's a better node for this workload
    const betterNode = nodes.find(node =>
      node.id !== currentNode.id &&
      node.status === 'available' &&
      this.wouldPerformBetter(workload, node, currentNode)
    );

    if (betterNode) {
      return {
        workloadId: workload.id,
        optimization: `Migrate to ${betterNode.name}`,
        expectedImprovement: 15 // Percentage improvement
      };
    }

    return null;
  }

  private wouldPerformBetter(workload: Workload, newNode: WorkerNode, currentNode: WorkerNode): boolean {
    const newScore = this.calculateNodeScoreForWorkload(workload, newNode);
    const currentScore = this.calculateNodeScoreForWorkload(workload, currentNode);

    return newScore > currentScore + 10; // 10% improvement threshold
  }

  private calculateNodeScoreForWorkload(workload: Workload, node: WorkerNode): number {
    // Calculate how well this node suits the workload
    const resourceFit = (
      (node.capacity.cpu - node.currentLoad.cpu) / workload.requirements.cpu +
      (node.capacity.memory - node.currentLoad.memory) / workload.requirements.memory
    ) / 2;

    const specializationBonus = node.specializations.some(spec =>
      spec.includes(workload.type)
    ) ? 20 : 0;

    return resourceFit * 80 + specializationBonus;
  }
}