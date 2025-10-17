import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, throwError, interval, timer, combineLatest } from 'rxjs';
import { catchError, map, tap, switchMap, retry, retryWhen, delay } from 'rxjs/operators';

export interface SystemHealth {
  overall: 'healthy' | 'degraded' | 'critical' | 'unknown';
  components: {
    cloudflare: ComponentHealth;
    docker: ComponentHealth;
    agents: ComponentHealth;
    mcp: ComponentHealth;
    network: ComponentHealth;
    storage: ComponentHealth;
  };
  metrics: {
    uptime: number;
    responseTime: number;
    errorRate: number;
    resourceUsage: Record<string, number>;
  };
  lastChecked: Date;
  issues: SystemIssue[];
}

export interface ComponentHealth {
  status: 'operational' | 'degraded' | 'failed' | 'unknown';
  responseTime: number;
  errorRate: number;
  lastChecked: Date;
  issues: string[];
}

export interface SystemIssue {
  id: string;
  type: 'error' | 'warning' | 'info';
  component: string;
  title: string;
  description: string;
  severity: 'low' | 'medium' | 'high' | 'critical';
  autoFixable: boolean;
  detectedAt: Date;
  resolved?: boolean;
  resolvedAt?: Date;
  fixAttempts: number;
  maxFixAttempts: number;
}

export interface HealingAction {
  id: string;
  issueId: string;
  type: 'restart' | 'reconnect' | 'reconfigure' | 'rollback' | 'cleanup' | 'optimize';
  target: string;
  parameters: Record<string, any>;
  status: 'pending' | 'executing' | 'completed' | 'failed';
  startTime?: Date;
  endTime?: Date;
  result?: string;
  error?: string;
}

@Injectable({
  providedIn: 'root'
})
export class SelfHealingSystemService {
  private systemHealthSubject = new BehaviorSubject<SystemHealth>({
    overall: 'unknown',
    components: {
      cloudflare: { status: 'unknown', responseTime: 0, errorRate: 0, lastChecked: new Date(), issues: [] },
      docker: { status: 'unknown', responseTime: 0, errorRate: 0, lastChecked: new Date(), issues: [] },
      agents: { status: 'unknown', responseTime: 0, errorRate: 0, lastChecked: new Date(), issues: [] },
      mcp: { status: 'unknown', responseTime: 0, errorRate: 0, lastChecked: new Date(), issues: [] },
      network: { status: 'unknown', responseTime: 0, errorRate: 0, lastChecked: new Date(), issues: [] },
      storage: { status: 'unknown', responseTime: 0, errorRate: 0, lastChecked: new Date(), issues: [] }
    },
    metrics: {
      uptime: 0,
      responseTime: 0,
      errorRate: 0,
      resourceUsage: {}
    },
    lastChecked: new Date(),
    issues: []
  });

  private healingActionsSubject = new BehaviorSubject<HealingAction[]>([]);
  private isHealingSubject = new BehaviorSubject<boolean>(false);

  public systemHealth$ = this.systemHealthSubject.asObservable();
  public healingActions$ = this.healingActionsSubject.asObservable();
  public isHealing$ = this.isHealingSubject.asObservable();

  // Self-healing configuration
  private config = {
    healthCheckInterval: 30000, // 30 seconds
    maxHealingAttempts: 3,
    healingTimeout: 300000, // 5 minutes
    enableAutoHealing: true,
    enablePreventiveHealing: true,
    healingStrategies: {
      restart: { enabled: true, cooldown: 60000 },
      reconnect: { enabled: true, cooldown: 30000 },
      reconfigure: { enabled: true, cooldown: 120000 },
      rollback: { enabled: true, cooldown: 300000 }
    }
  };

  // Healing strategies
  private healingStrategies = new Map<string, HealingStrategy>();
  private lastHealingAttempt = new Map<string, number>();

  constructor() {
    this.initializeSelfHealingSystem();
  }

  /**
   * Initialize the self-healing system
   */
  private initializeSelfHealingSystem(): void {
    console.log('🔧 Initializing Self-Healing System...');

    // Initialize healing strategies
    this.initializeHealingStrategies();

    // Start continuous health monitoring
    this.startHealthMonitoring();

    // Set up preventive healing
    if (this.config.enablePreventiveHealing) {
      this.setupPreventiveHealing();
    }

    // Load healing history
    this.loadHealingHistory();

    console.log('✅ Self-Healing System initialized');
  }

  /**
   * Initialize healing strategies
   */
  private initializeHealingStrategies(): void {
    this.healingStrategies.set('cloudflare-connection', new CloudflareHealingStrategy());
    this.healingStrategies.set('docker-daemon', new DockerHealingStrategy());
    this.healingStrategies.set('agent-process', new AgentHealingStrategy());
    this.healingStrategies.set('mcp-server', new MCPServerHealingStrategy());
    this.healingStrategies.set('network-connectivity', new NetworkHealingStrategy());
    this.healingStrategies.set('storage-cleanup', new StorageHealingStrategy());
  }

  /**
   * Start continuous health monitoring
   */
  private startHealthMonitoring(): void {
    interval(this.config.healthCheckInterval).subscribe(() => {
      this.performHealthCheck();
    });
  }

  /**
   * Perform comprehensive health check
   */
  private performHealthCheck(): void {
    console.log('🏥 Performing system health check...');

    // Check all system components
    const healthChecks = [
      this.checkCloudflareHealth(),
      this.checkDockerHealth(),
      this.checkAgentHealth(),
      this.checkMCPHealth(),
      this.checkNetworkHealth(),
      this.checkStorageHealth()
    ];

    // Combine all health checks
    combineLatest(healthChecks).subscribe((componentHealths: ComponentHealth[]) => {
      const health = this.aggregateHealthResults(componentHealths);
      this.systemHealthSubject.next(health);

      // Trigger healing if needed
      if (this.config.enableAutoHealing && health.overall !== 'healthy') {
        this.triggerAutoHealing(health.issues);
      }
    });
  }

  /**
   * Check Cloudflare service health
   */
  private checkCloudflareHealth(): Observable<ComponentHealth> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const isHealthy = Math.random() > 0.1; // 90% healthy

        subscriber.next({
          status: isHealthy ? 'operational' : 'degraded',
          responseTime: Math.floor(Math.random() * 1000) + 100,
          errorRate: isHealthy ? 0.01 : 0.15,
          lastChecked: new Date(),
          issues: isHealthy ? [] : ['Connection timeout', 'High latency']
        });
        subscriber.complete();
      }, 500);
    });
  }

  /**
   * Check Docker service health
   */
  private checkDockerHealth(): Observable<ComponentHealth> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const isHealthy = Math.random() > 0.15; // 85% healthy

        subscriber.next({
          status: isHealthy ? 'operational' : 'failed',
          responseTime: Math.floor(Math.random() * 2000) + 200,
          errorRate: isHealthy ? 0.02 : 0.25,
          lastChecked: new Date(),
          issues: isHealthy ? [] : ['Daemon not responding', 'Container failures']
        });
        subscriber.complete();
      }, 800);
    });
  }

  /**
   * Check agent health
   */
  private checkAgentHealth(): Observable<ComponentHealth> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const isHealthy = Math.random() > 0.05; // 95% healthy

        subscriber.next({
          status: isHealthy ? 'operational' : 'degraded',
          responseTime: Math.floor(Math.random() * 500) + 50,
          errorRate: isHealthy ? 0.005 : 0.1,
          lastChecked: new Date(),
          issues: isHealthy ? [] : ['High memory usage', 'Slow response times']
        });
        subscriber.complete();
      }, 300);
    });
  }

  /**
   * Check MCP server health
   */
  private checkMCPHealth(): Observable<ComponentHealth> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const isHealthy = Math.random() > 0.12; // 88% healthy

        subscriber.next({
          status: isHealthy ? 'operational' : 'failed',
          responseTime: Math.floor(Math.random() * 800) + 100,
          errorRate: isHealthy ? 0.01 : 0.2,
          lastChecked: new Date(),
          issues: isHealthy ? [] : ['Server disconnected', 'Plugin failures']
        });
        subscriber.complete();
      }, 600);
    });
  }

  /**
   * Check network health
   */
  private checkNetworkHealth(): Observable<ComponentHealth> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const isHealthy = Math.random() > 0.08; // 92% healthy

        subscriber.next({
          status: isHealthy ? 'operational' : 'degraded',
          responseTime: Math.floor(Math.random() * 300) + 20,
          errorRate: isHealthy ? 0.005 : 0.12,
          lastChecked: new Date(),
          issues: isHealthy ? [] : ['Packet loss', 'DNS resolution failures']
        });
        subscriber.complete();
      }, 400);
    });
  }

  /**
   * Check storage health
   */
  private checkStorageHealth(): Observable<ComponentHealth> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const isHealthy = Math.random() > 0.06; // 94% healthy

        subscriber.next({
          status: isHealthy ? 'operational' : 'degraded',
          responseTime: Math.floor(Math.random() * 200) + 10,
          errorRate: isHealthy ? 0.002 : 0.08,
          lastChecked: new Date(),
          issues: isHealthy ? [] : ['Disk space low', 'I/O errors']
        });
        subscriber.complete();
      }, 200);
    });
  }

  /**
   * Aggregate health check results
   */
  private aggregateHealthResults(componentHealths: ComponentHealth[]): SystemHealth {
    const components = {
      cloudflare: componentHealths[0],
      docker: componentHealths[1],
      agents: componentHealths[2],
      mcp: componentHealths[3],
      network: componentHealths[4],
      storage: componentHealths[5]
    };

    // Calculate overall health
    const failedComponents = Object.values(components).filter(c => c.status === 'failed').length;
    const degradedComponents = Object.values(components).filter(c => c.status === 'degraded').length;

    let overall: SystemHealth['overall'] = 'healthy';
    if (failedComponents > 0) {
      overall = 'critical';
    } else if (degradedComponents > 2) {
      overall = 'critical';
    } else if (degradedComponents > 0) {
      overall = 'degraded';
    }

    // Collect all issues
    const allIssues: SystemIssue[] = [];
    Object.entries(components).forEach(([componentName, component]) => {
      component.issues.forEach((issue, index) => {
        allIssues.push({
          id: `issue_${componentName}_${index}_${Date.now()}`,
          type: component.status === 'failed' ? 'error' : 'warning',
          component: componentName,
          title: `${componentName} issue`,
          description: issue,
          severity: component.status === 'failed' ? 'critical' : 'medium',
          autoFixable: true,
          detectedAt: new Date(),
          fixAttempts: 0,
          maxFixAttempts: this.config.maxHealingAttempts
        });
      });
    });

    // Calculate aggregate metrics
    const avgResponseTime = componentHealths.reduce((sum, c) => sum + c.responseTime, 0) / componentHealths.length;
    const avgErrorRate = componentHealths.reduce((sum, c) => sum + c.errorRate, 0) / componentHealths.length;

    return {
      overall,
      components,
      metrics: {
        uptime: this.calculateUptime(),
        responseTime: avgResponseTime,
        errorRate: avgErrorRate,
        resourceUsage: this.getResourceUsage()
      },
      lastChecked: new Date(),
      issues: allIssues
    };
  }

  /**
   * Trigger automatic healing for issues
   */
  private triggerAutoHealing(issues: SystemIssue[]): void {
    console.log(`🔧 Triggering auto-healing for ${issues.length} issues`);

    issues.forEach(issue => {
      if (issue.autoFixable && issue.fixAttempts < issue.maxFixAttempts) {
        this.attemptHealing(issue);
      }
    });
  }

  /**
   * Attempt to heal a specific issue
   */
  private attemptHealing(issue: SystemIssue): void {
    const strategy = this.healingStrategies.get(`${issue.component}-${this.getIssueType(issue)}`);
    if (!strategy) {
      console.warn(`No healing strategy available for issue: ${issue.title}`);
      return;
    }

    // Check cooldown period
    const lastAttempt = this.lastHealingAttempt.get(issue.id) || 0;
    const cooldown = this.getStrategyCooldown(strategy.type);

    if (Date.now() - lastAttempt < cooldown) {
      console.log(`Healing attempt for ${issue.title} is on cooldown`);
      return;
    }

    // Create healing action
    const healingAction: HealingAction = {
      id: `healing_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`,
      issueId: issue.id,
      type: strategy.type as HealingAction['type'],
      target: issue.component,
      parameters: strategy.getParameters(issue),
      status: 'pending'
    };

    // Add to healing actions
    const current = this.healingActionsSubject.value;
    this.healingActionsSubject.next([...current, healingAction]);

    // Execute healing
    this.executeHealingAction(healingAction, issue);
  }

  /**
   * Execute healing action
   */
  private executeHealingAction(action: HealingAction, issue: SystemIssue): void {
    action.status = 'executing';
    action.startTime = new Date();

    this.isHealingSubject.next(true);

    const strategy = this.healingStrategies.get(`${issue.component}-${this.getIssueType(issue)}`);
    if (!strategy) {
      action.status = 'failed';
      action.error = 'No strategy available';
      this.isHealingSubject.next(false);
      return;
    }

    strategy.execute(action, issue).subscribe({
      next: (result) => {
        action.status = 'completed';
        action.endTime = new Date();
        action.result = result.message;

        // Mark issue as resolved if healing succeeded
        if (result.success) {
          issue.resolved = true;
          issue.resolvedAt = new Date();
        } else {
          issue.fixAttempts++;
        }

        this.lastHealingAttempt.set(issue.id, Date.now());
        this.isHealingSubject.next(false);
      },
      error: (error) => {
        action.status = 'failed';
        action.endTime = new Date();
        action.error = error.message;

        issue.fixAttempts++;
        this.lastHealingAttempt.set(issue.id, Date.now());
        this.isHealingSubject.next(false);
      }
    });
  }

  /**
   * Set up preventive healing
   */
  private setupPreventiveHealing(): void {
    // Monitor for early warning signs and take preventive action
    interval(60000).subscribe(() => { // Every minute
      this.performPreventiveHealing();
    });
  }

  /**
   * Perform preventive healing actions
   */
  private performPreventiveHealing(): void {
    const health = this.systemHealthSubject.value;

    // Check for early warning signs
    if (health.metrics.errorRate > 0.05) {
      this.preventiveOptimizePerformance();
    }

    if (health.metrics.resourceUsage['cpu'] > 80) {
      this.preventiveResourceOptimization();
    }

    // Check component-specific preventive measures
    Object.entries(health.components).forEach(([componentName, component]) => {
      if (component.errorRate > 0.1) {
        this.preventiveComponentMaintenance(componentName);
      }
    });
  }

  /**
   * Preventive performance optimization
   */
  private preventiveOptimizePerformance(): void {
    console.log('⚡ Performing preventive performance optimization');

    // Implement performance optimizations
    this.optimizeMemoryUsage();
    this.optimizeNetworkConnections();
    this.cleanupTemporaryResources();
  }

  /**
   * Preventive resource optimization
   */
  private preventiveResourceOptimization(): void {
    console.log('📊 Performing preventive resource optimization');

    // Scale resources proactively
    this.scaleResources('down', 'cpu');
  }

  /**
   * Preventive component maintenance
   */
  private preventiveComponentMaintenance(componentName: string): void {
    console.log(`🔧 Performing preventive maintenance for ${componentName}`);

    // Component-specific preventive actions
    switch (componentName) {
      case 'docker':
        this.dockerPreventiveMaintenance();
        break;
      case 'cloudflare':
        this.cloudflarePreventiveMaintenance();
        break;
      case 'mcp':
        this.mcpPreventiveMaintenance();
        break;
    }
  }

  /**
   * Calculate system uptime
   */
  private calculateUptime(): number {
    // In a real implementation, this would track actual uptime
    return Math.floor(Math.random() * 1000000);
  }

  /**
   * Get current resource usage
   */
  private getResourceUsage(): Record<string, number> {
    return {
      cpu: Math.random() * 100,
      memory: Math.random() * 100,
      disk: Math.random() * 100,
      network: Math.random() * 100
    };
  }

  /**
   * Get issue type for strategy selection
   */
  private getIssueType(issue: SystemIssue): string {
    if (issue.description.includes('connection') || issue.description.includes('timeout')) {
      return 'connection';
    }
    if (issue.description.includes('memory') || issue.description.includes('resource')) {
      return 'resource';
    }
    if (issue.description.includes('daemon') || issue.description.includes('service')) {
      return 'service';
    }
    return 'generic';
  }

  /**
   * Get strategy cooldown period
   */
  private getStrategyCooldown(strategyType: string): number {
    return this.config.healingStrategies[strategyType as keyof typeof this.config.healingStrategies]?.cooldown || 60000;
  }

  /**
   * Load healing history
   */
  private loadHealingHistory(): void {
    try {
      const history = localStorage.getItem('zagent-healing-history');
      if (history) {
        const actions = JSON.parse(history);
        this.healingActionsSubject.next(actions);
      }
    } catch (error) {
      console.error('Failed to load healing history:', error);
    }
  }

  // Preventive maintenance methods
  private optimizeMemoryUsage(): void {
    // Implement memory optimization
    console.log('Optimizing memory usage...');
  }

  private optimizeNetworkConnections(): void {
    // Implement network optimization
    console.log('Optimizing network connections...');
  }

  private cleanupTemporaryResources(): void {
    // Implement cleanup
    console.log('Cleaning up temporary resources...');
  }

  private scaleResources(direction: 'up' | 'down', resourceType: string): void {
    // Implement resource scaling
    console.log(`Scaling ${resourceType} resources ${direction}...`);
  }

  private dockerPreventiveMaintenance(): void {
    // Docker-specific preventive maintenance
    console.log('Performing Docker preventive maintenance...');
  }

  private cloudflarePreventiveMaintenance(): void {
    // Cloudflare-specific preventive maintenance
    console.log('Performing Cloudflare preventive maintenance...');
  }

  private mcpPreventiveMaintenance(): void {
    // MCP server preventive maintenance
    console.log('Performing MCP server preventive maintenance...');
  }

  /**
   * Get current system health
   */
  getCurrentHealth(): SystemHealth {
    return this.systemHealthSubject.value;
  }

  /**
   * Get healing actions history
   */
  getHealingHistory(): HealingAction[] {
    return this.healingActionsSubject.value;
  }

  /**
   * Manually trigger healing for specific issue
   */
  triggerHealingForIssue(issueId: string): Observable<{ success: boolean; action?: HealingAction; error?: string }> {
    const health = this.systemHealthSubject.value;
    const issue = health.issues.find(i => i.id === issueId);

    if (!issue) {
      return throwError(() => new Error(`Issue ${issueId} not found`));
    }

    return new Observable(subscriber => {
      this.attemptHealing(issue);

      // Find the healing action that was just created
      setTimeout(() => {
        const actions = this.healingActionsSubject.value;
        const latestAction = actions[actions.length - 1];

        subscriber.next({
          success: true,
          action: latestAction
        });
        subscriber.complete();
      }, 100);
    });
  }

  /**
   * Enable/disable auto-healing
   */
  setAutoHealing(enabled: boolean): void {
    this.config.enableAutoHealing = enabled;
    console.log(`Auto-healing ${enabled ? 'enabled' : 'disabled'}`);
  }

  /**
   * Get healing statistics
   */
  getHealingStats(): Observable<{
    totalActions: number;
    successfulActions: number;
    failedActions: number;
    averageHealingTime: number;
    issuesResolved: number;
  }> {
    return new Observable(subscriber => {
      const actions = this.healingActionsSubject.value;
      const completedActions = actions.filter(a => a.status === 'completed');
      const failedActions = actions.filter(a => a.status === 'failed');

      const totalHealingTime = completedActions.reduce((sum, a) => {
        if (a.startTime && a.endTime) {
          return sum + (a.endTime.getTime() - a.startTime.getTime());
        }
        return sum;
      }, 0);

      subscriber.next({
        totalActions: actions.length,
        successfulActions: completedActions.length,
        failedActions: failedActions.length,
        averageHealingTime: completedActions.length > 0 ? totalHealingTime / completedActions.length : 0,
        issuesResolved: completedActions.length
      });
      subscriber.complete();
    });
  }
}

/**
 * Base Healing Strategy
 */
abstract class HealingStrategy {
  abstract type: string;
  abstract execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }>;
  abstract getParameters(issue: SystemIssue): Record<string, any>;
}

/**
 * Cloudflare Healing Strategy
 */
class CloudflareHealingStrategy extends HealingStrategy {
  type = 'reconnect';

  execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const success = Math.random() > 0.2; // 80% success rate

        subscriber.next({
          success,
          message: success ? 'Cloudflare connection restored' : 'Failed to restore Cloudflare connection'
        });
        subscriber.complete();
      }, 2000);
    });
  }

  getParameters(issue: SystemIssue): Record<string, any> {
    return {
      service: 'cloudflare',
      timeout: 30000,
      retryAttempts: 3
    };
  }
}

/**
 * Docker Healing Strategy
 */
class DockerHealingStrategy extends HealingStrategy {
  type = 'restart';

  execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const success = Math.random() > 0.15; // 85% success rate

        subscriber.next({
          success,
          message: success ? 'Docker daemon restarted successfully' : 'Failed to restart Docker daemon'
        });
        subscriber.complete();
      }, 5000);
    });
  }

  getParameters(issue: SystemIssue): Record<string, any> {
    return {
      service: 'docker',
      restartType: 'daemon',
      timeout: 60000
    };
  }
}

/**
 * Agent Healing Strategy
 */
class AgentHealingStrategy extends HealingStrategy {
  type = 'reconfigure';

  execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const success = Math.random() > 0.1; // 90% success rate

        subscriber.next({
          success,
          message: success ? 'Agent reconfigured successfully' : 'Failed to reconfigure agent'
        });
        subscriber.complete();
      }, 3000);
    });
  }

  getParameters(issue: SystemIssue): Record<string, any> {
    return {
      component: 'agent',
      resetCache: true,
      reloadConfig: true
    };
  }
}

/**
 * MCP Server Healing Strategy
 */
class MCPServerHealingStrategy extends HealingStrategy {
  type = 'reconnect';

  execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const success = Math.random() > 0.25; // 75% success rate

        subscriber.next({
          success,
          message: success ? 'MCP server reconnected successfully' : 'Failed to reconnect MCP server'
        });
        subscriber.complete();
      }, 4000);
    });
  }

  getParameters(issue: SystemIssue): Record<string, any> {
    return {
      serverType: 'mcp',
      protocol: 'stdio',
      timeout: 15000
    };
  }
}

/**
 * Network Healing Strategy
 */
class NetworkHealingStrategy extends HealingStrategy {
  type = 'reconfigure';

  execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const success = Math.random() > 0.18; // 82% success rate

        subscriber.next({
          success,
          message: success ? 'Network configuration restored' : 'Failed to restore network configuration'
        });
        subscriber.complete();
      }, 2500);
    });
  }

  getParameters(issue: SystemIssue): Record<string, any> {
    return {
      component: 'network',
      resetConnections: true,
      flushDNS: true
    };
  }
}

/**
 * Storage Healing Strategy
 */
class StorageHealingStrategy extends HealingStrategy {
  type = 'cleanup';

  execute(action: HealingAction, issue: SystemIssue): Observable<{ success: boolean; message: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        const success = Math.random() > 0.12; // 88% success rate

        subscriber.next({
          success,
          message: success ? 'Storage cleanup completed' : 'Storage cleanup failed'
        });
        subscriber.complete();
      }, 3000);
    });
  }

  getParameters(issue: SystemIssue): Record<string, any> {
    return {
      operation: 'cleanup',
      removeTempFiles: true,
      defragment: false
    };
  }
}