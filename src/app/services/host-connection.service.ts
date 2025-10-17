import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, throwError, interval } from 'rxjs';
import { catchError, map, tap } from 'rxjs/operators';

export interface Host {
  id: string;
  name: string;
  hostname: string;
  port: number;
  username: string;
  connectionType: 'ssh' | 'docker' | 'kubernetes' | 'local';
  status: 'connected' | 'disconnected' | 'error' | 'connecting';
  os: string;
  architecture: string;
  uptime: number;
  cpu: number;
  memory: number;
  disk: number;
  lastSeen: Date;
  tags: string[];
  capabilities: string[];
  projects: string[];
  zeroTrustEnabled: boolean;
}

export interface SSHConnection {
  id: string;
  hostId: string;
  status: 'connected' | 'disconnected' | 'error';
  connectedAt?: Date;
  lastActivity?: Date;
  sessionId?: string;
}

export interface CommandResult {
  success: boolean;
  output: string;
  error?: string;
  executionTime: number;
  exitCode: number;
}

export interface FileTransfer {
  id: string;
  hostId: string;
  direction: 'upload' | 'download';
  localPath: string;
  remotePath: string;
  status: 'pending' | 'transferring' | 'completed' | 'failed';
  progress: number;
  size: number;
  transferred: number;
}

@Injectable({
  providedIn: 'root'
})
export class HostConnectionService {
  private hostsSubject = new BehaviorSubject<Host[]>([]);
  private connectionsSubject = new BehaviorSubject<SSHConnection[]>([]);
  private transfersSubject = new BehaviorSubject<FileTransfer[]>([]);

  public hosts$ = this.hostsSubject.asObservable();
  public connections$ = this.connectionsSubject.asObservable();
  public transfers$ = this.transfersSubject.asObservable();

  // Connection management
  private activeConnections = new Map<string, any>();
  private connectionMonitor?: number;

  constructor() {
    this.initializeHostConnectionService();
  }

  /**
   * Initialize the host connection service
   */
  private initializeHostConnectionService(): void {
    console.log('🌐 Initializing Host Connection Service...');

    // Load saved hosts
    this.loadSavedHosts();

    // Set up connection monitoring
    this.setupConnectionMonitoring();

    console.log('✅ Host Connection Service initialized');
  }

  /**
   * Load saved hosts from storage
   */
  private loadSavedHosts(): void {
    try {
      const savedHosts = localStorage.getItem('zagent-hosts');
      if (savedHosts) {
        const hosts = JSON.parse(savedHosts);
        this.hostsSubject.next(hosts);
      }
    } catch (error) {
      console.error('Failed to load saved hosts:', error);
    }
  }

  /**
   * Set up connection monitoring
   */
  private setupConnectionMonitoring(): void {
    // Monitor connection health every 30 seconds
    this.connectionMonitor = setInterval(() => {
      this.monitorConnections();
    }, 30000);
  }

  /**
   * Monitor active connections
   */
  private monitorConnections(): void {
    this.activeConnections.forEach((connection, hostId) => {
      this.checkConnectionHealth(hostId).subscribe({
        next: (healthy) => {
          if (!healthy) {
            console.warn(`Connection to host ${hostId} is unhealthy`);
          }
        },
        error: (error) => {
          console.error(`Connection check failed for host ${hostId}:`, error);
        }
      });
    });
  }

  /**
   * Check connection health
   */
  private checkConnectionHealth(hostId: string): Observable<boolean> {
    return new Observable(subscriber => {
      // Simulate connection health check
      setTimeout(() => {
        subscriber.next(Math.random() > 0.1); // 90% healthy
        subscriber.complete();
      }, 500);
    });
  }

  /**
   * Connect to host via SSH
   */
  connectToHost(hostConfig: {
    name: string;
    hostname: string;
    port?: number;
    username: string;
    authentication: {
      type: 'password' | 'privateKey';
      password?: string;
      privateKey?: string;
      passphrase?: string;
    };
    enableZeroTrust?: boolean;
  }): Observable<{ success: boolean; host?: Host; connection?: SSHConnection; error?: string }> {

    return new Observable(subscriber => {
      console.log(`Connecting to host: ${hostConfig.hostname} as ${hostConfig.username}`);

      // Simulate SSH connection process
      setTimeout(() => {
        try {
          const host: Host = {
            id: `host_${Date.now()}`,
            name: hostConfig.name,
            hostname: hostConfig.hostname,
            port: hostConfig.port || 22,
            username: hostConfig.username,
            connectionType: 'ssh',
            status: 'connected',
            os: 'Linux',
            architecture: 'x86_64',
            uptime: Math.floor(Math.random() * 1000000),
            cpu: Math.random() * 100,
            memory: Math.random() * 100,
            disk: Math.random() * 100,
            lastSeen: new Date(),
            tags: ['remote', 'linux'],
            capabilities: ['ssh', 'docker', 'git'],
            projects: [],
            zeroTrustEnabled: hostConfig.enableZeroTrust || false
          };

          const connection: SSHConnection = {
            id: `conn_${Date.now()}`,
            hostId: host.id,
            status: 'connected',
            connectedAt: new Date(),
            lastActivity: new Date()
          };

          // Store connection
          this.activeConnections.set(host.id, connection);

          // Add to hosts
          const current = this.hostsSubject.value;
          this.hostsSubject.next([...current, host]);

          // Add to connections
          const currentConnections = this.connectionsSubject.value;
          this.connectionsSubject.next([...currentConnections, connection]);

          // Save to storage
          this.saveHosts();

          subscriber.next({
            success: true,
            host: host,
            connection: connection
          });
          subscriber.complete();

        } catch (error: any) {
          subscriber.next({
            success: false,
            error: error.message
          });
          subscriber.complete();
        }
      }, 2000);
    });
  }

  /**
   * Execute command on remote host
   */
  executeCommand(hostId: string, command: string, workingDirectory?: string): Observable<CommandResult> {
    const connection = this.activeConnections.get(hostId);
    if (!connection) {
      return throwError(() => new Error(`No active connection to host ${hostId}`));
    }

    return new Observable(subscriber => {
      console.log(`Executing command on host ${hostId}: ${command}`);

      // Update connection activity
      connection.lastActivity = new Date();
      this.activeConnections.set(hostId, connection);

      // Simulate command execution
      setTimeout(() => {
        const success = Math.random() > 0.1; // 90% success rate
        const exitCode = success ? 0 : 1;

        subscriber.next({
          success,
          output: success ? `Command executed successfully: ${command}` : '',
          error: success ? undefined : 'Command failed',
          executionTime: Math.floor(Math.random() * 5000) + 500,
          exitCode
        });
        subscriber.complete();
      }, 1000);
    });
  }

  /**
   * Upload file to host
   */
  uploadFile(hostId: string, localPath: string, remotePath: string): Observable<FileTransfer> {
    const transfer: FileTransfer = {
      id: `transfer_${Date.now()}`,
      hostId,
      direction: 'upload',
      localPath,
      remotePath,
      status: 'pending',
      progress: 0,
      size: 0, // Would be calculated from file size
      transferred: 0
    };

    // Add to transfers
    const current = this.transfersSubject.value;
    this.transfersSubject.next([...current, transfer]);

    return this.performFileTransfer(transfer).pipe(
      tap(result => {
        if (result.success) {
          transfer.status = 'completed';
          transfer.progress = 100;
          transfer.transferred = transfer.size;
        } else {
          transfer.status = 'failed';
        }

        this.transfersSubject.next([...current, transfer]);
      }),
      map(() => transfer),
      catchError(error => {
        transfer.status = 'failed';
        this.transfersSubject.next([...current, transfer]);
        return throwError(() => error);
      })
    );
  }

  /**
   * Download file from host
   */
  downloadFile(hostId: string, remotePath: string, localPath: string): Observable<FileTransfer> {
    const transfer: FileTransfer = {
      id: `transfer_${Date.now()}`,
      hostId,
      direction: 'download',
      localPath,
      remotePath,
      status: 'pending',
      progress: 0,
      size: 0,
      transferred: 0
    };

    // Add to transfers
    const current = this.transfersSubject.value;
    this.transfersSubject.next([...current, transfer]);

    return this.performFileTransfer(transfer).pipe(
      tap(result => {
        if (result.success) {
          transfer.status = 'completed';
          transfer.progress = 100;
          transfer.transferred = transfer.size;
        } else {
          transfer.status = 'failed';
        }

        this.transfersSubject.next([...current, transfer]);
      }),
      map(() => transfer),
      catchError(error => {
        transfer.status = 'failed';
        this.transfersSubject.next([...current, transfer]);
        return throwError(() => error);
      })
    );
  }

  /**
   * Perform file transfer
   */
  private performFileTransfer(transfer: FileTransfer): Observable<{ success: boolean; error?: string }> {
    return new Observable(subscriber => {
      transfer.status = 'transferring';

      // Simulate file transfer with progress updates
      const progressInterval = setInterval(() => {
        transfer.progress += Math.random() * 20;
        if (transfer.progress >= 100) {
          transfer.progress = 100;
          clearInterval(progressInterval);
        }

        // Update transfer in the list
        const current = this.transfersSubject.value;
        const index = current.findIndex(t => t.id === transfer.id);
        if (index >= 0) {
          current[index] = transfer;
          this.transfersSubject.next([...current]);
        }
      }, 200);

      setTimeout(() => {
        clearInterval(progressInterval);
        subscriber.next({ success: true });
        subscriber.complete();
      }, 3000);
    });
  }

  /**
   * Deploy troubleshooting agent to host
   */
  deployTroubleshootingAgent(hostId: string, projectPath: string): Observable<{ success: boolean; agentId?: string; error?: string }> {
    const host = this.hostsSubject.value.find(h => h.id === hostId);
    if (!host) {
      return throwError(() => new Error(`Host ${hostId} not found`));
    }

    return new Observable(subscriber => {
      console.log(`Deploying troubleshooting agent to host ${host.name} for project ${projectPath}`);

      // Simulate agent deployment
      setTimeout(() => {
        const agentId = `agent_${Date.now()}`;

        // Update host capabilities
        if (!host.capabilities.includes('troubleshooting-agent')) {
          host.capabilities.push('troubleshooting-agent');
          const current = this.hostsSubject.value;
          const hostIndex = current.findIndex(h => h.id === hostId);
          if (hostIndex >= 0) {
            current[hostIndex] = host;
            this.hostsSubject.next([...current]);
          }
        }

        subscriber.next({
          success: true,
          agentId: agentId
        });
        subscriber.complete();
      }, 3000);
    });
  }

  /**
   * Get host system information
   */
  getHostInfo(hostId: string): Observable<any> {
    const host = this.hostsSubject.value.find(h => h.id === hostId);
    if (!host) {
      return throwError(() => new Error(`Host ${hostId} not found`));
    }

    return new Observable(subscriber => {
      // Simulate system info retrieval
      setTimeout(() => {
        subscriber.next({
          hostname: host.hostname,
          os: host.os,
          architecture: host.architecture,
          uptime: host.uptime,
          cpu: host.cpu,
          memory: host.memory,
          disk: host.disk,
          loadAverage: [Math.random(), Math.random(), Math.random()],
          processes: Math.floor(Math.random() * 200) + 50,
          users: Math.floor(Math.random() * 10) + 1
        });
        subscriber.complete();
      }, 1000);
    });
  }

  /**
   * List files on host
   */
  listFiles(hostId: string, path: string = '/'): Observable<any[]> {
    return new Observable(subscriber => {
      // Simulate directory listing
      setTimeout(() => {
        const files = [
          { name: '.', type: 'directory', size: 4096, modified: new Date() },
          { name: '..', type: 'directory', size: 4096, modified: new Date() },
          { name: 'app', type: 'directory', size: 4096, modified: new Date() },
          { name: 'config', type: 'directory', size: 4096, modified: new Date() },
          { name: 'package.json', type: 'file', size: 1234, modified: new Date() },
          { name: 'README.md', type: 'file', size: 567, modified: new Date() }
        ];

        subscriber.next(files);
        subscriber.complete();
      }, 800);
    });
  }

  /**
   * Disconnect from host
   */
  disconnectFromHost(hostId: string): Observable<boolean> {
    return new Observable(subscriber => {
      const connection = this.activeConnections.get(hostId);
      if (connection) {
        this.activeConnections.delete(hostId);

        // Update host status
        const hosts = this.hostsSubject.value;
        const host = hosts.find(h => h.id === hostId);
        if (host) {
          host.status = 'disconnected';
          host.lastSeen = new Date();
          this.hostsSubject.next([...hosts]);
        }

        // Remove from connections
        const connections = this.connectionsSubject.value;
        const filtered = connections.filter(c => c.hostId !== hostId);
        this.connectionsSubject.next(filtered);

        subscriber.next(true);
      } else {
        subscriber.next(false);
      }
      subscriber.complete();
    });
  }

  /**
   * Save hosts to storage
   */
  private saveHosts(): void {
    try {
      const hosts = this.hostsSubject.value;
      localStorage.setItem('zagent-hosts', JSON.stringify(hosts));
    } catch (error) {
      console.error('Failed to save hosts:', error);
    }
  }

  /**
   * Get active connections
   */
  getActiveConnections(): SSHConnection[] {
    return Array.from(this.activeConnections.values());
  }

  /**
   * Get host by ID
   */
  getHost(hostId: string): Host | null {
    return this.hostsSubject.value.find(h => h.id === hostId) || null;
  }

  /**
   * Test host connectivity
   */
  testConnection(hostConfig: {
    hostname: string;
    port?: number;
    username: string;
  }): Observable<{ success: boolean; responseTime: number; error?: string }> {
    return new Observable(subscriber => {
      const startTime = Date.now();

      setTimeout(() => {
        const responseTime = Date.now() - startTime;
        const success = Math.random() > 0.05; // 95% success rate

        subscriber.next({
          success,
          responseTime,
          error: success ? undefined : 'Connection timeout'
        });
        subscriber.complete();
      }, 1000);
    });
  }
}