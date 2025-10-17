import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, throwError, forkJoin } from 'rxjs';
import { catchError, map, tap, switchMap } from 'rxjs/operators';

export interface MCPServer {
  id: string;
  name: string;
  description: string;
  version: string;
  author: string;
  category: 'productivity' | 'development' | 'data' | 'ai' | 'cloud' | 'utilities';
  tags: string[];
  capabilities: string[];
  installationType: 'npm' | 'github' | 'url' | 'local';
  installationSource: string;
  icon?: string;
  rating: number;
  downloadCount: number;
  lastUpdated: Date;
  license: string;
  dependencies?: string[];
  configSchema?: Record<string, any>;
  status: 'available' | 'installed' | 'updating' | 'error';
  installedVersion?: string;
  installDate?: Date;
  settings?: Record<string, any>;
}

export interface Extension {
  id: string;
  name: string;
  description: string;
  version: string;
  author: string;
  type: 'ui' | 'backend' | 'integration' | 'theme' | 'tool';
  target: 'angular' | 'worker' | 'durable-object' | 'global';
  entryPoint: string;
  permissions: string[];
  icon?: string;
  rating: number;
  downloadCount: number;
  lastUpdated: Date;
  license: string;
  dependencies?: string[];
  configSchema?: Record<string, any>;
  status: 'available' | 'installed' | 'enabled' | 'disabled' | 'error';
  installedVersion?: string;
  installDate?: Date;
  settings?: Record<string, any>;
}

export interface MarketplaceStats {
  totalMCPServers: number;
  totalExtensions: number;
  totalDownloads: number;
  categories: Record<string, number>;
  lastUpdated: Date;
}

@Injectable({
  providedIn: 'root'
})
export class MCPMarketplaceService {
  private mcpServersSubject = new BehaviorSubject<MCPServer[]>([]);
  private extensionsSubject = new BehaviorSubject<Extension[]>([]);
  private installedMCPServersSubject = new BehaviorSubject<MCPServer[]>([]);
  private installedExtensionsSubject = new BehaviorSubject<Extension[]>([]);
  private marketplaceStatsSubject = new BehaviorSubject<MarketplaceStats>({
    totalMCPServers: 0,
    totalExtensions: 0,
    totalDownloads: 0,
    categories: {},
    lastUpdated: new Date()
  });

  // Public observables
  public mcpServers$ = this.mcpServersSubject.asObservable();
  public extensions$ = this.extensionsSubject.asObservable();
  public installedMCPServers$ = this.installedMCPServersSubject.asObservable();
  public installedExtensions$ = this.extensionsSubject.asObservable();
  public marketplaceStats$ = this.marketplaceStatsSubject.asObservable();

  // Marketplace configuration
  private config = {
    registryUrl: 'https://registry.mcp.dev',
    extensionRegistryUrl: 'https://extensions.mcp.dev',
    autoUpdate: true,
    enableAutoDiscovery: true,
    maxConcurrentInstallations: 3
  };

  // Plugin loader for dynamic extension loading
  private pluginLoader = new PluginLoader();
  private packageManager = new PackageManager();

  constructor() {
    this.initializeMarketplace();
  }

  /**
   * Initialize the MCP marketplace
   */
  private initializeMarketplace(): void {
    console.log('🏪 Initializing MCP Marketplace...');

    // Load marketplace data
    this.loadMarketplaceData();

    // Initialize auto-discovery
    if (this.config.enableAutoDiscovery) {
      this.startAutoDiscovery();
    }

    // Set up periodic updates
    this.setupPeriodicUpdates();

    console.log('✅ MCP Marketplace initialized');
  }

  /**
   * Load marketplace data from registry
   */
  private loadMarketplaceData(): void {
    // Load MCP servers
    this.loadMCPServers().subscribe(servers => {
      this.mcpServersSubject.next(servers);
      this.updateStats();
    });

    // Load extensions
    this.loadExtensions().subscribe(extensions => {
      this.extensionsSubject.next(extensions);
      this.updateStats();
    });

    // Load installed items
    this.loadInstalledItems();
  }

  /**
   * Load MCP servers from registry
   */
  private loadMCPServers(): Observable<MCPServer[]> {
    return new Observable(subscriber => {
      // In a real implementation, this would fetch from the MCP registry
      const mockServers: MCPServer[] = [
        {
          id: 'cloudflare-worker-manager',
          name: 'Cloudflare Worker Manager',
          description: 'Advanced Cloudflare Worker management and deployment automation',
          version: '2.1.0',
          author: 'Cloudflare Team',
          category: 'cloud',
          tags: ['cloudflare', 'workers', 'deployment', 'automation'],
          capabilities: ['worker-deployment', 'resource-management', 'auto-scaling'],
          installationType: 'npm',
          installationSource: '@cloudflare/worker-manager',
          icon: '⚡',
          rating: 4.8,
          downloadCount: 15420,
          lastUpdated: new Date('2024-01-15'),
          license: 'MIT',
          status: 'available'
        },
        {
          id: 'ai-code-generator',
          name: 'AI Code Generator',
          description: 'Generate code using AI with support for multiple languages and frameworks',
          version: '1.5.2',
          author: 'AI DevTools',
          category: 'ai',
          tags: ['ai', 'code-generation', 'productivity'],
          capabilities: ['code-generation', 'refactoring', 'documentation'],
          installationType: 'npm',
          installationSource: 'ai-code-generator',
          icon: '🤖',
          rating: 4.6,
          downloadCount: 8930,
          lastUpdated: new Date('2024-01-10'),
          license: 'Apache-2.0',
          status: 'available'
        },
        {
          id: 'database-optimizer',
          name: 'Database Optimizer',
          description: 'Optimize database queries and manage connections with AI-powered insights',
          version: '3.0.1',
          author: 'DataOps Team',
          category: 'data',
          tags: ['database', 'optimization', 'performance', 'analytics'],
          capabilities: ['query-optimization', 'connection-pooling', 'performance-monitoring'],
          installationType: 'npm',
          installationSource: '@dataops/database-optimizer',
          icon: '🗄️',
          rating: 4.7,
          downloadCount: 12500,
          lastUpdated: new Date('2024-01-12'),
          license: 'MIT',
          status: 'available'
        },
        {
          id: 'api-testing-suite',
          name: 'API Testing Suite',
          description: 'Comprehensive API testing with automated test generation and performance monitoring',
          version: '1.8.0',
          author: 'TestMasters',
          category: 'development',
          tags: ['testing', 'api', 'automation', 'monitoring'],
          capabilities: ['api-testing', 'load-testing', 'test-generation'],
          installationType: 'npm',
          installationSource: 'api-testing-suite',
          icon: '🧪',
          rating: 4.5,
          downloadCount: 6780,
          lastUpdated: new Date('2024-01-08'),
          license: 'MIT',
          status: 'available'
        },
        {
          id: 'kubernetes-manager',
          name: 'Kubernetes Manager',
          description: 'Manage Kubernetes clusters and deployments with intelligent automation',
          version: '2.3.1',
          author: 'K8s Team',
          category: 'cloud',
          tags: ['kubernetes', 'containers', 'deployment', 'scaling'],
          capabilities: ['cluster-management', 'deployment-automation', 'scaling'],
          installationType: 'npm',
          installationSource: '@kubernetes/manager',
          icon: '☸️',
          rating: 4.9,
          downloadCount: 22100,
          lastUpdated: new Date('2024-01-14'),
          license: 'Apache-2.0',
          status: 'available'
        }
      ];

      setTimeout(() => {
        subscriber.next(mockServers);
        subscriber.complete();
      }, 1000);
    });
  }

  /**
   * Load extensions from registry
   */
  private loadExtensions(): Observable<Extension[]> {
    return new Observable(subscriber => {
      // In a real implementation, this would fetch from the extension registry
      const mockExtensions: Extension[] = [
        {
          id: 'dark-theme-extension',
          name: 'Dark Theme Extension',
          description: 'Beautiful dark theme with customizable color schemes',
          version: '1.2.0',
          author: 'Theme Masters',
          type: 'theme',
          target: 'angular',
          entryPoint: 'dark-theme.js',
          permissions: ['ui-modification'],
          icon: '🌙',
          rating: 4.7,
          downloadCount: 15420,
          lastUpdated: new Date('2024-01-10'),
          license: 'MIT',
          status: 'available'
        },
        {
          id: 'code-minimap',
          name: 'Code Minimap',
          description: 'VS Code-style minimap for the code editor',
          version: '2.1.0',
          author: 'Editor Enhancers',
          type: 'ui',
          target: 'angular',
          entryPoint: 'code-minimap.js',
          permissions: ['ui-modification', 'editor-access'],
          icon: '📍',
          rating: 4.4,
          downloadCount: 8930,
          lastUpdated: new Date('2024-01-08'),
          license: 'MIT',
          status: 'available'
        },
        {
          id: 'git-integration',
          name: 'Git Integration',
          description: 'Advanced Git integration with conflict resolution and branch management',
          version: '3.0.0',
          author: 'Git Tools',
          type: 'integration',
          target: 'global',
          entryPoint: 'git-integration.js',
          permissions: ['file-system', 'network', 'git-access'],
          icon: '🌳',
          rating: 4.8,
          downloadCount: 12500,
          lastUpdated: new Date('2024-01-12'),
          license: 'MIT',
          status: 'available'
        },
        {
          id: 'ai-chat-widget',
          name: 'AI Chat Widget',
          description: 'Floating AI chat widget for quick assistance',
          version: '1.5.0',
          author: 'AI Widgets',
          type: 'ui',
          target: 'angular',
          entryPoint: 'ai-chat-widget.js',
          permissions: ['ui-modification', 'ai-access'],
          icon: '💬',
          rating: 4.6,
          downloadCount: 6780,
          lastUpdated: new Date('2024-01-09'),
          license: 'Apache-2.0',
          status: 'available'
        }
      ];

      setTimeout(() => {
        subscriber.next(mockExtensions);
        subscriber.complete();
      }, 1200);
    });
  }

  /**
   * Load installed MCP servers and extensions
   */
  private loadInstalledItems(): void {
    // Load from local storage or configuration
    try {
      const installed = localStorage.getItem('zagent-installed-mcp');
      if (installed) {
        const installedServers = JSON.parse(installed);
        this.installedMCPServersSubject.next(installedServers);
      }

      const installedExt = localStorage.getItem('zagent-installed-extensions');
      if (installedExt) {
        const installedExtensions = JSON.parse(installedExt);
        this.installedExtensionsSubject.next(installedExtensions);
      }
    } catch (error) {
      console.error('Failed to load installed items:', error);
    }
  }

  /**
   * Start auto-discovery of MCP servers
   */
  private startAutoDiscovery(): void {
    console.log('🔍 Starting MCP server auto-discovery...');

    // Scan for local MCP servers
    this.scanLocalMCPServers();

    // Check for network MCP servers
    this.discoverNetworkMCPServers();

    // Set up periodic discovery
    setInterval(() => {
      this.performPeriodicDiscovery();
    }, 300000); // Every 5 minutes
  }

  /**
   * Scan for local MCP servers
   */
  private scanLocalMCPServers(): void {
    // This would scan local directories for MCP server configurations
    console.log('Scanning local directories for MCP servers...');
  }

  /**
   * Discover network MCP servers
   */
  private discoverNetworkMCPServers(): void {
    // This would query MCP server registries and networks
    console.log('Discovering network MCP servers...');
  }

  /**
   * Perform periodic discovery
   */
  private performPeriodicDiscovery(): void {
    console.log('Performing periodic MCP server discovery...');
    this.scanLocalMCPServers();
  }

  /**
   * Set up periodic marketplace updates
   */
  private setupPeriodicUpdates(): void {
    if (this.config.autoUpdate) {
      setInterval(() => {
        this.refreshMarketplaceData();
      }, 3600000); // Every hour
    }
  }

  /**
   * Refresh marketplace data
   */
  private refreshMarketplaceData(): void {
    console.log('Refreshing marketplace data...');

    forkJoin([
      this.loadMCPServers(),
      this.loadExtensions()
    ]).subscribe(([servers, extensions]) => {
      this.mcpServersSubject.next(servers);
      this.extensionsSubject.next(extensions);
      this.updateStats();
    });
  }

  /**
   * Update marketplace statistics
   */
  private updateStats(): void {
    const servers = this.mcpServersSubject.value;
    const extensions = this.extensionsSubject.value;

    const categoryCount = servers.reduce((acc, server) => {
      acc[server.category] = (acc[server.category] || 0) + 1;
      return acc;
    }, {} as Record<string, number>);

    const stats: MarketplaceStats = {
      totalMCPServers: servers.length,
      totalExtensions: extensions.length,
      totalDownloads: servers.reduce((sum, s) => sum + s.downloadCount, 0) +
                     extensions.reduce((sum, e) => sum + e.downloadCount, 0),
      categories: categoryCount,
      lastUpdated: new Date()
    };

    this.marketplaceStatsSubject.next(stats);
  }

  /**
   * Install MCP server
   */
  installMCPServer(serverId: string): Observable<{ success: boolean; server?: MCPServer; error?: string }> {
    const server = this.mcpServersSubject.value.find(s => s.id === serverId);
    if (!server) {
      return throwError(() => new Error(`MCP server ${serverId} not found`));
    }

    return this.packageManager.installMCPServer(server).pipe(
      tap(result => {
        if (result.success) {
          // Update server status
          server.status = 'installed';
          server.installedVersion = server.version;
          server.installDate = new Date();

          // Add to installed servers
          const installed = this.installedMCPServersSubject.value;
          this.installedMCPServersSubject.next([...installed, server]);

          // Save to local storage
          this.saveInstalledServers();

          console.log(`MCP server ${server.name} installed successfully`);
        }
      }),
      map(result => ({
        success: result.success,
        server: result.success ? server : undefined,
        error: result.error
      })),
      catchError(error => {
        console.error('Failed to install MCP server:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Install extension
   */
  installExtension(extensionId: string): Observable<{ success: boolean; extension?: Extension; error?: string }> {
    const extension = this.extensionsSubject.value.find(e => e.id === extensionId);
    if (!extension) {
      return throwError(() => new Error(`Extension ${extensionId} not found`));
    }

    return this.pluginLoader.loadExtension(extension).pipe(
      tap(result => {
        if (result.success) {
          // Update extension status
          extension.status = 'installed';
          extension.installedVersion = extension.version;
          extension.installDate = new Date();

          // Add to installed extensions
          const installed = this.installedExtensionsSubject.value;
          this.installedExtensionsSubject.next([...installed, extension]);

          // Save to local storage
          this.saveInstalledExtensions();

          console.log(`Extension ${extension.name} installed successfully`);
        }
      }),
      map(result => ({
        success: result.success,
        extension: result.success ? extension : undefined,
        error: result.error
      })),
      catchError(error => {
        console.error('Failed to install extension:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Enable/disable MCP server
   */
  toggleMCPServer(serverId: string, enabled: boolean): Observable<boolean> {
    return new Observable(subscriber => {
      const installed = this.installedMCPServersSubject.value;
      const serverIndex = installed.findIndex(s => s.id === serverId);

      if (serverIndex >= 0) {
        installed[serverIndex].status = enabled ? 'installed' : 'installed'; // Could add 'disabled' status
        this.installedMCPServersSubject.next([...installed]);
        this.saveInstalledServers();

        subscriber.next(true);
        subscriber.complete();
      } else {
        subscriber.next(false);
        subscriber.complete();
      }
    });
  }

  /**
   * Enable/disable extension
   */
  toggleExtension(extensionId: string, enabled: boolean): Observable<boolean> {
    return new Observable(subscriber => {
      const installed = this.installedExtensionsSubject.value;
      const extensionIndex = installed.findIndex(e => e.id === extensionId);

      if (extensionIndex >= 0) {
        installed[extensionIndex].status = enabled ? 'enabled' : 'disabled';
        this.installedExtensionsSubject.next([...installed]);
        this.saveInstalledExtensions();

        subscriber.next(true);
        subscriber.complete();
      } else {
        subscriber.next(false);
        subscriber.complete();
      }
    });
  }

  /**
   * Uninstall MCP server
   */
  uninstallMCPServer(serverId: string): Observable<boolean> {
    return this.packageManager.uninstallMCPServer(serverId).pipe(
      tap(success => {
        if (success) {
          const installed = this.installedMCPServersSubject.value;
          const updated = installed.filter(s => s.id !== serverId);
          this.installedMCPServersSubject.next(updated);
          this.saveInstalledServers();

          // Update available servers status
          const available = this.mcpServersSubject.value;
          const serverIndex = available.findIndex(s => s.id === serverId);
          if (serverIndex >= 0) {
            available[serverIndex].status = 'available';
            this.mcpServersSubject.next([...available]);
          }
        }
      }),
      catchError(error => {
        console.error('Failed to uninstall MCP server:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Uninstall extension
   */
  uninstallExtension(extensionId: string): Observable<boolean> {
    return this.pluginLoader.unloadExtension(extensionId).pipe(
      tap(success => {
        if (success) {
          const installed = this.installedExtensionsSubject.value;
          const updated = installed.filter(e => e.id !== extensionId);
          this.installedExtensionsSubject.next(updated);
          this.saveInstalledExtensions();

          // Update available extensions status
          const available = this.extensionsSubject.value;
          const extensionIndex = available.findIndex(e => e.id === extensionId);
          if (extensionIndex >= 0) {
            available[extensionIndex].status = 'available';
            this.extensionsSubject.next([...available]);
          }
        }
      }),
      catchError(error => {
        console.error('Failed to uninstall extension:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Search MCP servers
   */
  searchMCPServers(query: string, category?: string, tags?: string[]): Observable<MCPServer[]> {
    return new Observable(subscriber => {
      const servers = this.mcpServersSubject.value;
      const filtered = servers.filter(server => {
        const matchesQuery = !query ||
          server.name.toLowerCase().includes(query.toLowerCase()) ||
          server.description.toLowerCase().includes(query.toLowerCase());

        const matchesCategory = !category || server.category === category;
        const matchesTags = !tags || tags.length === 0 ||
          tags.some(tag => server.tags.includes(tag));

        return matchesQuery && matchesCategory && matchesTags;
      });

      subscriber.next(filtered);
      subscriber.complete();
    });
  }

  /**
   * Search extensions
   */
  searchExtensions(query: string, type?: string, target?: string): Observable<Extension[]> {
    return new Observable(subscriber => {
      const extensions = this.extensionsSubject.value;
      const filtered = extensions.filter(extension => {
        const matchesQuery = !query ||
          extension.name.toLowerCase().includes(query.toLowerCase()) ||
          extension.description.toLowerCase().includes(query.toLowerCase());

        const matchesType = !type || extension.type === type;
        const matchesTarget = !target || extension.target === target;

        return matchesQuery && matchesType && matchesTarget;
      });

      subscriber.next(filtered);
      subscriber.complete();
    });
  }

  /**
   * Get MCP server by ID
   */
  getMCPServer(serverId: string): Observable<MCPServer | null> {
    return new Observable(subscriber => {
      const servers = this.mcpServersSubject.value;
      const server = servers.find(s => s.id === serverId) || null;
      subscriber.next(server);
      subscriber.complete();
    });
  }

  /**
   * Get extension by ID
   */
  getExtension(extensionId: string): Observable<Extension | null> {
    return new Observable(subscriber => {
      const extensions = this.extensionsSubject.value;
      const extension = extensions.find(e => e.id === extensionId) || null;
      subscriber.next(extension);
      subscriber.complete();
    });
  }

  /**
   * Save installed servers to local storage
   */
  private saveInstalledServers(): void {
    try {
      const installed = this.installedMCPServersSubject.value;
      localStorage.setItem('zagent-installed-mcp', JSON.stringify(installed));
    } catch (error) {
      console.error('Failed to save installed MCP servers:', error);
    }
  }

  /**
   * Save installed extensions to local storage
   */
  private saveInstalledExtensions(): void {
    try {
      const installed = this.installedExtensionsSubject.value;
      localStorage.setItem('zagent-installed-extensions', JSON.stringify(installed));
    } catch (error) {
      console.error('Failed to save installed extensions:', error);
    }
  }

  /**
   * Get marketplace categories
   */
  getCategories(): Observable<string[]> {
    return new Observable(subscriber => {
      const servers = this.mcpServersSubject.value;
      const categories = [...new Set(servers.map(s => s.category))];
      subscriber.next(categories);
      subscriber.complete();
    });
  }

  /**
   * Get popular MCP servers
   */
  getPopularMCPServers(limit: number = 10): Observable<MCPServer[]> {
    return new Observable(subscriber => {
      const servers = this.mcpServersSubject.value;
      const popular = servers
        .sort((a, b) => b.downloadCount - a.downloadCount)
        .slice(0, limit);
      subscriber.next(popular);
      subscriber.complete();
    });
  }

  /**
   * Get featured extensions
   */
  getFeaturedExtensions(limit: number = 10): Observable<Extension[]> {
    return new Observable(subscriber => {
      const extensions = this.extensionsSubject.value;
      const featured = extensions
        .sort((a, b) => b.rating - a.rating)
        .slice(0, limit);
      subscriber.next(featured);
      subscriber.complete();
    });
  }
}

/**
 * Plugin Loader for dynamic extension loading
 */
class PluginLoader {
  private loadedExtensions = new Map<string, any>();

  loadExtension(extension: Extension): Observable<{ success: boolean; error?: string }> {
    return new Observable(subscriber => {
      try {
        // In a real implementation, this would:
        // 1. Download the extension package
        // 2. Validate the extension
        // 3. Load the extension code
        // 4. Initialize the extension
        // 5. Register extension hooks

        setTimeout(() => {
          // Simulate extension loading
          this.loadedExtensions.set(extension.id, {
            extension,
            loadedAt: new Date(),
            status: 'loaded'
          });

          subscriber.next({ success: true });
          subscriber.complete();
        }, 1500);

      } catch (error: any) {
        subscriber.next({ success: false, error: error.message });
        subscriber.complete();
      }
    });
  }

  unloadExtension(extensionId: string): Observable<boolean> {
    return new Observable(subscriber => {
      if (this.loadedExtensions.has(extensionId)) {
        this.loadedExtensions.delete(extensionId);
        subscriber.next(true);
      } else {
        subscriber.next(false);
      }
      subscriber.complete();
    });
  }

  getLoadedExtension(extensionId: string): any | null {
    return this.loadedExtensions.get(extensionId) || null;
  }

  getAllLoadedExtensions(): Extension[] {
    return Array.from(this.loadedExtensions.values()).map(item => item.extension);
  }
}

/**
 * Package Manager for MCP server installations
 */
class PackageManager {
  private installing = new Set<string>();

  installMCPServer(server: MCPServer): Observable<{ success: boolean; error?: string }> {
    if (this.installing.has(server.id)) {
      return throwError(() => new Error('Installation already in progress'));
    }

    this.installing.add(server.id);

    return new Observable(subscriber => {
      // Simulate installation process
      setTimeout(() => {
        this.installing.delete(server.id);

        // In a real implementation, this would:
        // 1. Check dependencies
        // 2. Download package
        // 3. Install to appropriate location
        // 4. Configure the server
        // 5. Test the installation

        subscriber.next({ success: true });
        subscriber.complete();
      }, 3000);
    });
  }

  uninstallMCPServer(serverId: string): Observable<boolean> {
    return new Observable(subscriber => {
      // Simulate uninstallation
      setTimeout(() => {
        subscriber.next(true);
        subscriber.complete();
      }, 1000);
    });
  }

  updateMCPServer(serverId: string): Observable<{ success: boolean; error?: string }> {
    return new Observable(subscriber => {
      setTimeout(() => {
        subscriber.next({ success: true });
        subscriber.complete();
      }, 2000);
    });
  }

  isInstalling(serverId: string): boolean {
    return this.installing.has(serverId);
  }
}