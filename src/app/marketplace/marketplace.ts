import { Component, inject, OnInit, OnDestroy } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { Subject, combineLatest } from 'rxjs';
import { takeUntil, debounceTime, distinctUntilChanged } from 'rxjs/operators';
import { MCPMarketplaceService, MCPServer, Extension } from '../services/mcp-marketplace.service';
import { MasterAgentService } from '../services/master-agent.service';

@Component({
  selector: 'app-marketplace',
  imports: [CommonModule, FormsModule],
  templateUrl: './marketplace.html',
  styleUrl: './marketplace.css'
})
export class Marketplace implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private mcpMarketplace = inject(MCPMarketplaceService);
  private masterAgent = inject(MasterAgentService);

  // Search and filter properties
  searchQuery = '';
  selectedCategory = '';
  selectedType = '';
  showInstalledOnly = false;

  // Tab management
  activeTab: 'mcp-servers' | 'extensions' | 'installed' = 'mcp-servers';

  // Data arrays
  mcpServers: MCPServer[] = [];
  extensions: Extension[] = [];
  installedMCPServers: MCPServer[] = [];
  installedExtensions: Extension[] = [];
  filteredMCPServers: MCPServer[] = [];
  filteredExtensions: Extension[] = [];

  // Loading states
  isLoading = false;
  installingServers = new Set<string>();
  installingExtensions = new Set<string>();

  ngOnInit(): void {
    this.loadMarketplaceData();
    this.setupSearchAndFilters();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /**
   * Load marketplace data
   */
  private loadMarketplaceData(): void {
    this.isLoading = true;

    // Load MCP servers
    this.mcpMarketplace.mcpServers$.pipe(takeUntil(this.destroy$)).subscribe(servers => {
      this.mcpServers = servers;
      this.applyFilters();
    });

    // Load extensions
    this.mcpMarketplace.extensions$.pipe(takeUntil(this.destroy$)).subscribe(extensions => {
      this.extensions = extensions;
      this.applyFilters();
    });

    // Load installed items
    this.mcpMarketplace.installedMCPServers$.pipe(takeUntil(this.destroy$)).subscribe(servers => {
      this.installedMCPServers = servers;
      this.applyFilters();
    });

    this.mcpMarketplace.installedExtensions$.pipe(takeUntil(this.destroy$)).subscribe(extensions => {
      this.installedExtensions = extensions;
      this.applyFilters();
    });

    this.isLoading = false;
  }

  /**
   * Set up search and filter functionality
   */
  private setupSearchAndFilters(): void {
    // Debounced search
    new Subject<string>().pipe(
      takeUntil(this.destroy$),
      debounceTime(300),
      distinctUntilChanged()
    ).subscribe(() => {
      this.applyFilters();
    });
  }

  /**
   * Handle search input
   */
  onSearchInput(): void {
    this.applyFilters();
  }

  /**
   * Apply filters to marketplace items
   */
  applyFilters(): void {
    // Filter MCP servers
    this.filteredMCPServers = this.mcpServers.filter(server => {
      const matchesSearch = !this.searchQuery ||
        server.name.toLowerCase().includes(this.searchQuery.toLowerCase()) ||
        server.description.toLowerCase().includes(this.searchQuery.toLowerCase());

      const matchesCategory = !this.selectedCategory || server.category === this.selectedCategory;
      const matchesInstalled = !this.showInstalledOnly || server.status === 'installed';

      return matchesSearch && matchesCategory && matchesInstalled;
    });

    // Filter extensions
    this.filteredExtensions = this.extensions.filter(extension => {
      const matchesSearch = !this.searchQuery ||
        extension.name.toLowerCase().includes(this.searchQuery.toLowerCase()) ||
        extension.description.toLowerCase().includes(this.searchQuery.toLowerCase());

      const matchesType = !this.selectedType ||
        (this.selectedType === 'extension' && true); // All are extensions in this tab

      const matchesInstalled = !this.showInstalledOnly ||
        (extension.status === 'installed' || extension.status === 'enabled');

      return matchesSearch && matchesType && matchesInstalled;
    });
  }

  /**
   * Toggle installed filter
   */
  toggleInstalledFilter(): void {
    this.showInstalledOnly = !this.showInstalledOnly;
    this.applyFilters();
  }

  /**
   * Set active tab
   */
  setActiveTab(tab: 'mcp-servers' | 'extensions' | 'installed'): void {
    this.activeTab = tab;
  }

  /**
   * Get installed count
   */
  getInstalledCount(): number {
    return this.installedMCPServers.length + this.installedExtensions.length;
  }

  /**
   * Install MCP server
   */
  installMCPServer(serverId: string): void {
    this.installingServers.add(serverId);

    this.masterAgent.installMCPServerFromMarketplace(serverId).subscribe({
      next: (result) => {
        this.installingServers.delete(serverId);
        if (result.success) {
          console.log('MCP server installed successfully');
        } else {
          console.error('Failed to install MCP server:', result.error);
        }
      },
      error: (error) => {
        this.installingServers.delete(serverId);
        console.error('Error installing MCP server:', error);
      }
    });
  }

  /**
   * Install extension
   */
  installExtension(extensionId: string): void {
    this.installingExtensions.add(extensionId);

    this.masterAgent.installExtensionFromMarketplace(extensionId).subscribe({
      next: (result) => {
        this.installingExtensions.delete(extensionId);
        if (result.success) {
          console.log('Extension installed successfully');
        } else {
          console.error('Failed to install extension:', result.error);
        }
      },
      error: (error) => {
        this.installingExtensions.delete(extensionId);
        console.error('Error installing extension:', error);
      }
    });
  }

  /**
   * Uninstall MCP server
   */
  uninstallMCPServer(serverId: string): void {
    this.mcpMarketplace.uninstallMCPServer(serverId).subscribe({
      next: (success) => {
        if (success) {
          console.log('MCP server uninstalled successfully');
        }
      },
      error: (error) => {
        console.error('Error uninstalling MCP server:', error);
      }
    });
  }

  /**
   * Uninstall extension
   */
  uninstallExtension(extensionId: string): void {
    this.mcpMarketplace.uninstallExtension(extensionId).subscribe({
      next: (success) => {
        if (success) {
          console.log('Extension uninstalled successfully');
        }
      },
      error: (error) => {
        console.error('Error uninstalling extension:', error);
      }
    });
  }

  /**
   * Toggle MCP server
   */
  toggleMCPServer(serverId: string, enabled: boolean): void {
    this.mcpMarketplace.toggleMCPServer(serverId, enabled).subscribe({
      next: (success) => {
        if (success) {
          console.log(`MCP server ${enabled ? 'enabled' : 'disabled'} successfully`);
        }
      },
      error: (error) => {
        console.error('Error toggling MCP server:', error);
      }
    });
  }

  /**
   * Toggle extension
   */
  toggleExtension(extensionId: string, enabled: boolean): void {
    this.mcpMarketplace.toggleExtension(extensionId, enabled).subscribe({
      next: (success) => {
        if (success) {
          console.log(`Extension ${enabled ? 'enabled' : 'disabled'} successfully`);
        }
      },
      error: (error) => {
        console.error('Error toggling extension:', error);
      }
    });
  }

  /**
   * Check if server is being installed
   */
  isInstallingServer(serverId: string): boolean {
    return this.installingServers.has(serverId);
  }

  /**
   * Check if extension is being installed
   */
  isInstallingExtension(extensionId: string): boolean {
    return this.installingExtensions.has(extensionId);
  }

  /**
   * Show server details (placeholder)
   */
  showServerDetails(server: MCPServer): void {
    console.log('Server details:', server);
    // TODO: Implement modal or details view
  }

  /**
   * Show extension details (placeholder)
   */
  showExtensionDetails(extension: Extension): void {
    console.log('Extension details:', extension);
    // TODO: Implement modal or details view
  }

  /**
   * Track by functions for performance
   */
  trackByServerId(index: number, server: MCPServer): string {
    return server.id;
  }

  trackByExtensionId(index: number, extension: Extension): string {
    return extension.id;
  }

  /**
   * Get server icon with fallback
   */
  getServerIcon(server: MCPServer): string {
    return server.icon || '🔧';
  }

  /**
   * Get extension icon with fallback
   */
  getExtensionIcon(extension: Extension): string {
    return extension.icon || '📦';
  }

  /**
   * Get stars for rating display
   */
  getStars(rating: number): string {
    return '⭐'.repeat(Math.floor(rating));
  }
}
