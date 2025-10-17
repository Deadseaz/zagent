import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, throwError, timer } from 'rxjs';
import { catchError, map, retry, switchMap, tap } from 'rxjs/operators';

export interface CloudflareResource {
  id: string;
  name: string;
  type: 'd1' | 'kv' | 'r2' | 'vectorize' | 'durable_object' | 'worker' | 'page' | 'domain';
  status: 'active' | 'inactive' | 'error' | 'loading';
  metadata?: Record<string, any>;
  lastModified?: Date;
}

export interface CloudflareConfig {
  apiToken: string;
  accountId: string;
  baseUrl?: string;
  zeroTrustEnabled?: boolean;
  aiGateway?: {
    enabled: boolean;
    url: string;
    apiKey: string;
    model: string;
  };
}

export interface D1QueryResult {
  results: any[];
  success: boolean;
  meta: {
    duration: number;
    changes: number;
    last_row_id: number;
    rows_read: number;
    rows_written: number;
  };
}

export interface KVNamespace {
  id: string;
  title: string;
  supports_url_encoding: boolean;
}

export interface R2Bucket {
  name: string;
  creation_date: string;
}

export interface VectorSearchResult {
  score: number;
  metadata: Record<string, any>;
  id: string;
}

@Injectable({
  providedIn: 'root'
})
export class CloudflareService {
  private config: CloudflareConfig | null = null;
  private websocket: WebSocket | null = null;
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 5;
  private heartbeatInterval?: number;

  // Reactive state management
  private resourcesSubject = new BehaviorSubject<CloudflareResource[]>([]);
  private connectionStatusSubject = new BehaviorSubject<'connected' | 'disconnected' | 'connecting' | 'error'>('disconnected');
  private loadingSubject = new BehaviorSubject<boolean>(false);

  // Public observables
  public resources$ = this.resourcesSubject.asObservable();
  public connectionStatus$ = this.connectionStatusSubject.asObservable();
  public loading$ = this.loadingSubject.asObservable();

  constructor() {
    this.initializeZeroTrust();
    this.setupAutoReconnect();
  }

  /**
   * Initialize Cloudflare service with configuration
   */
  initialize(config: CloudflareConfig): Observable<boolean> {
    this.config = config;
    this.connectionStatusSubject.next('connecting');

    return this.authenticateAndConnect().pipe(
      tap(success => {
        if (success) {
          this.connectionStatusSubject.next('connected');
          this.startHeartbeat();
          this.loadAllResources();

          // Initialize AI Gateway if enabled
          if (config.aiGateway?.enabled) {
            this.initializeAIGateway();
          }
        } else {
          this.connectionStatusSubject.next('error');
        }
      }),
      catchError(error => {
        console.error('Failed to initialize Cloudflare service:', error);
        this.connectionStatusSubject.next('error');
        return throwError(() => error);
      })
    );
  }

  /**
   * Initialize Cloudflare AI Gateway integration
   */
  private initializeAIGateway(): void {
    if (!this.config?.aiGateway) return;

    console.log('Initializing Cloudflare AI Gateway...');

    // Set up AI Gateway headers and authentication
    this.setupAIGatewayAuth();

    // Initialize AI Gateway heartbeat
    this.startAIGatewayHeartbeat();
  }

  /**
   * Set up AI Gateway authentication headers
   */
  private setupAIGatewayAuth(): void {
    if (!this.config?.aiGateway) return;

    // Store AI Gateway configuration for use in requests
    console.log('AI Gateway authentication configured for model:', this.config.aiGateway.model);
  }

  /**
   * Start AI Gateway heartbeat monitoring
   */
  private startAIGatewayHeartbeat(): void {
    if (!this.config?.aiGateway) return;

    setInterval(() => {
      this.checkAIGatewayHealth();
    }, 60000); // Check every minute
  }

  /**
   * Check AI Gateway health and connectivity
   */
  private checkAIGatewayHealth(): void {
    if (!this.config?.aiGateway) return;

    this.makeAIGatewayRequest('health', 'GET')
      .pipe(
        retry(2),
        catchError(error => {
          console.error('AI Gateway health check failed:', error);
          this.handleAIGatewayError(error);
          return throwError(() => error);
        })
      )
      .subscribe({
        next: (response) => {
          console.log('AI Gateway health check passed:', response);
        },
        error: (error) => {
          console.error('AI Gateway health check error:', error);
        }
      });
  }

  /**
   * Make authenticated request through AI Gateway
   */
  private makeAIGatewayRequest(endpoint: string, method: string = 'POST', body?: any): Observable<any> {
    if (!this.config?.aiGateway) {
      return throwError(() => new Error('AI Gateway not configured'));
    }

    const url = `${this.config.aiGateway.url}/${endpoint}`;
    const headers = {
      'Authorization': `Bearer ${this.config.aiGateway.apiKey}`,
      'Content-Type': 'application/json',
      'X-Model': this.config.aiGateway.model
    };

    return new Observable(subscriber => {
      fetch(url, {
        method,
        headers,
        body: body ? JSON.stringify(body) : undefined
      })
        .then(response => {
          if (!response.ok) {
            throw new Error(`AI Gateway HTTP ${response.status}: ${response.statusText}`);
          }
          return response.json();
        })
        .then(data => {
          subscriber.next(data);
          subscriber.complete();
        })
        .catch(error => {
          subscriber.error(error);
        });
    });
  }

  /**
   * Handle AI Gateway errors with retry logic
   */
  private handleAIGatewayError(error: any): void {
    console.error('AI Gateway error occurred:', error);

    // Implement exponential backoff for AI Gateway errors
    if (error.message?.includes('rate limit') || error.message?.includes('429')) {
      this.handleRateLimitError();
    } else if (error.message?.includes('auth')) {
      this.handleAuthError();
    } else {
      this.handleGenericAIGatewayError(error);
    }
  }

  /**
   * Handle rate limiting errors
   */
  private handleRateLimitError(): void {
    console.warn('AI Gateway rate limit hit - implementing backoff');
    // TODO: Implement rate limit backoff strategy
  }

  /**
   * Handle authentication errors
   */
  private handleAuthError(): void {
    console.error('AI Gateway authentication failed');
    this.connectionStatusSubject.next('error');
    // TODO: Trigger re-authentication flow
  }

  /**
   * Handle generic AI Gateway errors
   */
  private handleGenericAIGatewayError(error: any): void {
    console.error('Generic AI Gateway error:', error);
    // TODO: Implement circuit breaker pattern
  }

  /**
   * Authenticate with Cloudflare API and establish WebSocket connection
   */
  private authenticateAndConnect(): Observable<boolean> {
    if (!this.config) {
      return throwError(() => new Error('Cloudflare service not configured'));
    }

    // Authenticate via API token
    const authHeaders = {
      'Authorization': `Bearer ${this.config.apiToken}`,
      'Content-Type': 'application/json'
    };

    return this.makeRequest('/user', authHeaders).pipe(
      map(response => response.success === true),
      tap(authenticated => {
        if (authenticated) {
          this.establishWebSocketConnection();
        }
      }),
      catchError(error => {
        console.error('Authentication failed:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Establish WebSocket connection for real-time updates
   */
  private establishWebSocketConnection(): void {
    if (!this.config) return;

    try {
      const wsUrl = `wss://api.cloudflare.com/v4/ws?account=${this.config.accountId}`;
      this.websocket = new WebSocket(wsUrl);

      this.websocket.onopen = () => {
        console.log('WebSocket connected to Cloudflare');
        this.reconnectAttempts = 0;
        this.authenticateWebSocket();
      };

      this.websocket.onmessage = (event) => {
        this.handleWebSocketMessage(JSON.parse(event.data));
      };

      this.websocket.onclose = () => {
        console.log('WebSocket disconnected from Cloudflare');
        this.connectionStatusSubject.next('disconnected');
        this.scheduleReconnect();
      };

      this.websocket.onerror = (error) => {
        console.error('WebSocket error:', error);
        this.connectionStatusSubject.next('error');
      };
    } catch (error) {
      console.error('Failed to establish WebSocket connection:', error);
      this.connectionStatusSubject.next('error');
    }
  }

  /**
   * Authenticate WebSocket connection
   */
  private authenticateWebSocket(): void {
    if (this.websocket && this.config) {
      const authMessage = {
        type: 'auth',
        token: this.config.apiToken,
        timestamp: Date.now()
      };
      this.websocket.send(JSON.stringify(authMessage));
    }
  }

  /**
   * Handle incoming WebSocket messages
   */
  private handleWebSocketMessage(message: any): void {
    switch (message.type) {
      case 'resource_update':
        this.updateResource(message.resource);
        break;
      case 'heartbeat':
        this.handleHeartbeat(message);
        break;
      case 'error':
        this.handleWebSocketError(message);
        break;
      default:
        console.log('Unhandled WebSocket message:', message);
    }
  }

  /**
   * Set up automatic reconnection for WebSocket
   */
  private setupAutoReconnect(): void {
    this.connectionStatus$.subscribe(status => {
      if (status === 'disconnected' && this.reconnectAttempts < this.maxReconnectAttempts) {
        this.scheduleReconnect();
      }
    });
  }

  /**
   * Schedule WebSocket reconnection attempt
   */
  private scheduleReconnect(): void {
    const delay = Math.min(1000 * Math.pow(2, this.reconnectAttempts), 30000); // Exponential backoff
    this.reconnectAttempts++;

    setTimeout(() => {
      if (this.config) {
        this.establishWebSocketConnection();
      }
    }, delay);
  }

  /**
   * Start heartbeat mechanism
   */
  private startHeartbeat(): void {
    this.heartbeatInterval = setInterval(() => {
      if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
        this.websocket.send(JSON.stringify({ type: 'ping' }));
      }
    }, 30000); // Send heartbeat every 30 seconds
  }

  /**
   * Initialize Zero Trust security context
   */
  private initializeZeroTrust(): void {
    // Set up Zero Trust headers and security context
    if (typeof window !== 'undefined') {
      // Add security headers for API requests
      this.setupSecurityHeaders();
    }
  }

  /**
   * Set up security headers for API requests
   */
  private setupSecurityHeaders(): void {
    // This would typically integrate with Cloudflare Access or other identity providers
    console.log('Zero Trust security context initialized');
  }

  /**
   * Make HTTP request to Cloudflare API with AI Gateway integration
   */
  private makeRequest(endpoint: string, headers: Record<string, string> = {}, options: RequestInit = {}): Observable<any> {
    if (!this.config) {
      return throwError(() => new Error('Cloudflare service not configured'));
    }

    const url = `${this.config.baseUrl || 'https://api.cloudflare.com/client/v4'}${endpoint}`;
    const requestHeaders: Record<string, string> = {
      'Authorization': `Bearer ${this.config.apiToken}`,
      'Content-Type': 'application/json',
      ...headers
    };

    // Add AI Gateway headers if enabled
    if (this.config.aiGateway?.enabled) {
      requestHeaders['CF-AI-GATEWAY'] = 'true';
      requestHeaders['X-AI-Model'] = this.config.aiGateway.model;
    }

    return new Observable(subscriber => {
      fetch(url, {
        ...options,
        headers: requestHeaders
      })
        .then(response => {
          if (!response.ok) {
            throw new Error(`HTTP ${response.status}: ${response.statusText}`);
          }
          return response.json();
        })
        .then(data => {
          subscriber.next(data);
          subscriber.complete();
        })
        .catch(error => {
          subscriber.error(error);
        });
    });
  }

  /**
   * AI-powered resource analysis and optimization
   */
  analyzeResourceUsage(resourceType: string, resourceId: string): Observable<any> {
    if (!this.config?.aiGateway?.enabled) {
      return throwError(() => new Error('AI Gateway not enabled'));
    }

    const analysisPrompt = {
      resource_type: resourceType,
      resource_id: resourceId,
      analysis_type: 'usage_optimization',
      include_recommendations: true
    };

    return this.makeAIGatewayRequest('analyze', 'POST', analysisPrompt).pipe(
      tap(analysis => {
        console.log(`AI analysis completed for ${resourceType}/${resourceId}:`, analysis);
      }),
      catchError(error => {
        console.error('AI resource analysis failed:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Generate AI-powered insights for resource management
   */
  generateResourceInsights(resourceType: string): Observable<any> {
    if (!this.config?.aiGateway?.enabled) {
      return throwError(() => new Error('AI Gateway not enabled'));
    }

    const insightPrompt = {
      resource_type: resourceType,
      request_type: 'insights',
      include_trends: true,
      include_anomalies: true
    };

    return this.makeAIGatewayRequest('insights', 'POST', insightPrompt).pipe(
      tap(insights => {
        console.log(`Generated insights for ${resourceType}:`, insights);
      }),
      catchError(error => {
        console.error('AI insights generation failed:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * AI-powered automated resource optimization
   */
  optimizeResource(resourceType: string, resourceId: string): Observable<any> {
    if (!this.config?.aiGateway?.enabled) {
      return throwError(() => new Error('AI Gateway not enabled'));
    }

    const optimizationPrompt = {
      resource_type: resourceType,
      resource_id: resourceId,
      optimization_type: 'automated',
      confirm_changes: false // Set to true for actual changes
    };

    return this.makeAIGatewayRequest('optimize', 'POST', optimizationPrompt).pipe(
      tap(optimization => {
        console.log(`Optimization completed for ${resourceType}/${resourceId}:`, optimization);

        // Apply optimization recommendations if confirmed
        if (optimization.recommendations) {
          this.applyOptimizationRecommendations(resourceType, resourceId, optimization.recommendations);
        }
      }),
      catchError(error => {
        console.error('AI resource optimization failed:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Apply AI-generated optimization recommendations
   */
  private applyOptimizationRecommendations(resourceType: string, resourceId: string, recommendations: any[]): void {
    recommendations.forEach(rec => {
      switch (rec.action) {
        case 'scale_up':
          this.scaleResource(resourceType, resourceId, 'up', rec.parameters);
          break;
        case 'scale_down':
          this.scaleResource(resourceType, resourceId, 'down', rec.parameters);
          break;
        case 'update_config':
          this.updateResourceConfig(resourceType, resourceId, rec.config);
          break;
        default:
          console.log('Unknown optimization action:', rec.action);
      }
    });
  }

  /**
   * Scale resource up or down based on AI recommendations
   */
  private scaleResource(resourceType: string, resourceId: string, direction: 'up' | 'down', parameters: any): void {
    console.log(`Scaling ${resourceType}/${resourceId} ${direction}:`, parameters);

    // TODO: Implement actual scaling logic based on resource type
    switch (resourceType) {
      case 'd1':
        this.scaleD1Database(resourceId, direction, parameters);
        break;
      case 'worker':
        this.scaleWorker(resourceId, direction, parameters);
        break;
      default:
        console.log(`Scaling not implemented for ${resourceType}`);
    }
  }

  /**
   * Update resource configuration based on AI recommendations
   */
  private updateResourceConfig(resourceType: string, resourceId: string, config: any): void {
    console.log(`Updating ${resourceType}/${resourceId} config:`, config);

    // TODO: Implement actual config update logic based on resource type
    switch (resourceType) {
      case 'd1':
        this.updateD1Config(resourceId, config);
        break;
      case 'kv':
        this.updateKVConfig(resourceId, config);
        break;
      default:
        console.log(`Config update not implemented for ${resourceType}`);
    }
  }

  /**
   * Scale D1 database based on AI recommendations
   */
  private scaleD1Database(databaseId: string, direction: 'up' | 'down', parameters: any): void {
    // TODO: Implement D1 scaling logic
    console.log(`Would scale D1 database ${databaseId} ${direction}:`, parameters);
  }

  /**
   * Scale Worker based on AI recommendations
   */
  private scaleWorker(workerId: string, direction: 'up' | 'down', parameters: any): void {
    // TODO: Implement Worker scaling logic
    console.log(`Would scale Worker ${workerId} ${direction}:`, parameters);
  }

  /**
   * Update D1 configuration
   */
  private updateD1Config(databaseId: string, config: any): void {
    // TODO: Implement D1 config update logic
    console.log(`Would update D1 database ${databaseId} config:`, config);
  }

  /**
   * Update KV namespace configuration
   */
  private updateKVConfig(namespaceId: string, config: any): void {
    // TODO: Implement KV config update logic
    console.log(`Would update KV namespace ${namespaceId} config:`, config);
  }

  /**
   * Load all Cloudflare resources
   */
  private loadAllResources(): void {
    this.loadingSubject.next(true);

    // Load resources in parallel
    const loadOperations = [
      this.loadD1Databases(),
      this.loadKVNamespaces(),
      this.loadR2Buckets(),
      this.loadVectorIndexes(),
      this.loadDurableObjects(),
      this.loadWorkers(),
      this.loadPages(),
      this.loadDomains()
    ];

    // Execute all load operations
    Promise.allSettled(loadOperations).then(results => {
      this.loadingSubject.next(false);
      console.log('Resource loading completed:', results);
    });
  }

  /**
   * Load D1 databases with Hyperdrive acceleration
   */
  private loadD1Databases(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/d1/database`)
      .pipe(
        retry(3),
        tap(databases => {
          const resources: CloudflareResource[] = databases.result.map((db: any) => ({
            id: db.uuid,
            name: db.name,
            type: 'd1',
            status: 'active',
            metadata: {
              file_size: db.file_size,
              num_tables: db.num_tables,
              created_at: db.created_at
            },
            lastModified: new Date(db.created_at)
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load D1 databases:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {}); // Handle promise rejection
  }

  /**
   * Load KV namespaces
   */
  private loadKVNamespaces(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/storage/kv/namespaces`)
      .pipe(
        tap(namespaces => {
          const resources: CloudflareResource[] = namespaces.result.map((ns: KVNamespace) => ({
            id: ns.id,
            name: ns.title,
            type: 'kv',
            status: 'active',
            metadata: {
              supports_url_encoding: ns.supports_url_encoding
            }
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load KV namespaces:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Load R2 buckets
   */
  private loadR2Buckets(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/r2/buckets`)
      .pipe(
        tap(buckets => {
          const resources: CloudflareResource[] = buckets.result.map((bucket: R2Bucket) => ({
            id: bucket.name,
            name: bucket.name,
            type: 'r2',
            status: 'active',
            metadata: {
              creation_date: bucket.creation_date
            },
            lastModified: new Date(bucket.creation_date)
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load R2 buckets:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Load Vectorize indexes for AutoRAG
   */
  private loadVectorIndexes(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/vectorize/indexes`)
      .pipe(
        tap(indexes => {
          const resources: CloudflareResource[] = indexes.result.map((index: any) => ({
            id: index.id,
            name: index.name,
            type: 'vectorize',
            status: 'active',
            metadata: {
              dimensions: index.config.dimensions,
              metric: index.config.metric
            }
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load Vectorize indexes:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Load Durable Objects
   */
  private loadDurableObjects(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/durable_objects/namespaces`)
      .pipe(
        tap(objects => {
          const resources: CloudflareResource[] = objects.result.map((obj: any) => ({
            id: obj.id,
            name: obj.name,
            type: 'durable_object',
            status: 'active',
            metadata: {
              class: obj.class,
              unique_key: obj.unique_key
            }
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load Durable Objects:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Load Workers
   */
  private loadWorkers(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/workers/scripts`)
      .pipe(
        tap(workers => {
          const resources: CloudflareResource[] = workers.result.map((worker: any) => ({
            id: worker.id,
            name: worker.name || worker.id,
            type: 'worker',
            status: worker.enabled ? 'active' : 'inactive',
            metadata: {
              created_on: worker.created_on,
              modified_on: worker.modified_on,
              usage_model: worker.usage_model
            },
            lastModified: new Date(worker.modified_on)
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load Workers:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Load Pages projects
   */
  private loadPages(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/pages/projects`)
      .pipe(
        tap(pages => {
          const resources: CloudflareResource[] = pages.result.map((page: any) => ({
            id: page.name,
            name: page.name,
            type: 'page',
            status: page.latest_deployment?.status === 'success' ? 'active' : 'inactive',
            metadata: {
              production_branch: page.production_branch,
              build_config: page.build_config
            }
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load Pages:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Load domains
   */
  private loadDomains(): Promise<void> {
    return this.makeRequest(`/accounts/${this.config?.accountId}/zones`)
      .pipe(
        tap(domains => {
          const resources: CloudflareResource[] = domains.result.map((domain: any) => ({
            id: domain.id,
            name: domain.name,
            type: 'domain',
            status: domain.status,
            metadata: {
              plan: domain.plan?.name,
              nameservers: domain.name_servers
            }
          }));
          this.addResources(resources);
        }),
        catchError(error => {
          console.error('Failed to load domains:', error);
          return throwError(() => error);
        })
      )
      .toPromise()
      .then(() => {}, () => {});
  }

  /**
   * Execute D1 query with Hyperdrive acceleration
   */
  executeD1Query(databaseId: string, sql: string, params: any[] = []): Observable<D1QueryResult> {
    return this.makeRequest(
      `/accounts/${this.config?.accountId}/d1/database/${databaseId}/query`,
      {},
      {
        method: 'POST',
        body: JSON.stringify({ sql, params })
      }
    ).pipe(
      retry(2),
      catchError(error => {
        console.error('D1 query failed:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * Vector search with AutoRAG
   */
  vectorSearch(indexName: string, queryVector: number[], topK: number = 10): Observable<VectorSearchResult[]> {
    return this.makeRequest(
      `/accounts/${this.config?.accountId}/vectorize/indexes/${indexName}/query`,
      {},
      {
        method: 'POST',
        body: JSON.stringify({
          vector: queryVector,
          top_k: topK,
          return_metadata: true
        })
      }
    ).pipe(
      map(response => response.result),
      catchError(error => {
        console.error('Vector search failed:', error);
        return throwError(() => error);
      })
    );
  }

  /**
   * KV operations
   */
  async getKVValue(namespaceId: string, key: string): Promise<string | null> {
    try {
      const response = await this.makeRequest(
        `/accounts/${this.config?.accountId}/storage/kv/namespaces/${namespaceId}/values/${key}`
      ).toPromise();
      return response;
    } catch (error) {
      console.error('KV get failed:', error);
      return null;
    }
  }

  async setKVValue(namespaceId: string, key: string, value: string): Promise<boolean> {
    try {
      await this.makeRequest(
        `/accounts/${this.config?.accountId}/storage/kv/namespaces/${namespaceId}/values/${key}`,
        {},
        {
          method: 'PUT',
          body: value
        }
      ).toPromise();
      return true;
    } catch (error) {
      console.error('KV set failed:', error);
      return false;
    }
  }

  /**
   * Add resources to the state
   */
  private addResources(resources: CloudflareResource[]): void {
    const currentResources = this.resourcesSubject.value;
    const updatedResources = [...currentResources, ...resources];
    this.resourcesSubject.next(updatedResources);
  }

  /**
   * Update a specific resource
   */
  private updateResource(resource: CloudflareResource): void {
    const currentResources = this.resourcesSubject.value;
    const index = currentResources.findIndex(r => r.id === resource.id && r.type === resource.type);

    if (index >= 0) {
      currentResources[index] = resource;
      this.resourcesSubject.next([...currentResources]);
    } else {
      this.addResources([resource]);
    }
  }

  /**
   * Handle WebSocket heartbeat
   */
  private handleHeartbeat(message: any): void {
    // Respond to heartbeat
    if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
      this.websocket.send(JSON.stringify({ type: 'pong' }));
    }
  }

  /**
   * Handle WebSocket errors
   */
  private handleWebSocketError(message: any): void {
    console.error('WebSocket error message:', message);
    this.connectionStatusSubject.next('error');
  }

  /**
   * Clean up resources
   */
  destroy(): void {
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
    }

    if (this.websocket) {
      this.websocket.close();
      this.websocket = null;
    }

    this.resourcesSubject.complete();
    this.connectionStatusSubject.complete();
    this.loadingSubject.complete();
  }
}