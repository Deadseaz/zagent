import { Component, OnInit, OnDestroy } from '@angular/core';
import { CommonModule } from '@angular/common';
import { Subject, interval, Subscription } from 'rxjs';
import { takeUntil, catchError, retry } from 'rxjs/operators';

interface ErrorContext {
  type: 'network' | 'mcp' | 'websocket' | 'extension' | 'tool';
  severity: 'low' | 'medium' | 'high' | 'critical';
  timestamp: Date;
  retryable: boolean;
  context?: any;
}

@Component({
  selector: 'app-error-display',
  imports: [CommonModule],
  templateUrl: './error-display.html',
  styleUrl: './error-display.css'
})
export class ErrorDisplay implements OnInit, OnDestroy {
  errorMessage: string = '';
  errorContext: ErrorContext | null = null;
  private destroy$ = new Subject<void>();
  private retrySubscription?: Subscription;
  private websocketReconnectAttempts = 0;
  private maxReconnectAttempts = 5;

  ngOnInit(): void {
    this.initializeErrorHandling();
    this.setupWebSocketConnection();
    this.setupMCPErrorHandling();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    this.retrySubscription?.unsubscribe();
  }

  private initializeErrorHandling(): void {
    // Global error handler for unhandled errors
    window.addEventListener('error', (event) => {
      this.handleError('Unhandled JavaScript error', {
        type: 'extension',
        severity: 'high',
        timestamp: new Date(),
        retryable: false,
        context: {
          message: event.message,
          filename: event.filename,
          lineno: event.lineno,
          colno: event.colno
        }
      });
    });

    // Promise rejection handler
    window.addEventListener('unhandledrejection', (event) => {
      this.handleError('Unhandled promise rejection', {
        type: 'extension',
        severity: 'medium',
        timestamp: new Date(),
        retryable: true,
        context: event.reason
      });
    });
  }

  private setupWebSocketConnection(): void {
    // WebSocket connection with auto-retry
    this.attemptWebSocketConnection();
  }

  private attemptWebSocketConnection(): void {
    try {
      // TODO: Implement WebSocket connection logic
      console.log('Attempting WebSocket connection...');
    } catch (error) {
      this.handleError('WebSocket connection failed', {
        type: 'websocket',
        severity: 'high',
        timestamp: new Date(),
        retryable: true,
        context: error
      });
    }
  }

  private setupMCPErrorHandling(): void {
    // Monitor MCP server connections and tool calls
    interval(5000).pipe(
      takeUntil(this.destroy$),
      catchError(error => {
        this.handleError('MCP monitoring error', {
          type: 'mcp',
          severity: 'medium',
          timestamp: new Date(),
          retryable: true,
          context: error
        });
        throw error;
      })
    ).subscribe(() => {
      this.checkMCPServerHealth();
    });
  }

  private checkMCPServerHealth(): void {
    // TODO: Implement MCP server health checks
    console.log('Checking MCP server health...');
  }

  showError(message: string, context?: Partial<ErrorContext>): void {
    const fullContext: ErrorContext = {
      type: 'extension',
      severity: 'medium',
      timestamp: new Date(),
      retryable: true,
      ...context
    };

    this.errorMessage = message;
    this.errorContext = fullContext;

    if (fullContext.retryable && fullContext.severity !== 'critical') {
      this.attemptRetry(fullContext);
    }
  }

  dismissError(): void {
    this.errorMessage = '';
    this.errorContext = null;
    this.retrySubscription?.unsubscribe();
  }

  private handleError(message: string, context: ErrorContext): void {
    this.showError(message, context);

    // Log error for debugging
    console.error('ZAGENT Error:', {
      message,
      context,
      timestamp: new Date().toISOString()
    });

    // Send error to monitoring service if available
    this.reportErrorToService(message, context);
  }

  private attemptRetry(context: ErrorContext): void {
    if (!context.retryable) return;

    let retryCount = 0;
    const maxRetries = context.severity === 'high' ? 3 : 5;

    this.retrySubscription?.unsubscribe();
    this.retrySubscription = interval(2000).pipe(
      takeUntil(this.destroy$)
    ).subscribe(() => {
      retryCount++;

      if (retryCount <= maxRetries) {
        console.log(`Retrying ${context.type} operation (attempt ${retryCount}/${maxRetries})`);

        switch (context.type) {
          case 'websocket':
            this.attemptWebSocketConnection();
            break;
          case 'mcp':
            this.checkMCPServerHealth();
            break;
          case 'network':
            // TODO: Retry network operation
            break;
          case 'tool':
            // TODO: Retry tool call
            break;
        }
      } else {
        this.showError(`${context.type} operation failed after ${maxRetries} attempts`, {
          ...context,
          retryable: false
        });
        this.retrySubscription?.unsubscribe();
      }
    });
  }

  private reportErrorToService(message: string, context: ErrorContext): void {
    // TODO: Implement error reporting to external service
    console.log('Would report error to monitoring service:', { message, context });
  }

  // Public API for components to report errors
  reportNetworkError(error: any): void {
    this.handleError('Network operation failed', {
      type: 'network',
      severity: 'medium',
      timestamp: new Date(),
      retryable: true,
      context: error
    });
  }

  reportMCError(error: any): void {
    this.handleError('MCP operation failed', {
      type: 'mcp',
      severity: 'high',
      timestamp: new Date(),
      retryable: true,
      context: error
    });
  }

  reportWebSocketError(error: any): void {
    this.handleError('WebSocket operation failed', {
      type: 'websocket',
      severity: 'high',
      timestamp: new Date(),
      retryable: true,
      context: error
    });
  }

  reportToolError(toolName: string, error: any): void {
    this.handleError(`Tool ${toolName} failed`, {
      type: 'tool',
      severity: 'medium',
      timestamp: new Date(),
      retryable: true,
      context: { toolName, error }
    });
  }
}
