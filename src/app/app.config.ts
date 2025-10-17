import { ApplicationConfig, provideBrowserGlobalErrorListeners, provideZoneChangeDetection } from '@angular/core';
import { provideRouter } from '@angular/router';
import { provideHttpClient, withFetch } from '@angular/common/http';

import { routes } from './app.routes';
import { Layout } from './layout/layout';
import { CloudflareService } from './services/cloudflare.service';
import { AgentService } from './services/agent.service';
import { HonoIntegrationService } from './services/hono-integration.service';
import { MasterAgentService } from './services/master-agent.service';
import { MCPMarketplaceService } from './services/mcp-marketplace.service';
import { DockerOrchestrationService } from './services/docker-orchestration.service';
import { CodeTroubleshootingService } from './services/code-troubleshooting.service';
import { HostConnectionService } from './services/host-connection.service';
import { AutonomousDecisionEngineService } from './services/autonomous-decision-engine.service';
import { SelfHealingSystemService } from './services/self-healing-system.service';
import { IntelligentWorkloadManagerService } from './services/intelligent-workload-manager.service';

export const appConfig: ApplicationConfig = {
  providers: [
    provideBrowserGlobalErrorListeners(),
    provideZoneChangeDetection({ eventCoalescing: true }),
    provideRouter(routes),
    provideHttpClient(withFetch()),
    Layout,
    CloudflareService,
    AgentService,
    HonoIntegrationService,
    MasterAgentService,
    MCPMarketplaceService,
    DockerOrchestrationService,
    CodeTroubleshootingService,
    HostConnectionService,
    AutonomousDecisionEngineService,
    SelfHealingSystemService,
    IntelligentWorkloadManagerService
  ]
};
