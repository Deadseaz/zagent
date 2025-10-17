import { Component, inject } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { AgentService } from '../services/agent.service';
import { MasterAgentService } from '../services/master-agent.service';

@Component({
  selector: 'app-text-input',
  imports: [FormsModule],
  templateUrl: './text-input.html',
  styleUrl: './text-input.css'
})
export class TextInput {
  message: string = '';
  private agentService = inject(AgentService);
  private masterAgentService = inject(MasterAgentService);

  onSendMessage(message: string): void {
    if (message.trim()) {
      console.log('Sending message to ZAGENT Master Agent:', message);

      // Process message through the master agent for full AI integration
      this.masterAgentService.processCommand(message).subscribe({
        next: (operation) => {
          console.log('Master Agent operation result:', operation);
        },
        error: (error) => {
          console.error('Master Agent processing error:', error);

          // Fallback to basic agent service
          this.agentService.processMessage(message).subscribe({
            next: (result) => {
              console.log('Fallback agent response:', result);
            },
            error: (fallbackError) => {
              console.error('Fallback agent also failed:', fallbackError);
            }
          });
        }
      });

      this.message = ''; // Clear input after sending
    }
  }
}
