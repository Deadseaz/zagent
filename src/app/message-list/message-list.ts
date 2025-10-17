import { Component, inject, OnInit, OnDestroy } from '@angular/core';
import { CommonModule } from '@angular/common';
import { AgentService, AgentMessage } from '../services/agent.service';

@Component({
  selector: 'app-message-list',
  imports: [CommonModule],
  templateUrl: './message-list.html',
  styleUrl: './message-list.css'
})
export class MessageList implements OnInit, OnDestroy {
  private agentService = inject(AgentService);
  messages: AgentMessage[] = [];

  ngOnInit(): void {
    // Subscribe to agent messages
    this.agentService.messages$.subscribe(messages => {
      this.messages = messages;
    });
  }

  ngOnDestroy(): void {
    // Clean up subscriptions if needed
  }

  trackByMessageId(index: number, message: AgentMessage): string {
    return message.id;
  }
}
