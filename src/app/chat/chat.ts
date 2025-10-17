import { Component } from '@angular/core';
import { MessageList } from '../message-list/message-list.js';
import { TextInput } from '../text-input/text-input.js';
import { LoadingIndicator } from '../loading-indicator/loading-indicator.js';
import { ErrorDisplay } from '../error-display/error-display.js';

@Component({
  selector: 'app-chat',
  imports: [
    MessageList,
    TextInput,
    LoadingIndicator,
    ErrorDisplay
  ],
  templateUrl: './chat.html',
  styleUrl: './chat.css'
})
export class Chat {

}
