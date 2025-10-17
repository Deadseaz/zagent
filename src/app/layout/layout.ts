import { Component } from '@angular/core';
import { Chat } from '../chat/chat.js';

@Component({
  selector: 'app-layout',
  imports: [Chat],
  templateUrl: './layout.html',
  styleUrl: './layout.css'
})
export class Layout {

}
