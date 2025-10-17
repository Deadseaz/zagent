import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';

@Component({
  selector: 'app-loading-indicator',
  imports: [CommonModule],
  templateUrl: './loading-indicator.html',
  styleUrl: './loading-indicator.css'
})
export class LoadingIndicator {
  isLoading: boolean = false;

  // Method to show/hide loading indicator
  setLoading(loading: boolean): void {
    this.isLoading = loading;
  }
}
