import { Routes } from '@angular/router';
import { Layout } from './layout/layout';
import { Marketplace } from './marketplace/marketplace';

export const routes: Routes = [
  {
    path: '',
    component: Layout
  },
  {
    path: 'marketplace',
    component: Marketplace
  },
  {
    path: '**',
    redirectTo: ''
  }
];
