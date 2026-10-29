import { Routes } from '@angular/router';
export const routes: Routes = [
  { path: '', pathMatch: 'full', redirectTo: 'production' },
  ...['production', 'maintenance', 'quality', 'supply'].map((section) => ({
    path: section,
    loadComponent: () => import('./features/dashboard').then((m) => m.Dashboard),
    data: { section },
  })),
  { path: '**', redirectTo: 'production' },
];
