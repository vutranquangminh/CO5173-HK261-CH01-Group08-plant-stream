import { Component, inject } from '@angular/core';
import { RouterLink, RouterLinkActive, RouterOutlet } from '@angular/router';
import { FormsModule } from '@angular/forms';
import { FilterStore } from './core/filters';
@Component({
  selector: 'app-root',
  imports: [RouterOutlet, RouterLink, RouterLinkActive, FormsModule],
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App {
  readonly filters = inject(FilterStore);
  readonly nav = [
    {
      path: 'production',
      name: 'Production',
      icon: 'pi pi-chart-line',
      description: 'OEE & stop alerts',
      br: '01 / 02',
    },
    {
      path: 'maintenance',
      name: 'Maintenance',
      icon: 'pi pi-wrench',
      description: 'Health & repair plans',
      br: '03 / 04',
    },
    {
      path: 'quality',
      name: 'Quality',
      icon: 'pi pi-verified',
      description: 'Inspection & traceability',
      br: '05 / 06',
    },
    {
      path: 'supply',
      name: 'Supply',
      icon: 'pi pi-box',
      description: 'Inventory & forecast',
      br: '07 / 08',
    },
  ];
}
