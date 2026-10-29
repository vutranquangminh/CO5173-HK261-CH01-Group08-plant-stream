import { Component, input } from '@angular/core';
import { NgxEchartsDirective } from 'ngx-echarts';
import type { EChartsCoreOption } from 'echarts/core';
@Component({
  selector: 'app-chart',
  imports: [NgxEchartsDirective],
  template: `<div
    echarts
    [options]="options()"
    [autoResize]="true"
    class="chart"
    role="img"
    [attr.aria-label]="label()"
  ></div>`,
  styles: [
    `
      .chart {
        height: 280px;
        width: 100%;
        min-width: 0;
      }
    `,
  ],
})
export class Chart {
  readonly options = input.required<EChartsCoreOption>();
  readonly label = input.required<string>();
}
