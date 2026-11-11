import { ApplicationConfig, provideBrowserGlobalErrorListeners } from '@angular/core';
import { provideRouter } from '@angular/router';
import { provideHttpClient, withInterceptors } from '@angular/common/http';
import { providePrimeNG } from 'primeng/config';
import Aura from '@primeuix/themes/aura';
import { provideEchartsCore } from 'ngx-echarts';
import { routes } from './app.routes';
import { apiErrorInterceptor } from './core/error.interceptor';
export const appConfig: ApplicationConfig = {
  providers: [
    provideBrowserGlobalErrorListeners(),
    provideRouter(routes),
    provideHttpClient(withInterceptors([apiErrorInterceptor])),
    providePrimeNG({ theme: { preset: Aura, options: { darkModeSelector: '.dark-mode' } } }),
    provideEchartsCore({
      echarts: () => import('./core/echarts-engine').then((module) => module.engine),
    }),
  ],
};
