import { HttpErrorResponse, HttpInterceptorFn } from '@angular/common/http';
import { catchError, throwError } from 'rxjs';
export class ApiFailure extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}
export const apiErrorInterceptor: HttpInterceptorFn = (request, next) =>
  next(request).pipe(
    catchError((error: HttpErrorResponse) => {
      const message =
        error.status === 0
          ? 'Cannot reach Spring API. Check the backend and dev proxy, then retry.'
          : error.status === 503
            ? 'Cassandra is unavailable. No demo data has been substituted.'
            : error.error?.message || `Request failed (${error.status}).`;
      return throwError(() => new ApiFailure(message, error.status));
    }),
  );
