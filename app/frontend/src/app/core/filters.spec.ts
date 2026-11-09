import { batchFromSearch } from './filters';
describe('Batch links from the guided demo', () => {
  it('opens the exact completed batch from the URL', () => {
    expect(batchFromSearch('?batch=L1-20261109T220000')).toBe('L1-20261109T220000');
  });
  it('preserves explicit unknown IDs so the UI can show a missing trace', () => {
    expect(batchFromSearch('?batch=UNKNOWN')).toBe('UNKNOWN');
  });
  it('rejects empty, padded and oversized query values', () => {
    for (const search of ['', '?batch=', '?batch=%20CAP', '?batch='+ 'x'.repeat(129)])
      expect(batchFromSearch(search)).toBe('BATCH-001');
  });
});
