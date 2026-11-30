import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
const { advise } = createRequire(import.meta.url)('./advisor.js');

test('many small files advise compaction', () => {
  const a = advise(8, 3.28, 128);
  assert.equal(a.small, 8);
  assert.match(a.advice, /Compact into about 1 file/);
});
test('large files get no advice', () => {
  assert.equal(advise(10, 200, 128).advice, '');
});
test('compaction target scales with total size', () => {
  assert.match(advise(100, 10, 128).advice, /about 7 file/);
});
test('a single file never triggers advice', () => {
  assert.equal(advise(1, 1, 128).advice, '');
});
