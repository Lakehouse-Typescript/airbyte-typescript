import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  ControlPlaneError, isControlPlaneError,
} from 'airbyte-typescript/errors';
import { isControlPlaneError as fromRoot } from 'airbyte-typescript';

test('isControlPlaneError matches the public class and statusCode', () => {
  assert.equal(fromRoot, isControlPlaneError);
  const error = new ControlPlaneError(404, 'Missing connection');
  assert.ok(isControlPlaneError(error));
  assert.ok(isControlPlaneError(error, 404));
  assert.ok(isControlPlaneError(error, -1, 404));
  assert.equal(isControlPlaneError(error, -1), false);
  assert.equal(isControlPlaneError({ statusCode: 404 }), false);
  assert.equal(isControlPlaneError(null), false);
});
