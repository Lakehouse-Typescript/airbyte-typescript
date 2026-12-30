import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  compileFileUploaderPolicy, readFileResponse, stageFileResponse,
} from '../../dist/connectors/file-uploader.js';

function response(chunks, headers = {}, onCancel = () => {}) {
  let index = 0;
  return new Response(new ReadableStream({
    pull(controller) {
      if (index === chunks.length) controller.close();
      else controller.enqueue(Buffer.from(chunks[index++]));
    },
    cancel: onCancel,
  }, { highWaterMark: 0 }), { headers });
}

test('validates upload policies and enforces limits on streamed responses', async () => {
  for (const [input, message] of [
    [{ allowedExtensions: [] }, /allowed_extensions/],
    [{ allowedExtensions: ['unknown'] }, /allowed_extensions/],
    [{ allowedContentTypes: ['text/plain'] }, /allowed_content_types/],
    [{ maxFileSizeBytes: 0 }, /max_file_size_bytes/],
  ]) assert.throws(() => compileFileUploaderPolicy(input), message);
  assert.deepEqual(await readFileResponse(new Response(null), 4), Buffer.alloc(0));
  assert.equal((await readFileResponse(response(['ab', 'cd']), 4)).toString(), 'abcd');
  await assert.rejects(readFileResponse(response([], { 'content-length': '5' }), 4), /download limit/);
  let cancelled = false;
  await assert.rejects(readFileResponse(response(['abc', 'de', 'f'], {}, () => { cancelled = true; }), 4),
    /download limit/);
  assert.equal(cancelled, true);
});

test('stages signatures across chunks and cleans up incomplete downloads', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-upload-stream-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const transfer = { stagingDirectory: directory };
  const policy = compileFileUploaderPolicy({
    allowedExtensions: ['.PDF'], allowedContentTypes: ['APPLICATION/PDF'], maxFileSizeBytes: 32,
  });
  const pdf = () => response(['%P', 'DF-', '1.7'], { 'content-type': 'application/pdf; charset=binary' });
  const reference = await stageFileResponse(pdf(), transfer, 'docs', 'a.pdf', policy);
  assert.equal(reference.file_size_bytes, 8);
  assert.equal(await readFile(reference.staging_file_url, 'utf8'), '%PDF-1.7');
  await assert.rejects(stageFileResponse(pdf(), transfer, 'docs', 'a.txt', policy), /extension/);
  await assert.rejects(stageFileResponse(response(['%P'], { 'content-type': 'application/pdf' }),
    transfer, 'docs', 'short.pdf', policy), /file bytes/);
  await assert.rejects(stageFileResponse(response(['a'.repeat(20), 'b'.repeat(20)]),
    transfer, 'docs', 'large.bin', compileFileUploaderPolicy({ maxFileSizeBytes: 32 })), /download limit/);
  await writeFile(join(directory, 'not-a-directory'), 'existing');
  await assert.rejects(stageFileResponse(pdf(), transfer, 'not-a-directory', 'a.pdf', policy), /non-directory/);
  assert.deepEqual(await readdir(join(directory, 'docs')), ['a.pdf']);
});
