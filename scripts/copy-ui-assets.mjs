import { copyFile, mkdir, readdir } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const projectDirectory = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const sourceDirectory = join(projectDirectory, 'src', 'ui');
const outputDirectory = join(projectDirectory, 'dist', 'ui');
const connectorManifestNames = ['intercom', 'airtable', 'asana', 'slack', 'notion', 'jira', 'airbyte', 'gitlab', 'google-analytics-data-api', 'linear', 'amplitude', 'mixpanel', 'posthog'];

await mkdir(outputDirectory, { recursive: true });
for (const asset of ['index.html', 'styles.css', 'favicon.svg']) {
  await copyFile(join(sourceDirectory, asset), join(outputDirectory, asset));
}
for (const connectorName of connectorManifestNames) {
  const manifest = join(projectDirectory, 'src', 'connectors', connectorName, 'manifest.yaml');
  const outputDirectory = join(projectDirectory, 'dist', 'connectors', connectorName);
  await mkdir(outputDirectory, { recursive: true });
  await copyFile(manifest, join(outputDirectory, 'manifest.yaml'));
}

const mixpanelSchemaDirectory = join(projectDirectory, 'src', 'connectors', 'mixpanel', 'source_mixpanel', 'schemas');
const mixpanelSchemaOutputDirectory = join(projectDirectory, 'dist', 'connectors', 'mixpanel', 'source_mixpanel', 'schemas');
await mkdir(mixpanelSchemaOutputDirectory, { recursive: true });
for (const schemaName of await readdir(mixpanelSchemaDirectory)) {
  await copyFile(
    join(mixpanelSchemaDirectory, schemaName),
    join(mixpanelSchemaOutputDirectory, schemaName),
  );
}

const posthogSchemaDirectory = join(projectDirectory, 'src', 'connectors', 'posthog', 'source_posthog', 'schemas');
const posthogSchemaOutputDirectory = join(projectDirectory, 'dist', 'connectors', 'posthog', 'source_posthog', 'schemas');
await mkdir(posthogSchemaOutputDirectory, { recursive: true });
for (const schemaName of await readdir(posthogSchemaDirectory)) {
  await copyFile(
    join(posthogSchemaDirectory, schemaName),
    join(posthogSchemaOutputDirectory, schemaName),
  );
}

const facebookMarketingSchemaDirectory = join(projectDirectory, 'src', 'connectors', 'facebook-marketing', 'source_facebook_marketing', 'schemas');
const facebookMarketingSchemaOutputDirectory = join(projectDirectory, 'dist', 'connectors', 'facebook-marketing', 'source_facebook_marketing', 'schemas');
await copyDirectory(facebookMarketingSchemaDirectory, facebookMarketingSchemaOutputDirectory);

async function copyDirectory(sourcePath, outputPath) {
  await mkdir(outputPath, { recursive: true });
  for (const entry of await readdir(sourcePath, { withFileTypes: true })) {
    const sourceEntry = join(sourcePath, entry.name);
    const outputEntry = join(outputPath, entry.name);
    if (entry.isDirectory()) await copyDirectory(sourceEntry, outputEntry);
    else await copyFile(sourceEntry, outputEntry);
  }
}
