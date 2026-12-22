import { ConfigurationError } from '../core/errors.js';
import type { DeclarativeCustomRetriever } from './declarative.js';

export class NotionBlocksRetriever implements DeclarativeCustomRetriever {
  readRecords(): never {
    throw new ConfigurationError('Notion BlocksRetriever requires a declarative stream');
  }
}
