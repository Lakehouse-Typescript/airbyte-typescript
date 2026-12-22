export class MarkRecord {
  transform(record) {
    return { ...record, marked: true };
  }
}
