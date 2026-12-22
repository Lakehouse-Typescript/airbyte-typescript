export class TicketsStateMigration {
  shouldMigrate(state) { return Object.hasOwn(state, 'updated_at'); }
  migrate() { return { generated_timestamp: 123 }; }
}
