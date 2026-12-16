import { describe, expect, it } from 'bun:test';
import knex from 'knex';
import { Container } from '../../src/container';
import { GqlEntityController } from '../../src/graphql/controller';
import { BaseIndexer } from '../../src/providers';
import { CheckpointsStore } from '../../src/stores/checkpoints';
import { createLogger } from '../../src/utils/logger';

describe('Container.executeTemplate', () => {
  it('should add the source on the next try when storing it failed', async () => {
    const db = knex({
      client: 'sqlite3',
      connection: { filename: ':memory:' },
      useNullAsDefault: true
    });
    const log = createLogger({ level: 'silent' });
    const store = new CheckpointsStore(db, log);
    await store.createStore();

    const container = new Container(
      'test',
      log,
      db,
      store,
      { schemaObjects: [] } as unknown as GqlEntityController,
      {
        network_node_url: 'http://localhost',
        sources: [],
        templates: { Child: { events: [] } }
      },
      { init: () => {} } as unknown as BaseIndexer,
      'schema'
    );
    const template = { contract: '0x01', start: 5 };

    const insertTemplateSource = store.insertTemplateSource.bind(store);
    store.insertTemplateSource = async () => {
      store.insertTemplateSource = insertTemplateSource;
      throw new Error('connection lost');
    };

    await expect(container.executeTemplate('Child', template)).rejects.toThrow(
      'connection lost'
    );
    expect(container.getCurrentSources(5)).toEqual([]);

    await container.executeTemplate('Child', template);
    await container.executeTemplate('Child', template);

    expect(container.getCurrentSources(5)).toHaveLength(1);
    expect(await store.getTemplateSources('test')).toHaveLength(1);

    await db.destroy();
  });
});
