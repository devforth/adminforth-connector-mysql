import test from 'node:test';
import assert from 'node:assert/strict';
import MysqlConnector from '../dist/index.js';

const url = process.env.MYSQL_TEST_URL ?? 'mysql://root:test@127.0.0.1:3306/test?allowPublicKeyRetrieval=true';

for (const type of ['DATETIME', 'DATETIME(3)', 'TIMESTAMP', 'DATE']) {
  test(`records with a ${type} key are updated and deleted by the id which the API returns`, async (t) => {
    const days = ['2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04'];
    const time = type === 'DATE' ? '' : ' 10:20:30';
    const connector = new MysqlConnector();
    await connector.setupClient(url);
    t.after(() => connector.close());
    await connector.client.query('DROP TABLE IF EXISTS date_keys');
    await connector.client.query(`CREATE TABLE date_keys (id ${type} PRIMARY KEY, note VARCHAR(20))`);
    await connector.client.query(`INSERT INTO date_keys VALUES ${days.map((day, i) => `('${day}${time}', '${'abcd'[i]}')`)}`);
    const resource = { resourceId: 'date_keys', table: 'date_keys', columns: [{ name: 'id' }, { name: 'note' }] } as any;
    resource.dataSourceColumns = Object.entries(await connector.discoverFields(resource, { resources: [] } as any)).map(([name, column]: any) => ({ ...column, name }));
    const notes = async () => (await connector.client.query('SELECT note FROM date_keys ORDER BY id'))[0].map((row: any) => row.note);

    const ids = days.map((day) => `${day}T${time.trim() || '00:00:00'}.000Z`);
    await connector.updateRecordOriginalValues({ resource, recordId: ids[0], newValues: { note: 'new' } });
    assert.deepEqual(await notes(), ['new', 'b', 'c', 'd']);
    assert.equal(await connector.deleteRecord({ resource, recordId: ids[1] }), true);
    assert.deepEqual(await notes(), ['new', 'c', 'd']);
    assert.equal(await connector.deleteMany({ resource, recordIds: ids.slice(2) }), 2);
    assert.deepEqual(await notes(), ['new']);
  });
}

test('deleteMany finds no records by the time alone when it is only a part of the key', async (t) => {
  const connector = new MysqlConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await connector.client.query('DROP TABLE IF EXISTS date_keys');
  await connector.client.query('CREATE TABLE date_keys (id DATETIME, line INT, PRIMARY KEY (id, line))');
  await connector.client.query("INSERT INTO date_keys VALUES ('2026-12-01 10:20:30', 1), ('2026-12-01 10:20:30', 2), ('2026-12-02 10:20:30', 1)");
  const resource = { resourceId: 'date_keys', table: 'date_keys', columns: [{ name: 'id' }, { name: 'line' }] } as any;
  resource.dataSourceColumns = Object.entries(await connector.discoverFields(resource, { resources: [] } as any)).map(([name, column]: any) => ({ ...column, name }));
  await connector.deleteMany({ resource, recordIds: ['2026-12-01T10:20:30.000Z', '2026-12-02T10:20:30.000Z'] }).catch(() => {});
  assert.equal((await connector.client.query('SELECT * FROM date_keys'))[0].length, 3);
});
