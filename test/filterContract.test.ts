import test, { after, before } from 'node:test';
import assert from 'node:assert/strict';
import {
  AdminForthDataTypes, AdminForthSortDirections, Filters, buildFilterContractResource, filterContractRows, runFilterContract,
  type AdminForthConfig, type AdminForthResource,
} from 'adminforth';
import MysqlConnector from '../dist/index.js';

// cases which need a capability the connector does not declare
const expectedSkipped: string[] = [];

async function connect({ noBackslashEscapes = false } = {}): Promise<MysqlConnector> {
  const url = process.env.MYSQL_TEST_URL;
  assert.ok(url, 'Set MYSQL_TEST_URL, for example mysql://root:test@127.0.0.1:3306/test?allowPublicKeyRetrieval=true');
  const connector = new MysqlConnector();
  await connector.setupClient(url);
  if (noBackslashEscapes) {
    connector.client.on('connection', (connection) => connection.query(`SET SESSION sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES')`));
  }
  const deadline = Date.now() + 60_000;
  while (true) {
    try {
      await connector.client.query('SELECT 1');
      return connector;
    } catch (error) {
      if (Date.now() > deadline) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
}

async function assertFilterContract(connector: MysqlConnector) {
  const results = await runFilterContract({ connector, resource });
  assert.deepEqual(results.filter((result) => 'ok' in result && !result.ok), []);
  assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);
}

let connector: MysqlConnector;
let noEscapes: MysqlConnector;
let resource: AdminForthResource;

before(async () => {
  connector = await connect();
  noEscapes = await connect({ noBackslashEscapes: true });
  const [[{ mode }]] = await noEscapes.client.query('SELECT @@SESSION.sql_mode AS mode');
  assert.match(mode, /NO_BACKSLASH_ESCAPES/);
});

after(() => Promise.all([connector?.close(), noEscapes?.close()]));

async function discover(table: string, arrays: Record<string, AdminForthDataTypes> = {}): Promise<AdminForthResource> {
  const discovered = await connector.discoverFields({ table, columns: [] } as unknown as AdminForthResource, {} as AdminForthConfig);
  const columns = Object.entries(discovered).map(([name, column]) => ({
    ...column, name, ...(arrays[name] && { type: AdminForthDataTypes.JSON, isArray: { enabled: true, itemType: arrays[name] } }),
  }));
  return { resourceId: table, table, columns, dataSourceColumns: columns } as unknown as AdminForthResource;
}

async function ids(resource: AdminForthResource, filter: Parameters<MysqlConnector['validateAndNormalizeInputFilters']>[0]) {
  const { data, total } = await connector.getData({
    resource,
    filters: connector.validateAndNormalizeInputFilters(filter),
    sort: [{ field: 'id', direction: AdminForthSortDirections.asc }],
    limit: 10,
    offset: 0,
    getTotals: true,
  });
  assert.equal(total, data.length);
  return data.map((record) => record.id);
}

// MariaDB's JSON type is LONGTEXT; the tests after these use the last table
for (const arrayType of ['LONGTEXT', 'JSON']) {
  test(`filter contract, arrays in ${arrayType}, with and without NO_BACKSLASH_ESCAPES`, async () => {
    await connector.client.query('DROP TABLE IF EXISTS filter_contract');
    await connector.client.query(`CREATE TABLE filter_contract (
      id INT PRIMARY KEY, name VARCHAR(255), note TEXT, qty INT, price DOUBLE,
      active BOOLEAN, created_at DATETIME, tags ${arrayType}, nums ${arrayType}
    )`);
    resource = await buildFilterContractResource(connector);
    for (const record of filterContractRows) {
      await connector.createRecord({ resource, record, adminUser: null });
    }
    await assertFilterContract(connector);
    await assertFilterContract(noEscapes);
  });
}

test('array items keep their own type in a reused prepared statement', async () => {
  for (const [items, expectedIds] of [[[2], []], [['red'], [1, 6]]]) {
    const { data } = await connector.getData({
      resource,
      filters: connector.validateAndNormalizeInputFilters(Filters.IN('tags', items)),
      sort: [{ field: 'id', direction: AdminForthSortDirections.asc }],
      limit: 10,
      offset: 0,
      getTotals: false,
    });
    assert.deepEqual(data.map((record) => record.id), expectedIds);
  }
});

test('aggregate and min/max', async () => {
  const [row] = await connector.aggregate({
    resource,
    filters: connector.validateAndNormalizeInputFilters(Filters.OR(Filters.IS_EMPTY('qty'), Filters.GT('qty', 10))),
    aggregations: { count: { operation: 'count' }, median: { operation: 'median', field: 'qty' } },
  });
  assert.deepEqual({ count: Number(row.count), median: Number(row.median) }, { count: 4, median: 15 });

  const qty = resource.dataSourceColumns.find((column) => column.name === 'qty')!;
  assert.deepEqual(await connector.getMinMaxForColumns({ resource, columns: [qty] }), { qty: { min: 0, max: 20 } });
});

test('create, read, update and delete', async () => {
  const record = {
    id: 100, name: 'Crud', note: 'n', qty: 1, price: 1.5, active: true,
    created_at: '2025-05-05T05:05:05.000Z', tags: ['x'], nums: [9],
  };
  const { createdRecord } = await connector.createRecord({ resource, record, adminUser: null });
  assert.deepEqual(createdRecord, record);

  await connector.updateRecordOriginalValues({ resource, recordId: '100', newValues: { name: 'Updated', qty: 2 } });
  assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '100'), { ...record, name: 'Updated', qty: 2 });

  assert.equal(await connector.deleteRecord({ resource, recordId: '100' }), true);
  assert.equal(await connector.getRecordByPrimaryKey(resource, '100'), null);
});

test('reserved words and backticks in names are quoted', async () => {
  await connector.client.query('DROP TABLE IF EXISTS `order`');
  await connector.client.query('CREATE TABLE `order` (`key` INT PRIMARY KEY, `rank` INT, `a``b` VARCHAR(10))');
  const order = await discover('order');

  await connector.createRecord({ resource: order, record: { key: 1, rank: 2, 'a`b': 'x' }, adminUser: null });
  await connector.updateRecordOriginalValues({ resource: order, recordId: '1', newValues: { rank: 3 } });
  const { data, total } = await connector.getData({
    resource: order,
    filters: connector.validateAndNormalizeInputFilters(Filters.EQ('rank', 3)),
    sort: [{ field: 'rank', direction: AdminForthSortDirections.desc }],
    limit: 10,
    offset: 0,
    getTotals: true,
  });
  assert.deepEqual({ data, total }, { data: [{ key: 1, rank: 3, 'a`b': 'x' }], total: 1 });
  assert.equal(await connector.deleteRecord({ resource: order, recordId: '1' }), true);
  await connector.client.query('DROP TABLE `order`');
});

test('a table in another database works through a qualified name', async () => {
  await connector.client.query('DROP DATABASE IF EXISTS filter_contract_other');
  await connector.client.query('CREATE DATABASE filter_contract_other');
  await connector.client.query('CREATE TABLE filter_contract_other.plain (id INT PRIMARY KEY, name VARCHAR(10), qty INT)');
  const plain = await discover('filter_contract_other.plain');

  for (const record of [{ id: 1, name: 'a', qty: 1 }, { id: 2, name: 'b', qty: 2 }, { id: 3, name: 'c', qty: 3 }]) {
    await connector.createRecord({ resource: plain, record, adminUser: null });
  }
  await connector.updateRecordOriginalValues({ resource: plain, recordId: '3', newValues: { qty: 9 } });
  assert.deepEqual(await ids(plain, Filters.GT('qty', 1)), [2, 3]);
  const [row] = await connector.aggregate({
    resource: plain,
    filters: connector.validateAndNormalizeInputFilters(Filters.AND()),
    aggregations: { count: { operation: 'count' }, median: { operation: 'median', field: 'qty' } },
  });
  assert.deepEqual({ count: Number(row.count), median: Number(row.median) }, { count: 3, median: 2 });
  const qty = plain.dataSourceColumns.find((column) => column.name === 'qty')!;
  assert.deepEqual(await connector.getMinMaxForColumns({ resource: plain, columns: [qty] }), { qty: { min: 1, max: 9 } });
  assert.equal(await connector.deleteRecord({ resource: plain, recordId: '1' }), true);
  assert.equal(await connector.deleteMany({ resource: plain, recordIds: ['2', '3'] }), 2);
  await connector.client.query('DROP DATABASE filter_contract_other');
});

test('in/nin on arrays stored as text skip rows with invalid JSON', async () => {
  await connector.client.query('DROP TABLE IF EXISTS text_arrays');
  await connector.client.query('CREATE TABLE text_arrays (id INT PRIMARY KEY, tags LONGTEXT)');
  await connector.client.query(`INSERT INTO text_arrays VALUES (1, '["red"]'), (2, 'null'), (3, ''), (4, 'abc'), (5, NULL)`);
  const textArrays = await discover('text_arrays', { tags: AdminForthDataTypes.STRING });
  assert.deepEqual(await ids(textArrays, Filters.IN('tags', ['red'])), [1]);
  assert.deepEqual(await ids(textArrays, Filters.NOT_IN('tags', ['red'])), [2, 3, 4, 5]);
  await connector.client.query('DROP TABLE text_arrays');
});

test('in/nin match boolean array items', async () => {
  for (const arrayType of ['JSON', 'LONGTEXT']) {
    await connector.client.query('DROP TABLE IF EXISTS boolean_arrays');
    await connector.client.query(`CREATE TABLE boolean_arrays (id INT PRIMARY KEY, flags ${arrayType})`);
    await connector.client.query(`INSERT INTO boolean_arrays VALUES (1, '[true]'), (2, '[false]'), (3, '[true, false]'), (4, '[1, 0]'), (5, NULL)`);
    const booleanArrays = await discover('boolean_arrays', { flags: AdminForthDataTypes.BOOLEAN });
    assert.deepEqual(await ids(booleanArrays, Filters.IN('flags', [true])), [1, 3]);
    assert.deepEqual(await ids(booleanArrays, Filters.IN('flags', [false])), [2, 3]);
    assert.deepEqual(await ids(booleanArrays, Filters.NOT_IN('flags', [true])), [2, 4, 5]);
  }
  await connector.client.query('DROP TABLE boolean_arrays');
});
