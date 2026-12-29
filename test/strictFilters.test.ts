import test from 'node:test';
import assert from 'node:assert/strict';
import { runFilterContract } from 'adminforth';
import MysqlConnector from '../dist/index.js';

const url = process.env.MYSQL_TEST_URL ?? 'mysql://root:test@127.0.0.1:3306/test?allowPublicKeyRetrieval=true';

for (const listType of ['JSON', 'TEXT']) {
  test(`strictFilters, lists in ${listType}`, async (t) => {
    const connector = new MysqlConnector();
    await connector.setupClient(url);
    t.after(() => connector.close());
    await connector.client.query('DROP TABLE IF EXISTS filter_contract');
    await connector.client.query(`CREATE TABLE filter_contract (
      id INT PRIMARY KEY, name VARCHAR(100), note TEXT, qty INT, price DOUBLE, active BOOLEAN, created_at DATETIME, tags ${listType}, nums ${listType}
    )`);
    assert.deepEqual(await runFilterContract(connector), []);
  });
}
