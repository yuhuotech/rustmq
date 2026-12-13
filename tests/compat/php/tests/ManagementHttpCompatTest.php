<?php

declare(strict_types=1);

namespace RustMq\Compat\Tests;

use PHPUnit\Framework\TestCase;
use RustMq\Compat\CompatEnv;
use RustMq\Compat\ManagementClient;

final class ManagementHttpCompatTest extends TestCase
{
    private function client(): ManagementClient
    {
        return new ManagementClient(CompatEnv::mgmtAddr(), 'guest', 'guest');
    }

    /**
     * 1. /api/overview, /api/whoami, /api/aliveness-test/%2F, and 401 unauthorized.
     */
    public function testOverviewWhoamiAlivenessAndUnauthorized(): void
    {
        $api = $this->client();

        $overview = $api->request('GET', '/api/overview');
        self::assertSame(200, $overview['status'], "GET /api/overview failed: {$overview['raw']}");
        self::assertIsArray($overview['json']);
        self::assertArrayHasKey('management_version', $overview['json']);
        self::assertArrayHasKey('rabbitmq_version', $overview['json']);

        $whoami = $api->request('GET', '/api/whoami');
        self::assertSame(200, $whoami['status'], "GET /api/whoami failed: {$whoami['raw']}");
        self::assertIsArray($whoami['json']);
        self::assertSame('guest', $whoami['json']['name'] ?? null);

        $alive = $api->request('GET', '/api/aliveness-test/%2F');
        self::assertSame(200, $alive['status'], "GET /api/aliveness-test/%2F failed: {$alive['raw']}");
        self::assertIsArray($alive['json']);
        self::assertSame('ok', $alive['json']['status'] ?? null);

        $badAuth = $api->withCredentials('guest', 'wrong-mgmt-pass')->request('GET', '/api/overview');
        self::assertSame(401, $badAuth['status'], 'Wrong credentials must return 401 Unauthorized');

        $noAuth = $api->withCredentials(null, null)->request('GET', '/api/overview');
        self::assertSame(401, $noAuth['status'], 'Missing credentials must return 401 Unauthorized');
    }

    /**
     * 2. Vhost CRUD + User CRUD + Permissions CRUD.
     */
    public function testVhostUserAndPermissionsCrud(): void
    {
        $api = $this->client();
        $vhost = str_replace('.', '_', CompatEnv::unique('php_vh'));
        $user = str_replace('.', '_', CompatEnv::unique('php_usr'));
        $pass = 's3cr3t-php-pass';

        try {
            // Vhost PUT -> GET -> list
            $putVh = $api->request('PUT', '/api/vhosts/' . rawurlencode($vhost), ['description' => 'php compat vhost']);
            self::assertContains($putVh['status'], [201, 204], "PUT vhost failed: {$putVh['status']} {$putVh['raw']}");

            $getVh = $api->request('GET', '/api/vhosts/' . rawurlencode($vhost));
            self::assertSame(200, $getVh['status']);
            self::assertSame($vhost, $getVh['json']['name'] ?? null);

            $listVh = $api->request('GET', '/api/vhosts');
            self::assertSame(200, $listVh['status']);
            $vhNames = array_column(is_array($listVh['json']) ? $listVh['json'] : [], 'name');
            self::assertContains($vhost, $vhNames);

            // User PUT -> GET -> authenticate via /api/whoami
            $putUser = $api->request('PUT', '/api/users/' . rawurlencode($user), [
                'password' => $pass,
                'tags' => 'administrator',
            ]);
            self::assertContains($putUser['status'], [201, 204], "PUT user failed: {$putUser['status']} {$putUser['raw']}");

            $getUser = $api->request('GET', '/api/users/' . rawurlencode($user));
            self::assertSame(200, $getUser['status']);
            self::assertSame($user, $getUser['json']['name'] ?? null);

            $userWhoami = $api->withCredentials($user, $pass)->request('GET', '/api/whoami');
            self::assertSame(200, $userWhoami['status'], 'Newly created user must authenticate to Management API');
            self::assertSame($user, $userWhoami['json']['name'] ?? null);

            // Permissions PUT -> GET -> DELETE
            $permPath = '/api/permissions/' . rawurlencode($vhost) . '/' . rawurlencode($user);
            $putPerm = $api->request('PUT', $permPath, [
                'configure' => '^php\\..*',
                'write' => '.*',
                'read' => '.*',
            ]);
            self::assertContains($putPerm['status'], [201, 204], "PUT permissions failed: {$putPerm['status']} {$putPerm['raw']}");

            $getPerm = $api->request('GET', $permPath);
            self::assertSame(200, $getPerm['status'], "GET permissions failed: {$getPerm['status']} {$getPerm['raw']}");
            self::assertSame('^php\\..*', $getPerm['json']['configure'] ?? null);
            self::assertSame('.*', $getPerm['json']['write'] ?? null);
            self::assertSame('.*', $getPerm['json']['read'] ?? null);

            $delPerm = $api->request('DELETE', $permPath);
            self::assertContains($delPerm['status'], [200, 204]);
            $afterDelPerm = $api->request('GET', $permPath);
            self::assertSame(404, $afterDelPerm['status'], 'Deleted permission must return 404');

            // User DELETE
            $delUser = $api->request('DELETE', '/api/users/' . rawurlencode($user));
            self::assertContains($delUser['status'], [200, 204]);
            self::assertSame(404, $api->request('GET', '/api/users/' . rawurlencode($user))['status']);

            // Vhost DELETE
            $delVh = $api->request('DELETE', '/api/vhosts/' . rawurlencode($vhost));
            self::assertContains($delVh['status'], [200, 204]);
            self::assertSame(404, $api->request('GET', '/api/vhosts/' . rawurlencode($vhost))['status']);
        } finally {
            $api->request('DELETE', '/api/users/' . rawurlencode($user));
            $api->request('DELETE', '/api/vhosts/' . rawurlencode($vhost));
        }
    }

    /**
     * 3. Exchange CRUD + HTTP publish (string & base64).
     */
    public function testExchangeCrudAndHttpPublishStringAndBase64(): void
    {
        $api = $this->client();
        $ex = CompatEnv::unique('php.mgmt.ex');
        $q = CompatEnv::unique('php.mgmt.ex.q');

        try {
            $putEx = $api->request('PUT', '/api/exchanges/%2F/' . rawurlencode($ex), [
                'type' => 'direct',
                'durable' => true,
                'auto_delete' => false,
            ]);
            self::assertContains($putEx['status'], [201, 204], "PUT exchange failed: {$putEx['status']} {$putEx['raw']}");

            $getEx = $api->request('GET', '/api/exchanges/%2F/' . rawurlencode($ex));
            self::assertSame(200, $getEx['status']);
            self::assertSame($ex, $getEx['json']['name'] ?? null);
            self::assertSame('direct', $getEx['json']['type'] ?? null);

            $putQ = $api->request('PUT', '/api/queues/%2F/' . rawurlencode($q), ['durable' => true]);
            self::assertContains($putQ['status'], [201, 204]);

            $bind = $api->request(
                'POST',
                '/api/bindings/%2F/e/' . rawurlencode($ex) . '/q/' . rawurlencode($q),
                ['routing_key' => 'rk.http'],
            );
            self::assertContains($bind['status'], [201, 204], "POST binding failed: {$bind['status']} {$bind['raw']}");

            // Publish UTF-8 string payload
            $pubStr = $api->request('POST', '/api/exchanges/%2F/' . rawurlencode($ex) . '/publish', [
                'routing_key' => 'rk.http',
                'payload' => 'hello-http-string',
                'payload_encoding' => 'string',
                'properties' => ['content_type' => 'text/plain'],
            ]);
            self::assertSame(200, $pubStr['status'], "HTTP string publish failed: {$pubStr['raw']}");
            self::assertTrue($pubStr['json']['routed'] ?? false);

            // Publish binary base64 payload (contains NUL and non-UTF8 bytes)
            $binary = "\x00\x01\xff\xfeBIN\x00";
            $pubB64 = $api->request('POST', '/api/exchanges/%2F/' . rawurlencode($ex) . '/publish', [
                'routing_key' => 'rk.http',
                'payload' => base64_encode($binary),
                'payload_encoding' => 'base64',
                'properties' => ['content_type' => 'application/octet-stream'],
            ]);
            self::assertSame(200, $pubB64['status'], "HTTP base64 publish failed: {$pubB64['raw']}");
            self::assertTrue($pubB64['json']['routed'] ?? false);

            // Retrieve both messages via HTTP get (encoding=base64 for exact byte comparison)
            $got = $api->request('POST', '/api/queues/%2F/' . rawurlencode($q) . '/get', [
                'count' => 2,
                'ackmode' => 'ack_requeue_false',
                'encoding' => 'base64',
            ]);
            self::assertSame(200, $got['status'], "HTTP get failed: {$got['raw']}");
            self::assertIsArray($got['json']);
            self::assertCount(2, $got['json']);
            self::assertSame('hello-http-string', base64_decode((string) $got['json'][0]['payload'], true));
            self::assertSame(bin2hex($binary), bin2hex((string) base64_decode((string) $got['json'][1]['payload'], true)));

            // Delete exchange -> 404 on GET
            $delEx = $api->request('DELETE', '/api/exchanges/%2F/' . rawurlencode($ex));
            self::assertContains($delEx['status'], [200, 204]);
            self::assertSame(404, $api->request('GET', '/api/exchanges/%2F/' . rawurlencode($ex))['status']);
        } finally {
            $api->request('DELETE', '/api/queues/%2F/' . rawurlencode($q));
            $api->request('DELETE', '/api/exchanges/%2F/' . rawurlencode($ex));
        }
    }

    /**
     * 4. Queue CRUD + HTTP get (ack_requeue_true / ack_requeue_false) + Queue purge.
     */
    public function testQueueCrudHttpGetAckModesAndPurge(): void
    {
        $api = $this->client();
        $q = CompatEnv::unique('php.mgmt.qcrud');

        try {
            $putQ = $api->request('PUT', '/api/queues/%2F/' . rawurlencode($q), ['durable' => true]);
            self::assertContains($putQ['status'], [201, 204]);

            $getQ = $api->request('GET', '/api/queues/%2F/' . rawurlencode($q));
            self::assertSame(200, $getQ['status']);
            self::assertSame($q, $getQ['json']['name'] ?? null);

            foreach (['item-1', 'item-2', 'item-3'] as $p) {
                $pub = $api->request('POST', '/api/exchanges/%2F/amq.default/publish', [
                    'routing_key' => $q,
                    'payload' => $p,
                    'payload_encoding' => 'string',
                    'properties' => [],
                ]);
                self::assertSame(200, $pub['status']);
                self::assertTrue($pub['json']['routed'] ?? false);
            }

            // Peek with ack_requeue_true -> must leave item-1 in queue
            $peek = $api->request('POST', '/api/queues/%2F/' . rawurlencode($q) . '/get', [
                'count' => 1,
                'ackmode' => 'ack_requeue_true',
                'encoding' => 'auto',
            ]);
            self::assertSame(200, $peek['status']);
            self::assertCount(1, $peek['json']);
            self::assertSame('item-1', $peek['json'][0]['payload']);

            // Consume with ack_requeue_false -> must still see item-1 (requeued) and remove it
            $consume = $api->request('POST', '/api/queues/%2F/' . rawurlencode($q) . '/get', [
                'count' => 1,
                'ackmode' => 'ack_requeue_false',
                'encoding' => 'auto',
            ]);
            self::assertSame(200, $consume['status']);
            self::assertCount(1, $consume['json']);
            self::assertSame('item-1', $consume['json'][0]['payload']);

            // Purge remaining 2 messages (item-2, item-3)
            $purge = $api->request('DELETE', '/api/queues/%2F/' . rawurlencode($q) . '/contents');
            self::assertContains($purge['status'], [200, 204], "DELETE queue contents (purge) failed: {$purge['status']} {$purge['raw']}");

            $empty = $api->request('POST', '/api/queues/%2F/' . rawurlencode($q) . '/get', [
                'count' => 5,
                'ackmode' => 'ack_requeue_false',
                'encoding' => 'auto',
            ]);
            self::assertSame(200, $empty['status']);
            self::assertSame([], $empty['json'], 'Queue must be empty after HTTP purge');

            // Delete queue -> 404
            $del = $api->request('DELETE', '/api/queues/%2F/' . rawurlencode($q));
            self::assertContains($del['status'], [200, 204]);
            self::assertSame(404, $api->request('GET', '/api/queues/%2F/' . rawurlencode($q))['status']);
        } finally {
            $api->request('DELETE', '/api/queues/%2F/' . rawurlencode($q));
        }
    }

    /**
     * 5. Bindings CRUD (POST create, GET list per exchange/queue pair, DELETE by properties_key).
     */
    public function testBindingsCrud(): void
    {
        $api = $this->client();
        $ex = CompatEnv::unique('php.mgmt.bind.ex');
        $q = CompatEnv::unique('php.mgmt.bind.q');

        try {
            self::assertContains($api->request('PUT', '/api/exchanges/%2F/' . rawurlencode($ex), ['type' => 'direct', 'durable' => true])['status'], [201, 204]);
            self::assertContains($api->request('PUT', '/api/queues/%2F/' . rawurlencode($q), ['durable' => true])['status'], [201, 204]);

            $bindBase = '/api/bindings/%2F/e/' . rawurlencode($ex) . '/q/' . rawurlencode($q);
            $createBind = $api->request('POST', $bindBase, ['routing_key' => 'bind.key']);
            self::assertContains($createBind['status'], [201, 204], "Create binding failed: {$createBind['raw']}");

            // Official RabbitMQ Management HTTP API: GET /api/bindings/{vhost}/e/{exchange}/q/{queue}
            $listBind = $api->request('GET', $bindBase);
            self::assertSame(200, $listBind['status'], "GET {$bindBase} failed: {$listBind['raw']}");
            self::assertIsArray($listBind['json']);
            self::assertNotEmpty($listBind['json']);
            $propsKey = (string) ($listBind['json'][0]['properties_key'] ?? 'bind.key');
            self::assertSame('bind.key', $listBind['json'][0]['routing_key'] ?? null);

            $delBind = $api->request('DELETE', $bindBase . '/' . rawurlencode($propsKey));
            self::assertContains($delBind['status'], [200, 204], "Delete binding failed: {$delBind['status']} {$delBind['raw']}");

            $listBindAfter = $api->request('GET', $bindBase);
            self::assertSame(200, $listBindAfter['status']);
            self::assertSame([], $listBindAfter['json'], 'Binding list must be empty after deletion');
        } finally {
            $api->request('DELETE', '/api/queues/%2F/' . rawurlencode($q));
            $api->request('DELETE', '/api/exchanges/%2F/' . rawurlencode($ex));
        }
    }

    /**
     * 6. Policies CRUD + Parameters CRUD.
     */
    public function testPoliciesAndParametersCrud(): void
    {
        $api = $this->client();
        $policy = CompatEnv::unique('php.policy');
        $paramComponent = 'federation-upstream';
        $paramName = CompatEnv::unique('php.param');

        try {
            // Policies CRUD
            $polPath = '/api/policies/%2F/' . rawurlencode($policy);
            $putPol = $api->request('PUT', $polPath, [
                'pattern' => '^php\\.pol\\.target\\.',
                'definition' => ['max-length' => 100],
                'priority' => 5,
                'apply-to' => 'queues',
            ]);
            self::assertContains($putPol['status'], [201, 204], "PUT policy failed: {$putPol['status']} {$putPol['raw']}");

            $getPol = $api->request('GET', $polPath);
            self::assertSame(200, $getPol['status'], "GET policy failed: {$getPol['status']} {$getPol['raw']}");
            self::assertSame($policy, $getPol['json']['name'] ?? null);
            self::assertSame('^php\\.pol\\.target\\.', $getPol['json']['pattern'] ?? null);
            self::assertSame(100, $getPol['json']['definition']['max-length'] ?? null);

            $delPol = $api->request('DELETE', $polPath);
            self::assertContains($delPol['status'], [200, 204]);
            self::assertSame(404, $api->request('GET', $polPath)['status']);

            // Parameters CRUD
            $paramPath = '/api/parameters/' . rawurlencode($paramComponent) . '/%2F/' . rawurlencode($paramName);
            $putParam = $api->request('PUT', $paramPath, [
                'value' => ['uri' => 'amqp://127.0.0.1:5672', 'ack-mode' => 'on-confirm'],
            ]);
            self::assertContains($putParam['status'], [201, 204], "PUT parameter failed: {$putParam['status']} {$putParam['raw']}");

            $getParam = $api->request('GET', $paramPath);
            self::assertSame(200, $getParam['status'], "GET parameter failed: {$getParam['status']} {$getParam['raw']}");
            self::assertSame($paramName, $getParam['json']['name'] ?? null);
            self::assertSame('amqp://127.0.0.1:5672', $getParam['json']['value']['uri'] ?? null);

            $delParam = $api->request('DELETE', $paramPath);
            self::assertContains($delParam['status'], [200, 204]);
            self::assertSame(404, $api->request('GET', $paramPath)['status']);
        } finally {
            $api->request('DELETE', '/api/parameters/' . rawurlencode($paramComponent) . '/%2F/' . rawurlencode($paramName));
            $api->request('DELETE', '/api/policies/%2F/' . rawurlencode($policy));
        }
    }

    /**
     * 6. /api/definitions export & import.
     */
    public function testDefinitionsExportAndImport(): void
    {
        $api = $this->client();
        $ex = CompatEnv::unique('php.def.ex');
        $q = CompatEnv::unique('php.def.q');

        try {
            // Export current definitions
            $export = $api->request('GET', '/api/definitions');
            self::assertSame(200, $export['status'], "GET /api/definitions failed: {$export['raw']}");
            self::assertIsArray($export['json']);
            self::assertArrayHasKey('vhosts', $export['json']);
            self::assertArrayHasKey('exchanges', $export['json']);
            self::assertArrayHasKey('queues', $export['json']);
            self::assertArrayHasKey('bindings', $export['json']);

            // Import new exchange, queue, and binding via POST /api/definitions
            $import = $api->request('POST', '/api/definitions', [
                'exchanges' => [
                    [
                        'name' => $ex,
                        'vhost' => '/',
                        'type' => 'direct',
                        'durable' => true,
                        'auto_delete' => false,
                        'internal' => false,
                        'arguments' => [],
                    ],
                ],
                'queues' => [
                    [
                        'name' => $q,
                        'vhost' => '/',
                        'durable' => true,
                        'auto_delete' => false,
                        'arguments' => [],
                    ],
                ],
                'bindings' => [
                    [
                        'source' => $ex,
                        'vhost' => '/',
                        'destination' => $q,
                        'destination_type' => 'queue',
                        'routing_key' => 'def.rk',
                        'arguments' => [],
                    ],
                ],
            ]);
            self::assertContains($import['status'], [200, 201, 204], "POST /api/definitions failed: {$import['status']} {$import['raw']}");

            // Verify imported topology works end-to-end
            self::assertSame(200, $api->request('GET', '/api/exchanges/%2F/' . rawurlencode($ex))['status']);
            self::assertSame(200, $api->request('GET', '/api/queues/%2F/' . rawurlencode($q))['status']);

            $pub = $api->request('POST', '/api/exchanges/%2F/' . rawurlencode($ex) . '/publish', [
                'routing_key' => 'def.rk',
                'payload' => 'imported-def-msg',
                'payload_encoding' => 'string',
                'properties' => [],
            ]);
            self::assertSame(200, $pub['status']);
            self::assertTrue($pub['json']['routed'] ?? false);

            $got = $api->request('POST', '/api/queues/%2F/' . rawurlencode($q) . '/get', [
                'count' => 1,
                'ackmode' => 'ack_requeue_false',
                'encoding' => 'auto',
            ]);
            self::assertSame(200, $got['status']);
            self::assertCount(1, $got['json']);
            self::assertSame('imported-def-msg', $got['json'][0]['payload']);

            // Re-export must contain the imported exchange & queue
            $reExport = $api->request('GET', '/api/definitions');
            self::assertSame(200, $reExport['status']);
            $qNames = array_column(is_array($reExport['json']['queues'] ?? null) ? $reExport['json']['queues'] : [], 'name');
            self::assertContains($q, $qNames);
        } finally {
            $api->request('DELETE', '/api/queues/%2F/' . rawurlencode($q));
            $api->request('DELETE', '/api/exchanges/%2F/' . rawurlencode($ex));
        }
    }
}
