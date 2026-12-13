<?php

declare(strict_types=1);

namespace RustMq\Compat\Tests;

use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPExceptionInterface;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPArray;
use PhpAmqpLib\Wire\AMQPTable;
use PHPUnit\Framework\TestCase;
use RustMq\Compat\CompatEnv;
use Throwable;

final class AmqpCompatTest extends TestCase
{
    private function connect(string $user = 'guest', string $pass = 'guest', string $vhost = '/'): AMQPStreamConnection
    {
        return new AMQPStreamConnection(
            CompatEnv::host(),
            CompatEnv::amqpPort(),
            $user,
            $pass,
            $vhost,
            false,
            'AMQPLAIN',
            null,
            'en_US',
            5.0,
            5.0,
            null,
            false,
            0,
            5.0,
        );
    }

    private function safeClose(?AMQPStreamConnection $conn): void
    {
        if ($conn === null) {
            return;
        }
        try {
            if ($conn->isConnected()) {
                $conn->close();
            }
        } catch (Throwable) {
            // Ignore tear-down close errors on already-closed connections.
        }
    }

    private function pollGet(AMQPChannel $ch, string $queue, bool $noAck = true, int $timeoutMs = 1500): ?AMQPMessage
    {
        $deadline = microtime(true) + ($timeoutMs / 1000.0);
        do {
            $msg = $ch->basic_get($queue, $noAck);
            if ($msg !== null) {
                return $msg;
            }
            usleep(20_000);
        } while (microtime(true) < $deadline);

        return null;
    }

    /**
     * @return array<string, mixed>
     */
    private function extractHeaders(AMQPMessage $msg): array
    {
        if (!$msg->has('application_headers')) {
            return [];
        }
        $headers = $msg->get('application_headers');
        if ($headers instanceof AMQPTable) {
            /** @var array<string, mixed> */
            return $headers->getNativeData();
        }
        return is_array($headers) ? $headers : [];
    }

    /**
     * 1. Direct, Fanout, Topic (* and #), and Headers (x-match=all & any) exchanges.
     */
    public function testDirectFanoutTopicAndHeadersExchanges(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            // Direct exchange
            $directEx = CompatEnv::unique('php.direct');
            $dq1 = CompatEnv::unique('php.dq1');
            $dq2 = CompatEnv::unique('php.dq2');
            $ch->exchange_declare($directEx, 'direct', false, true, false);
            $ch->queue_declare($dq1, false, true, false, false);
            $ch->queue_declare($dq2, false, true, false, false);
            $ch->queue_bind($dq1, $directEx, 'alpha');
            $ch->queue_bind($dq2, $directEx, 'beta');

            $ch->basic_publish(new AMQPMessage('msg-alpha'), $directEx, 'alpha');
            $ch->wait_for_pending_acks(5.0);

            $m = $this->pollGet($ch, $dq1, true);
            self::assertNotNull($m);
            self::assertSame('msg-alpha', $m->getBody());
            self::assertNull($ch->basic_get($dq2, true), 'Direct exchange must not route non-matching key');

            // Fanout exchange
            $fanoutEx = CompatEnv::unique('php.fanout');
            $fq1 = CompatEnv::unique('php.fq1');
            $fq2 = CompatEnv::unique('php.fq2');
            $ch->exchange_declare($fanoutEx, 'fanout', false, true, false);
            $ch->queue_declare($fq1, false, true, false, false);
            $ch->queue_declare($fq2, false, true, false, false);
            $ch->queue_bind($fq1, $fanoutEx);
            $ch->queue_bind($fq2, $fanoutEx);

            $ch->basic_publish(new AMQPMessage('broadcast-msg'), $fanoutEx, 'ignored.key');
            $ch->wait_for_pending_acks(5.0);

            $fm1 = $this->pollGet($ch, $fq1, true);
            $fm2 = $this->pollGet($ch, $fq2, true);
            self::assertNotNull($fm1);
            self::assertNotNull($fm2);
            self::assertSame('broadcast-msg', $fm1->getBody());
            self::assertSame('broadcast-msg', $fm2->getBody());

            // Topic exchange (* single word, # zero or more words)
            $topicEx = CompatEnv::unique('php.topic');
            $tqStar = CompatEnv::unique('php.tq.star');
            $tqHash = CompatEnv::unique('php.tq.hash');
            $ch->exchange_declare($topicEx, 'topic', false, true, false);
            $ch->queue_declare($tqStar, false, true, false, false);
            $ch->queue_declare($tqHash, false, true, false, false);
            $ch->queue_bind($tqStar, $topicEx, 'orders.*.created');
            $ch->queue_bind($tqHash, $topicEx, 'orders.#');

            $ch->basic_publish(new AMQPMessage('t-one'), $topicEx, 'orders.us.created');
            $ch->basic_publish(new AMQPMessage('t-deep'), $topicEx, 'orders.eu.vip.created');
            $ch->basic_publish(new AMQPMessage('t-miss'), $topicEx, 'billing.us.created');
            $ch->wait_for_pending_acks(5.0);

            $star1 = $this->pollGet($ch, $tqStar, true);
            self::assertNotNull($star1);
            self::assertSame('t-one', $star1->getBody());
            self::assertNull($ch->basic_get($tqStar, true), 'orders.*.created must not match 4-segment key');

            $hashBodies = [];
            for ($i = 0; $i < 2; $i++) {
                $hm = $this->pollGet($ch, $tqHash, true);
                self::assertNotNull($hm);
                $hashBodies[] = $hm->getBody();
            }
            self::assertSame(['t-one', 't-deep'], $hashBodies);
            self::assertNull($ch->basic_get($tqHash, true));

            // Headers exchange (x-match=all and x-match=any)
            $headersEx = CompatEnv::unique('php.headers');
            $hqAll = CompatEnv::unique('php.hq.all');
            $hqAny = CompatEnv::unique('php.hq.any');
            $ch->exchange_declare($headersEx, 'headers', false, true, false);
            $ch->queue_declare($hqAll, false, true, false, false);
            $ch->queue_declare($hqAny, false, true, false, false);
            $ch->queue_bind($hqAll, $headersEx, '', false, new AMQPTable([
                'x-match' => 'all',
                'region' => 'apac',
                'tier' => 'gold',
            ]));
            $ch->queue_bind($hqAny, $headersEx, '', false, new AMQPTable([
                'x-match' => 'any',
                'region' => 'apac',
                'tier' => 'gold',
            ]));

            $ch->basic_publish(
                new AMQPMessage('h-both', ['application_headers' => new AMQPTable(['region' => 'apac', 'tier' => 'gold'])]),
                $headersEx,
            );
            $ch->basic_publish(
                new AMQPMessage('h-partial', ['application_headers' => new AMQPTable(['region' => 'apac', 'tier' => 'silver'])]),
                $headersEx,
            );
            $ch->basic_publish(
                new AMQPMessage('h-none', ['application_headers' => new AMQPTable(['region' => 'eu', 'tier' => 'bronze'])]),
                $headersEx,
            );
            $ch->wait_for_pending_acks(5.0);

            $allMsg = $this->pollGet($ch, $hqAll, true);
            self::assertNotNull($allMsg);
            self::assertSame('h-both', $allMsg->getBody());
            self::assertNull($ch->basic_get($hqAll, true), 'x-match=all must require all bound headers');

            $anyBodies = [];
            for ($i = 0; $i < 2; $i++) {
                $am = $this->pollGet($ch, $hqAny, true);
                self::assertNotNull($am);
                $anyBodies[] = $am->getBody();
            }
            self::assertSame(['h-both', 'h-partial'], $anyBodies);
            self::assertNull($ch->basic_get($hqAny, true));
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 2. Publisher Confirms (confirm_select + wait_for_pending_acks) + Mandatory basic.return listener.
     */
    public function testPublisherConfirmsAndMandatoryReturn(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $acked = [];
            $returned = [];

            $ch->set_ack_handler(static function (AMQPMessage $message) use (&$acked): void {
                $acked[] = $message->getBody();
            });
            $ch->set_return_listener(static function (
                int $replyCode,
                string $replyText,
                string $exchange,
                string $routingKey,
                AMQPMessage $message
            ) use (&$returned): void {
                $returned[] = [
                    'reply_code' => $replyCode,
                    'reply_text' => $replyText,
                    'exchange' => $exchange,
                    'routing_key' => $routingKey,
                    'body' => $message->getBody(),
                ];
            });
            $ch->confirm_select();

            $ex = CompatEnv::unique('php.confirm.ex');
            $q = CompatEnv::unique('php.confirm.q');
            $ch->exchange_declare($ex, 'direct', false, true, false);
            $ch->queue_declare($q, false, true, false, false);
            $ch->queue_bind($q, $ex, 'valid');

            // Routable message
            $ch->basic_publish(new AMQPMessage('confirmed-ok'), $ex, 'valid', true);
            // Unroutable mandatory message -> must trigger basic.return (312 NO_ROUTE) before ack
            $ch->basic_publish(new AMQPMessage('unroutable-payload'), $ex, 'no.such.route', true);
            $ch->wait_for_pending_acks_returns(5.0);

            self::assertCount(2, $acked, 'Both routed and returned publishes must be confirmed');
            self::assertContains('confirmed-ok', $acked);
            self::assertContains('unroutable-payload', $acked);

            self::assertCount(1, $returned, 'Mandatory unroutable message must trigger basic.return');
            self::assertSame(312, $returned[0]['reply_code']);
            self::assertSame($ex, $returned[0]['exchange']);
            self::assertSame('no.such.route', $returned[0]['routing_key']);
            self::assertSame('unroutable-payload', $returned[0]['body']);

            $got = $this->pollGet($ch, $q, true);
            self::assertNotNull($got);
            self::assertSame('confirmed-ok', $got->getBody());
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 3. Priority queue (x-max-priority) ordering + nack(false) -> DLX with x-death header.
     */
    public function testPriorityQueueAndNackToDlxWithXDeath(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            $dlx = CompatEnv::unique('php.prio.dlx');
            $dlq = CompatEnv::unique('php.prio.dlq');
            $q = CompatEnv::unique('php.prio.q');

            $ch->exchange_declare($dlx, 'direct', false, true, false);
            $ch->queue_declare($dlq, false, true, false, false);
            $ch->queue_bind($dlq, $dlx, 'dead-prio');

            $ch->queue_declare($q, false, true, false, false, false, new AMQPTable([
                'x-max-priority' => 10,
                'x-dead-letter-exchange' => $dlx,
                'x-dead-letter-routing-key' => 'dead-prio',
            ]));

            $ch->basic_publish(new AMQPMessage('p-low', ['priority' => 1, 'delivery_mode' => 2]), '', $q);
            $ch->basic_publish(new AMQPMessage('p-high', ['priority' => 9, 'delivery_mode' => 2]), '', $q);
            $ch->basic_publish(new AMQPMessage('p-mid', ['priority' => 5, 'delivery_mode' => 2]), '', $q);
            $ch->wait_for_pending_acks(5.0);

            $m1 = $this->pollGet($ch, $q, false);
            self::assertNotNull($m1);
            self::assertSame('p-high', $m1->getBody(), 'Priority 9 message must be delivered first');
            // Reject without requeue -> must dead-letter to DLX
            $m1->nack(false);

            $m2 = $this->pollGet($ch, $q, false);
            self::assertNotNull($m2);
            self::assertSame('p-mid', $m2->getBody(), 'Priority 5 message must be delivered second');
            $m2->ack();

            $m3 = $this->pollGet($ch, $q, false);
            self::assertNotNull($m3);
            self::assertSame('p-low', $m3->getBody(), 'Priority 1 message must be delivered third');
            $m3->ack();

            $dead = $this->pollGet($ch, $dlq, true);
            self::assertNotNull($dead, 'nack(false) must dead-letter message to DLX');
            self::assertSame('p-high', $dead->getBody());

            $headers = $this->extractHeaders($dead);
            self::assertArrayHasKey('x-death', $headers, 'Dead-lettered message must include x-death header');
            self::assertIsArray($headers['x-death']);
            self::assertNotEmpty($headers['x-death']);
            $firstDeath = $headers['x-death'][0];
            self::assertIsArray($firstDeath);
            self::assertSame('rejected', $firstDeath['reason'] ?? null);
            self::assertSame($q, $firstDeath['queue'] ?? null);
            self::assertGreaterThanOrEqual(1, (int) ($firstDeath['count'] ?? 0));
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 4. nack(true) requeue (redelivered=true) + basic_recover(true).
     */
    public function testNackRequeueAndBasicRecover(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            // Part A: nack(true) sets redelivered=true
            $q1 = CompatEnv::unique('php.requeue.q');
            $ch->queue_declare($q1, false, true, false, false);
            $ch->basic_publish(new AMQPMessage('requeue-me'), '', $q1);
            $ch->wait_for_pending_acks(5.0);

            $first = $this->pollGet($ch, $q1, false);
            self::assertNotNull($first);
            self::assertSame('requeue-me', $first->getBody());
            self::assertFalse($first->isRedelivered(), 'Initial delivery must have redelivered=false');
            $first->nack(true);

            $second = $this->pollGet($ch, $q1, false);
            self::assertNotNull($second);
            self::assertSame('requeue-me', $second->getBody());
            self::assertTrue($second->isRedelivered(), 'Message after nack(true) must have redelivered=true');
            $second->ack();

            // Part B: basic_recover(true) redelivers unacked messages on consumer channel
            $q2 = CompatEnv::unique('php.recover.q');
            $ch->queue_declare($q2, false, true, false, false);
            $ch->basic_publish(new AMQPMessage('recover-me'), '', $q2);
            $ch->wait_for_pending_acks(5.0);

            $received = [];
            $ctag = $ch->basic_consume($q2, '', false, false, false, false, static function (AMQPMessage $msg) use (&$received): void {
                $received[] = [
                    'body' => $msg->getBody(),
                    'redelivered' => $msg->isRedelivered(),
                    'msg' => $msg,
                ];
            });

            $ch->wait(null, false, 3.0);
            self::assertCount(1, $received);
            self::assertSame('recover-me', $received[0]['body']);
            self::assertFalse($received[0]['redelivered']);

            // Trigger basic.recover(requeue=true) without acking first delivery
            $ch->basic_recover(true);
            $ch->wait(null, false, 3.0);

            self::assertCount(2, $received, 'basic_recover(true) must redeliver unacked message');
            self::assertSame('recover-me', $received[1]['body']);
            self::assertTrue($received[1]['redelivered'], 'Recovered message must have redelivered=true');
            /** @var AMQPMessage $lastMsg */
            $lastMsg = $received[1]['msg'];
            $lastMsg->ack();
            $ch->basic_cancel($ctag);
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 5. Queue x-message-ttl and per-message expiration -> DLX.
     */
    public function testQueueTtlAndPerMessageExpirationToDlx(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            // Part A: Queue-level x-message-ttl
            $dlx1 = CompatEnv::unique('php.qttl.dlx');
            $dlq1 = CompatEnv::unique('php.qttl.dlq');
            $q1 = CompatEnv::unique('php.qttl.q');
            $ch->exchange_declare($dlx1, 'direct', false, true, false);
            $ch->queue_declare($dlq1, false, true, false, false);
            $ch->queue_bind($dlq1, $dlx1, 'expired-q');
            $ch->queue_declare($q1, false, true, false, false, false, new AMQPTable([
                'x-message-ttl' => 200,
                'x-dead-letter-exchange' => $dlx1,
                'x-dead-letter-routing-key' => 'expired-q',
            ]));

            $ch->basic_publish(new AMQPMessage('expires-by-queue-ttl'), '', $q1);
            $ch->wait_for_pending_acks(5.0);

            usleep(350_000);

            self::assertNull($ch->basic_get($q1, true), 'Queue-TTL message must expire from source queue');
            $dead1 = $this->pollGet($ch, $dlq1, true, 1500);
            self::assertNotNull($dead1, 'Expired queue-TTL message must route to DLX');
            self::assertSame('expires-by-queue-ttl', $dead1->getBody());
            $h1 = $this->extractHeaders($dead1);
            self::assertArrayHasKey('x-death', $h1);
            self::assertSame('expired', $h1['x-death'][0]['reason'] ?? null);

            // Part B: Per-message expiration
            $dlx2 = CompatEnv::unique('php.mttl.dlx');
            $dlq2 = CompatEnv::unique('php.mttl.dlq');
            $q2 = CompatEnv::unique('php.mttl.q');
            $ch->exchange_declare($dlx2, 'direct', false, true, false);
            $ch->queue_declare($dlq2, false, true, false, false);
            $ch->queue_bind($dlq2, $dlx2, 'expired-m');
            $ch->queue_declare($q2, false, true, false, false, false, new AMQPTable([
                'x-dead-letter-exchange' => $dlx2,
                'x-dead-letter-routing-key' => 'expired-m',
            ]));

            $ch->basic_publish(new AMQPMessage('expires-by-msg-ttl', ['expiration' => '200']), '', $q2);
            $ch->basic_publish(new AMQPMessage('no-expiry-msg'), '', $q2);
            $ch->wait_for_pending_acks(5.0);

            usleep(350_000);

            $alive = $this->pollGet($ch, $q2, true);
            self::assertNotNull($alive);
            self::assertSame('no-expiry-msg', $alive->getBody(), 'Only non-expired message should remain in queue');

            $dead2 = $this->pollGet($ch, $dlq2, true, 1500);
            self::assertNotNull($dead2, 'Per-message expired item must route to DLX');
            self::assertSame('expires-by-msg-ttl', $dead2->getBody());
            $h2 = $this->extractHeaders($dead2);
            self::assertArrayHasKey('x-death', $h2);
            self::assertSame('expired', $h2['x-death'][0]['reason'] ?? null);
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 6. Large 200 KiB multi-frame body + rich AMQPTable nested headers & properties.
     */
    public function testLargeMultiFrameBodyAndRichNestedProperties(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            $q = CompatEnv::unique('php.large.q');
            $ch->queue_declare($q, false, true, false, false);

            // 200 KiB deterministic binary payload (> 131072 frame_max)
            $chunk = '';
            for ($i = 0; $i < 256; $i++) {
                $chunk .= chr($i);
            }
            $body = str_repeat($chunk, 800); // 204,800 bytes
            self::assertSame(204_800, strlen($body));

            $ts = 1_700_000_000;
            $nestedHeaders = new AMQPTable([
                'str_key' => 'hello-rustmq',
                'int_key' => 42,
                'bool_true' => true,
                'bool_false' => false,
                'nested_table' => new AMQPTable([
                    'env' => 'compat',
                    'retries' => 3,
                ]),
                'nested_array' => new AMQPArray(['a', 'b', 7]),
            ]);

            $msg = new AMQPMessage($body, [
                'content_type' => 'application/octet-stream',
                'content_encoding' => 'identity',
                'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                'priority' => 4,
                'correlation_id' => 'corr-php-200k',
                'reply_to' => 'reply.queue',
                'message_id' => 'msg-php-200k',
                'timestamp' => $ts,
                'type' => 'compat.large',
                'user_id' => 'guest',
                'app_id' => 'rustmq-php-compat',
                'application_headers' => $nestedHeaders,
            ]);

            $ch->basic_publish($msg, '', $q);
            $ch->wait_for_pending_acks(5.0);

            $rx = $this->pollGet($ch, $q, true, 3000);
            self::assertNotNull($rx);
            self::assertSame(strlen($body), strlen($rx->getBody()));
            self::assertSame(hash('sha256', $body), hash('sha256', $rx->getBody()));

            self::assertSame('application/octet-stream', $rx->get('content_type'));
            self::assertSame('identity', $rx->get('content_encoding'));
            self::assertSame(2, $rx->get('delivery_mode'));
            self::assertSame(4, $rx->get('priority'));
            self::assertSame('corr-php-200k', $rx->get('correlation_id'));
            self::assertSame('reply.queue', $rx->get('reply_to'));
            self::assertSame('msg-php-200k', $rx->get('message_id'));
            self::assertSame($ts, $rx->get('timestamp'));
            self::assertSame('compat.large', $rx->get('type'));
            self::assertSame('guest', $rx->get('user_id'));
            self::assertSame('rustmq-php-compat', $rx->get('app_id'));

            $rxHeaders = $this->extractHeaders($rx);
            self::assertSame('hello-rustmq', $rxHeaders['str_key'] ?? null);
            self::assertSame(42, $rxHeaders['int_key'] ?? null);
            self::assertTrue($rxHeaders['bool_true'] ?? false);
            self::assertFalse($rxHeaders['bool_false'] ?? true);
            self::assertSame(['env' => 'compat', 'retries' => 3], $rxHeaders['nested_table'] ?? null);
            self::assertSame(['a', 'b', 7], $rxHeaders['nested_array'] ?? null);
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 7. Exchange-to-Exchange binding (exchange_bind & exchange_unbind).
     */
    public function testExchangeToExchangeBindingAndUnbind(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            $srcEx = CompatEnv::unique('php.e2e.src');
            $dstEx = CompatEnv::unique('php.e2e.dst');
            $e2eQ = CompatEnv::unique('php.e2e.q');
            $ch->exchange_declare($srcEx, 'direct', false, true, false);
            $ch->exchange_declare($dstEx, 'fanout', false, true, false);
            $ch->queue_declare($e2eQ, false, true, false, false);
            $ch->exchange_bind($dstEx, $srcEx, 'route.e2e');
            $ch->queue_bind($e2eQ, $dstEx);

            $ch->basic_publish(new AMQPMessage('via-e2e'), $srcEx, 'route.e2e');
            $ch->wait_for_pending_acks(5.0);

            $m = $this->pollGet($ch, $e2eQ, true);
            self::assertNotNull($m);
            self::assertSame('via-e2e', $m->getBody());

            // Unbind E2E (AMQP 0-9-1 RabbitMQ spec: exchange.unbind (40,40) -> exchange.unbind-ok (40,51))
            $ch->exchange_unbind($dstEx, $srcEx, 'route.e2e');
            $ch->basic_publish(new AMQPMessage('after-unbind'), $srcEx, 'route.e2e');
            $ch->wait_for_pending_acks(5.0);
            self::assertNull($ch->basic_get($e2eQ, true));
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 8. Alternate Exchange fallback routing for unroutable messages.
     */
    public function testAlternateExchange(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            $aeEx = CompatEnv::unique('php.ae.fallback');
            $aeQ = CompatEnv::unique('php.ae.q');
            $mainEx = CompatEnv::unique('php.ae.main');
            $mainQ = CompatEnv::unique('php.ae.main.q');

            $ch->exchange_declare($aeEx, 'fanout', false, true, false);
            $ch->queue_declare($aeQ, false, true, false, false);
            $ch->queue_bind($aeQ, $aeEx);

            $ch->exchange_declare($mainEx, 'direct', false, true, false, false, false, new AMQPTable([
                'alternate-exchange' => $aeEx,
            ]));
            $ch->queue_declare($mainQ, false, true, false, false);
            $ch->queue_bind($mainQ, $mainEx, 'known');

            $ch->basic_publish(new AMQPMessage('matched-main'), $mainEx, 'known');
            $ch->basic_publish(new AMQPMessage('fell-back-ae'), $mainEx, 'unknown');
            $ch->wait_for_pending_acks(5.0);

            $mainMsg = $this->pollGet($ch, $mainQ, true);
            self::assertNotNull($mainMsg);
            self::assertSame('matched-main', $mainMsg->getBody());

            $aeMsg = $this->pollGet($ch, $aeQ, true);
            self::assertNotNull($aeMsg, 'Unroutable message must fall back to alternate-exchange');
            self::assertSame('fell-back-ae', $aeMsg->getBody());
            self::assertNull($ch->basic_get($aeQ, true), 'Matched message must not enter alternate-exchange');
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 8. x-delayed-message exchange + x-consistent-hash exchange.
     */
    public function testDelayedMessageAndConsistentHashExchanges(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            // Part A: x-delayed-message
            $delayEx = CompatEnv::unique('php.delayed.ex');
            $delayQ = CompatEnv::unique('php.delayed.q');
            $ch->exchange_declare($delayEx, 'x-delayed-message', false, true, false, false, false, new AMQPTable([
                'x-delayed-type' => 'direct',
            ]));
            $ch->queue_declare($delayQ, false, true, false, false);
            $ch->queue_bind($delayQ, $delayEx, 'tick');

            $t0 = microtime(true);
            $ch->basic_publish(
                new AMQPMessage('delayed-300ms', [
                    'application_headers' => new AMQPTable(['x-delay' => 300]),
                ]),
                $delayEx,
                'tick',
            );
            $ch->wait_for_pending_acks(5.0);

            self::assertNull($ch->basic_get($delayQ, true), 'Delayed message must not be immediately available');

            $delayedMsg = $this->pollGet($ch, $delayQ, true, 1500);
            $elapsedMs = (microtime(true) - $t0) * 1000.0;
            self::assertNotNull($delayedMsg, 'Delayed message must arrive after delay elapses');
            self::assertSame('delayed-300ms', $delayedMsg->getBody());
            self::assertGreaterThanOrEqual(220.0, $elapsedMs, "Expected delay >=220ms, got {$elapsedMs}ms");

            // Part B: x-consistent-hash
            $hashEx = CompatEnv::unique('php.chash.ex');
            $hq1 = CompatEnv::unique('php.chash.q1');
            $hq2 = CompatEnv::unique('php.chash.q2');
            $ch->exchange_declare($hashEx, 'x-consistent-hash', false, true, false);
            $ch->queue_declare($hq1, false, true, false, false);
            $ch->queue_declare($hq2, false, true, false, false);
            $ch->queue_bind($hq1, $hashEx, '10');
            $ch->queue_bind($hq2, $hashEx, '10');

            // Publish 24 distinct keys plus 4 duplicates of a fixed key to check determinism + spread
            for ($i = 0; $i < 24; $i++) {
                $ch->basic_publish(new AMQPMessage("k-{$i}"), $hashEx, "user-key-{$i}");
            }
            for ($i = 0; $i < 4; $i++) {
                $ch->basic_publish(new AMQPMessage("sticky-{$i}"), $hashEx, 'sticky-session-42');
            }
            $ch->wait_for_pending_acks(5.0);

            $drain = function (string $queue) use ($ch): array {
                $items = [];
                while (($m = $ch->basic_get($queue, true)) !== null) {
                    $items[] = $m->getBody();
                }
                return $items;
            };

            $b1 = $drain($hq1);
            $b2 = $drain($hq2);
            self::assertSame(28, count($b1) + count($b2), 'All 28 messages must be delivered exactly once across ring');
            self::assertGreaterThan(0, count($b1), 'Consistent hash ring should distribute to queue 1');
            self::assertGreaterThan(0, count($b2), 'Consistent hash ring should distribute to queue 2');

            $stickyIn1 = count(array_filter($b1, static fn (string $v): bool => str_starts_with($v, 'sticky-')));
            $stickyIn2 = count(array_filter($b2, static fn (string $v): bool => str_starts_with($v, 'sticky-')));
            self::assertTrue(
                ($stickyIn1 === 4 && $stickyIn2 === 0) || ($stickyIn1 === 0 && $stickyIn2 === 4),
                "Same routing key must hash deterministically to one queue (q1={$stickyIn1}, q2={$stickyIn2})"
            );
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 9. Local TX (tx_select / tx_rollback / tx_commit).
     */
    public function testLocalTransactionsRollbackAndCommit(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $q = CompatEnv::unique('php.tx.q');
            $ch->queue_declare($q, false, true, false, false);

            $ch->tx_select();
            $ch->basic_publish(new AMQPMessage('rolled-back-1'), '', $q);
            $ch->basic_publish(new AMQPMessage('rolled-back-2'), '', $q);
            $ch->tx_rollback();

            self::assertNull($ch->basic_get($q, true), 'Rolled back messages must not be visible');

            $ch->basic_publish(new AMQPMessage('committed-1'), '', $q);
            $ch->basic_publish(new AMQPMessage('committed-2'), '', $q);
            $ch->tx_commit();

            $m1 = $this->pollGet($ch, $q, true);
            $m2 = $this->pollGet($ch, $q, true);
            self::assertNotNull($m1);
            self::assertNotNull($m2);
            self::assertSame('committed-1', $m1->getBody());
            self::assertSame('committed-2', $m2->getBody());
            self::assertNull($ch->basic_get($q, true));
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 10. Quorum queue (x-delivery-limit -> DLX).
     */
    public function testQuorumQueueDeliveryLimitToDlx(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            $dlx = CompatEnv::unique('php.quorum.dlx');
            $dlq = CompatEnv::unique('php.quorum.dlq');
            $qq = CompatEnv::unique('php.quorum.q');

            $ch->exchange_declare($dlx, 'direct', false, true, false);
            $ch->queue_declare($dlq, false, true, false, false);
            $ch->queue_bind($dlq, $dlx, 'poison');

            $ch->queue_declare($qq, false, true, false, false, false, new AMQPTable([
                'x-queue-type' => 'quorum',
                'x-delivery-limit' => 2,
                'x-dead-letter-exchange' => $dlx,
                'x-dead-letter-routing-key' => 'poison',
            ]));

            $ch->basic_publish(new AMQPMessage('poison-msg', ['delivery_mode' => 2]), '', $qq);
            $ch->wait_for_pending_acks(5.0);

            // Attempt 1
            $attempt1 = $this->pollGet($ch, $qq, false);
            self::assertNotNull($attempt1);
            self::assertSame('poison-msg', $attempt1->getBody());
            $attempt1->nack(true);

            // Attempt 2 (redelivered with x-delivery-count = 1)
            $attempt2 = $this->pollGet($ch, $qq, false);
            self::assertNotNull($attempt2);
            self::assertSame('poison-msg', $attempt2->getBody());
            self::assertTrue($attempt2->isRedelivered());
            $h2 = $this->extractHeaders($attempt2);
            self::assertSame(1, $h2['x-delivery-count'] ?? null, '2nd quorum delivery should carry x-delivery-count=1');
            $attempt2->nack(true);

            // After 2 failed deliveries with x-delivery-limit=2, message must be dead-lettered
            self::assertNull($ch->basic_get($qq, false), 'Quorum queue must dead-letter after exceeding x-delivery-limit=2');

            $dead = $this->pollGet($ch, $dlq, true, 1500);
            self::assertNotNull($dead, 'Exceeded delivery-limit message must appear in DLQ');
            self::assertSame('poison-msg', $dead->getBody());
            $dh = $this->extractHeaders($dead);
            self::assertArrayHasKey('x-death', $dh);
            self::assertSame('delivery_limit', $dh['x-death'][0]['reason'] ?? null);
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 11. Stream queue (x-stream-offset=first) non-destructive replay.
     */
    public function testStreamQueueNonDestructiveReplay(): void
    {
        $conn = $this->connect();
        try {
            $pubCh = $conn->channel();
            $pubCh->confirm_select();

            $sq = CompatEnv::unique('php.stream.q');
            $pubCh->queue_declare($sq, false, true, false, false, false, new AMQPTable([
                'x-queue-type' => 'stream',
            ]));

            $expected = ['stream-item-1', 'stream-item-2', 'stream-item-3'];
            foreach ($expected as $payload) {
                $pubCh->basic_publish(new AMQPMessage($payload, ['delivery_mode' => 2]), '', $sq);
            }
            $pubCh->wait_for_pending_acks(5.0);

            // Consumer 1 reads from offset='first'
            $readAll = function () use ($conn, $sq): array {
                $c = $conn->channel();
                $c->basic_qos(0, 10, false);
                $items = [];
                $ctag = $c->basic_consume(
                    $sq,
                    '',
                    false,
                    false,
                    false,
                    false,
                    static function (AMQPMessage $msg) use (&$items): void {
                        $items[] = $msg->getBody();
                        $msg->ack();
                    },
                    null,
                    new AMQPTable(['x-stream-offset' => 'first']),
                );

                $deadline = microtime(true) + 3.0;
                while (count($items) < 3 && microtime(true) < $deadline) {
                    try {
                        $c->wait(null, false, 0.5);
                    } catch (AMQPTimeoutException) {
                        break;
                    }
                }
                $c->basic_cancel($ctag);
                $c->close();
                return $items;
            };

            $run1 = $readAll();
            self::assertSame($expected, $run1, 'First stream consumer must receive all 3 messages');

            // Consumer 2 replays from offset='first' (must be non-destructive!)
            $run2 = $readAll();
            self::assertSame($expected, $run2, 'Second stream consumer must replay the exact same 3 messages');
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 12. Single Active Consumer (x-single-active-consumer) failover + basic_qos(1) backpressure.
     */
    public function testSingleActiveConsumerFailoverAndQosBackpressure(): void
    {
        $conn1 = $this->connect();
        $conn2 = $this->connect();
        try {
            // Part A: Single Active Consumer failover
            $sacQ = CompatEnv::unique('php.sac.q');
            $pubCh = $conn1->channel();
            $pubCh->confirm_select();
            $pubCh->queue_declare($sacQ, false, true, false, false, false, new AMQPTable([
                'x-single-active-consumer' => true,
            ]));

            $c1Ch = $conn1->channel();
            $c2Ch = $conn2->channel();
            $c1Bodies = [];
            $c2Bodies = [];

            $ctag1 = $c1Ch->basic_consume($sacQ, 'sac-c1', false, false, false, false, static function (AMQPMessage $m) use (&$c1Bodies): void {
                $c1Bodies[] = $m->getBody();
                $m->ack();
            });
            $ctag2 = $c2Ch->basic_consume($sacQ, 'sac-c2', false, false, false, false, static function (AMQPMessage $m) use (&$c2Bodies): void {
                $c2Bodies[] = $m->getBody();
                $m->ack();
            });

            foreach (['sac-1', 'sac-2', 'sac-3'] as $p) {
                $pubCh->basic_publish(new AMQPMessage($p), '', $sacQ);
            }
            $pubCh->wait_for_pending_acks(5.0);

            $deadline = microtime(true) + 3.0;
            while (count($c1Bodies) < 3 && microtime(true) < $deadline) {
                $c1Ch->wait(null, false, 0.5);
            }
            // Confirm C2 received nothing while C1 is active
            try {
                $c2Ch->wait(null, false, 0.25);
            } catch (AMQPTimeoutException) {
                // Expected: C2 is standby
            }
            self::assertSame(['sac-1', 'sac-2', 'sac-3'], $c1Bodies);
            self::assertSame([], $c2Bodies, 'Standby SAC consumer must not receive messages while C1 is active');

            // Cancel C1 -> C2 must automatically become active consumer
            $c1Ch->basic_cancel($ctag1);
            $c1Ch->close();

            foreach (['sac-4', 'sac-5'] as $p) {
                $pubCh->basic_publish(new AMQPMessage($p), '', $sacQ);
            }
            $pubCh->wait_for_pending_acks(5.0);

            $deadline = microtime(true) + 3.0;
            while (count($c2Bodies) < 2 && microtime(true) < $deadline) {
                $c2Ch->wait(null, false, 0.5);
            }
            self::assertSame(['sac-4', 'sac-5'], $c2Bodies, 'SAC failover must deliver subsequent messages to C2');
            $c2Ch->basic_cancel($ctag2);
            $c2Ch->close();

            // Part B: basic_qos(prefetch_count=1) backpressure
            $qosQ = CompatEnv::unique('php.qos.q');
            $pubCh->queue_declare($qosQ, false, true, false, false);
            foreach (['qos-1', 'qos-2', 'qos-3'] as $p) {
                $pubCh->basic_publish(new AMQPMessage($p), '', $qosQ);
            }
            $pubCh->wait_for_pending_acks(5.0);

            $qosCh = $conn2->channel();
            $qosCh->basic_qos(0, 1, false);
            /** @var list<AMQPMessage> $inflight */
            $inflight = [];
            $qosTag = $qosCh->basic_consume($qosQ, '', false, false, false, false, static function (AMQPMessage $m) use (&$inflight): void {
                $inflight[] = $m;
            });

            // Receive 1st message without acking
            $qosCh->wait(null, false, 2.0);
            self::assertCount(1, $inflight);
            self::assertSame('qos-1', $inflight[0]->getBody());

            // Server MUST NOT push 2nd message while prefetch=1 is saturated
            $gotExtra = false;
            try {
                $qosCh->wait(null, false, 0.3);
                $gotExtra = count($inflight) > 1;
            } catch (AMQPTimeoutException) {
                $gotExtra = false;
            }
            self::assertFalse($gotExtra, 'basic_qos(1) must block delivery of 2nd message before 1st is acked');

            // Ack 1st -> 2nd arrives; ack 2nd -> 3rd arrives
            $inflight[0]->ack();
            $qosCh->wait(null, false, 2.0);
            self::assertCount(2, $inflight);
            self::assertSame('qos-2', $inflight[1]->getBody());

            $inflight[1]->ack();
            $qosCh->wait(null, false, 2.0);
            self::assertCount(3, $inflight);
            self::assertSame('qos-3', $inflight[2]->getBody());
            $inflight[2]->ack();

            $qosCh->basic_cancel($qosTag);
            $qosCh->close();
        } finally {
            $this->safeClose($conn2);
            $this->safeClose($conn1);
        }
    }

    /**
     * 13. x-max-length (drop-head & reject-publish) + CC/BCC routing (BCC stripped).
     */
    public function testMaxLengthOverflowModesAndCcBccRouting(): void
    {
        $conn = $this->connect();
        try {
            $ch = $conn->channel();
            $ch->confirm_select();

            // Part A: x-max-length=2 with drop-head
            $dropQ = CompatEnv::unique('php.maxlen.drop');
            $ch->queue_declare($dropQ, false, true, false, false, false, new AMQPTable([
                'x-max-length' => 2,
                'x-overflow' => 'drop-head',
            ]));
            foreach (['d1', 'd2', 'd3'] as $p) {
                $ch->basic_publish(new AMQPMessage($p), '', $dropQ);
            }
            $ch->wait_for_pending_acks(5.0);

            $m1 = $this->pollGet($ch, $dropQ, true);
            $m2 = $this->pollGet($ch, $dropQ, true);
            self::assertNotNull($m1);
            self::assertNotNull($m2);
            self::assertSame('d2', $m1->getBody(), 'drop-head must evict oldest message d1');
            self::assertSame('d3', $m2->getBody());
            self::assertNull($ch->basic_get($dropQ, true));

            // Part B: x-max-length=2 with reject-publish
            $rejCh = $conn->channel();
            $acked = [];
            $nacked = [];
            $rejCh->set_ack_handler(static function (AMQPMessage $m) use (&$acked): void {
                $acked[] = $m->getBody();
            });
            $rejCh->set_nack_handler(static function (AMQPMessage $m) use (&$nacked): void {
                $nacked[] = $m->getBody();
            });
            $rejCh->confirm_select();

            $rejQ = CompatEnv::unique('php.maxlen.reject');
            $rejCh->queue_declare($rejQ, false, true, false, false, false, new AMQPTable([
                'x-max-length' => 2,
                'x-overflow' => 'reject-publish',
            ]));
            $rejCh->basic_publish(new AMQPMessage('r1'), '', $rejQ);
            $rejCh->basic_publish(new AMQPMessage('r2'), '', $rejQ);
            $rejCh->basic_publish(new AMQPMessage('r3'), '', $rejQ);
            $rejCh->wait_for_pending_acks(5.0);

            self::assertSame(['r1', 'r2'], $acked, 'First 2 publishes should be acked');
            self::assertSame(['r3'], $nacked, '3rd publish must be nacked under x-overflow=reject-publish');

            $rm1 = $this->pollGet($rejCh, $rejQ, true);
            $rm2 = $this->pollGet($rejCh, $rejQ, true);
            self::assertNotNull($rm1);
            self::assertNotNull($rm2);
            self::assertSame('r1', $rm1->getBody());
            self::assertSame('r2', $rm2->getBody());
            self::assertNull($rejCh->basic_get($rejQ, true));
            $rejCh->close();

            // Part C: CC / BCC sender-selected distribution (BCC must be stripped)
            $ccEx = CompatEnv::unique('php.ccbcc.ex');
            $qPrim = CompatEnv::unique('php.ccbcc.prim');
            $qCc = CompatEnv::unique('php.ccbcc.cc');
            $qBcc = CompatEnv::unique('php.ccbcc.bcc');
            $ch->exchange_declare($ccEx, 'direct', false, true, false);
            $ch->queue_declare($qPrim, false, true, false, false);
            $ch->queue_declare($qCc, false, true, false, false);
            $ch->queue_declare($qBcc, false, true, false, false);
            $ch->queue_bind($qPrim, $ccEx, 'rk.primary');
            $ch->queue_bind($qCc, $ccEx, 'rk.cc');
            $ch->queue_bind($qBcc, $ccEx, 'rk.bcc');

            $ccMsg = new AMQPMessage('cc-bcc-payload', [
                'application_headers' => new AMQPTable([
                    'CC' => new AMQPArray(['rk.cc']),
                    'BCC' => new AMQPArray(['rk.bcc']),
                    'custom' => 'kept',
                ]),
            ]);
            $ch->basic_publish($ccMsg, $ccEx, 'rk.primary');
            $ch->wait_for_pending_acks(5.0);

            foreach ([$qPrim, $qCc, $qBcc] as $targetQ) {
                $rx = $this->pollGet($ch, $targetQ, true);
                self::assertNotNull($rx, "Expected CC/BCC message in queue {$targetQ}");
                self::assertSame('cc-bcc-payload', $rx->getBody());
                $hdrs = $this->extractHeaders($rx);
                self::assertSame('kept', $hdrs['custom'] ?? null);
                self::assertSame(['rk.cc'], $hdrs['CC'] ?? null, 'CC header must be preserved');
                self::assertArrayNotHasKey('BCC', $hdrs, 'BCC header MUST be stripped before delivery');
            }
        } finally {
            $this->safeClose($conn);
        }
    }

    /**
     * 14. Exclusive lock 405, passive declare 404, redeclare conflict 406, queue_purge, queue_delete, wrong password rejected.
     */
    public function testProtocolErrorsPurgeDeleteAndAuthRejection(): void
    {
        $conn1 = $this->connect();
        $conn2 = $this->connect();
        try {
            // Exclusive queue 405 RESOURCE_LOCKED
            $exclQ = CompatEnv::unique('php.excl.q');
            $ch1 = $conn1->channel();
            $ch1->queue_declare($exclQ, false, false, true, false);

            $ch2 = $conn2->channel();
            $code405 = null;
            try {
                $ch2->queue_declare($exclQ, false, false, true, false);
            } catch (AMQPProtocolChannelException $e) {
                $code405 = $e->getCode();
            }
            self::assertSame(405, $code405, 'Accessing another connection exclusive queue must fail with 405 RESOURCE_LOCKED');

            // Passive declare non-existent queue -> 404 NOT_FOUND
            $ch3 = $conn2->channel();
            $missingQ = CompatEnv::unique('php.missing.q');
            $code404 = null;
            try {
                $ch3->queue_declare($missingQ, true);
            } catch (AMQPProtocolChannelException $e) {
                $code404 = $e->getCode();
            }
            self::assertSame(404, $code404, 'Passive declare of missing queue must fail with 404 NOT_FOUND');

            // Redeclare with conflicting durable flag -> 406 PRECONDITION_FAILED
            $conflictQ = CompatEnv::unique('php.conflict.q');
            $ch1->queue_declare($conflictQ, false, true, false, false);

            $ch4 = $conn2->channel();
            $code406 = null;
            try {
                $ch4->queue_declare($conflictQ, false, false, false, false);
            } catch (AMQPProtocolChannelException $e) {
                $code406 = $e->getCode();
            }
            self::assertSame(406, $code406, 'Redeclaring queue with conflicting attributes must fail with 406 PRECONDITION_FAILED');

            // queue_purge & queue_delete
            $opsCh = $conn1->channel();
            $opsCh->confirm_select();
            $opsQ = CompatEnv::unique('php.ops.q');
            $opsCh->queue_declare($opsQ, false, true, false, false);
            $opsCh->basic_publish(new AMQPMessage('p1'), '', $opsQ);
            $opsCh->basic_publish(new AMQPMessage('p2'), '', $opsQ);
            $opsCh->wait_for_pending_acks(5.0);

            $purged = $opsCh->queue_purge($opsQ);
            self::assertSame(2, $purged, 'queue_purge must return purged message count 2');
            self::assertNull($opsCh->basic_get($opsQ, true), 'Queue must be empty after purge');

            $opsCh->queue_delete($opsQ);
            $checkDeletedCh = $conn2->channel();
            $afterDeleteCode = null;
            try {
                $checkDeletedCh->queue_declare($opsQ, true);
            } catch (AMQPProtocolChannelException $e) {
                $afterDeleteCode = $e->getCode();
            }
            self::assertSame(404, $afterDeleteCode, 'Deleted queue passive declare must return 404');

            // Wrong password rejected at AMQP handshake
            $authFailed = false;
            try {
                $badConn = $this->connect('guest', 'definitely-wrong-password');
                $this->safeClose($badConn);
            } catch (AMQPExceptionInterface|Throwable) {
                $authFailed = true;
            }
            self::assertTrue($authFailed, 'AMQP connection with wrong password must be rejected');
        } finally {
            $this->safeClose($conn2);
            $this->safeClose($conn1);
        }
    }
}
