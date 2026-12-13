<?php

declare(strict_types=1);

namespace RustMq\Compat\Tests;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\TestCase;
use RustMq\Compat\CompatEnv;
use Stomp\Client as StompClient;
use Stomp\Exception\StompException;
use Stomp\Network\Connection as StompConnection;
use Stomp\Protocol\Version;
use Stomp\SimpleStomp;
use Stomp\Transport\Bytes as StompBytes;
use Stomp\Transport\Frame;
use Stomp\Transport\Message as StompMessage;
use Throwable;

final class StompCompatTest extends TestCase
{
    /**
     * @param list<string> $versions
     */
    private function connect(
        array $versions = [Version::VERSION_1_2],
        string $user = 'guest',
        string $pass = 'guest',
        int $readTimeoutSec = 2,
        int $readTimeoutUsec = 0,
    ): StompClient {
        $uri = sprintf('tcp://%s:%d', CompatEnv::host(), CompatEnv::stompPort());
        $conn = new StompConnection($uri, 3);
        $conn->setReadTimeout($readTimeoutSec, $readTimeoutUsec);
        $client = new StompClient($conn);
        $client->setVersions($versions);
        $client->setLogin($user, $pass);
        $client->setVhostname('/');
        $client->connect();
        return $client;
    }

    private function safeDisconnect(?StompClient $client): void
    {
        if ($client === null) {
            return;
        }
        try {
            if ($client->isConnected()) {
                $client->disconnect();
            }
        } catch (Throwable) {
            // Ignore tear-down errors.
        }
    }

    private function readMessageFrame(SimpleStomp $stomp, float $timeoutSec = 2.5): ?Frame
    {
        $deadline = microtime(true) + $timeoutSec;
        while (microtime(true) < $deadline) {
            $frame = $stomp->read();
            if ($frame instanceof Frame) {
                return $frame;
            }
            usleep(20_000);
        }
        return null;
    }

    /**
     * 1. /queue/ with auto, client (cumulative), and client-individual ACK modes (STOMP 1.2).
     */
    public function testQueueAckModesAutoClientAndClientIndividual(): void
    {
        // Mode A: auto ACK
        $qAuto = '/queue/' . CompatEnv::unique('php.stomp.auto');
        $c1 = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 400_000);
        try {
            self::assertSame(Version::VERSION_1_2, $c1->getProtocol()->getVersion());
            $s1 = new SimpleStomp($c1);
            $s1->subscribe($qAuto, 'sub-auto', 'auto');
            $s1->send($qAuto, new StompMessage('auto-body'));
            $f = $this->readMessageFrame($s1);
            self::assertNotNull($f);
            self::assertSame('auto-body', $f->body);
            $s1->unsubscribe($qAuto, 'sub-auto');
        } finally {
            $this->safeDisconnect($c1);
        }

        // Reconnect and confirm auto-acked message was removed
        $cAutoCheck = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 250_000);
        try {
            $sCheck = new SimpleStomp($cAutoCheck);
            $sCheck->subscribe($qAuto, 'sub-auto-check', 'auto');
            self::assertNull($this->readMessageFrame($sCheck, 0.35), 'auto-acked message must not redeliver');
            $sCheck->unsubscribe($qAuto, 'sub-auto-check');
        } finally {
            $this->safeDisconnect($cAutoCheck);
        }

        // Mode B: client (cumulative) ACK
        $qClient = '/queue/' . CompatEnv::unique('php.stomp.client');
        $c2 = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 400_000);
        try {
            $s2 = new SimpleStomp($c2);
            $s2->subscribe($qClient, 'sub-client', 'client');
            $s2->send($qClient, new StompMessage('cum-1'));
            $s2->send($qClient, new StompMessage('cum-2'));

            $f1 = $this->readMessageFrame($s2);
            $f2 = $this->readMessageFrame($s2);
            self::assertNotNull($f1);
            self::assertNotNull($f2);
            self::assertSame('cum-1', $f1->body);
            self::assertSame('cum-2', $f2->body);
            // Acking only the 2nd frame cumulatively acknowledges both cum-1 and cum-2
            $s2->ack($f2);
            $s2->unsubscribe($qClient, 'sub-client');
        } finally {
            $this->safeDisconnect($c2);
        }

        $cClientCheck = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 250_000);
        try {
            $sCheck = new SimpleStomp($cClientCheck);
            $sCheck->subscribe($qClient, 'sub-client-check', 'client-individual');
            self::assertNull($this->readMessageFrame($sCheck, 0.35), 'Cumulative client ACK must acknowledge earlier frames');
            $sCheck->unsubscribe($qClient, 'sub-client-check');
        } finally {
            $this->safeDisconnect($cClientCheck);
        }

        // Mode C: client-individual ACK (ack only 2nd; 1st must redeliver on reconnect)
        $qIndiv = '/queue/' . CompatEnv::unique('php.stomp.indiv');
        $c3 = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 400_000);
        try {
            $s3 = new SimpleStomp($c3);
            $s3->subscribe($qIndiv, 'sub-indiv', 'client-individual');
            $s3->send($qIndiv, new StompMessage('indiv-unacked'));
            $s3->send($qIndiv, new StompMessage('indiv-acked'));

            $m1 = $this->readMessageFrame($s3);
            $m2 = $this->readMessageFrame($s3);
            self::assertNotNull($m1);
            self::assertNotNull($m2);
            self::assertSame('indiv-unacked', $m1->body);
            self::assertSame('indiv-acked', $m2->body);
            // Only ack m2, leave m1 unacked when disconnecting
            $s3->ack($m2);
        } finally {
            $this->safeDisconnect($c3);
        }

        $c4 = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 400_000);
        try {
            $s4 = new SimpleStomp($c4);
            $s4->subscribe($qIndiv, 'sub-indiv-2', 'client-individual');
            $redelivered = $this->readMessageFrame($s4);
            self::assertNotNull($redelivered, 'Unacked message in client-individual mode must redeliver');
            self::assertSame('indiv-unacked', $redelivered->body);
            $s4->ack($redelivered);
            self::assertNull($this->readMessageFrame($s4, 0.3), 'Acked 2nd message must NOT redeliver');
            $s4->unsubscribe($qIndiv, 'sub-indiv-2');
        } finally {
            $this->safeDisconnect($c4);
        }
    }

    /**
     * 2. STOMP 1.1 & 1.2: /topic/ pub/sub fanout + /exchange/<ex>/<rk> + /amq/queue/<q>.
     */
    public function testTopicPubSubExchangeAndAmqQueueDestinations(): void
    {
        // Part A: STOMP 1.1 /topic/ pub/sub fanout to 2 subscribers
        $topicDest = '/topic/' . CompatEnv::unique('php.stomp.topic');
        $subA = $this->connect([Version::VERSION_1_1], 'guest', 'guest', 0, 500_000);
        $subB = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 500_000);
        $pub = $this->connect([Version::VERSION_1_1], 'guest', 'guest', 0, 500_000);

        try {
            self::assertSame(Version::VERSION_1_1, $subA->getProtocol()->getVersion());
            self::assertSame(Version::VERSION_1_2, $subB->getProtocol()->getVersion());

            $sa = new SimpleStomp($subA);
            $sb = new SimpleStomp($subB);
            $sp = new SimpleStomp($pub);

            $sa->subscribe($topicDest, 'sub-a', 'auto');
            $sb->subscribe($topicDest, 'sub-b', 'auto');

            $sp->send($topicDest, new StompMessage('stomp-topic-fanout'));

            $fa = $this->readMessageFrame($sa);
            $fb = $this->readMessageFrame($sb);
            self::assertNotNull($fa, 'STOMP 1.1 subscriber A must receive /topic/ broadcast');
            self::assertNotNull($fb, 'STOMP 1.2 subscriber B must receive /topic/ broadcast');
            self::assertSame('stomp-topic-fanout', $fa->body);
            self::assertSame('stomp-topic-fanout', $fb->body);

            $sa->unsubscribe($topicDest, 'sub-a');
            $sb->unsubscribe($topicDest, 'sub-b');
        } finally {
            $this->safeDisconnect($pub);
            $this->safeDisconnect($subB);
            $this->safeDisconnect($subA);
        }

        // Part B: /exchange/<ex>/<rk> and /amq/queue/<q>
        $exName = CompatEnv::unique('php.stomp.ex');
        $qName = CompatEnv::unique('php.stomp.amq.q');

        $amqpConn = new AMQPStreamConnection(CompatEnv::host(), CompatEnv::amqpPort(), 'guest', 'guest', '/', false, 'AMQPLAIN', null, 'en_US', 5.0, 5.0, null, false, 0, 5.0);
        $stompClient = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 500_000);
        try {
            $ch = $amqpConn->channel();
            $ch->exchange_declare($exName, 'direct', false, true, false);
            $ch->queue_declare($qName, false, true, false, false);
            $ch->queue_bind($qName, $exName, 'orders.paid');

            $stomp = new SimpleStomp($stompClient);
            $stomp->subscribe("/amq/queue/{$qName}", 'sub-amq-q', 'client-individual');
            $stomp->send("/exchange/{$exName}/orders.paid", new StompMessage('via-exchange-dest'));

            $frame = $this->readMessageFrame($stomp);
            self::assertNotNull($frame, 'Message sent to /exchange/<ex>/<rk> must arrive at bound /amq/queue/<q>');
            self::assertSame('via-exchange-dest', $frame->body);
            $stomp->ack($frame);
            $stomp->unsubscribe("/amq/queue/{$qName}", 'sub-amq-q');
        } finally {
            $this->safeDisconnect($stompClient);
            try {
                if ($amqpConn->isConnected()) {
                    $amqpConn->close();
                }
            } catch (Throwable) {
            }
        }
    }

    /**
     * 3. STOMP TX begin/send/abort vs begin/send/commit.
     */
    public function testTransactionsAbortAndCommit(): void
    {
        $dest = '/queue/' . CompatEnv::unique('php.stomp.tx');
        $client = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 500_000);
        try {
            $stomp = new SimpleStomp($client);
            $stomp->subscribe($dest, 'sub-tx', 'client-individual');

            $stomp->begin('tx-abort-1');
            $stomp->send($dest, new StompMessage('tx-aborted-msg', ['transaction' => 'tx-abort-1']));
            $stomp->abort('tx-abort-1');

            self::assertNull($this->readMessageFrame($stomp, 0.3), 'Aborted STOMP transaction must not deliver');

            $stomp->begin('tx-commit-1');
            $stomp->send($dest, new StompMessage('tx-committed-msg', ['transaction' => 'tx-commit-1']));
            $stomp->commit('tx-commit-1');

            $frame = $this->readMessageFrame($stomp);
            self::assertNotNull($frame, 'Committed STOMP transaction must deliver');
            self::assertSame('tx-committed-msg', $frame->body);
            $stomp->ack($frame);
            $stomp->unsubscribe($dest, 'sub-tx');
        } finally {
            $this->safeDisconnect($client);
        }
    }

    /**
     * 4. STOMP 1.2 NACK redelivery via unmodified stomp-php SimpleStomp::nack().
     */
    public function testNackRedelivery(): void
    {
        $dest = '/queue/' . CompatEnv::unique('php.stomp.nack');
        $c1 = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 500_000);
        try {
            $s1 = new SimpleStomp($c1);
            $s1->subscribe($dest, 'sub-nack', 'client-individual');
            $s1->send($dest, new StompMessage('nack-redeliver-me'));

            $first = $this->readMessageFrame($s1);
            self::assertNotNull($first);
            self::assertSame('nack-redeliver-me', $first->body);

            // Send NACK via unmodified official stomp-php SDK
            $s1->nack($first);

            $second = $this->readMessageFrame($s1, 2.0);
            self::assertNotNull($second, 'NACKed STOMP message must be redelivered');
            self::assertSame('nack-redeliver-me', $second->body);
            $s1->ack($second);
            $s1->unsubscribe($dest, 'sub-nack');
        } finally {
            $this->safeDisconnect($c1);
        }
    }

    /**
     * 5. STOMP 1.1 NACK redelivery (uses message-id + subscription headers).
     */
    public function testStomp11NackRedelivery(): void
    {
        $dest = '/queue/' . CompatEnv::unique('php.stomp11.nack');
        $c1 = $this->connect([Version::VERSION_1_1], 'guest', 'guest', 0, 500_000);
        try {
            self::assertSame(Version::VERSION_1_1, $c1->getProtocol()->getVersion());
            $s1 = new SimpleStomp($c1);
            $s1->subscribe($dest, 'sub-nack-11', 'client-individual');
            $s1->send($dest, new StompMessage('nack-11-redeliver'));

            $first = $this->readMessageFrame($s1);
            self::assertNotNull($first);
            self::assertSame('nack-11-redeliver', $first->body);

            $s1->nack($first);

            $second = $this->readMessageFrame($s1, 2.0);
            self::assertNotNull($second, 'STOMP 1.1 NACKed message must be redelivered');
            self::assertSame('nack-11-redeliver', $second->body);
            $s1->ack($second);
            $s1->unsubscribe($dest, 'sub-nack-11');
        } finally {
            $this->safeDisconnect($c1);
        }
    }

    /**
     * 6. Binary payload containing embedded NUL (\x00) bytes via content-length framing.
     */
    public function testBinaryPayloadWithNulBytes(): void
    {
        $dest = '/queue/' . CompatEnv::unique('php.stomp.bin');
        $binary = "\x00\x01\x02hello\x00world\x7f\x80\xfe\xff\x00end";
        self::assertSame(22, strlen($binary));

        $client = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 500_000);
        try {
            $stomp = new SimpleStomp($client);
            $stomp->subscribe($dest, 'sub-bin', 'client-individual');
            $stomp->send($dest, new StompBytes($binary));

            $frame = $this->readMessageFrame($stomp);
            self::assertNotNull($frame, 'Binary frame containing NUL bytes must be received');
            self::assertSame(strlen($binary), strlen($frame->body), 'Binary payload must not be truncated at NUL byte');
            self::assertSame(bin2hex($binary), bin2hex($frame->body));
            $stomp->ack($frame);
            $stomp->unsubscribe($dest, 'sub-bin');
        } finally {
            $this->safeDisconnect($client);
        }
    }

    /**
     * 6. Bidirectional STOMP <-> AMQP 0-9-1 cross-protocol + invalid STOMP credentials rejected.
     */
    public function testCrossProtocolStompAmqpAndInvalidCredentials(): void
    {
        $qStompToAmqp = CompatEnv::unique('php.stomp2amqp.q');
        $qAmqpToStomp = CompatEnv::unique('php.amqp2stomp.q');

        $amqpConn = new AMQPStreamConnection(CompatEnv::host(), CompatEnv::amqpPort(), 'guest', 'guest', '/', false, 'AMQPLAIN', null, 'en_US', 5.0, 5.0, null, false, 0, 5.0);
        $stompClient = $this->connect([Version::VERSION_1_2], 'guest', 'guest', 0, 500_000);
        try {
            $ch = $amqpConn->channel();
            $ch->confirm_select();
            $ch->queue_declare($qStompToAmqp, false, true, false, false);
            $ch->queue_declare($qAmqpToStomp, false, true, false, false);

            $stomp = new SimpleStomp($stompClient);

            // STOMP -> AMQP
            $stomp->send("/amq/queue/{$qStompToAmqp}", new StompMessage('from-stomp-to-amqp'));
            $amqpRx = null;
            $deadline = microtime(true) + 2.0;
            while ($amqpRx === null && microtime(true) < $deadline) {
                $amqpRx = $ch->basic_get($qStompToAmqp, true);
                if ($amqpRx === null) {
                    usleep(20_000);
                }
            }
            self::assertNotNull($amqpRx, 'STOMP message sent to /amq/queue/ must be readable via AMQP');
            self::assertSame('from-stomp-to-amqp', $amqpRx->getBody());

            // AMQP -> STOMP
            $stomp->subscribe("/amq/queue/{$qAmqpToStomp}", 'sub-from-amqp', 'client-individual');
            $ch->basic_publish(new AMQPMessage('from-amqp-to-stomp'), '', $qAmqpToStomp);
            $ch->wait_for_pending_acks(5.0);

            $stompRx = $this->readMessageFrame($stomp);
            self::assertNotNull($stompRx, 'AMQP published message must be delivered to STOMP /amq/queue/ subscriber');
            self::assertSame('from-amqp-to-stomp', $stompRx->body);
            $stomp->ack($stompRx);
            $stomp->unsubscribe("/amq/queue/{$qAmqpToStomp}", 'sub-from-amqp');
        } finally {
            $this->safeDisconnect($stompClient);
            try {
                if ($amqpConn->isConnected()) {
                    $amqpConn->close();
                }
            } catch (Throwable) {
            }
        }

        // Invalid credentials rejected with ERROR / StompException
        $rejected = false;
        try {
            $bad = $this->connect([Version::VERSION_1_2], 'guest', 'wrong-stomp-pass', 1, 0);
            $this->safeDisconnect($bad);
        } catch (StompException|Throwable) {
            $rejected = true;
        }
        self::assertTrue($rejected, 'STOMP CONNECT with invalid credentials must be rejected');
    }
}
