<?php

declare(strict_types=1);

namespace RustMq\Compat\Tests;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;
use PhpMqtt\Client\ConnectionSettings;
use PhpMqtt\Client\Exceptions\ConnectingToBrokerFailedException;
use PhpMqtt\Client\Exceptions\MqttClientException;
use PhpMqtt\Client\MqttClient;
use PhpMqtt\Client\Repositories\MemoryRepository;
use PHPUnit\Framework\TestCase;
use RustMq\Compat\AbruptMqttClient;
use RustMq\Compat\CompatEnv;
use Throwable;

final class MqttCompatTest extends TestCase
{
    private function settings(string $user = 'guest', string $pass = 'guest'): ConnectionSettings
    {
        return (new ConnectionSettings())
            ->setUsername($user)
            ->setPassword($pass)
            ->setConnectTimeout(5)
            ->setSocketTimeout(5);
    }

    private function safeDisconnect(?MqttClient $client): void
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

    /**
     * Pump the MQTT event loop until $done() returns true or $maxSeconds elapses.
     *
     * @param callable(): bool $done
     */
    private function pumpUntil(MqttClient $client, callable $done, float $maxSeconds = 2.5): void
    {
        $started = microtime(true);
        while (!$done() && (microtime(true) - $started) < $maxSeconds) {
            $client->loopOnce($started, true, 15_000);
        }
    }

    private function waitPendingOutgoing(MqttClient $client, MemoryRepository $repo, float $maxSeconds = 3.0): void
    {
        $this->pumpUntil($client, static fn (): bool => $repo->countPendingOutgoingMessages() === 0, $maxSeconds);
        self::assertSame(
            0,
            $repo->countPendingOutgoingMessages(),
            'Pending MQTT outgoing handshake (SUBACK/PUBACK/PUBCOMP) did not complete in time'
        );
    }

    /**
     * 1. MQTT 3.1 & 3.1.1 QoS 0 / QoS 1 / QoS 2 + single-level (+) and multi-level (#) wildcards.
     */
    public function testMqtt31And311Qos0Qos1Qos2AndWildcards(): void
    {
        $prefix = str_replace('.', '/', CompatEnv::unique('php/mqtt/qos'));
        $host = CompatEnv::host();
        $port = CompatEnv::mqttPort();

        $repoSub31 = new MemoryRepository();
        $repoSub311 = new MemoryRepository();
        $sub31 = new MqttClient($host, $port, CompatEnv::unique('php-sub31'), MqttClient::MQTT_3_1, $repoSub31);
        $sub311 = new MqttClient($host, $port, CompatEnv::unique('php-sub311'), MqttClient::MQTT_3_1_1, $repoSub311);
        $pub31 = new MqttClient($host, $port, CompatEnv::unique('php-pub31'), MqttClient::MQTT_3_1);
        $pub311 = new MqttClient($host, $port, CompatEnv::unique('php-pub311'), MqttClient::MQTT_3_1_1);

        try {
            $plusReceived = [];
            $hashReceived = [];

            $sub31->connect($this->settings(), true);
            $sub31->subscribe("{$prefix}/+/temp", static function (string $topic, string $message) use (&$plusReceived): void {
                $plusReceived[] = [$topic, $message];
            }, MqttClient::QOS_EXACTLY_ONCE);
            $this->waitPendingOutgoing($sub31, $repoSub31);

            $sub311->connect($this->settings(), true);
            $sub311->subscribe("{$prefix}/#", static function (string $topic, string $message) use (&$hashReceived): void {
                $hashReceived[] = [$topic, $message];
            }, MqttClient::QOS_EXACTLY_ONCE);
            $this->waitPendingOutgoing($sub311, $repoSub311);

            // Publish QoS 0 & QoS 1 over MQTT 3.1
            $pub31->connect($this->settings(), true);
            $pub31->publish("{$prefix}/room1/temp", 'qos0-31', MqttClient::QOS_AT_MOST_ONCE, false);
            $pub31->publish("{$prefix}/room2/temp", 'qos1-31', MqttClient::QOS_AT_LEAST_ONCE, false);
            $pub31->loop(true, true, 5);

            // Publish QoS 2 (matching '+') & deeper nested topic (matching '#' only, NOT '+') over MQTT 3.1.1
            $pub311->connect($this->settings(), true);
            $pub311->publish("{$prefix}/room3/temp", 'qos2-311', MqttClient::QOS_EXACTLY_ONCE, false);
            $pub311->publish("{$prefix}/floor1/room4/temp", 'deep-only', MqttClient::QOS_AT_LEAST_ONCE, false);
            $pub311->loop(true, true, 5);

            $this->pumpUntil(
                $sub31,
                static fn (): bool => count($plusReceived) >= 3 && $repoSub31->countPendingIncomingMessages() === 0,
                2.5
            );
            // Brief extra poll to ensure deep-only does NOT leak to single-level '+' subscriber
            $this->pumpUntil($sub31, static fn (): bool => false, 0.2);

            $this->pumpUntil(
                $sub311,
                static fn (): bool => count($hashReceived) >= 4 && $repoSub311->countPendingIncomingMessages() === 0,
                2.5
            );

            $plusMap = [];
            foreach ($plusReceived as [$t, $m]) {
                $plusMap[$t] = $m;
            }
            self::assertCount(3, $plusReceived, 'Single-level + must match exactly 3 messages');
            self::assertSame('qos0-31', $plusMap["{$prefix}/room1/temp"] ?? null);
            self::assertSame('qos1-31', $plusMap["{$prefix}/room2/temp"] ?? null);
            self::assertSame('qos2-311', $plusMap["{$prefix}/room3/temp"] ?? null);
            self::assertArrayNotHasKey("{$prefix}/floor1/room4/temp", $plusMap);

            $hashMap = [];
            foreach ($hashReceived as [$t, $m]) {
                $hashMap[$t] = $m;
            }
            self::assertCount(4, $hashReceived, 'Multi-level # must match all 4 messages');
            self::assertSame('deep-only', $hashMap["{$prefix}/floor1/room4/temp"] ?? null);
        } finally {
            $this->safeDisconnect($pub311);
            $this->safeDisconnect($pub31);
            $this->safeDisconnect($sub311);
            $this->safeDisconnect($sub31);
        }
    }

    /**
     * 2. Retained message set, overwrite, and empty-payload clear.
     */
    public function testRetainedMessageSetOverwriteAndClear(): void
    {
        $topic = str_replace('.', '/', CompatEnv::unique('php/mqtt/retain')) . '/status';
        $host = CompatEnv::host();
        $port = CompatEnv::mqttPort();

        $pub = new MqttClient($host, $port, CompatEnv::unique('php-ret-pub'), MqttClient::MQTT_3_1_1);
        $repo1 = new MemoryRepository();
        $repo2 = new MemoryRepository();
        $repo3 = new MemoryRepository();
        $sub1 = new MqttClient($host, $port, CompatEnv::unique('php-ret-sub1'), MqttClient::MQTT_3_1_1, $repo1);
        $sub2 = new MqttClient($host, $port, CompatEnv::unique('php-ret-sub2'), MqttClient::MQTT_3_1_1, $repo2);
        $sub3 = new MqttClient($host, $port, CompatEnv::unique('php-ret-sub3'), MqttClient::MQTT_3_1_1, $repo3);

        try {
            $pub->connect($this->settings(), true);

            // Set retained v1
            $pub->publish($topic, 'retain-v1', MqttClient::QOS_AT_LEAST_ONCE, true);
            $pub->loop(true, true, 5);

            $rx1 = [];
            $sub1->connect($this->settings(), true);
            $sub1->subscribe($topic, static function (string $t, string $m, bool $retained) use (&$rx1): void {
                $rx1[] = [$t, $m, $retained];
            }, MqttClient::QOS_AT_LEAST_ONCE);
            $this->pumpUntil($sub1, static fn (): bool => count($rx1) >= 1, 2.0);
            self::assertCount(1, $rx1);
            self::assertSame([$topic, 'retain-v1', true], $rx1[0]);

            // Overwrite retained with v2
            $pub->publish($topic, 'retain-v2', MqttClient::QOS_AT_LEAST_ONCE, true);
            $pub->loop(true, true, 5);

            $rx2 = [];
            $sub2->connect($this->settings(), true);
            $sub2->subscribe($topic, static function (string $t, string $m, bool $retained) use (&$rx2): void {
                $rx2[] = [$t, $m, $retained];
            }, MqttClient::QOS_AT_LEAST_ONCE);
            $this->pumpUntil($sub2, static fn (): bool => count($rx2) >= 1, 2.0);
            self::assertCount(1, $rx2);
            self::assertSame([$topic, 'retain-v2', true], $rx2[0]);

            // Clear retained by publishing empty payload with retain=true
            $pub->publish($topic, '', MqttClient::QOS_AT_LEAST_ONCE, true);
            $pub->loop(true, true, 5);

            $rx3 = [];
            $sub3->connect($this->settings(), true);
            $sub3->subscribe($topic, static function (string $t, string $m, bool $retained) use (&$rx3): void {
                $rx3[] = [$t, $m, $retained];
            }, MqttClient::QOS_AT_LEAST_ONCE);
            $this->waitPendingOutgoing($sub3, $repo3);
            $this->pumpUntil($sub3, static fn (): bool => count($rx3) >= 1, 0.35);
            self::assertSame([], $rx3, 'Cleared retained message must not be delivered to new subscribers');
        } finally {
            $this->safeDisconnect($sub3);
            $this->safeDisconnect($sub2);
            $this->safeDisconnect($sub1);
            $this->safeDisconnect($pub);
        }
    }

    /**
     * 3. LWT (Last Will & Testament) fires on abrupt socket close vs suppressed on clean disconnect().
     */
    public function testLastWillFiresOnAbruptCloseAndSuppressedOnCleanDisconnect(): void
    {
        $base = str_replace('.', '/', CompatEnv::unique('php/mqtt/lwt'));
        $cleanTopic = "{$base}/clean";
        $abruptTopic = "{$base}/abrupt";
        $host = CompatEnv::host();
        $port = CompatEnv::mqttPort();

        $repoWatch = new MemoryRepository();
        $watcher = new MqttClient($host, $port, CompatEnv::unique('php-lwt-watch'), MqttClient::MQTT_3_1_1, $repoWatch);
        $cleanClient = new MqttClient($host, $port, CompatEnv::unique('php-lwt-clean'), MqttClient::MQTT_3_1_1);
        $abruptClient = new AbruptMqttClient($host, $port, CompatEnv::unique('php-lwt-abrupt'), MqttClient::MQTT_3_1_1);

        try {
            $received = [];
            $watcher->connect($this->settings(), true);
            $watcher->subscribe("{$base}/#", static function (string $t, string $m) use (&$received): void {
                $received[] = [$t, $m];
            }, MqttClient::QOS_AT_LEAST_ONCE);
            $this->waitPendingOutgoing($watcher, $repoWatch);

            // Clean disconnect MUST suppress LWT
            $cleanSettings = $this->settings()
                ->setLastWillTopic($cleanTopic)
                ->setLastWillMessage('should-not-fire')
                ->setLastWillQualityOfService(MqttClient::QOS_AT_LEAST_ONCE);
            $cleanClient->connect($cleanSettings, true);
            $cleanClient->disconnect();

            $this->pumpUntil($watcher, static fn (): bool => count($received) >= 1, 0.35);
            self::assertSame([], $received, 'Clean MQTT disconnect must suppress LWT');

            // Abrupt TCP socket close without DISCONNECT packet MUST trigger LWT
            $abruptSettings = $this->settings()
                ->setLastWillTopic($abruptTopic)
                ->setLastWillMessage('client-crashed-lwt')
                ->setLastWillQualityOfService(MqttClient::QOS_AT_LEAST_ONCE);
            $abruptClient->connect($abruptSettings, true);
            $abruptClient->abruptDisconnect();

            $this->pumpUntil($watcher, static fn (): bool => count($received) >= 1, 2.5);
            self::assertCount(1, $received, 'Abrupt TCP close must trigger LWT delivery');
            self::assertSame([$abruptTopic, 'client-crashed-lwt'], $received[0]);
        } finally {
            $this->safeDisconnect($cleanClient);
            $this->safeDisconnect($watcher);
        }
    }

    /**
     * 4. Persistent session (useCleanSession=false) offline QoS 1 buffering & delivery on reconnect.
     */
    public function testPersistentSessionOfflineQos1Buffering(): void
    {
        $clientId = CompatEnv::unique('php-persist-client');
        $topic = str_replace('.', '/', CompatEnv::unique('php/mqtt/persist')) . '/jobs';
        $host = CompatEnv::host();
        $port = CompatEnv::mqttPort();

        $repoSub1 = new MemoryRepository();
        $sub1 = new MqttClient($host, $port, $clientId, MqttClient::MQTT_3_1_1, $repoSub1);
        $pub = new MqttClient($host, $port, CompatEnv::unique('php-persist-pub'), MqttClient::MQTT_3_1_1);
        $sub2 = new MqttClient($host, $port, $clientId, MqttClient::MQTT_3_1_1);

        try {
            // Phase 1: Connect with cleanSession=false, subscribe QoS 1, wait for SUBACK, then disconnect
            $sub1->connect($this->settings(), false);
            $sub1->subscribe($topic, null, MqttClient::QOS_AT_LEAST_ONCE);
            $this->waitPendingOutgoing($sub1, $repoSub1);
            $sub1->disconnect();

            // Phase 2: Publish 2 QoS 1 messages while persistent client is offline
            $pub->connect($this->settings(), true);
            $pub->publish($topic, 'offline-job-1', MqttClient::QOS_AT_LEAST_ONCE, false);
            $pub->publish($topic, 'offline-job-2', MqttClient::QOS_AT_LEAST_ONCE, false);
            $pub->loop(true, true, 5);
            $pub->disconnect();

            // Phase 3: Reconnect with same clientId and cleanSession=false (without re-subscribing)
            $offlineReceived = [];
            $sub2->registerMessageReceivedEventHandler(
                static function (MqttClient $c, string $t, string $msg) use (&$offlineReceived): void {
                    $offlineReceived[] = [$t, $msg];
                }
            );
            $sub2->connect($this->settings(), false);
            $this->pumpUntil($sub2, static fn (): bool => count($offlineReceived) >= 2, 2.5);

            self::assertCount(2, $offlineReceived, 'Persistent session must buffer and deliver offline QoS 1 messages');
            self::assertSame([$topic, 'offline-job-1'], $offlineReceived[0]);
            self::assertSame([$topic, 'offline-job-2'], $offlineReceived[1]);
        } finally {
            $this->safeDisconnect($sub2);
            $this->safeDisconnect($pub);
            $this->safeDisconnect($sub1);
        }
    }

    /**
     * 5. Bidirectional cross-protocol MQTT <-> AMQP 0-9-1 (amq.topic) bridge.
     */
    public function testBidirectionalMqttAndAmqpTopicBridge(): void
    {
        $id = str_replace('.', '_', CompatEnv::unique('php_bridge'));
        $host = CompatEnv::host();
        $mqttPort = CompatEnv::mqttPort();
        $amqpPort = CompatEnv::amqpPort();

        $amqpConn = new AMQPStreamConnection($host, $amqpPort, 'guest', 'guest', '/', false, 'AMQPLAIN', null, 'en_US', 5.0, 5.0, null, false, 0, 5.0);
        $repoMqtt = new MemoryRepository();
        $mqttClient = new MqttClient($host, $mqttPort, CompatEnv::unique('php-bridge-mqtt'), MqttClient::MQTT_3_1_1, $repoMqtt);

        try {
            $amqpCh = $amqpConn->channel();
            $amqpCh->confirm_select();

            // Direction 1: MQTT -> AMQP (amq.topic)
            $bridgeQ = CompatEnv::unique('php.mqtt.to.amqp.q');
            $amqpCh->queue_declare($bridgeQ, false, true, false, false);
            $amqpCh->queue_bind($bridgeQ, 'amq.topic', "bridge.{$id}.telemetry.#");

            // Direction 2: AMQP -> MQTT (amq.topic)
            $fromAmqp = [];
            $mqttClient->connect($this->settings(), true);
            $mqttClient->subscribe("bridge/{$id}/cmd/+", static function (string $t, string $m) use (&$fromAmqp): void {
                $fromAmqp[] = [$t, $m];
            }, MqttClient::QOS_AT_LEAST_ONCE);
            $this->waitPendingOutgoing($mqttClient, $repoMqtt);

            // Publish MQTT -> AMQP
            $mqttClient->publish("bridge/{$id}/telemetry/cpu", 'cpu-42pct', MqttClient::QOS_AT_LEAST_ONCE, false);
            $this->waitPendingOutgoing($mqttClient, $repoMqtt);

            $amqpMsg = null;
            $deadline = microtime(true) + 2.0;
            while ($amqpMsg === null && microtime(true) < $deadline) {
                $amqpMsg = $amqpCh->basic_get($bridgeQ, true);
                if ($amqpMsg === null) {
                    usleep(20_000);
                }
            }
            self::assertNotNull($amqpMsg, 'MQTT publish must bridge into AMQP queue bound to amq.topic');
            self::assertSame('cpu-42pct', $amqpMsg->getBody());

            // Publish AMQP -> MQTT
            $amqpCh->basic_publish(new AMQPMessage('reboot-now'), 'amq.topic', "bridge.{$id}.cmd.node1");
            $amqpCh->wait_for_pending_acks(5.0);

            $this->pumpUntil($mqttClient, static fn (): bool => count($fromAmqp) >= 1, 2.5);
            self::assertCount(1, $fromAmqp, 'AMQP publish to amq.topic must bridge into MQTT subscriber');
            self::assertSame("bridge/{$id}/cmd/node1", $fromAmqp[0][0]);
            self::assertSame('reboot-now', $fromAmqp[0][1]);
        } finally {
            $this->safeDisconnect($mqttClient);
            try {
                if ($amqpConn->isConnected()) {
                    $amqpConn->close();
                }
            } catch (Throwable) {
            }
        }
    }

    /**
     * 6. Invalid credentials rejected at MQTT CONNECT.
     */
    public function testInvalidCredentialsRejected(): void
    {
        $client = new MqttClient(
            CompatEnv::host(),
            CompatEnv::mqttPort(),
            CompatEnv::unique('php-bad-auth'),
            MqttClient::MQTT_3_1_1,
        );

        $rejected = false;
        try {
            $client->connect($this->settings('guest', 'wrong-mqtt-pass'), true);
            $this->safeDisconnect($client);
        } catch (ConnectingToBrokerFailedException|MqttClientException) {
            $rejected = true;
        }
        self::assertTrue($rejected, 'MQTT broker must reject invalid credentials');
    }
}
