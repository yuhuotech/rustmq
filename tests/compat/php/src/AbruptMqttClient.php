<?php

declare(strict_types=1);

namespace RustMq\Compat;

use PhpMqtt\Client\MqttClient;

/**
 * Thin subclass exposing an abrupt TCP socket close without sending an MQTT
 * DISCONNECT control packet, used to verify broker Last Will & Testament (LWT)
 * delivery on ungraceful client drop.
 */
final class AbruptMqttClient extends MqttClient
{
    public function abruptDisconnect(): void
    {
        if (is_resource($this->socket)) {
            fclose($this->socket);
            $this->socket = null;
        }
    }
}
