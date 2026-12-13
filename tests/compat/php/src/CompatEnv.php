<?php

declare(strict_types=1);

namespace RustMq\Compat;

final class CompatEnv
{
    private static int $counter = 0;

    public static function host(): string
    {
        return self::envOr('RUSTMQ_HOST', '127.0.0.1');
    }

    public static function amqpPort(): int
    {
        return self::envIntOr('RUSTMQ_AMQP_PORT', 25672);
    }

    public static function mqttPort(): int
    {
        return self::envIntOr('RUSTMQ_MQTT_PORT', 21883);
    }

    public static function stompPort(): int
    {
        return self::envIntOr('RUSTMQ_STOMP_PORT', 26161);
    }

    public static function mgmtAddr(): string
    {
        $explicit = getenv('RUSTMQ_MGMT_ADDR');
        if ($explicit !== false && $explicit !== '') {
            return $explicit;
        }
        $port = getenv('RUSTMQ_MGMT_PORT');
        if ($port !== false && $port !== '') {
            return self::host() . ':' . (int) $port;
        }
        return self::host() . ':25673';
    }

    public static function unique(string $prefix): string
    {
        self::$counter++;
        $rand = bin2hex(random_bytes(3));
        return sprintf('%s.%d.%s', $prefix, self::$counter, $rand);
    }

    public static function envOr(string $key, string $fallback): string
    {
        $v = getenv($key);
        return ($v !== false && $v !== '') ? $v : $fallback;
    }

    public static function envIntOr(string $key, int $fallback): int
    {
        $v = getenv($key);
        return ($v !== false && $v !== '') ? (int) $v : $fallback;
    }
}
