<?php

declare(strict_types=1);

namespace RustMq\Compat;

use RuntimeException;

final class ManagementClient
{
    public function __construct(
        private readonly string $baseAddr,
        private readonly ?string $username = 'guest',
        private readonly ?string $password = 'guest',
    ) {
    }

    public function withCredentials(?string $username, ?string $password): self
    {
        return new self($this->baseAddr, $username, $password);
    }

    /**
     * @param array<mixed>|null $body
     * @return array{status: int, raw: string, json: mixed}
     */
    public function request(string $method, string $path, ?array $body = null): array
    {
        $ch = curl_init('http://' . $this->baseAddr . $path);
        if ($ch === false) {
            throw new RuntimeException("curl_init failed for {$method} {$path}");
        }

        $headers = ['Accept: application/json'];
        $options = [
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_CUSTOMREQUEST => $method,
            CURLOPT_TIMEOUT => 5,
            CURLOPT_CONNECTTIMEOUT => 5,
        ];

        if ($this->username !== null) {
            $options[CURLOPT_USERPWD] = $this->username . ':' . ($this->password ?? '');
        }

        if ($body !== null) {
            $encoded = json_encode($body, JSON_THROW_ON_ERROR);
            $headers[] = 'Content-Type: application/json';
            $options[CURLOPT_POSTFIELDS] = $encoded;
        }

        $options[CURLOPT_HTTPHEADER] = $headers;
        curl_setopt_array($ch, $options);

        $resp = curl_exec($ch);
        if ($resp === false) {
            $err = curl_error($ch);
            throw new RuntimeException("cURL {$method} {$path} failed: {$err}");
        }
        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        $raw = is_string($resp) ? $resp : '';
        $json = null;
        if ($raw !== '') {
            $decoded = json_decode($raw, true);
            if (json_last_error() === JSON_ERROR_NONE) {
                $json = $decoded;
            }
        }

        return [
            'status' => $status,
            'raw' => $raw,
            'json' => $json,
        ];
    }
}
