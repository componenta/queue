<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis\Internal;

use Componenta\Redis\Exception\RedisExecutionException;
use Componenta\Redis\RedisExecutorInterface;
use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\RedisScript;
use Componenta\Redis\RedisScriptExecutorInterface;

/** @internal Reads and reclaims deliveries for one Redis Queue receiver. */
final readonly class Streams
{
    private const string PROMOTE_SCRIPT = <<<'LUA'
redis.replicate_commands()
local time = redis.call('TIME')
local now = string.format('%.0f', time[1] * 1000 + math.floor(time[2] / 1000))
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[1])

for _, member in ipairs(due) do
    local record = cjson.decode(member)
    local fields = {}
    for i = 2, #ARGV do
        local name = ARGV[i]
        local value = record[name]
        if not value then
            return redis.error_reply('Delayed Redis record is missing field ' .. name)
        end
        fields[#fields + 1] = name
        fields[#fields + 1] = value
    end
    redis.call('XADD', KEYS[2], '*', unpack(fields))
    redis.call('ZREM', KEYS[1], member)
end
return #due
LUA;

    public function __construct(
        private RedisExecutorInterface $executor,
        private RedisScriptExecutorInterface $scripts,
        private string $stream,
        private string $group,
        private string $consumer,
    ) {
    }

    public function ensureConsumerGroup(): void
    {
        try {
            $this->executor->execute(
                'XGROUP',
                ['CREATE', $this->stream, $this->group, '0', 'MKSTREAM'],
                RedisOperationEffect::MayMutate,
                [$this->stream],
            );
        } catch (RedisExecutionException $error) {
            if ($error->serverErrorCode !== 'BUSYGROUP') {
                throw $error;
            }
        }
    }

    /**
     * Move due JSON records into the stream. Remove each record only after
     * Redis accepts its stream entry. Scores use Redis time in milliseconds.
     *
     * @param list<string> $fields Required stream fields in wire order.
     */
    public function promote(string $delayed, int $limit, array $fields): void
    {
        $this->scripts->executeScript(
            new RedisScript(self::PROMOTE_SCRIPT),
            [$delayed, $this->stream],
            [(string) $limit, ...$fields],
            RedisOperationEffect::MayMutate,
        );
    }

    /**
     * Claim at most one pending entry. On an empty page, the returned cursor
     * identifies the next part of the pending list; null ends the scan.
     *
     * @return array{cursor: ?string, entry: ?array{id: string, fields: array<string, string>}}
     */
    public function claim(int $idleMilliseconds, string $cursor): array
    {
        $response = $this->executor->execute(
            'XAUTOCLAIM',
            [$this->stream, $this->group, $this->consumer, (string) $idleMilliseconds, $cursor, 'COUNT', '1'],
            RedisOperationEffect::MayMutate,
            [$this->stream],
        );

        $entries = is_array($response) ? ($response[1] ?? []) : [];
        if ($entries !== []) {
            return ['cursor' => null, 'entry' => is_array($entries) ? self::firstEntry($entries) : null];
        }

        $next = is_array($response) ? ($response[0] ?? null) : null;
        return [
            'cursor' => is_string($next) && $next !== '0-0' && $next !== $cursor ? $next : null,
            'entry' => null,
        ];
    }

    /** @return ?array{id: string, fields: array<string, string>} */
    public function read(): ?array
    {
        $response = $this->executor->execute(
            'XREADGROUP',
            ['GROUP', $this->group, $this->consumer, 'COUNT', '1', 'STREAMS', $this->stream, '>'],
            RedisOperationEffect::MayMutate,
            [$this->stream],
        );

        if (is_array($response)) {
            foreach ($response as $stream) {
                if (is_array($stream) && is_array($entries = $stream[1] ?? [])) {
                    return self::firstEntry($entries);
                }
            }
        }

        return null;
    }

    /**
     * @param array<mixed> $entries
     * @return ?array{id: string, fields: array<string, string>}
     */
    private static function firstEntry(array $entries): ?array
    {
        foreach ($entries as $entry) {
            if (is_array($entry) && is_string($entry[0] ?? null) && is_array($entry[1] ?? null)) {
                return ['id' => $entry[0], 'fields' => self::normalizeFields($entry[1])];
            }
        }

        return null;
    }

    /**
     * @param array<mixed> $fields
     * @return array<string, string>
     */
    private static function normalizeFields(array $fields): array
    {
        $result = [];
        foreach ($fields as $key => $value) {
            if (is_string($key)) {
                $result[$key] = is_scalar($value) ? (string) $value : '';
            }
        }

        if ($result !== []) {
            return $result;
        }

        for ($i = 0, $count = count($fields); $i < $count; $i += 2) {
            $key = $fields[$i] ?? null;
            if (is_string($key)) {
                $value = $fields[$i + 1] ?? null;
                $result[$key] = is_scalar($value) ? (string) $value : '';
            }
        }

        return $result;
    }
}
