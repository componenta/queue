<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis;

use Closure;
use Throwable;

/**
 * Redis Streams delivery operations for adapters with different wire formats.
 * The command executor returns raw Redis replies and throws on Redis errors.
 */
final readonly class Streams
{
    private const string PROMOTE_SCRIPT = <<<'LUA'
local now = ARGV[1]
if now == '' then
    redis.replicate_commands()
    local time = redis.call('TIME')
    now = string.format('%.0f', time[1] * 1000 + math.floor(time[2] / 1000))
end
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[2])

for _, member in ipairs(due) do
    local record = cjson.decode(member)
    local fields = {}
    for i = 3, #ARGV, 3 do
        local name = ARGV[i]
        local value = record[name]
        if not value and ARGV[i + 1] == '1' then
            value = ARGV[i + 2]
        end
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

    /** @param Closure(string, (string|int|float)...): mixed $command */
    public function __construct(
        private Closure $command,
        private string $stream,
        private string $group,
        private string $consumer,
    ) {
    }

    public function ensureConsumerGroup(): void
    {
        try {
            ($this->command)('XGROUP', 'CREATE', $this->stream, $this->group, '0', 'MKSTREAM');
        } catch (Throwable $error) {
            if (!str_contains($error->getMessage(), 'BUSYGROUP')) {
                throw $error;
            }
        }
    }

    /**
     * Append to one of the adapter's streams. A null result means Redis did not
     * return a recognized stream ID.
     *
     * @param array<string, string> $fields
     */
    public function append(string $key, array $fields): ?string
    {
        $arguments = [$key, '*'];
        foreach ($fields as $field => $value) {
            $arguments[] = $field;
            $arguments[] = $value;
        }

        $id = ($this->command)('XADD', ...$arguments);

        return is_string($id) || is_int($id) ? (string) $id : null;
    }

    /**
     * Move due JSON records into the stream. Remove each record only after
     * Redis accepts its stream entry. An omitted clock uses Redis time in
     * milliseconds. An explicit score uses the caller's existing time scale.
     *
     * @param array<string, string|null> $fields Ordered stream fields and their defaults.
     *                                         Null marks a required field.
     */
    public function promote(string $delayed, int $limit, array $fields, ?int $now = null): void
    {
        $arguments = [$delayed, $this->stream, $now ?? '', $limit];
        foreach ($fields as $name => $default) {
            $arguments[] = $name;
            $arguments[] = $default === null ? '0' : '1';
            $arguments[] = $default ?? '';
        }

        ($this->command)('EVAL', self::PROMOTE_SCRIPT, 2, ...$arguments);
    }

    /**
     * Claim at most one pending entry. On an empty page, the returned cursor
     * identifies the next part of the pending list; null ends the scan.
     *
     * @return array{cursor: ?string, entry: ?array{id: string, fields: array<string, string>}}
     */
    public function claim(int|float $idleMilliseconds, string $cursor = '0-0'): array
    {
        $response = ($this->command)(
            'XAUTOCLAIM',
            $this->stream,
            $this->group,
            $this->consumer,
            $idleMilliseconds,
            $cursor,
            'COUNT',
            1,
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
    public function read(?int $blockMilliseconds): ?array
    {
        $arguments = ['GROUP', $this->group, $this->consumer, 'COUNT', 1];

        if ($blockMilliseconds !== null) {
            $arguments[] = 'BLOCK';
            $arguments[] = $blockMilliseconds;
        }

        $response = ($this->command)('XREADGROUP', ...[...$arguments, 'STREAMS', $this->stream, '>']);

        if (is_array($response)) {
            foreach ($response as $stream) {
                if (is_array($stream) && is_array($entries = $stream[1] ?? [])) {
                    return self::firstEntry($entries);
                }
            }
        }

        return null;
    }

    /** Confirm a group receipt using the stream ID. */
    public function acknowledge(string $id, bool $delete): void
    {
        ($this->command)('XACK', $this->stream, $this->group, $id);
        if ($delete) {
            ($this->command)('XDEL', $this->stream, $id);
        }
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
