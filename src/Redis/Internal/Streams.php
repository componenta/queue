<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis\Internal;

use Componenta\Redis\Exception\RedisExecutionException;
use Componenta\Redis\RedisExecutorInterface;
use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\RedisScript;
use Componenta\Redis\RedisScriptExecutorInterface;
use UnexpectedValueException;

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
            $reply = $this->executor->execute(
                'XGROUP',
                ['CREATE', $this->stream, $this->group, '0', 'MKSTREAM'],
                RedisOperationEffect::MayMutate,
                [$this->stream],
            );
            if ($reply !== 'OK') {
                throw new UnexpectedValueException('Redis did not confirm consumer group creation.');
            }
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
        $reply = $this->scripts->executeScript(
            new RedisScript(self::PROMOTE_SCRIPT),
            [$delayed, $this->stream],
            [(string) $limit, ...$fields],
            RedisOperationEffect::MayMutate,
        );
        if (!is_int($reply) || $reply < 0 || $reply > $limit) {
            throw new UnexpectedValueException('Redis did not confirm the delayed promotion count.');
        }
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

        $page = self::requireList($response);
        if ((count($page) !== 2 && count($page) !== 3) || !self::isStreamId($page[0])) {
            throw new UnexpectedValueException('Invalid Redis pending claim response.');
        }

        // Redis 6.2 returns two elements; Redis 7+ adds deleted entry IDs.
        if (count($page) === 3) {
            foreach (self::requireList($page[2]) as $deleted) {
                if (!self::isStreamId($deleted)) {
                    throw new UnexpectedValueException('Invalid deleted Redis stream entry ID.');
                }
            }
        }

        $entry = self::singleEntry($page[1]);
        if ($entry !== null) {
            return ['cursor' => null, 'entry' => $entry];
        }

        $next = $page[0];

        return [
            'cursor' => $next !== '0-0' && $next !== $cursor ? $next : null,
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

        if ($response === null || $response === []) {
            return null;
        }
        $streams = self::requireList($response);
        if (count($streams) !== 1) {
            throw new UnexpectedValueException('Unexpected Redis stream response count.');
        }
        $stream = self::requireList($streams[0]);
        if (count($stream) !== 2 || $stream[0] !== $this->stream) {
            throw new UnexpectedValueException('Unexpected Redis stream response destination.');
        }

        return self::singleEntry($stream[1]);
    }

    /** @phpstan-assert-if-true string $value */
    public static function isStreamId(mixed $value): bool
    {
        return is_string($value) && preg_match('/\A(?:0|[1-9][0-9]*)-(?:0|[1-9][0-9]*)\z/', $value) === 1;
    }

    /** @return list<mixed> */
    private static function requireList(mixed $value): array
    {
        if (!is_array($value) || !array_is_list($value)) {
            throw new UnexpectedValueException('Expected an ordered Redis response list.');
        }

        return $value;
    }

    /** @return ?array{id: string, fields: array<string, string>} */
    private static function singleEntry(mixed $response): ?array
    {
        $entries = self::requireList($response);
        if ($entries === []) {
            return null;
        }
        if (count($entries) !== 1) {
            throw new UnexpectedValueException('Redis returned more than one reserved entry.');
        }
        $entry = self::requireList($entries[0]);
        if (count($entry) !== 2 || !self::isStreamId($entry[0]) || $entry[0] === '0-0') {
            throw new UnexpectedValueException('Invalid Redis stream entry.');
        }

        return ['id' => $entry[0], 'fields' => self::normalizeFields($entry[1])];
    }

    /** @return array<string, string> */
    private static function normalizeFields(mixed $response): array
    {
        $fields = self::requireList($response);
        $count = count($fields);
        if ($count === 0 || $count % 2 !== 0) {
            throw new UnexpectedValueException('Invalid Redis stream field pairs.');
        }

        $result = [];
        for ($i = 0; $i < $count; $i += 2) {
            $key = $fields[$i];
            $value = $fields[$i + 1];
            if (!is_string($key) || !is_string($value)) {
                throw new UnexpectedValueException('Redis stream fields must preserve string bytes.');
            }
            $result[$key] = $value;
        }

        return $result;
    }
}
