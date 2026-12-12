<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis\Internal;

use Componenta\Queue\CountAccuracy;
use Componenta\Queue\DeliveryMetadata;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\RawMessage;
use Componenta\Redis\Exception\RedisNotExecutedException;
use Componenta\Redis\RedisExecutorInterface;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\RedisScript;
use Componenta\Redis\RedisScriptExecutor;
use DateTimeImmutable;
use InvalidArgumentException;
use Throwable;
use UnexpectedValueException;

/** @internal Redis keys and authoritative settlement for the Queue wire format. */
final readonly class Store
{
    private const string GROUP = 'componenta-queue';
    private const int MAX_DURATION_MS = 2_147_483_647;

    private const array FIELDS = [
        'body_base64' => true,
        'headers' => true,
        'retry_count' => true,
        'delivery_offset' => true,
    ];

    private const string OWNED = <<<'LUA'
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] or pending[1][3] >= tonumber(ARGV[4]) then
    return 0
end
LUA;

    private const string DELIVERY_COUNT = self::OWNED . "\nreturn pending[1][4]";

    private const string CLOCK = <<<'LUA'
redis.replicate_commands()
local function eligibleAt(delay)
    local time = redis.call('TIME')
    return time[1] * 1000 + math.floor((time[2] + 999) / 1000) + tonumber(delay)
end
LUA;

    private const string SCHEDULE = self::CLOCK . "\n" . <<<'LUA'
return redis.call('ZADD', KEYS[1], eligibleAt(ARGV[1]), ARGV[2])
LUA;

    private const string SETTLE = self::CLOCK . "\n" . self::OWNED . "\n" . <<<'LUA'
local copied
if ARGV[5] == 'delay' then
    copied = redis.pcall('ZADD', KEYS[2], eligibleAt(ARGV[6]), ARGV[7])
elseif ARGV[5] == 'append' then
    copied = redis.pcall('XADD', KEYS[2], '*', unpack(ARGV, 6))
end
if type(copied) == 'table' and copied.err then
    return {2, copied.err}
end
if redis.call('XACK', KEYS[1], ARGV[1], ARGV[2]) ~= 1 then
    return redis.error_reply('Failed to acknowledge owned queue delivery')
end
redis.call('XDEL', KEYS[1], ARGV[2])
return 1
LUA;

    private const string RELEASE_CONSUMER = <<<'LUA'
local pending = redis.pcall('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2])
if pending.err then
    if string.find(pending.err, 'NOGROUP', 1, true) then
        return 0
    end
    return pending
end
if #pending == 0 then
    return redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
end
return 0
LUA;

    private string $streamKey;
    private string $delayedKey;
    private string $failedKey;
    private RedisScriptExecutor $scripts;

    public function __construct(
        private RedisExecutorInterface $executor,
        private string $name,
        private MessageCodecInterface $codec,
        RedisKeyspace $keyspace,
        public int $visibilityTimeoutMilliseconds,
        private int $delayedBatchSize,
        public int $maxDeliveries,
    ) {
        $this->streamKey = $keyspace->key('v1:stream');
        $this->delayedKey = $keyspace->key('v1:delayed');
        $this->failedKey = $keyspace->key('v1:failed');
        $this->scripts = new RedisScriptExecutor($executor);
    }

    public static function validateDuration(int $milliseconds): void
    {
        if ($milliseconds < 0 || $milliseconds > self::MAX_DURATION_MS) {
            throw new InvalidArgumentException('Redis queue durations must be between 0 and 2147483647 milliseconds.');
        }
    }

    public function streams(string $consumer): Streams
    {
        return new Streams($this->executor, $this->scripts, $this->streamKey, self::GROUP, $consumer);
    }

    public function releaseConsumer(string $consumer): void
    {
        try {
            $result = $this->scripts->executeScript(
                new RedisScript(self::RELEASE_CONSUMER),
                [$this->streamKey],
                [self::GROUP, $consumer],
                RedisOperationEffect::MayMutate,
            );
            if ($result !== 0) {
                throw new UnexpectedValueException('Redis did not confirm consumer cleanup without removing pending work.');
            }
        } catch (RedisNotExecutedException|InvalidArgumentException $error) {
            throw new TransportException('Redis consumer cleanup was not executed.', previous: $error);
        } catch (Throwable $error) {
            throw new IndeterminateOperationException('Redis consumer cleanup was not confirmed.', $error);
        }
    }

    public function publish(Message $message, int $delay): void
    {
        self::validateDuration($delay);
        $raw = $this->codec->encode($message);
        $fields = [
            'body_base64' => base64_encode($raw->body),
            'headers' => json_encode((object) $raw->headers->values, JSON_THROW_ON_ERROR),
            'retry_count' => '0',
            'delivery_offset' => '0',
        ];
        $member = $delay === 0 ? null : self::delayedMember($fields);

        try {
            if ($member === null) {
                $id = $this->executor->execute(
                    'XADD',
                    [$this->streamKey, '*', ...self::fieldArguments($fields)],
                    RedisOperationEffect::MayMutate,
                    [$this->streamKey],
                );
                if (Streams::isStreamId($id) && $id !== '0-0') {
                    return;
                }
            } elseif ($this->scripts->executeScript(
                new RedisScript(self::SCHEDULE),
                [$this->delayedKey],
                [(string) $delay, $member],
                RedisOperationEffect::MayMutate,
            ) === 1) {
                return;
            }
        } catch (RedisNotExecutedException|InvalidArgumentException $error) {
            throw new TransportException('Redis queue publication was not executed.', previous: $error);
        } catch (Throwable $error) {
            throw new IndeterminateOperationException('Redis queue publication was not confirmed.', $error);
        }

        throw new IndeterminateOperationException('Redis did not confirm the queue publication.');
    }

    public function prepare(Streams $streams): void
    {
        try {
            $streams->ensureConsumerGroup();
            $streams->promote($this->delayedKey, $this->delayedBatchSize, array_keys(self::FIELDS));
        } catch (Throwable $error) {
            // Preparation may have made work visible but has not reserved a delivery.
            throw new TransportException('Redis queue preparation failed.', previous: $error);
        }
    }

    /**
     * @param array{id: string, fields: array<string, string>} $entry
     * @return ?array{raw: RawMessage, metadata: DeliveryMetadata}
     */
    public function snapshot(array $entry, string $consumer): ?array
    {
        $nativeCount = $this->scripts->executeScript(
            new RedisScript(self::DELIVERY_COUNT),
            [$this->streamKey],
            [self::GROUP, $entry['id'], $consumer, (string) $this->visibilityTimeoutMilliseconds],
            RedisOperationEffect::ReadOnly,
        );

        if ($nativeCount === 0) {
            return null;
        }
        if (!is_int($nativeCount) || $nativeCount < 1) {
            throw new UnexpectedValueException('Redis did not return a pending delivery count.');
        }

        $fields = $entry['fields'];
        $offset = self::counter($fields['delivery_offset'] ?? null);
        if ($offset > PHP_INT_MAX - $nativeCount) {
            throw new UnexpectedValueException('The Redis delivery counter exceeds the integer range.');
        }

        $body = base64_decode($fields['body_base64'] ?? '!', true);
        $headers = json_decode($fields['headers'] ?? 'null', true, 2, JSON_THROW_ON_ERROR);
        if ($body === false || !is_array($headers)) {
            throw new UnexpectedValueException('The Redis stream entry does not contain a valid raw message.');
        }

        return [
            'raw' => new RawMessage($body, new Headers($headers)),
            'metadata' => new DeliveryMetadata(
                $this->name,
                self::counter($fields['retry_count'] ?? null),
                $offset + $nativeCount,
                CountAccuracy::Exact,
                new DateTimeImmutable(),
            ),
        ];
    }

    /** @param array{id: string, fields: array<string, string>} $entry */
    public function settle(
        array $entry,
        string $consumer,
        DeliveryMetadata $metadata,
        ?int $delay,
        ?FailureDetails $failure,
    ): void {
        $target = $this->streamKey;
        $arguments = ['ack'];

        if ($delay !== null) {
            self::validateDuration($delay);
            if ($metadata->retryCount === PHP_INT_MAX) {
                throw new UnsupportedFeatureException('The Redis queue retry counter is exhausted.');
            }

            $fields = array_intersect_key($entry['fields'], self::FIELDS);
            $fields['retry_count'] = (string) ($metadata->retryCount + 1);
            $fields['delivery_offset'] = (string) $metadata->deliveryCount;
            if ($delay === 0) {
                $arguments = ['append', ...self::fieldArguments($fields)];
            } else {
                $target = $this->delayedKey;
                $arguments = ['delay', (string) $delay, self::delayedMember($fields)];
            }
        } elseif ($failure !== null) {
            $target = $this->failedKey;
            $arguments = ['append', ...self::fieldArguments([
                ...array_intersect_key($entry['fields'], self::FIELDS),
                'original_id' => $entry['id'],
                'delivery_count' => (string) $metadata->deliveryCount,
                'reason' => $failure->reason->value,
                ...($failure->exceptionType === null ? [] : ['exception_type' => $failure->exceptionType]),
                ...($failure->description === null ? [] : ['description' => $failure->description]),
            ])];
        }

        try {
            $result = $this->scripts->executeScript(
                new RedisScript(self::SETTLE),
                [$this->streamKey, $target],
                [
                    self::GROUP, $entry['id'], $consumer,
                    (string) $this->visibilityTimeoutMilliseconds, ...$arguments,
                ],
                RedisOperationEffect::MayMutate,
            );
        } catch (RedisNotExecutedException|InvalidArgumentException $error) {
            throw new TransportException('Redis queue settlement was not executed.', previous: $error);
        } catch (Throwable $error) {
            // A Redis script error does not roll back preceding writes.
            throw new IndeterminateOperationException('Redis queue settlement was not confirmed.', $error);
        }

        if ($result === 0) {
            throw new DeliveryLostException('The Redis delivery no longer owns its reservation.');
        }
        $refusal = self::replacementRefusal($result);
        if ($refusal !== null) {
            throw new TransportException(
                'Redis rejected the replacement before acknowledging the delivery.',
                previous: new UnexpectedValueException($refusal),
            );
        }
        if ($result !== 1) {
            throw new IndeterminateOperationException('Redis did not confirm queue settlement.');
        }
    }

    private static function replacementRefusal(mixed $reply): ?string
    {
        if (!is_array($reply) || !array_is_list($reply) || count($reply) !== 2
            || $reply[0] !== 2 || !is_string($reply[1])) {
            return null;
        }

        return $reply[1];
    }

    /** @param array<string, string> $fields */
    private static function delayedMember(array $fields): string
    {
        return json_encode(['id' => bin2hex(random_bytes(16)), ...$fields], JSON_THROW_ON_ERROR);
    }

    /**
     * @param array<string, string> $fields
     * @return list<string>
     */
    private static function fieldArguments(array $fields): array
    {
        $arguments = [];
        foreach ($fields as $field => $value) {
            $arguments[] = $field;
            $arguments[] = $value;
        }

        return $arguments;
    }

    private static function counter(?string $value): int
    {
        $integer = filter_var($value, FILTER_VALIDATE_INT);
        if ($integer === false || $integer < 0) {
            throw new UnexpectedValueException('The Redis stream entry contains an invalid counter.');
        }

        return $integer;
    }
}
