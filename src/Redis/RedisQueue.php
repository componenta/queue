<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis;

use Closure;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\PublisherInterface;
use Componenta\Queue\ReceiverInterface;
use Componenta\Queue\Redis\Internal\Publisher;
use Componenta\Queue\Redis\Internal\Receiver;
use Componenta\Queue\Redis\Internal\Store;
use InvalidArgumentException;

/** An independent Queue destination backed by Redis Streams and a delayed set. */
final readonly class RedisQueue
{
    private Store $store;

    /**
     * @param Closure(string, (string|int|float)...): mixed $command Executes raw Redis commands.
     */
    public function __construct(
        Closure $command,
        string $name,
        MessageCodecInterface $codec,
        string $prefix = 'componenta:queue',
        int $visibilityTimeoutMilliseconds = 300_000,
        int $delayedBatchSize = 100,
        int $maxDeliveries = 20,
    ) {
        $prefix = rtrim($prefix, ':');
        if (
            trim($name) === '' || preg_match('//u', $name) !== 1 || preg_match('/[\p{Cc}{}]/u', $name) !== 0
            || trim($prefix) === '' || strpbrk($prefix, '{}') !== false
        ) {
            throw new InvalidArgumentException('Redis queue names and prefixes must define a non-empty, unambiguous hash tag.');
        }

        Store::validateDuration($visibilityTimeoutMilliseconds);
        if ($visibilityTimeoutMilliseconds === 0 || $delayedBatchSize < 1 || $maxDeliveries < 1) {
            throw new InvalidArgumentException('Visibility timeout, delayed batch size and delivery limit must be positive.');
        }

        $this->store = new Store(
            $command,
            $name,
            $codec,
            $prefix . ':{' . $name . '}:v1',
            $visibilityTimeoutMilliseconds,
            $delayedBatchSize,
            $maxDeliveries,
        );
    }

    public function publisher(): PublisherInterface
    {
        return new Publisher($this->store);
    }

    public function receiver(): ReceiverInterface
    {
        return new Receiver($this->store);
    }
}
