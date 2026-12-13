<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis\Internal;

use Componenta\Clock\Deadline;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\Clock\SleeperInterface;
use Componenta\Queue\DeliveryInterface;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\ReceiverClosedException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureReason;
use Componenta\Queue\Internal\NonCopyableCapability;
use Componenta\Queue\ReceiverInterface;
use Override;
use Throwable;

/** @internal */
final class Receiver implements ReceiverInterface
{
    use NonCopyableCapability;

    private readonly string $consumer;
    private readonly Streams $streams;
    private string $reclaimCursor = '0-0';
    private bool $closed = false;
    private bool $polled = false;
    private ?Delivery $outstanding = null;

    public function __construct(
        private readonly Store $store,
        private readonly MonotonicClockInterface $clock,
        private readonly SleeperInterface $sleeper,
    ) {
        // A new session always has a distinct Redis consumer identity. An old
        // delivery cannot become valid again after the entry is transferred.
        $this->consumer = 'queue:' . bin2hex(random_bytes(16));
        $this->streams = $store->streams($this->consumer);
    }

    #[Override]
    public function receive(int $waitMilliseconds = 0): ?DeliveryInterface
    {
        if ($this->closed) {
            throw new ReceiverClosedException('This Redis queue receiver is closed.');
        }
        if ($this->outstanding !== null) {
            throw new DeliveryStateException('Settle the active Redis delivery before receiving again.');
        }

        Store::validateDuration($waitMilliseconds);
        if ($waitMilliseconds === 0) {
            return $this->poll();
        }

        $deadline = Deadline::after($waitMilliseconds * 1_000_000, $this->clock);
        do {
            $delivery = $this->poll();
            if ($delivery !== null) {
                return $delivery;
            }

            $remaining = $deadline->remainingNanoseconds();
            if ($remaining <= 0) {
                return null;
            }

            $this->sleeper->sleepMicroseconds((int) min(20_000, ceil($remaining / 1000)));
        } while (!$deadline->isExpired());

        return null;
    }

    private function poll(): ?DeliveryInterface
    {
        $this->store->prepare($this->streams);
        $this->polled = true;

        try {
            $page = $this->streams->claim($this->store->visibilityTimeoutMilliseconds, $this->reclaimCursor);
            $this->reclaimCursor = $page['cursor'] ?? '0-0';
            $entry = $page['entry'] ?? $this->streams->read();

            $snapshot = $entry === null ? null : $this->store->snapshot($entry, $this->consumer);
        } catch (Throwable $error) {
            $this->closed = true;
            throw new IndeterminateOperationException('Redis queue receive was not confirmed.', $error);
        }

        if ($entry === null || $snapshot === null) {
            return null;
        }

        $delivery = new Delivery(
            $this->store,
            $entry,
            $this->consumer,
            $snapshot['raw'],
            $snapshot['metadata'],
            function (bool $invalidate): void {
                $this->outstanding = null;
                $this->closed = $this->closed || $invalidate;
            },
        );
        $this->outstanding = $delivery;

        if ($snapshot['metadata']->deliveryCount > $this->store->maxDeliveries) {
            try {
                $delivery->fail(new FailureDetails(FailureReason::DeliveryLimit));
            } catch (Throwable $error) {
                // A reservation was made but no delivery was handed to the caller.
                // Revoke the local capability without acknowledging pending work.
                $delivery->close();
                $this->outstanding = null;
                $this->closed = true;

                if ($error instanceof IndeterminateOperationException || $error instanceof DeliveryLostException) {
                    throw $error;
                }

                throw new IndeterminateOperationException('Redis queue automatic failure capture was not confirmed.', $error);
            }

            return null;
        }

        return $delivery;
    }

    #[Override]
    public function close(): void
    {
        $this->closed = true;
        $this->outstanding?->close();
        $this->outstanding = null;
        if ($this->polled) {
            $this->polled = false;
            $this->store->releaseConsumer($this->consumer);
        }
    }
}
