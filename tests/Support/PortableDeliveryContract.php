<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Support;

use Componenta\Queue\DeliveryInterface;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\ReceiverClosedException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureReason;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageType;
use InvalidArgumentException;
use Throwable;

/** Delivery guarantees shared by Redis, in-memory and database queues. */
trait PortableDeliveryContract
{
    abstract protected function contractQueue(): DeliveryHarness;

    private function contractMessage(string $id = 'm1', string $body = "\0\xffpayload"): Message
    {
        return new Message($id, new MessageType('test.work', 1), $body, new Headers(['content-type' => 'application/octet-stream']));
    }

    private function contractDelivery(DeliveryHarness $queue): DeliveryInterface
    {
        $delivery = $queue->receiver()->receive();
        self::assertNotNull($delivery, 'A ready control message must be acquired.');
        return $delivery;
    }

    private function contractThrows(string $class, callable $operation): void
    {
        $caught = null;
        try {
            $operation();
        } catch (Throwable $error) {
            $caught = $error;
        }
        self::assertInstanceOf($class, $caught);
    }

    public function testPortableBinaryMessageRoundTripAndAcknowledgment(): void
    {
        $queue = $this->contractQueue();
        $message = $this->contractMessage();
        $queue->publisher->publish($message);
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        self::assertEquals($message, $queue->codec->decode($delivery->raw()));
        self::assertSame(0, $delivery->metadata()->retryCount);
        self::assertSame(1, $delivery->metadata()->deliveryCount);
        $delivery->acknowledge();
        self::assertNull($receiver->receive());
        $receiver->close();
    }

    public function testPortableValidationPrecedesPublicationAndSettlement(): void
    {
        $queue = $this->contractQueue();
        $this->contractThrows(InvalidArgumentException::class, fn () => $queue->publisher->publish($this->contractMessage(), -1));
        self::assertNull($queue->receiver()->receive());
        $queue->publisher->publish($this->contractMessage());
        $delivery = $this->contractDelivery($queue);
        $this->contractThrows(InvalidArgumentException::class, fn () => $delivery->retry(-1));
        $delivery->acknowledge();
        self::assertNull($queue->receiver()->receive());
    }

    public function testPortableSessionHasOneOutstandingDelivery(): void
    {
        $queue = $this->contractQueue();
        $queue->publisher->publish($this->contractMessage('m1'));
        $queue->publisher->publish($this->contractMessage('m2'));
        $receiver = $queue->receiver();
        $first = $receiver->receive();
        self::assertNotNull($first);
        $this->contractThrows(DeliveryStateException::class, fn () => $receiver->receive());
        $second = $this->contractDelivery($queue);
        self::assertNotSame($queue->codec->decode($first->raw())->id, $queue->codec->decode($second->raw())->id);
        $first->acknowledge();
        $second->acknowledge();
        self::assertNull($receiver->receive());
    }

    public function testPortableSettledCapabilitiesCannotBeReused(): void
    {
        $queue = $this->contractQueue();
        $queue->publisher->publish($this->contractMessage());
        $delivery = $this->contractDelivery($queue);
        $delivery->acknowledge();
        $this->contractThrows(DeliveryStateException::class, $delivery->acknowledge(...));
        $this->contractThrows(DeliveryStateException::class, fn () => $delivery->retry(0));
        $this->contractThrows(DeliveryStateException::class, fn () => $delivery->fail(new FailureDetails(FailureReason::Handler)));
        self::assertSame(1, $delivery->metadata()->deliveryCount);
    }

    public function testPortableCloseInvalidatesCapabilitiesWithoutAcknowledging(): void
    {
        $queue = $this->contractQueue();
        $queue->publisher->publish($this->contractMessage());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $receiver->close();
        $receiver->close();
        $this->contractThrows(ReceiverClosedException::class, fn () => $receiver->receive());
        $this->contractThrows(DeliveryStateException::class, $delivery->acknowledge(...));
        self::assertEquals($this->contractMessage(), $queue->codec->decode($delivery->raw()));
    }

    public function testPortableRetryPreservesMessageAndCountsCommittedReservations(): void
    {
        $queue = $this->contractQueue();
        $queue->publisher->publish($this->contractMessage());
        $first = $this->contractDelivery($queue);
        $raw = $first->raw();
        $first->retry(0);
        $second = $this->contractDelivery($queue);
        self::assertEquals($raw, $second->raw());
        self::assertSame(1, $second->metadata()->retryCount);
        self::assertSame(2, $second->metadata()->deliveryCount);
        $second->acknowledge();
    }
}
