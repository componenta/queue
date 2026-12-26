<?php

declare(strict_types=1);

namespace Componenta\Queue\Benchmarks;

use Componenta\Queue\CountAccuracy;
use Componenta\Queue\DeliveryMetadata;
use Componenta\Queue\Handler\CallbackHandler;
use Componenta\Queue\Handler\HandlerRegistration;
use Componenta\Queue\Handler\HandlerRegistry;
use Componenta\Queue\Message;
use Componenta\Queue\MessageType;
use Componenta\Queue\ProcessingContext;
use DateTimeImmutable;
use PhpBench\Attributes as Bench;

#[Bench\BeforeMethods('setUp')]
#[Bench\AfterMethods('verifySample')]
#[Bench\Revs(1000)]
#[Bench\Iterations(5)]
final class RegistryBench
{
    private HandlerRegistry $registry;
    private Message $message;
    private ProcessingContext $context;
    private int $handledBytes = 0;
    private int $dispatches = 0;
    private int $handledMessages = 0;
    private ?Message $lastHandled = null;
    private ?ProcessingContext $lastContext = null;

    public function setUp(): void
    {
        $type = new MessageType('example.work', 1);
        $this->message = new Message('registry-benchmark', $type, 'payload');
        $this->context = new ProcessingContext(new DeliveryMetadata('benchmark', 0, 1, CountAccuracy::Exact, new DateTimeImmutable('2026-11-27T00:00:00Z')), null);
        $this->registry = new HandlerRegistry([new HandlerRegistration($type, new CallbackHandler(function (Message $message, ProcessingContext $context): void {
            ++$this->handledMessages;
            $this->handledBytes += strlen($message->body);
            $this->lastHandled = $message;
            $this->lastContext = $context;
        }))]);
        $this->resetSample();
        $this->benchExactAliasDispatch();
        $this->verifySample();
        $this->resetSample();
    }

    public function benchExactAliasDispatch(): void
    {
        ++$this->dispatches;
        $this->registry->handle($this->message, $this->context);
    }

    public function verifySample(): void
    {
        if ($this->dispatches === 0 || $this->handledMessages !== $this->dispatches
            || $this->handledBytes !== 7 * $this->dispatches
            || $this->lastHandled !== $this->message || $this->lastContext !== $this->context
        ) {
            throw new \RuntimeException('Expected one handler call with the original message and context per dispatch.');
        }
    }

    private function resetSample(): void
    {
        $this->dispatches = $this->handledMessages = $this->handledBytes = 0;
        $this->lastHandled = $this->lastContext = null;
    }
}
