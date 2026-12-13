<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Integration\Redis;

use Closure;
use Componenta\Clock\ManualMonotonicClock;
use Componenta\Clock\MonotonicClock;
use Componenta\Clock\SleeperInterface;
use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\CountAccuracy;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\ReceiverClosedException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureReason;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\OperationOutcome;
use Componenta\Queue\Redis\RedisQueue;
use Componenta\Queue\Tests\Support\DeliveryHarness;
use Componenta\Queue\Tests\Support\PortableDeliveryContract;
use Componenta\Redis\Exception\RedisNotExecutedException;
use Componenta\Redis\RedisExecutorInterface;
use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\Transport\PredisExecutor;
use PHPUnit\Framework\TestCase;
use Predis\Client;
use Predis\Response\ServerException;
use RuntimeException;

final class RedisQueueTest extends TestCase
{
    use PortableDeliveryContract;

    private Client $client;
    private PredisExecutor $executor;
    private string $name;
    private string $stream;
    private string $delayed;
    private string $failed;
    private bool $loseReply = false;
    private bool $refuseNextScript = false;
    private array $requests = [];
    private JsonMessageCodec $codec;

    protected function setUp(): void
    {
        $port = getenv('COMPONENTA_TEST_REDIS_PORT');
        if ($port === false || $port === '') {
            self::markTestSkipped('Set COMPONENTA_TEST_REDIS_PORT to an isolated loopback Redis instance.');
        }
        self::assertMatchesRegularExpression('/\A[1-9]\d{0,4}\z/', $port);
        self::assertLessThanOrEqual(65535, (int) $port);

        $parameters = [
            'host' => '127.0.0.1',
            'port' => (int) $port,
            'timeout' => 2,
            'read_write_timeout' => 2,
        ];
        $this->client = new Client($parameters);
        $this->executor = new PredisExecutor($parameters);
        $this->name = 'redis-test-' . bin2hex(random_bytes(8));
        $key = 'componenta:queue:{' . $this->name . '}:v1';
        $this->stream = $key . ':stream';
        $this->delayed = $key . ':delayed';
        $this->failed = $key . ':failed';
        $this->codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
    }

    protected function tearDown(): void
    {
        try {
            if (isset($this->stream)) {
                $this->command('DEL', $this->stream, $this->delayed, $this->failed);
            }
        } finally {
            if (isset($this->executor)) {
                $this->executor->close();
            }
            if (isset($this->client)) {
                $this->client->disconnect();
            }
        }
    }

    public function testAcknowledgementPreservesBinaryBodyAndContextUntilSettled(): void
    {
        $queue = $this->queue();
        $message = $this->message();
        $queue->publisher()->publish($message);
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();

        self::assertNotNull($delivery);
        self::assertEquals($message, $this->codec->decode($delivery->raw()));
        self::assertSame($this->name, $delivery->metadata()->source);
        self::assertSame(1, $delivery->metadata()->deliveryCount);
        self::assertSame(CountAccuracy::Exact, $delivery->metadata()->countAccuracy);

        try {
            $receiver->receive();
            self::fail('An active delivery owns the receiver slot.');
        } catch (DeliveryStateException) {
            $delivery->acknowledge();
        }

        self::assertNull($receiver->receive());
        self::assertSame(0, $this->command('XLEN', $this->stream));
        $receiver->close();
        $receiver->close();
        self::assertSame([], $this->command('XINFO', 'CONSUMERS', $this->stream, 'componenta-queue'));
    }

    public function testServerSchedulesPublicationAndRetryWithoutChangingTheMessage(): void
    {
        $queue = $this->queue();
        $receiver = $queue->receiver();
        $message = $this->message();
        $delay = 60_000;

        $before = $this->serverTimeMilliseconds();
        $queue->publisher()->publish($message, $delay);
        $after = $this->serverTimeMilliseconds();
        self::assertNull($receiver->receive());
        $this->makeDue($before + $delay, $after + $delay + 1);

        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        self::assertEquals($message, $this->codec->decode($delivery->raw()));
        self::assertSame(0, $delivery->metadata()->retryCount);

        $before = $this->serverTimeMilliseconds();
        $delivery->retry($delay);
        $after = $this->serverTimeMilliseconds();
        self::assertNull($receiver->receive());
        $this->makeDue($before + $delay, $after + $delay + 1);

        $retry = $receiver->receive();
        self::assertNotNull($retry);
        self::assertEquals($delivery->raw(), $retry->raw());
        self::assertEquals($message, $this->codec->decode($retry->raw()));
        self::assertSame(1, $retry->metadata()->retryCount);
        self::assertSame(2, $retry->metadata()->deliveryCount);
        $retry->acknowledge();
    }

    public function testEmptyReceiverWaitsForItsPositiveTimeout(): void
    {
        $receiver = $this->queue()->receiver();
        $clock = new MonotonicClock();
        $waitMilliseconds = 25;

        try {
            self::assertNull($receiver->receive(0));
            $started = $clock->nowNanoseconds();
            self::assertNull($receiver->receive($waitMilliseconds));
            self::assertGreaterThanOrEqual(
                $waitMilliseconds * 1_000_000,
                $clock->nowNanoseconds() - $started,
            );
        } finally {
            $receiver->close();
        }
    }

    public function testReceiverCapsPausesAndRoundsTheRemainingNanosecondsUp(): void
    {
        $clock = new ManualMonotonicClock();
        $sleeper = new class ($clock) implements SleeperInterface {
            /** @var list<int> */
            public array $pauses = [];

            public function __construct(private readonly ManualMonotonicClock $clock)
            {
            }

            public function sleepMicroseconds(int $microseconds): void
            {
                if (count($this->pauses) >= 2) {
                    throw new RuntimeException('The receiver exceeded the expected polling budget.');
                }
                $this->pauses[] = $microseconds;
                // Waking 999 ns late leaves 999,001 ns after the first 20 ms pause.
                $this->clock->advance($microseconds * 1_000 + 999);
            }
        };
        $receiver = $this->queue()->receiver(clock: $clock, sleeper: $sleeper);
        try {
            self::assertNull($receiver->receive(0));
            self::assertSame([], $sleeper->pauses);
            self::assertNull($receiver->receive(21));
            self::assertSame([20_000, 1_000], $sleeper->pauses);
        } finally {
            $receiver->close();
        }
    }

    public function testWaitingReceiverPromotesWorkThatBecomesDue(): void
    {
        $queue = $this->queue();
        $message = $this->message();
        $queue->publisher()->publish($message, 100);

        $receiver = $queue->receiver();
        $delivery = $receiver->receive(1_000);
        self::assertNotNull($delivery);
        self::assertEquals($message, $this->codec->decode($delivery->raw()));
        $delivery->acknowledge();
        $receiver->close();
    }

    public function testReclaimTransfersOwnershipWithoutIncrementingScheduledRetries(): void
    {
        $queue = $this->queue();
        $first = $queue->receiver();
        $second = $queue->receiver();
        $queue->publisher()->publish($this->message());
        $stale = $first->receive();
        self::assertNotNull($stale);
        self::assertNull($second->receive());
        $this->expirePending();

        $recovered = $second->receive();
        self::assertNotNull($recovered);
        self::assertEquals($stale->raw(), $recovered->raw());
        self::assertSame(2, $recovered->metadata()->deliveryCount);
        self::assertSame(0, $recovered->metadata()->retryCount);

        try {
            $stale->acknowledge();
            self::fail('A stale receipt must not acknowledge the new delivery.');
        } catch (DeliveryLostException) {
            $recovered->acknowledge();
        }

        self::assertNull($second->receive());
        $this->expectException(ReceiverClosedException::class);
        $first->receive();
    }

    public function testFailureCopyMustBeAcceptedBeforeTheSourceIsAcknowledged(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $this->command('SET', $this->failed, 'unavailable failure stream');

        try {
            $delivery->fail(new FailureDetails(FailureReason::Rejected));
            self::fail('A rejected copy must be reported.');
        } catch (TransportException $error) {
            self::assertSame(OperationOutcome::NotApplied, $error->outcome);
        }

        self::assertSame(1, $this->command('XLEN', $this->stream));
        $this->command('DEL', $this->failed);
        $delivery->fail(new FailureDetails(FailureReason::Rejected));
        self::assertNull($receiver->receive());
        $failed = $this->failedFields();
        self::assertSame($delivery->raw()->body, base64_decode($failed['body_base64'], true));
        self::assertSame('rejected', $failed['reason']);
    }

    public function testRefusedDelayedRetryKeepsTheSameDeliveryAvailableForRecovery(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $raw = $delivery->raw();
        $this->command('SET', $this->delayed, 'unavailable retry destination');

        try {
            $delivery->retry(60_000);
            self::fail('A rejected delayed retry must be reported.');
        } catch (TransportException $error) {
            self::assertSame(OperationOutcome::NotApplied, $error->outcome);
        }

        $this->command('DEL', $this->delayed);
        $delivery->retry(0);
        $successor = $receiver->receive();
        self::assertNotNull($successor);
        self::assertSame($raw->body, $successor->raw()->body);
        self::assertSame($raw->headers->values, $successor->raw()->headers->values);
        self::assertSame(1, $successor->metadata()->retryCount);
        self::assertSame(2, $successor->metadata()->deliveryCount);
        $successor->acknowledge();
        self::assertNull($receiver->receive());
        $receiver->close();
    }

    public function testCrashRecoveryLimitCapturesTheUnfinishedMessage(): void
    {
        $queue = $this->queue(maxDeliveries: 1);
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        self::assertNotNull($receiver->receive());
        $receiver->close();
        self::assertSame(1, $this->command('XLEN', $this->stream));
        $this->expirePending();

        self::assertNull($queue->receiver()->receive());
        self::assertSame(0, $this->command('XLEN', $this->stream));
        self::assertSame('delivery_limit', $this->failedFields()['reason']);
    }

    public function testLostAcknowledgementResponseClosesTheReceiverWithoutAnOppositeDisposition(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $this->loseReply = true;

        try {
            $delivery->acknowledge();
            self::fail('The lost acknowledgement reply must remain indeterminate.');
        } catch (IndeterminateOperationException $error) {
            self::assertSame('The response was lost.', $error->getPrevious()?->getMessage());
        }

        self::assertNull($queue->receiver()->receive());
        self::assertSame(0, $this->command('XLEN', $this->failed));
        $this->expectException(ReceiverClosedException::class);
        $receiver->receive();
    }

    public function testLostRetryResponseLeavesTheSuccessorRecoverableByANewReceiver(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $raw = $delivery->raw();
        $this->loseReply = true;

        try {
            $delivery->retry(0);
            self::fail('A lost retry response must remain indeterminate.');
        } catch (IndeterminateOperationException $error) {
            self::assertSame(OperationOutcome::Indeterminate, $error->outcome);
        }

        $recovery = $queue->receiver();
        $successor = $recovery->receive();
        self::assertNotNull($successor);
        self::assertSame($raw->body, $successor->raw()->body);
        self::assertSame($raw->headers->values, $successor->raw()->headers->values);
        self::assertSame(1, $successor->metadata()->retryCount);
        self::assertSame(2, $successor->metadata()->deliveryCount);
        $successor->acknowledge();
        self::assertNull($recovery->receive());
        $recovery->close();

        $this->expectException(ReceiverClosedException::class);
        $receiver->receive();
    }

    public function testProvenSettlementNonexecutionPreservesActiveDelivery(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);

        $this->refuseNextScript = true;
        try {
            $delivery->acknowledge();
            self::fail('Confirmed nonexecution must be reported.');
        } catch (TransportException $error) {
            self::assertSame(OperationOutcome::NotApplied, $error->outcome);
            self::assertInstanceOf(RedisNotExecutedException::class, $error->getPrevious());
        }

        self::assertSame(1, $this->command('XLEN', $this->stream));
        $delivery->acknowledge();
        self::assertSame(0, $this->command('XLEN', $this->stream));
        self::assertNull($receiver->receive());
        $receiver->close();
    }

    public function testSharedTransportSeparatesReadOnlyInspectionFromReservationAndSettlement(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $delivery->acknowledge();
        $receiver->close();

        self::assertSame(
            ['XADD', 'XGROUP', 'EVAL', 'XAUTOCLAIM', 'XREADGROUP', 'EVAL', 'EVAL', 'EVAL'],
            array_column($this->requests, 0),
        );
        self::assertSame(
            [
                RedisOperationEffect::MayMutate,
                RedisOperationEffect::MayMutate,
                RedisOperationEffect::MayMutate,
                RedisOperationEffect::MayMutate,
                RedisOperationEffect::MayMutate,
                RedisOperationEffect::ReadOnly,
                RedisOperationEffect::MayMutate,
                RedisOperationEffect::MayMutate,
            ],
            array_column($this->requests, 1),
        );
        self::assertSame(
            [
                [$this->stream], [$this->stream], [$this->delayed, $this->stream],
                [$this->stream], [$this->stream], [$this->stream],
                [$this->stream, $this->stream], [$this->stream],
            ],
            array_column($this->requests, 2),
        );
    }

    public function testInvalidRetryDurationLeavesTheDeliveryActiveAndSettledHandlesCannotReplay(): void
    {
        $queue = $this->queue();
        $queue->publisher()->publish($this->message());
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $before = count($this->requests);
        foreach ([-1, 2147483648] as $duration) {
            try {
                $delivery->retry($duration);
                self::fail('An out-of-range retry duration must be rejected.');
            } catch (\InvalidArgumentException) {
                self::assertCount($before, $this->requests);
            }
        }
        $delivery->acknowledge();
        $after = count($this->requests);
        foreach ([
            $delivery->acknowledge(...),
            fn () => $delivery->retry(0),
            fn () => $delivery->fail(new FailureDetails(FailureReason::Rejected)),
        ] as $operation) {
            try {
                $operation();
                self::fail('A settled delivery cannot be settled again.');
            } catch (DeliveryStateException) {
                self::assertCount($after, $this->requests);
            }
        }
        self::assertSame(0, $this->command('XLEN', $this->stream));
        self::assertNull($receiver->receive());
        $receiver->close();
    }

    public function testFailedAutomaticFailureCaptureClosesTheUnexposedDeliverySession(): void
    {
        $queue = $this->queue(maxDeliveries: 1);
        $queue->publisher()->publish($this->message());
        $original = $queue->receiver();
        self::assertNotNull($original->receive());
        $original->close();
        $this->expirePending();

        // The failure destination is unavailable; the source entry must remain pending.
        $this->command('SET', $this->failed, 'unavailable failure destination');
        $receiver = $queue->receiver();
        try {
            $receiver->receive();
            self::fail('Failed automatic settlement must not be reported as an idle poll.');
        } catch (IndeterminateOperationException $error) {
            self::assertInstanceOf(TransportException::class, $error->getPrevious());
            self::assertSame(OperationOutcome::NotApplied, $error->getPrevious()->outcome);
        }

        $count = count($this->requests);
        try {
            $receiver->receive();
            self::fail('The unexposed delivery must not leave the receiver usable.');
        } catch (ReceiverClosedException) {
            self::assertCount($count, $this->requests);
        }
        $receiver->close();

        self::assertSame(1, $this->command('XLEN', $this->stream));
        self::assertCount(1, $this->command('XPENDING', $this->stream, 'componenta-queue', '-', '+', 1));
        $this->command('DEL', $this->failed);
        $this->expirePending();
        $recovery = $queue->receiver();
        self::assertNull($recovery->receive());
        self::assertSame(0, $this->command('XLEN', $this->stream));
        self::assertSame('delivery_limit', $this->failedFields()['reason']);
        $recovery->close();
    }

    protected function contractQueue(): DeliveryHarness
    {
        $queue = $this->queue();
        return new DeliveryHarness($queue->publisher(), $queue->receiver(...), $this->codec);
    }

    private function queue(int $maxDeliveries = 20): RedisQueue
    {
        $beforeDispatch = function (string $command, RedisOperationEffect $effect, array $keys): void {
            $this->requests[] = [$command, $effect, $keys];
            if ($command === 'EVAL' && $this->refuseNextScript) {
                $this->refuseNextScript = false;
                throw new RedisNotExecutedException('The operation was not sent.');
            }
        };
        $afterReply = function (string $command): void {
            if ($command === 'EVAL' && $this->loseReply) {
                $this->loseReply = false;
                throw new RuntimeException('The response was lost.');
            }
        };
        $executor = new class ($this->executor, $beforeDispatch, $afterReply) implements RedisExecutorInterface {
            public function __construct(
                private RedisExecutorInterface $inner,
                private Closure $beforeDispatch,
                private Closure $afterReply,
            ) {
            }

            public function execute(
                string $command,
                array $arguments,
                RedisOperationEffect $effect,
                array $keys = [],
            ): string|int|array|null {
                ($this->beforeDispatch)($command, $effect, $keys);
                $reply = $this->inner->execute($command, $arguments, $effect, $keys);
                ($this->afterReply)($command);

                return $reply;
            }
        };

        return new RedisQueue(
            $executor,
            $this->name,
            $this->codec,
            visibilityTimeoutMilliseconds: 60_000,
            maxDeliveries: $maxDeliveries,
        );
    }

    private function message(): Message
    {
        return new Message(
            'operation-1',
            new MessageType('email.send', 1),
            "opaque\0binary\xff",
            new Headers(['cqrs-format' => '1', 'cqrs-context-locale' => 'ru']),
        );
    }

    private function makeDue(int $earliest, int $latest): void
    {
        $scheduled = $this->command('ZRANGE', $this->delayed, 0, -1, 'WITHSCORES');
        self::assertCount(2, $scheduled);
        self::assertGreaterThanOrEqual($earliest, (int) $scheduled[1]);
        self::assertLessThanOrEqual($latest, (int) $scheduled[1]);
        $this->command('ZADD', $this->delayed, 0, $scheduled[0]);
    }

    private function expirePending(): void
    {
        $group = 'componenta-queue';
        $pending = $this->command('XPENDING', $this->stream, $group, '-', '+', 1);
        self::assertCount(1, $pending);
        [$id, $consumer] = $pending[0];
        $this->command('XCLAIM', $this->stream, $group, $consumer, 0, $id, 'IDLE', 60_001, 'JUSTID');
    }

    /** @return array<string, string> */
    private function failedFields(): array
    {
        $records = $this->command('XRANGE', $this->failed, '-', '+');
        self::assertCount(1, $records);

        return array_column(array_chunk($records[0][1], 2), 1, 0);
    }

    private function serverTimeMilliseconds(): int
    {
        [$seconds, $micros] = $this->command('TIME');

        return (int) $seconds * 1000 + intdiv((int) $micros, 1000);
    }

    private function command(string $name, string|int|float ...$arguments): mixed
    {
        $result = $this->client->executeRaw([$name, ...array_map(strval(...), $arguments)], $error);
        if ($error) {
            throw new ServerException((string) $result);
        }

        return $result;
    }
}
