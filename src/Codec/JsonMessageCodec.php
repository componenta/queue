<?php

declare(strict_types=1);

namespace Componenta\Queue\Codec;

use Componenta\Queue\Exception\DecodingException;
use Componenta\Queue\Exception\InvalidMessageException;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\RawMessage;
use JsonException;
use stdClass;

final readonly class JsonMessageCodec implements MessageCodecInterface
{
    private const string CONTENT_TYPE = 'application/vnd.componenta.queue+json;version=1';

    // The v1 envelope permits only a root object and a string-valued header object.
    // More permissive application depth settings cannot admit arbitrary JSON trees.
    private const int WIRE_DEPTH = 3;

    private const array FIELDS = ['format', 'version', 'id', 'type', 'schemaVersion', 'headers', 'bodyBase64'];

    public function __construct(private MessageLimits $limits)
    {
    }

    #[\Override]
    public function encode(Message $message): RawMessage
    {
        $bodyLength = strlen($message->body);

        if ($bodyLength > $this->limits->maxBodyBytes) {
            throw new InvalidMessageException('Message body exceeds the configured byte limit.');
        }

        $applicationHeaderBytes = $this->headerBytes($message->headers);
        static $rawHeaders = null;
        if (!$rawHeaders instanceof Headers) {
            $rawHeaders = new Headers(['content-type' => self::CONTENT_TYPE]);
        }

        $headerBytes = $this->headerBytes($rawHeaders);
        $wireBudget = $this->remainingWireBudget($headerBytes);
        $base64Groups = intdiv($bodyLength, 3) + ($bodyLength % 3 === 0 ? 0 : 1);

        if ($base64Groups > intdiv($wireBudget, 4)) {
            throw new InvalidMessageException('Encoded body exceeds the configured wire byte limit.');
        }

        // Subtract from the budget rather than summing potentially large lengths.
        $remaining = $wireBudget - $base64Groups * 4;
        foreach ([strlen($message->id), strlen($message->type->name), $applicationHeaderBytes] as $minimumBytes) {
            if ($minimumBytes > $remaining) {
                throw new InvalidMessageException('Message metadata exceeds the configured wire byte limit.');
            }
            $remaining -= $minimumBytes;
        }

        $headers = $message->headers->values;
        ksort($headers, SORT_STRING);

        try {
            // Encode metadata first, including its exact JSON escaping cost.
            // Base64 consists only of JSON-safe ASCII; do not allocate it until
            // the complete envelope has been admitted.
            $envelope = json_encode([
                'format' => 'componenta.queue',
                'version' => 1,
                'id' => $message->id,
                'type' => $message->type->name,
                'schemaVersion' => $message->type->schemaVersion,
                'headers' => (object) $headers,
                'bodyBase64' => '',
            ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE, $this->limits->maxJsonDepth);
        } catch (JsonException $error) {
            throw new InvalidMessageException('Message could not be encoded as JSON.', previous: $error);
        }

        $remaining = $wireBudget - strlen($envelope);
        if ($remaining < 0 || $base64Groups > intdiv($remaining, 4)) {
            throw new InvalidMessageException('Message exceeds the configured complete wire byte limit.');
        }

        // The last field is always the empty JSON string followed by the
        // object's closing brace; replace its contents without re-encoding.
        $body = $bodyLength === 0
            ? $envelope
            : substr($envelope, 0, -2).base64_encode($message->body).'"}';

        return new RawMessage($body, $rawHeaders);
    }

    #[\Override]
    public function decode(RawMessage $message): Message
    {
        try {
            $headerBytes = $this->headerBytes($message->headers);

            if (strlen($message->body) > $this->remainingWireBudget($headerBytes)) {
                throw new DecodingException('Message exceeds the configured complete wire byte limit.');
            }

            if (($message->headers->values['content-type'] ?? null) !== self::CONTENT_TYPE) {
                throw new DecodingException('The required queue wire content type is missing or unsupported.');
            }

            if (!json_validate($message->body, self::WIRE_DEPTH)) {
                throw new JsonException(json_last_error_msg(), json_last_error());
            }

            $this->rejectDuplicateMemberNames($message->body);
            $envelope = json_decode($message->body, false, self::WIRE_DEPTH, JSON_THROW_ON_ERROR);
            $this->validateEnvelope($envelope);

            $headers = new Headers(get_object_vars($envelope->headers));
            $this->headerBytes($headers);

            return new Message(
                $envelope->id,
                new MessageType($envelope->type, $envelope->schemaVersion),
                $this->decodeBody($envelope->bodyBase64),
                $headers,
            );
        } catch (InvalidMessageException | JsonException $error) {
            throw new DecodingException('Invalid queue message encoding.', previous: $error);
        }
    }

    private function headerBytes(Headers $headers): int
    {
        $remaining = $this->limits->maxHeaderBytes;

        foreach ($headers->values as $name => $value) {
            foreach ([$name, $value] as $part) {
                $length = strlen($part);

                if ($length > $remaining) {
                    throw new InvalidMessageException('Headers exceed the configured byte limit.');
                }

                $remaining -= $length;
            }
        }

        return $this->limits->maxHeaderBytes - $remaining;
    }

    private function remainingWireBudget(int $headerBytes): int
    {
        if ($headerBytes > $this->limits->maxWireBytes) {
            throw new InvalidMessageException('Headers exceed the configured complete wire byte limit.');
        }

        return $this->limits->maxWireBytes - $headerBytes;
    }

    /**
     * @phpstan-assert stdClass&object{
     *     format: 'componenta.queue', version: 1, id: string, type: string,
     *     schemaVersion: int, headers: stdClass, bodyBase64: string
     * } $envelope
     */
    private function validateEnvelope(mixed $envelope): void
    {
        if (!$envelope instanceof stdClass) {
            throw new DecodingException('A queue envelope must be a JSON object.');
        }

        $fields = array_keys(get_object_vars($envelope));

        if (count($fields) !== count(self::FIELDS) || array_diff($fields, self::FIELDS) !== []) {
            throw new DecodingException('The queue envelope contains missing or unknown fields.');
        }

        if ($envelope->format !== 'componenta.queue' || $envelope->version !== 1) {
            throw new DecodingException('Unsupported queue wire format or version.');
        }

        if (
            !is_string($envelope->id)
            || !is_string($envelope->type)
            || !is_int($envelope->schemaVersion)
            || !$envelope->headers instanceof stdClass
            || !is_string($envelope->bodyBase64)
        ) {
            throw new DecodingException('Queue envelope fields have invalid types.');
        }
    }

    private function decodeBody(string $encoded): string
    {
        $length = strlen($encoded);

        if ($length % 4 !== 0) {
            throw new DecodingException('Message body is not canonical padded base64.');
        }

        $padding = str_ends_with($encoded, '==') ? 2 : (str_ends_with($encoded, '=') ? 1 : 0);
        $decodedLength = intdiv($length, 4) * 3 - $padding;

        if ($decodedLength > $this->limits->maxBodyBytes) {
            throw new DecodingException('Message body exceeds the configured byte limit.');
        }

        $body = base64_decode($encoded, true);

        if ($body === false || base64_encode($body) !== $encoded) {
            throw new DecodingException('Message body is not canonical padded base64.');
        }

        return $body;
    }

    private function rejectDuplicateMemberNames(string $json): void
    {
        // Syntax and the fixed depth were checked by json_validate(). Reject
        // unsupported structures and unknown root members before materializing
        // a JSON object graph. Only header names need an input-sized key set.
        $rootKeys = [];
        $headerKeys = [];
        $headerBudget = $this->limits->maxHeaderBytes;
        $depth = -1;
        $keyExpected = false;
        $rootKey = null;
        $length = strlen($json);

        for ($offset = 0; $offset < $length; ++$offset) {
            $character = $json[$offset];

            if ($character === '"') {
                $start = $offset;
                $hasEscapes = false;
                for (++$offset; $offset < $length;) {
                    $offset += strcspn($json, "\"\\", $offset);
                    if ($json[$offset] === '"') {
                        break;
                    }
                    $hasEscapes = true;
                    $offset += 2;
                }

                if (!$keyExpected) {
                    continue;
                }

                $key = $hasEscapes
                    ? json_decode(substr($json, $start, $offset - $start + 1), false, 2, JSON_THROW_ON_ERROR)
                    : substr($json, $start + 1, $offset - $start - 1);
                if (!is_string($key)) {
                    throw new \LogicException('A validated JSON member name did not decode to a string.');
                }

                if ($depth === 0) {
                    if (!in_array($key, self::FIELDS, true) || isset($rootKeys[$key])) {
                        throw new DecodingException('Unknown or duplicate queue envelope member.');
                    }
                    $rootKeys[$key] = true;
                    $rootKey = $key;
                } else {
                    if (preg_match('/\A[a-z][a-z0-9_-]*\z/', $key) !== 1 || isset($headerKeys[$key])) {
                        throw new DecodingException('Invalid or duplicate queue header name.');
                    }
                    $keyLength = strlen($key);
                    if ($keyLength > $headerBudget) {
                        throw new DecodingException('Header names exceed the configured byte limit.');
                    }
                    $headerBudget -= $keyLength;
                    $headerKeys[$key] = true;
                }
                $keyExpected = false;
                continue;
            }

            if ($character === '{') {
                if ($depth !== -1 && ($depth !== 0 || $rootKey !== 'headers')) {
                    throw new DecodingException('Unexpected object in queue envelope.');
                }
                ++$depth;
                $keyExpected = true;
            } elseif ($character === '}') {
                --$depth;
                $keyExpected = false;
            } elseif ($character === '[' || $character === ']') {
                throw new DecodingException('Arrays are not part of the queue envelope.');
            } elseif ($character === ',') {
                $keyExpected = true;
            }
        }
    }
}
