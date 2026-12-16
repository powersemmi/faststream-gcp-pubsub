# Consuming

A handler is a function decorated with `@broker.subscriber`. It receives the decoded body and
any FastStream dependencies.

```python title="service.py"
--8<-- "docs/docs_src/consuming/handler.py"
```

`msg` is the `PubSubMessage` of the delivery. Its `ordering_key` and `delivery_attempt`
properties and the `raw_message` (`message_id`, `publish_time`, `attributes`, `data`) describe
what the service sent. Attributes are also available as headers.

## Acknowledgement

The default policy is `AckPolicy.NACK_ON_ERROR`: the message is acknowledged when the handler
returns and nacked when it raises. Pub/Sub maps the settlements this way:

| Settlement | What Pub/Sub does |
| --- | --- |
| ack | The message is acknowledged and not delivered again. |
| nack | The ack deadline is set to zero and the message is available for redelivery at once. |
| reject | The message is acknowledged. Pub/Sub has no reject. |

A failed message is redelivered under the subscription's
[retry policy](declaring-resources.md#retrypolicy) and moves to its
[dead-letter topic](declaring-resources.md#deadletterpolicy) after the last attempt. That is
how a poison message leaves a subscription.

The policy is set per subscriber with `ack_policy=` or for the broker with
`PubSubBroker(ack_policy=...)`.

## Manual settlement

With `AckPolicy.MANUAL` the handler settles the message.

```python title="service.py"
--8<-- "docs/docs_src/consuming/manual_ack.py"
```

## Delivery attempts

`msg.delivery_attempt` counts the deliveries of a message. The service fills it when the
subscription has a dead-letter policy and the value is 0 otherwise.

```python title="service.py"
--8<-- "docs/docs_src/consuming/delivery_attempt.py"
```

## Reading messages without a handler

A subscriber without a handler is read by hand. `get_one` pulls one message and returns
`None` when none arrives within the timeout.

```python title="service.py"
--8<-- "docs/docs_src/consuming/get_one.py"
```

Iterating the subscriber reads a stream of messages:

```python title="service.py"
--8<-- "docs/docs_src/consuming/iterate.py"
```

The messages are settled by hand, as no handler stands behind them.

## Concurrency

By default a subscriber handles one message at a time. `max_workers` handles that many at once.

```python title="service.py"
--8<-- "docs/docs_src/consuming/workers.py"
```

Messages that share an [ordering key](publishing.md#ordering-keys) are still handled one at a
time, in the order they arrive: the next one starts when the handler of the one before it
returns. Messages with other keys, or with no key, run alongside them.

`max_workers` works together with [flow control](leases-and-flow-control.md): the subscriber
reads at most `max_messages` messages that are not settled.

## Errors that stop a subscriber

The subscriber reopens its stream after an error a retry can fix, such as an unavailable
service or an aborted stream. These are the codes Google's client retries. Any other error
stops the subscriber for good: a subscription that does not exist (`NotFound`), access that is
denied (`PermissionDenied`), and the rest. It makes no difference whether the subscription was
missing at startup or was deleted, or its access removed, while the service ran.

The subscriber logs the error at `CRITICAL` level with its subscription name and stops. In a
`FastStream` app, the app then shuts down gracefully: the other subscribers stop reading and
finish the messages in work. After that `app.run()` raises the error, and `faststream run`
exits with a non-zero status, so the process manager sees the failure and restarts the service.

A broker run without a `FastStream` app, as in the FastAPI integration, keeps running, and so
does an `AsgiFastStream` app: the stopped subscriber reports `running` as `False`, and the other
subscribers go on. An `AsgiFastStream` app raises the error when it shuts down.
