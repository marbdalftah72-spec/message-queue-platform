"""Exchange routing: direct, fanout and AMQP-style topic matching."""


def match_topic(pattern, routing_key):
    """``*`` matches exactly one word, ``#`` matches zero or more words."""
    p = pattern.split(".") if pattern else []
    k = routing_key.split(".") if routing_key else []
    return _match(p, k)


def _match(p, k):
    if not p:
        return not k
    head, rest = p[0], p[1:]
    if head == "#":
        if not rest:
            return True
        return any(_match(rest, k[i:]) for i in range(len(k) + 1))
    if not k:
        return False
    if head == "*" or head == k[0]:
        return _match(rest, k[1:])
    return False


def route(exchange_type, bindings, routing_key):
    """Return queue names (de-duplicated, binding order) for a publish."""
    queues = []
    for b in bindings:
        if exchange_type == "fanout":
            hit = True
        elif exchange_type == "direct":
            hit = b.pattern == routing_key
        elif exchange_type == "topic":
            hit = match_topic(b.pattern, routing_key)
        else:  # pragma: no cover - validated at creation
            hit = False
        if hit and b.queue not in queues:
            queues.append(b.queue)
    return queues


def explain_route(exchange_type, bindings, routing_key):
    rows = []
    for b in bindings:
        if exchange_type == "fanout":
            hit, why = True, "fanout delivers to every bound queue"
        elif exchange_type == "direct":
            hit = b.pattern == routing_key
            why = "pattern equals routing key" if hit else "pattern differs"
        else:
            hit = match_topic(b.pattern, routing_key)
            why = "topic pattern matches" if hit else "topic pattern does not match"
        rows.append({"queue": b.queue, "pattern": b.pattern,
                     "matched": hit, "reason": why})
    return rows
