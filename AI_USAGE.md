# AI usage

## Tools

I used DeepSeek for this one. It drafted the budget, the stream and the endpoint, and we wrote
extra async tests for fallback, budget and early close.

## What AI got wrong

The first version charged a provider that failed before its first token for the prompt tokens
so a failed attempt cost money. My budget test expected the full limit and got 0.999993 so I
changed it to settle at 0 when no token comes back. The first SSE version also passed
ServerSentEvent straight into EventSourceResponse and TestClient said it has no attribute
encode so I let FastAPI build the SSE response from a generator instead.

## In my own words

1. Why is it safe to switch provider before the first token and not after?

Before the first token the user saw nothing so switching just looks slower. After a token the
text is already on screen so mixing in another model would be wrong and we stop with
upstream_interrupted.

2. Which checks did you put before the stream starts, and why could they not be error events instead?

I check the body and the tenant header then the budget before the stream starts. After that the
status is already 200 and cannot change so the checks have to be normal HTTP responses.
