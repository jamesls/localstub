# Review guidance

This is an asyncio server. Flag any loop whose work grows with the size of a
request or response (per byte, per chunk, or rescanning a growing buffer) and
that never awaits, including error paths that only run on malformed input: one
large or malformed body then blocks every other connection.

For third-party parsers and clients such as httptools and httpx, check what the
code does on their error and edge paths: an exception other than the one
caught, a stream that was already consumed, a message that ends early. Don't
assume the happy path.

Assume the calling code keeps to the API's contract: it passes the types in the
annotations (pyrefly checks them in strict mode), doesn't change an object
after handing it over, and uses a server, proxy or client only on the event
loop that started it. Don't report a bug that needs a caller to break this.
This doesn't cover what arrives over the network: clients and upstreams can
send anything, at any time.
