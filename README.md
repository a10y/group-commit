## Group Commit

This repo is an example of a client/server architecture where clients can perform writes
to a single server, which will group commit at a configurable interval.

This is partly inspired by the blog post [How to build a distributed queue in a single JSON file on object storage](https://turbopuffer.com/blog/object-storage-queue) from turbopuffer, where they use this technique to buffer many writes from clients to be flushed to a file on S3 together.


Group commit is a useful building block for commit logs on top of stable storage with high sync times. For object storage especially, latency is often measured in the 10's-100's of milliseconds.

The core type in this example is the `Committer`, which is the group commit coordinator. The committer itself is a singleton, spawned as a single async task that receives writes over a channel from many server threads acting on behalf of clients.

When a new client connect to the server, an async task is spawned to handle the connection. The task has its own reference to the commit coordinator, and when it performs a `write`, internally it will add its write to the memtable.

The group commit task runs on an interval, shipping the memtable to S3 and signaling to all of the blocked server tasks that they can send an ACK to their clients.

## Usage


Launch one server:

```
cargo run -- server
```

Launch one or more clients:

```
# key = "ABC", value = "123
cargo run -- client ABC 123
```

Watch the logs to see the commits execute.
